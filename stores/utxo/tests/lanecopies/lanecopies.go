// Package lanecopies holds what the tests of lane positions share: a check that the positions records
// hold about each other agree, a lane index to judge against, and a crash partway through a removal.
// It imports the lane reader, so it is apart from stores/utxo/tests, which packages the lane reader
// depends on import in their own tests.
package lanecopies

import (
	"context"
	"encoding/binary"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"github.com/stretchr/testify/require"
)

// LaneRecords is the raw record access the lane-copy check reads through; the Aerospike store has it.
type LaneRecords interface {
	GetClient() *uaerospike.Client
	GetNamespace() string
	GetName() string
}

// LaneCopies checks that every lane position one record holds about another still agrees with that
// record. It remembers which transactions it has seen conflicting, so it can tell a loser that has
// gone from a mined parent that was pruned.
type LaneCopies struct {
	store     LaneRecords
	txs       []*bt.Tx
	losers    map[chainhash.Hash]bool
	confirmed map[outpoint]bool
}

type outpoint struct {
	txID chainhash.Hash
	vout int
}

// NewLaneCopies checks the records of txs in store.
func NewLaneCopies(store LaneRecords, txs ...*bt.Tx) *LaneCopies {
	c := &LaneCopies{store: store, losers: map[chainhash.Hash]bool{}, confirmed: map[outpoint]bool{}}
	c.Add(txs...)

	return c
}

// Confirmed leaves output vout of tx out of the check of spenders. Its spend is a confirmed one
// from before the spender's present record, so it names the position the spender had then.
func (c *LaneCopies) Confirmed(tx *bt.Tx, vout int) {
	c.confirmed[outpoint{txID: *tx.TxIDChainHash(), vout: vout}] = true
}

// Add adds transactions to check.
func (c *LaneCopies) Add(txs ...*bt.Tx) {
	c.txs = append(c.txs, txs...)
}

// RequireLaneCopiesAgree fails if any record holds a lane position that disagrees. A record that is
// creating or rolling back is not read as a child or a parent.
func (c *LaneCopies) RequireLaneCopiesAgree(t *testing.T, step string) {
	t.Helper()

	require.Empty(t, c.disagreements(t), "after %s: the lane position copies disagree", step)
}

func (c *LaneCopies) disagreements(t *testing.T) []string {
	t.Helper()

	var out []string

	records := map[chainhash.Hash]aerospike.BinMap{}
	master := func(hash chainhash.Hash) aerospike.BinMap {
		bins, ok := records[hash]
		if !ok {
			bins = c.read(t, &hash, 0)
			records[hash] = bins

			if readableRecord(bins) {
				c.losers[hash] = bins[fields.Conflicting.String()] == true
			}
		}

		return bins
	}

	for _, tx := range c.txs {
		master(*tx.TxIDChainHash())
	}

	for _, tx := range c.txs {
		hash := *tx.TxIDChainHash()

		bins := master(hash)
		if !readableRecord(bins) {
			continue
		}

		var parents []chainhash.Hash

		seen := map[chainhash.Hash]bool{}

		for _, input := range tx.Inputs {
			parent := *input.PreviousTxIDChainHash()
			if !seen[parent] {
				seen[parent] = true
				parents = append(parents, parent)
			}
		}

		copied, hasCopy := bins[fields.ParentLanePositions.String()].([]interface{})
		if hasCopy && len(copied) != len(parents) {
			out = append(out, fmt.Sprintf("%s copies %d parent positions for %d parents", hash, len(copied), len(parents)))
			hasCopy = false
		}

		for i, parent := range parents {
			pbins := master(parent)

			switch {
			case readableRecord(pbins):
				if !hasCopy {
					continue
				}

				got, own := lanePosOf(copied[i]), lanePosOf(pbins[fields.LanePosition.String()])
				if got != own {
					out = append(out, fmt.Sprintf("%s copies position %d for parent %s, which is at %d", hash, got, parent, own))
				}
			case c.losers[parent] && (pbins == nil || pbins[fields.RollingBack.String()] != nil):
				out = append(out, fmt.Sprintf("%s is readable and its loser parent %s is gone", hash, parent))
			}
		}

		extra, _ := bins[fields.TotalExtraRecs.String()].(int)

		for recordIdx := 0; recordIdx <= extra; recordIdx++ {
			rbins := bins
			if recordIdx > 0 {
				rbins = c.read(t, &hash, uint32(recordIdx)) //nolint:gosec // a small record count
			}

			utxos, _ := rbins[fields.Utxos.String()].([]interface{})
			slots, _ := rbins[fields.SpendingLanePositions.String()].([]byte)

			for i, u := range utxos {
				b, _ := u.([]byte)
				if len(b) != 68 {
					continue
				}

				spender := chainhash.Hash(b[32:64])
				// Only outputs of the master record are marked confirmed.
				if spender == subtree.FrozenBytesTxHash || (recordIdx == 0 && c.confirmed[outpoint{txID: hash, vout: i}]) {
					continue
				}

				sbins := master(spender)

				switch {
				case sbins == nil || sbins[fields.Hold.String()] != nil:
					out = append(out, fmt.Sprintf("record %d output %d of %s names spender %s, which has no record", recordIdx, i, hash, spender))
				case readableRecord(sbins):
					var slot uint64
					if len(slots) >= (i+1)*8 {
						slot = binary.LittleEndian.Uint64(slots[i*8:])
					}

					if own := lanePosOf(sbins[fields.LanePosition.String()]); slot != own {
						out = append(out, fmt.Sprintf("record %d output %d of %s records spender %s at %d, which is at %d", recordIdx, i, hash, spender, slot, own))
					}
				}
			}
		}
	}

	return out
}

// read is the bins of record recordIdx of hash, nil when there is no such record.
func (c *LaneCopies) read(t *testing.T, hash *chainhash.Hash, recordIdx uint32) aerospike.BinMap {
	t.Helper()

	key, err := aerospike.NewKey(c.store.GetNamespace(), c.store.GetName(), uaerospike.CalculateKeySourceInternal(hash, recordIdx))
	require.NoError(t, err)

	rec, err := c.store.GetClient().Get(nil, key)
	if errors.Is(err, aerospike.ErrKeyNotFound) {
		return nil
	}

	require.NoError(t, err)

	return rec.Bins
}

// readableRecord reports whether a record exists and is neither creating nor rolling back.
func readableRecord(bins aerospike.BinMap) bool {
	return bins != nil && bins[fields.Creating.String()] != true && bins[fields.RollingBack.String()] == nil
}

// lanePosOf is the lane position a bin value holds, lane.None for an absent one.
func lanePosOf(v interface{}) uint64 {
	n, ok := v.(int)
	if !ok {
		return lane.None
	}

	return lane.FromSigned(int64(n))
}

// LaneIndexOptions describes the lane index InstallLaneIndex builds.
type LaneIndexOptions struct {
	// Tip is the height of the main chain's last block; the first is at height 1.
	Tip uint32
	// Taken and Forks are the positions main-chain blocks and fork blocks take, by height.
	Taken, Forks map[uint32][]uint64
	// Rowless is the height of a main-chain block held without rows, 0 for none.
	Rowless uint32
}

// InstallLaneIndex installs a lane reader over a main chain of heights 1 to Tip with settle depth
// 10. Each block takes a filler position of lane 250 too. It returns the tip's hash.
func InstallLaneIndex(t *testing.T, opts LaneIndexOptions) chainhash.Hash {
	t.Helper()

	hash := func(height uint32, fork byte) chainhash.Hash {
		var h chainhash.Hash
		binary.LittleEndian.PutUint32(h[:], height)
		h[31] = 3 + fork

		return h
	}

	idx := lane.NewIndex(10)

	rowsOf := func(positions []uint64, filler uint64) []lane.MapRow {
		byLane := map[uint8]*roaring64.Bitmap{250: roaring64.BitmapOf(filler)}

		for _, position := range positions {
			l, pos := lane.Unpack(position)
			if byLane[l] == nil {
				byLane[l] = roaring64.New()
			}

			byLane[l].Add(pos)
		}

		var rows []lane.MapRow

		for l, bm := range byLane {
			r, err := lane.BuildMapRows(l, bm)
			require.NoError(t, err)

			rows = append(rows, r...)
		}

		return rows
	}

	for height := uint32(1); height <= opts.Tip; height++ {
		var rows []lane.MapRow
		if height != opts.Rowless {
			rows = rowsOf(opts.Taken[height], uint64(height))
		}

		require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: height + 100, Height: height, Hash: hash(height, 0), Parent: hash(height-1, 0)}, rows))

		if fork, ok := opts.Forks[height]; ok {
			require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: height + 100_000, Height: height, Hash: hash(height, 1), Parent: hash(height-1, 0)},
				rowsOf(fork, uint64(height)+100_000)))
		}
	}

	require.NoError(t, idx.SetTip(hash(opts.Tip, 0)))

	lanereader.InstallIndex(ulogger.TestLogger{}, idx)
	t.Cleanup(func() { lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil) })

	return hash(opts.Tip, 0)
}

// RemovalWrites is the store's test access to the writes a removal makes.
type RemovalWrites interface {
	SetShedWriteFn(fn func(step string, write func() aerospike.Error) aerospike.Error)
	GetExternalStore() blob.Store
	SetExternalStore(bs blob.Store)
}

// Crash stops a process partway through a removal. The steps are those of SetShedWriteFn (claim,
// free, name, reversed, page, hold) and "del", a delete of an external file.
type Crash struct {
	// Step and Nth name the write at which the process stops: it lands unless Lose, its answer is
	// lost, and no write after it is sent. A zero Nth stops the process before its first write.
	Step string
	Nth  int32
	Lose bool
	// Partial, when set, runs in place of that write, for a batch of which only part lands.
	Partial func()

	seen, attempts atomic.Int32
	down           atomic.Bool

	lock  sync.Mutex
	steps []string
}

// Steps is the steps the process wrote until it stopped, a run of one step given once.
func (c *Crash) Steps() []string {
	c.lock.Lock()
	defer c.lock.Unlock()

	return append([]string(nil), c.steps...)
}

// Fired reports whether the process stopped, or, for a zero Nth, whether it tried to write at all.
func (c *Crash) Fired() bool {
	if c.Nth == 0 {
		return c.attempts.Load() > 0
	}

	return c.down.Load()
}

// Arm puts the crash on store until the returned function is called.
func (c *Crash) Arm(t *testing.T, store RemovalWrites) (disarm func()) {
	t.Helper()

	if c.Nth == 0 {
		c.down.Store(true)
	}

	store.SetShedWriteFn(c.write)

	healthy := store.GetExternalStore()
	store.SetExternalStore(&crashBlobStore{Store: healthy, crash: c})

	disarm = func() {
		store.SetShedWriteFn(nil)
		store.SetExternalStore(healthy)
	}
	t.Cleanup(disarm)

	return disarm
}

func (c *Crash) write(step string, write func() aerospike.Error) aerospike.Error {
	lost := &aerospike.AerospikeError{ResultCode: types.TIMEOUT}

	if c.down.Load() {
		c.attempts.Add(1)
		return lost
	}

	c.lock.Lock()
	if len(c.steps) == 0 || c.steps[len(c.steps)-1] != step {
		c.steps = append(c.steps, step)
	}
	c.lock.Unlock()

	if step != c.Step || c.seen.Add(1) != c.Nth {
		return write()
	}

	c.down.Store(true)

	switch {
	case c.Partial != nil:
		c.Partial()
	case !c.Lose:
		if err := write(); err != nil {
			return err
		}
	}

	return lost
}

type crashBlobStore struct {
	blob.Store
	crash *Crash
}

func (s *crashBlobStore) Del(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) error {
	var delErr error

	sent := false

	writeErr := s.crash.write("del", func() aerospike.Error {
		sent = true
		delErr = s.Store.Del(ctx, key, fileType, opts...)

		return nil
	})

	switch {
	case delErr != nil:
		return delErr
	case writeErr != nil:
		return errors.NewStorageError("test crash: the delete of a file is lost, sent %t", sent, writeErr)
	}

	return nil
}
