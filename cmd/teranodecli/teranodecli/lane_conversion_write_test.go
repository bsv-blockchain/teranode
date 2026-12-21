package teranodecli

import (
	"bytes"
	"context"
	"encoding/binary"
	"flag"
	"fmt"
	"io"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/cmd/seeder"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/utxopersister"
	"github.com/bsv-blockchain/teranode/settings"
	blockchainoptions "github.com/bsv-blockchain/teranode/stores/blockchain/options"
	blockchainsql "github.com/bsv-blockchain/teranode/stores/blockchain/sql"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/stores/utxo/utxoset"
	tpostgres "github.com/bsv-blockchain/teranode/test/utils/postgres"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lane/audit"
	"github.com/bsv-blockchain/teranode/util/lane/backfill"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

// fakeTx is a transaction of fakeConversionStore: the block it is mined in (0 for none), and its
// position, lane.None until one is written.
type fakeTx struct {
	blockID  uint32
	coinbase bool
	pos      uint64
	coinPos  uint64 // its unspent outputs', which the coin step writes

	// seededHeight is set on a seeded transaction: its copies name block ID 0 at this height, as a
	// seeder's records do, and the scan's record still names blockID.
	seededHeight uint32
}

// fakeConversionStore is a utxoset store as the conversion sees it: its scan reads the positions its
// writer wrote, and either can be made to fail, as a run killed there leaves the store.
type fakeConversionStore struct {
	c   *laneConversionHarness
	txs map[chainhash.Hash]*fakeTx

	// extra adds records to each scan, repairs notes repair candidates from containment rows, and
	// counts adds to the scan's counts.
	extra   []audit.Record
	repairs []audit.Record
	counts  map[audit.Count]int64

	// writeCalls counts WriteRecords calls and failWrite is the one that fails at its start;
	// failMidRecords kills a call after it wrote one record.
	writeCalls, failWrite int
	failMidRecords        bool
	failFill, failCoins   bool

	// fillWrites is what each parent copy step reports it wrote; scanCalls counts scans and failScan
	// is the one that fails, as a run killed between its two passes.
	fillWrites          int64
	scanCalls, failScan int

	// markGone has the fill write the genesis row, as for a parent with no rows, before failFill.
	markGone bool

	// failAfterCoins kills a run after its last coin write and before it puts max_wal_size back;
	// walLowered is then left true until a run restores it.
	failAfterCoins, walLowered bool

	// hidden are transactions the writers' position source lacks, as when no position file names
	// them; coinCalls counts WriteCoins calls.
	hidden    map[chainhash.Hash]bool
	coinCalls int

	// leftCoin is a transaction whose coin the coin step leaves empty and reports success, as a
	// writer that did not notice would: in every call, or only the first leaveCalls when that is set.
	leftCoin   *chainhash.Hash
	leaveCalls int
}

func newFakeConversionStore(c *laneConversionHarness) *fakeConversionStore {
	return &fakeConversionStore{c: c, txs: map[chainhash.Hash]*fakeTx{}}
}

func (f *fakeConversionStore) add(name string, blockID uint32, coinbase bool) chainhash.Hash {
	txid := chainhash.HashH([]byte(name))
	f.txs[txid] = &fakeTx{blockID: blockID, coinbase: coinbase, pos: lane.None, coinPos: lane.None}

	return txid
}

// addSeeded adds a transaction a seeder wrote, which the main-chain block at height holds.
func (f *fakeConversionStore) addSeeded(name string, blockID, height uint32, coinbase bool) chainhash.Hash {
	txid := f.add(name, blockID, coinbase)
	f.txs[txid].seededHeight = height

	return txid
}

func (f *fakeConversionStore) scan() laneAuditScan {
	return func(ctx context.Context, chain *audit.Chain, numbering *backfill.SourceIndex) (*audit.Tally, error) {
		if f.scanCalls++; f.scanCalls == f.failScan {
			return nil, errors.NewStorageError("killed before the audit")
		}

		tally, err := f.c.scan(f.extra...)(ctx, chain, numbering)
		if err != nil {
			return nil, err
		}

		tally.ConversionWrites = true

		for c, n := range f.counts {
			tally.Counts[c] += n
		}

		for _, r := range f.repairs {
			tally.RepairFromRecord(r.BlockIDs[0], r.Own)
		}

		w := numbering.Writer()

		for txid, tx := range f.txs {
			record := audit.Record{Kind: "test", Own: tx.pos, Coinbase: tx.coinbase, Parents: audit.ParentsPresent}
			c := backfill.Copy{Identity: true, Coinbase: tx.coinbase, Own: tx.pos}

			if tx.coinbase {
				record.Parents = audit.ParentsNotApplicable
			}

			if tx.blockID != 0 {
				record.BlockIDs = []uint32{tx.blockID}
				c.Mined, c.BlockID = true, tx.blockID
			}

			if tx.seededHeight != 0 {
				c.Mined, c.BlockID, c.Height = true, 0, tx.seededHeight
			}

			tally.Add(record)

			// A coin without a position is counted as the store's audit counts it.
			if !lane.Valid(tx.coinPos) {
				tally.Inc(audit.CoinWithoutPosition, 1)
			}

			coin := c
			coin.Identity, coin.Own = false, tx.coinPos

			for _, cp := range []backfill.Copy{c, coin} {
				if err = w.AddCopy(txid, cp); err != nil {
					return nil, err
				}
			}
		}

		if err = w.Close(); err != nil {
			return nil, err
		}

		return tally, numbering.Resolve(ctx, chain, tally.CountNumbering)
	}
}

// WriteRecords gives each transaction without a position the source's, as the utxoset store does.
// It refuses to write any while a position the source holds for a mined transaction is not listed
// by its block's rows: every row is written before the first record position.
func (f *fakeConversionStore) WriteRecords(ctx context.Context, source utxoset.CoinSource, _ io.Writer) (utxoset.LaneWriteCounts, int64, error) {
	f.writeCalls++
	if f.writeCalls == f.failWrite {
		return nil, 0, errors.NewStorageError("killed before writing positions")
	}

	positions := map[chainhash.Hash]uint64{}

	for leaf := int16(0); leaf < utxoset.NumLeaves; leaf++ {
		loaded, err := source(ctx, leaf)
		if err != nil {
			return nil, 0, err
		}

		for txid := range f.txs {
			if utxoset.LeafFor(txid[:]) != leaf {
				continue
			}

			if position, ok := loaded.Position(txid); ok && !f.hidden[txid] {
				positions[txid] = position
			}
		}
	}

	txids := make([]chainhash.Hash, 0, len(f.txs))
	for txid := range f.txs {
		txids = append(txids, txid)
	}

	sort.Slice(txids, func(i, j int) bool { return bytes.Compare(txids[i][:], txids[j][:]) < 0 })

	for _, txid := range txids {
		tx, position := f.txs[txid], positions[txid]

		if _, ok := positions[txid]; !ok || lane.Valid(tx.pos) || tx.blockID == 0 {
			continue
		}

		listed, err := f.listed(tx.blockID, position)
		if err != nil {
			return nil, 0, err
		}

		if !listed {
			return nil, 0, errors.NewProcessingError("position %d of %s written while block %d's rows do not list it: a row write is still to come", position, txid, tx.blockID)
		}
	}

	var n, none int64

	for _, txid := range txids {
		tx := f.txs[txid]
		position, ok := positions[txid]

		switch {
		case lane.Valid(tx.pos):
		case !ok:
			none++
		default:
			if f.failMidRecords && n == 1 {
				return utxoset.LaneWriteCounts{"test": n}, none, errors.NewStorageError("killed while writing positions")
			}

			tx.pos = position
			n++
		}
	}

	return utxoset.LaneWriteCounts{"test": n}, none, nil
}

// listed reports whether block blockID's lane map rows list position v.
func (f *fakeConversionStore) listed(blockID uint32, v uint64) (bool, error) {
	rows, err := f.c.chain.LaneMapRows(f.c.ctx, blockID)
	if err != nil {
		return false, err
	}

	l, p := lane.Unpack(v)

	for _, r := range rows {
		if r.Lane != l {
			continue
		}

		taken, err := r.Positions()
		if err != nil {
			return false, err
		}

		if taken.Contains(p) {
			return true, nil
		}
	}

	return false, nil
}

func (f *fakeConversionStore) WriteCoins(ctx context.Context, source utxoset.CoinSource, _ io.Writer) (int64, error) {
	f.coinCalls++

	if f.failCoins {
		return 0, errors.NewStorageError("killed while writing unspent outputs")
	}

	var n int64

	for leaf := int16(0); leaf < utxoset.NumLeaves; leaf++ {
		positions, err := source(ctx, leaf)
		if err != nil {
			return n, err
		}

		for txid, tx := range f.txs {
			position, ok := positions.Position(txid)
			if utxoset.LeafFor(txid[:]) != leaf {
				require.False(f.c.t, ok, "a partition's positions hold only its own transactions")
				continue
			}

			if ok && !lane.Valid(tx.coinPos) {
				if f.leftCoin != nil && txid == *f.leftCoin && (f.leaveCalls == 0 || f.coinCalls <= f.leaveCalls) {
					continue
				}

				tx.coinPos = position
				n++
			}
		}
	}

	if f.failAfterCoins {
		f.walLowered = true
		return n, errors.NewStorageError("killed before max_wal_size was put back")
	}

	return n, nil
}

func (f *fakeConversionStore) RecoverCoinStep(context.Context, io.Writer) error {
	f.walLowered = false
	return nil
}

func (f *fakeConversionStore) FillParentCopies(ctx context.Context, sentinelRow func(context.Context) error) (utxoset.ParentCopyFill, error) {
	if f.markGone {
		if err := sentinelRow(ctx); err != nil {
			return utxoset.ParentCopyFill{}, err
		}
	}

	if f.failFill {
		return utxoset.ParentCopyFill{}, errors.NewStorageError("killed while writing parent copies")
	}

	return utxoset.ParentCopyFill{Written: f.fillWrites}, nil
}

// laneRow names a block's row of one lane.
type laneRow struct {
	lane  uint8
	block uint32
}

// killChain fails a conversion write on the blockchain store, as a run killed there leaves it.
type killChain struct {
	*blockchainsql.SQL
	failBlocks bool

	// failRow fails the batch call that writes the row it names, once the row after has been written
	// (when set): a run killed there leaves that row and the earlier ones. waitRow makes the call that
	// writes its row wait, as on a lock another session holds, until its deadline.
	failRow, after, waitRow laneRow

	// failCoinbaseAdd is the lane 254 row that fails, counting rows in the order the batch calls
	// arrive from 1, and its whole call with it: a run killed in the coinbase row fill, whose rows
	// are the only ones in that lane of a store with no coinbase.
	failCoinbaseAdd int
	coinbaseAdds    atomic.Int64

	mu       sync.Mutex
	written  map[laneRow]chan struct{}
	calls    [][]laneRow // each batch call's rows, in the order the calls arrived
	inFlight atomic.Int64
	maxCalls atomic.Int64

	badRows uint32 // a block whose rows fail their check
	// undecodable is a block whose rows are read but do not decode.
	undecodable uint32
}

func (k *killChain) LaneMapRows(ctx context.Context, blockID uint32) ([]lane.MapRow, error) {
	if k.badRows != 0 && blockID == k.badRows {
		return nil, errors.NewProcessingError("block %d's rows fail their check", blockID)
	}

	if k.undecodable != 0 && blockID == k.undecodable {
		return []lane.MapRow{{Lane: 3, First: 1, Last: 9, FirstHole: 2, Tag: lane.RowTagRoaring64, HoleData: []byte{1, 2, 3}}}, nil
	}

	return k.SQL.LaneMapRows(ctx, blockID)
}

func (k *killChain) InsertLaneConversionBlocks(ctx context.Context, segment uint32, blocks []lane.ConversionBlock) error {
	if k.failBlocks {
		return errors.NewStorageError("killed before the segment's blocks were recorded")
	}

	return k.SQL.InsertLaneConversionBlocks(ctx, segment, blocks)
}

// rowDone is the channel closed once row has been written.
func (k *killChain) rowDone(row laneRow) chan struct{} {
	k.mu.Lock()
	defer k.mu.Unlock()

	if k.written == nil {
		k.written = map[laneRow]chan struct{}{}
	}

	if k.written[row] == nil {
		k.written[row] = make(chan struct{})
	}

	return k.written[row]
}

func (k *killChain) WriteLaneMapBatch(ctx context.Context, mode lane.RowsMode, blocks []lane.BlockRowSet) (int, error) {
	var rows []laneRow

	for _, b := range blocks {
		for _, l := range lanesOfRows(b.Rows) {
			rows = append(rows, laneRow{lane: l, block: b.BlockID})
		}
	}

	k.mu.Lock()
	k.calls = append(k.calls, rows)
	k.mu.Unlock()

	if n := k.inFlight.Add(1); n > k.maxCalls.Load() {
		k.maxCalls.Store(n)
	}

	defer k.inFlight.Add(-1)

	if k.failRow.block != 0 && slices.Contains(rows, k.failRow) {
		if k.after.block != 0 {
			select {
			case <-k.rowDone(k.after):
			case <-time.After(10 * time.Second):
				return 0, errors.NewStorageError("the row to be written first never was")
			}
		}

		return 0, errors.NewStorageError("killed while writing rows")
	}

	if k.waitRow.block != 0 && slices.Contains(rows, k.waitRow) {
		<-ctx.Done()
		return 0, errors.NewStorageError("killed waiting on a lock", ctx.Err())
	}

	for _, r := range rows {
		if r.lane == lane.CoinbaseLane && k.failCoinbaseAdd > 0 && int(k.coinbaseAdds.Add(1)) == k.failCoinbaseAdd {
			return 0, errors.NewStorageError("killed while adding coinbase rows")
		}
	}

	changed, err := k.SQL.WriteLaneMapBatch(ctx, mode, blocks)
	if err != nil {
		return changed, err
	}

	for _, r := range rows {
		ch := k.rowDone(r)

		select {
		case <-ch:
		default:
			close(ch)
		}
	}

	return changed, nil
}

// lanesOfRows is the lanes rows list, in order.
func lanesOfRows(rows []lane.MapRow) []uint8 {
	var out []uint8

	for _, r := range rows {
		if !slices.Contains(out, r.Lane) {
			out = append(out, r.Lane)
		}
	}

	return out
}

// unreadableTipChain fails every read of the best block.
type unreadableTipChain struct {
	laneConversionChain
}

func (unreadableTipChain) GetBestBlockHeaderUncached(context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	return nil, nil, errors.NewStorageError("the best block could not be read")
}

func (c *laneConversionHarness) runWriting(src laneConversionChain, store *fakeConversionStore, manifest string) (string, error) {
	// A writing run reads and writes through the blockchain store itself, as the command gives it.
	view := &dryRunRows{laneConversionChain: src}

	return c.runWith(laneConversionSource(src, view, true), store.scan(), laneConversionOptions{manifest: c.dir + "/" + manifest, writes: true, writer: store})
}

// leaveAKilledIndex leaves a numbering index under dir as a run killed during its scan does: files
// flushed, never closed, never removed. It holds a wrong copy of transaction a, which the store has,
// and one transaction the store does not. It returns the files it left.
func (c *laneConversionHarness) leaveAKilledIndex(dir string) map[string]int64 {
	c.t.Helper()

	buildDir := filepath.Join(c.t.TempDir(), "index")
	building, err := backfill.OpenSourceIndex(buildDir)
	require.NoError(c.t, err)

	w := building.Writer()
	require.NoError(c.t, w.AddCopy(chainhash.HashH([]byte("a")), backfill.Copy{Identity: true, Mined: true, BlockID: c.second, Subtree: 5}))
	require.NoError(c.t, w.AddCopy(chainhash.HashH([]byte("foreign")), backfill.Copy{Identity: true, Mined: true, BlockID: c.second}))
	require.NoError(c.t, w.Close())
	require.NoError(c.t, building.FlushForTest())

	// Copied while the index is open, which is how a kill leaves the files.
	require.NoError(c.t, os.CopyFS(filepath.Join(dir, "index"), os.DirFS(buildDir)))
	require.NoError(c.t, building.Close())

	left := listFiles(c.t, dir)
	require.True(c.t, slices.ContainsFunc(slices.Collect(maps.Keys(left)), func(name string) bool { return filepath.Ext(name) == ".sst" }), "the killed run's content is on disk")

	return left
}

// listFiles is every file under dir with its size.
func listFiles(t *testing.T, dir string) map[string]int64 {
	t.Helper()

	files := map[string]int64{}

	require.NoError(t, filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			files[path] = info.Size()
		}

		return err
	}))

	return files
}

// A run killed at any point of its writes is finished by the next run with the same manifest: that
// run counts no fault, the one segment completes, and every transaction holds one position. The
// run that writes completes in the same invocation.
func TestRunLaneConversionWritesAndResumesAfterAKill(t *testing.T) {
	conversionWriteBlocks, conversionRowBatch, laneMapAddTimeout = 1, 1, 100*time.Millisecond
	t.Cleanup(func() { conversionWriteBlocks, conversionRowBatch, laneMapAddTimeout = 10_000, 1_000, 2*time.Minute })

	for _, tc := range []struct {
		name  string
		chain func(c *laneConversionHarness, k *killChain)
		store func(*fakeConversionStore)
		// leftover leaves the scratch index of an earlier killed run in the work directory.
		leftover bool
	}{
		{name: "no kill"},
		{name: "no kill, a scratch index left behind by an earlier kill", leftover: true},
		{name: "after the segment, before its blocks", chain: func(_ *laneConversionHarness, k *killChain) { k.failBlocks = true }},
		{name: "mid lane 255 rows", chain: func(c *laneConversionHarness, k *killChain) {
			k.failRow, k.after = laneRow{lane.BackfillLane, c.second}, laneRow{lane.BackfillLane, c.first}
		}},
		{name: "a lane map write waiting on a lock", chain: func(c *laneConversionHarness, k *killChain) { k.waitRow = laneRow{lane.BackfillLane, c.second} }},
		{name: "after the lane 255 rows, before the lane 254 rows", chain: func(c *laneConversionHarness, k *killChain) {
			k.failRow, k.after = laneRow{lane.CoinbaseLane, c.second}, laneRow{lane.BackfillLane, c.second}
		}},
		{name: "after all rows, before any record position", store: func(f *fakeConversionStore) { f.failWrite = 1 }},
		{name: "mid record positions", store: func(f *fakeConversionStore) { f.failMidRecords = true }},
		{name: "mid record positions, a scratch index left behind by an earlier kill", leftover: true, store: func(f *fakeConversionStore) { f.failMidRecords = true }},
		{name: "mid unspent outputs", store: func(f *fakeConversionStore) { f.failCoins = true }},
		{name: "after the unspent outputs, before max_wal_size is put back", store: func(f *fakeConversionStore) { f.failAfterCoins = true }},
		{name: "mid parent copies", store: func(f *fakeConversionStore) { f.failFill = true }},
		{name: "after the genesis row, before the parent copies", store: func(f *fakeConversionStore) { f.markGone, f.failFill = true, true }},
		{name: "between the two passes, after the writes and before the audit", store: func(f *fakeConversionStore) { f.failScan = 2 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newLaneConversionHarness(t)
			store := newFakeConversionStore(c)
			store.add("a", c.first, false)
			store.add("b", c.first, false)
			store.add("c", c.second, false)
			store.add("unmined", 0, false)
			cb := store.add("coinbase", c.second, true)

			var left map[string]int64

			killedDir := filepath.Join(c.dir, "lane-conversion-killed")
			if tc.leftover {
				left = c.leaveAKilledIndex(killedDir)
				require.NotEmpty(t, left)
			}

			kill := &killChain{SQL: c.chain}
			if tc.chain != nil {
				tc.chain(c, kill)
			}

			if tc.store != nil {
				tc.store(store)
			}

			out, err := c.runWriting(kill, store, "m")

			if tc.chain != nil || tc.store != nil {
				require.ErrorContains(t, err, "killed", out)
				require.False(t, c.finished())

				if tc.chain != nil {
					for txid, tx := range store.txs {
						require.False(t, lane.Valid(tx.pos), "no record holds a position while a row write is still to come: %s", txid)
					}
				}

				store.failWrite, store.failFill, store.failCoins, store.failAfterCoins, store.failMidRecords, store.failScan = 0, false, false, false, false, 0
				store.writeCalls, store.scanCalls = 0, 0

				// A writing run that stops at its first read of the chain still puts max_wal_size back first.
				out, err = c.runWriting(unreadableTipChain{laneConversionChain: c.chain}, store, "m")
				require.ErrorContains(t, err, "the best block could not be read", out)
				require.False(t, store.walLowered, "max_wal_size is put back before a run stops")

				// A run that stops on a fault says whether the killed run's segment stays recorded.
				store.counts = map[audit.Count]int64{audit.CoverMissed: 1}
				out, err = c.runWriting(c.chain, store, "m")
				if len(c.segments()) > 0 {
					require.ErrorContains(t, err, "stays recorded and unfinished, and this run wrote nothing", out)
				} else {
					require.ErrorContains(t, err, "no conversion segment was recorded, and this run wrote nothing", out)
				}

				store.counts = nil

				// A dry run names the recorded segment the next run finishes, never a fresh numbering.
				out, err = c.runWith(&dryRunRows{laneConversionChain: c.chain}, store.scan(), laneConversionOptions{dryRun: true, writes: true})
				require.NoError(t, err, out)
				require.Contains(t, out, "conversion segment 1")
				require.NotContains(t, out, "would number")
			} else {
				require.NoError(t, err, out)
				require.Contains(t, out, "wrote ")
				require.Contains(t, out, "the audit of the written store starts")
				require.Equal(t, 2, store.scanCalls, "one pass writes, the second audits what it wrote")
			}

			// One run writes what is left, audits it and completes the segment.
			if !c.finished() {
				out, err = c.runWriting(c.chain, store, "m")
				require.NoError(t, err, out)
				require.Contains(t, out, "faults: 0")
			}

			require.True(t, c.finished(), out)
			require.Contains(t, out, "recorded conversion segment 1 complete: positions 2 to 5")

			if store.markGone {
				walked, _, wErr := audit.WalkMainChain(c.ctx, c.chain, 0)
				require.NoError(t, wErr)
				held, hErr := holdsSentinelRow(c.ctx, c.chain, walked.Blocks[0].ID)
				require.NoError(t, hErr)
				require.True(t, held, "the run after the kill writes the same genesis row again")
			}
			require.False(t, store.walLowered, "max_wal_size is put back before the segment completes")

			segs := c.segments()
			require.Len(t, segs, 1)

			var positions []uint64

			for txid, tx := range store.txs {
				require.True(t, lane.Valid(tx.pos), txid)
				require.Equal(t, tx.pos, tx.coinPos, "its unspent outputs hold its position")

				if txid == cb {
					require.Equal(t, lane.CoinbasePosition(c.second), tx.pos, "the coinbase takes its block's lane 254 position")
					continue
				}

				l, p := lane.Unpack(tx.pos)
				require.Equal(t, lane.BackfillLane, l)
				positions = append(positions, p)
			}

			sort.Slice(positions, func(i, j int) bool { return positions[i] < positions[j] })
			require.Equal(t, []uint64{2, 3, 4, 5}, positions, "each numbered once, in the recorded segment")

			rows, err := c.chain.LaneMapRows(c.ctx, c.second)
			require.NoError(t, err)

			lanes := map[uint8]bool{}
			for _, r := range rows {
				lanes[r.Lane] = true
			}

			require.Equal(t, map[uint8]bool{3: true, lane.CoinbaseLane: true, lane.BackfillLane: true}, lanes)

			// Run again, it finds the conversion complete and writes nothing.
			writes := store.writeCalls
			out, err = c.runWriting(c.chain, store, "m")
			require.NoError(t, err, out)
			require.Equal(t, writes, store.writeCalls)

			if tc.leftover {
				require.Equal(t, left, listFiles(t, killedDir), "no run opened, changed or removed the killed run's scratch index")
			}
		})
	}

	// A transaction with a row and no position in any position file stops the run after the records
	// are written and before the coin step; the recorded segment stays unfinished.
	t.Run("a record in no position file stops the run before the coin step", func(t *testing.T) {
		c := newLaneConversionHarness(t)
		store := newFakeConversionStore(c)
		store.add("a", c.first, false)
		hidden := store.add("hidden", c.second, false)
		store.hidden = map[chainhash.Hash]bool{hidden: true}

		out, err := c.runWriting(c.chain, store, "m")
		require.ErrorContains(t, err, "1 transactions have a row with no position and are in no position file", out)
		require.ErrorContains(t, err, "the conversion is not complete")
		require.Zero(t, store.coinCalls, "the coin step did not start")
		require.False(t, c.finished())
		require.Len(t, c.segments(), 1, "the segment stays recorded for the next run")
		require.False(t, lane.Valid(store.txs[hidden].pos))
		require.False(t, lane.Valid(store.txs[hidden].coinPos))

		// With its position in the files the same store finishes.
		store.hidden = nil
		out, err = c.runWriting(c.chain, store, "m")
		require.NoError(t, err, out)
		require.True(t, c.finished(), out)
		require.Equal(t, 1, store.coinCalls)
	})

	// A coin step that leaves a coin empty and reports success is found by the audit pass of the same
	// run: it counts the coin, so the run fails and the segment is not complete, whether the next
	// coin step leaves it again or writes it.
	for _, tc := range []struct {
		name       string
		leaveCalls int
		want       string
	}{
		{"left again by the second pass", 0, "the store needs 1 kinds of record numbered or filled that this run did not do"},
		{"written by the second pass", 1, "did not converge"},
	} {
		t.Run("a coin the coin step left empty: "+tc.name, func(t *testing.T) {
			c := newLaneConversionHarness(t)
			store := newFakeConversionStore(c)
			store.add("a", c.first, false)
			left := store.add("left", c.second, false)
			store.leftCoin, store.leaveCalls = &left, tc.leaveCalls

			out, err := c.runWriting(c.chain, store, "m")
			require.ErrorContains(t, err, tc.want, out)
			require.False(t, c.finished(), out)

			if tc.leaveCalls == 0 {
				require.False(t, lane.Valid(store.txs[left].coinPos), "the coin is still empty")
			}

			require.Contains(t, out, "the audit of the written store starts")
			require.GreaterOrEqual(t, store.scanCalls, 2)
		})
	}

	t.Run("rows in batches of two blocks, four calls at most at once", func(t *testing.T) {
		conversionRowBatch = 2

		c := newLaneConversionHarness(t)
		store := newFakeConversionStore(c)

		blocks := make([]uint32, 0, 6)

		for i := range 6 {
			_, id := c.storeBlock(true, true)
			blocks = append(blocks, id)
			store.add(fmt.Sprintf("tx %d", i), id, false)
			store.add(fmt.Sprintf("coinbase %d", i), id, true)
		}

		kill := &killChain{SQL: c.chain}

		out, err := c.runWriting(kill, store, "m")
		require.NoError(t, err, out)
		require.True(t, c.finished(), out)
		require.LessOrEqual(t, kill.maxCalls.Load(), int64(conversionRowCalls))

		perLane := map[uint8][]int{}

		for _, call := range kill.calls {
			size := map[uint8]int{}
			for _, r := range call {
				size[r.lane]++
			}

			for l, n := range size {
				require.LessOrEqual(t, n, conversionRowBatch, "a call writes at most conversionRowBatch blocks")
				perLane[l] = append(perLane[l], n)
			}
		}

		require.Len(t, perLane[lane.BackfillLane], 3, "the manifest's 6 blocks go in 3 calls")
		require.Len(t, perLane[lane.CoinbaseLane], 4, "the 6 coinbase blocks go in 3 calls, and the completion's fill of the 2 older ones in a fourth")

		for _, id := range blocks {
			require.Equal(t, []uint64{uint64(id)}, c.coinbaseRow(id))
		}
	})
}

// A run that stopped after recording a segment that assigns positions is resumed only from that
// segment's manifest and at its best block; otherwise the next run refuses and writes nothing.
func TestRunLaneConversionRefusesAResumeItCannotMatch(t *testing.T) {
	for _, tc := range []struct {
		name    string
		alter   func(t *testing.T, c *laneConversionHarness)
		wantErr string
	}{
		{name: "the best block moved", alter: func(_ *testing.T, c *laneConversionHarness) { c.storeBlock(true, true) },
			wantErr: "the best block moved since"},
		{name: "the manifest is of another numbering", alter: func(t *testing.T, c *laneConversionHarness) {
			_, err := c.chain.GetDB().ExecContext(c.ctx, "UPDATE lane_conversion_segment SET manifest_digest = $1", make([]byte, 32))
			require.NoError(t, err)
		}, wantErr: "gives segment"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newLaneConversionHarness(t)
			store := newFakeConversionStore(c)
			txid := store.add("a", c.first, false)

			out, err := c.runWriting(&killChain{SQL: c.chain, failBlocks: true}, store, "m")
			require.ErrorContains(t, err, "killed", out)
			require.Len(t, c.segments(), 1)

			tc.alter(t, c)
			store.writeCalls = 0

			out, err = c.runWriting(c.chain, store, "m")
			require.ErrorContains(t, err, tc.wantErr, out)
			require.Zero(t, store.writeCalls)
			require.False(t, lane.Valid(store.txs[txid].pos))
			require.False(t, c.finished())
		})
	}
}

// What the conversion's writes cannot make complete is refused before anything is recorded or
// written, on a dry run too, since a segment recorded for it could never complete.
func TestRunLaneConversionRefusesWhatNoWriteCloses(t *testing.T) {
	cases := []struct {
		name   string
		counts map[audit.Count]int64
		// genesisRows stores genesis with a lane 255 row besides position 1.
		genesisRows bool
		markGone    bool
		wantErr     string
		wantOut     string
	}{
		{name: "a gap no write closes", counts: map[audit.Count]int64{audit.CoverNoRows: 1}, wantErr: "do not close",
			wantOut: "gap no write closes: " + string(audit.CoverNoRows) + ": 1"},
		{name: "genesis rows the marker cannot join", counts: map[audit.Count]int64{audit.ParentsMissing: 1}, genesisRows: true, markGone: true,
			wantErr: "genesis block ID"},
		{name: "parent copies holding the marker with no genesis row", counts: map[audit.Count]int64{audit.ParentsConversionMarker: 2},
			wantErr: "the genesis block has no row for it"},
	}

	for _, tc := range cases {
		for _, dryRun := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, dry run %v", tc.name, dryRun), func(t *testing.T) {
				c := newLaneConversionHarness(t)
				store := newFakeConversionStore(c)
				txid := store.add("a", c.first, false)
				store.counts = tc.counts
				store.markGone = tc.markGone

				if tc.genesisRows {
					walked, _, err := audit.WalkMainChain(c.ctx, c.chain, 0)
					require.NoError(t, err)
					rows, err := lane.BuildMapRows(lane.BackfillLane, roaring64.BitmapOf(lane.BackfillSlotSentinel, 2))
					require.NoError(t, err)
					require.NoError(t, c.chain.InsertLaneMapRows(c.ctx, walked.Blocks[0].ID, rows))
				}

				out, err := c.runWith(c.chain, store.scan(), laneConversionOptions{manifest: c.dir + "/m", writes: true, writer: store, dryRun: dryRun})
				require.ErrorContains(t, err, tc.wantErr, out)
				require.Contains(t, out, tc.wantOut)
				require.Empty(t, c.segments())
				require.Zero(t, store.writeCalls)
				require.False(t, lane.Valid(store.txs[txid].pos))
			})
		}
	}

	// --count-only writes no position, so a count-only dry run checks what --count-only does.
	c := newLaneConversionHarness(t)
	store := newFakeConversionStore(c)
	store.add("a", c.first, false)
	store.counts = map[audit.Count]int64{audit.CoverNoRows: 1}

	out, err := c.runWith(c.chain, store.scan(), laneConversionOptions{manifest: c.dir + "/m", writes: true, dryRun: true, countOnly: true})
	require.NoError(t, err, out)
	require.Contains(t, out, "no manifest written, no segment recorded")
	require.NotContains(t, out, "gap no write closes")
}

// After --reopen records an empty, unfinished segment at the best block, a run that finds
// transactions to number numbers them as a new segment above it and completes.
func TestRunLaneConversionNumbersAboveAReopenedSegment(t *testing.T) {
	c := newLaneConversionHarness(t)
	store := newFakeConversionStore(c)

	finish := func(manifest string) {
		for i := 0; i < 3 && !c.finished(); i++ {
			out, err := c.runWriting(c.chain, store, manifest)
			require.NoError(t, err, out)
		}

		require.True(t, c.finished())
	}

	finish("m1")

	out, err := c.reopen("r", false)
	require.NoError(t, err, out)
	require.False(t, c.finished())

	reopened := c.segments()
	txid := store.add("mempool", 0, false)

	// Killed after the new segment's manifest, before the segment: the next run continues it.
	out, err = c.runWith(&failingChain{SQL: c.chain, failInsert: true}, store.scan(), laneConversionOptions{manifest: c.dir + "/m2", writes: true, writer: store})
	require.ErrorContains(t, err, "killed", out)
	require.FileExists(t, c.dir+"/m2")

	finish("m2")

	segs := c.segments()
	require.Len(t, segs, len(reopened)+1)

	newest := segs[0]
	for _, s := range segs {
		if s.ID > newest.ID {
			newest = s
		}
	}

	require.Equal(t, uint32(len(segs)), newest.ID, "numbered above the reopened segment")
	require.GreaterOrEqual(t, newest.Last, newest.First, "it assigns the mempool transaction's position")
	require.True(t, lane.Valid(store.txs[txid].pos))
}

// segmentHeader is the manifest header a run of the harness numbers under.
func (c *laneConversionHarness) segmentHeader() backfill.Header {
	walked, tip, err := audit.WalkMainChain(c.ctx, c.chain, 0)
	require.NoError(c.t, err)

	return backfill.Header{Segment: 1, First: lane.BackfillFirstPosition, SourceTipBlockID: walked.Blocks[len(walked.Blocks)-1].ID, SourceTipHash: tip.Hash}
}

// finishWriting runs the conversion until the segment is complete.
func (c *laneConversionHarness) finishWriting(store *fakeConversionStore, manifest string) {
	for i := 0; i < 3 && !c.finished(); i++ {
		out, err := c.runWriting(c.chain, store, manifest)
		require.NoError(c.t, err, out)
	}

	require.True(c.t, c.finished())
}

// A run killed after its manifest was finished and before the segment was recorded leaves a
// manifest the next run records as it is, with no set of placed transactions built.
func TestRunLaneConversionKeepsAFinishedManifestAfterAKill(t *testing.T) {
	restore := openLaneConversionSeen
	t.Cleanup(func() { openLaneConversionSeen = restore })

	openLaneConversionSeen = func(string, int) (*backfill.DiskSeen, error) {
		require.Fail(t, "a store whose conversion writes positions builds no set of placed transactions")
		return nil, nil
	}

	c := newLaneConversionHarness(t)
	store := newFakeConversionStore(c)
	store.add("a", c.first, false)
	store.add("b", c.first, false)
	store.add("c", c.second, false)
	store.add("unmined", 0, false)

	path := c.dir + "/m"

	out, err := c.runWith(&failingChain{SQL: c.chain, failInsert: true}, store.scan(), laneConversionOptions{manifest: path, writes: true, writer: store})
	require.ErrorContains(t, err, "killed", out)
	require.Empty(t, c.segments())

	killed, err := os.ReadFile(path)
	require.NoError(t, err)

	m, err := backfill.OpenManifest(path)
	require.NoError(t, err)

	want, err := m.Segment()
	require.NoError(t, err)
	require.NoError(t, m.Close())

	c.finishWriting(store, "m")

	after, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, killed, after, "the next run uses the same manifest")

	segs := c.segments()
	require.Len(t, segs, 1)
	require.Equal(t, want.ManifestDigest, segs[0].ManifestDigest)

	left, err := filepath.Glob(path + ".*.tmp")
	require.NoError(t, err)
	require.Empty(t, left)
}

// An unfinished manifest with this run's header, as an earlier build wrote it in place, is
// replaced by the numbering whole, a record cut in the middle included.
func TestRunLaneConversionReplacesAnUnfinishedManifest(t *testing.T) {
	for name, cut := range map[string]int64{"between records": 0, "in the middle of a record": 20} {
		t.Run(name, func(t *testing.T) {
			c := newLaneConversionHarness(t)
			store := newFakeConversionStore(c)
			store.add("a", c.first, false)
			store.add("b", c.second, false)

			path := c.dir + "/m"
			stale := chainhash.HashH([]byte("not in the store"))

			old, err := backfill.CreateManifest(path, c.segmentHeader())
			require.NoError(t, err)
			_, err = old.AppendBlock(c.first, 1, []chainhash.Hash{stale})
			require.NoError(t, err)
			_, err = old.AppendBlock(c.second, 2, []chainhash.Hash{stale})
			require.NoError(t, err)
			require.NoError(t, old.Close())

			info, err := os.Stat(path)
			require.NoError(t, err)
			require.NoError(t, os.Truncate(path, info.Size()-cut))

			c.finishWriting(store, "m")

			m, err := backfill.OpenManifest(path)
			require.NoError(t, err)

			defer func() { require.NoError(t, m.Close()) }()

			require.True(t, m.Finished())

			for _, b := range m.Blocks() {
				txids, err := m.BlockTxIDs(b.Seq)
				require.NoError(t, err)
				require.NotContains(t, txids, stale)
			}

			got, err := m.Segment()
			require.NoError(t, err)

			segs := c.segments()
			require.Len(t, segs, 1)
			require.Equal(t, got.ManifestDigest, segs[0].ManifestDigest)

			left, err := filepath.Glob(path + ".*.tmp")
			require.NoError(t, err)
			require.Empty(t, left)
		})
	}
}

// A manifest for another header, finished or not, is refused and stays as it is, whether the run
// stops at the path check or reaches numberManifest.
func TestRunLaneConversionLeavesAManifestOfAnotherHeaderAlone(t *testing.T) {
	for name, finish := range map[string]bool{"finished": true, "unfinished": false} {
		t.Run(name, func(t *testing.T) {
			c := newLaneConversionHarness(t)
			store := newFakeConversionStore(c)
			store.add("a", c.first, false)

			path := c.dir + "/m"
			other := c.segmentHeader()
			other.Segment = 9

			m, err := backfill.CreateManifest(path, other)
			require.NoError(t, err)
			_, err = m.AppendBlock(c.first, 1, []chainhash.Hash{chainhash.HashH([]byte("other"))})
			require.NoError(t, err)

			if finish {
				_, err = m.Finish()
				require.NoError(t, err)
			}

			require.NoError(t, m.Close())

			before, err := os.ReadFile(path)
			require.NoError(t, err)

			out, err := c.runWriting(c.chain, store, "m")
			require.ErrorContains(t, err, "give a new --manifest path", out)
			require.Empty(t, c.segments())

			index, err := backfill.OpenSourceIndex(filepath.Join(c.dir, "index"))
			require.NoError(t, err)

			defer func() { require.NoError(t, index.Close()) }()

			chain, _, err := audit.WalkMainChain(c.ctx, c.chain, 0)
			require.NoError(t, err)

			_, _, err = numberManifest(c.ctx, laneConversionOptions{manifest: path, writes: true}, c.segmentHeader(), index, chain, c.dir, io.Discard)
			require.ErrorContains(t, err, "give a new --manifest path")

			after, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, before, after, "the manifest is untouched")

			left, err := filepath.Glob(path + ".*.tmp")
			require.NoError(t, err)
			require.Empty(t, left)
		})
	}
}

// A record whose position its main-chain block's rows miss is repaired: one "repair:" line per
// block and lane, written on a run that writes, only listed on a dry run, refused on a store whose
// conversion writes nothing, and refused when another block's rows already list the position.
func TestRunLaneConversionRepairsShortRows(t *testing.T) {
	setup := func(t *testing.T) (*laneConversionHarness, *fakeConversionStore) {
		c := newLaneConversionHarness(t)
		store := newFakeConversionStore(c)
		short := audit.Record{Kind: "test", Own: lane.Pack(3, 9), BlockIDs: []uint32{c.first}, Parents: audit.ParentsPresent}
		store.extra = []audit.Record{short}
		store.repairs = []audit.Record{short}

		return c, store
	}

	repairLine := "lane 3: 1 positions listed before, 2 after"

	t.Run("a run that writes", func(t *testing.T) {
		c, store := setup(t)

		out, err := c.runWriting(c.chain, store, "m")
		require.NoError(t, err, out)
		require.Contains(t, out, "repair: block ")
		require.Contains(t, out, repairLine)
		require.True(t, c.finished(), "the audit read the repaired rows, so the run completes")

		rows, err := c.chain.LaneMapRows(c.ctx, c.first)
		require.NoError(t, err)
		require.Equal(t, append(holedOrWhole(t, 3, 5, 9), holedOrWhole(t, lane.CoinbaseLane, uint64(c.first))...), rows, "the repaired row, and the coinbase row the run completes with")
	})

	t.Run("a dry run", func(t *testing.T) {
		c, store := setup(t)

		out, err := c.runWith(c.chain, store.scan(), laneConversionOptions{dryRun: true, writes: true})
		require.NoError(t, err, out)
		require.Contains(t, out, repairLine)
		require.Contains(t, out, "faults: 0", "the audit counts the block as a run leaves it")

		rows, err := c.chain.LaneMapRows(c.ctx, c.first)
		require.NoError(t, err)
		require.Equal(t, holedOrWhole(t, 3, 5), rows, "nothing written")
		require.Empty(t, c.segments())
	})

	t.Run("a block whose mined step has not run", func(t *testing.T) {
		c := newLaneConversionHarness(t)
		store := newFakeConversionStore(c)
		_, third := c.storeBlock(false, true)
		short := audit.Record{Kind: "test", Own: lane.Pack(3, 9), BlockIDs: []uint32{third}, Parents: audit.ParentsPresent}
		store.extra = []audit.Record{short}
		store.repairs = []audit.Record{short}

		store.add("unmined", 0, false)

		out, err := c.runWith(c.chain, store.scan(), laneConversionOptions{dryRun: true, writes: true})
		require.ErrorContains(t, err, "mined step has not run", "a dry run refuses what the writing run refuses: %s", out)
		require.NotContains(t, out, "repair: block ", "a dry run lists no repair the writing run would not make")

		out, err = c.runWriting(c.chain, store, "m")
		require.ErrorContains(t, err, "mined step has not run", out)
		require.NotContains(t, out, "repair: block ")

		rows, err := c.chain.LaneMapRows(c.ctx, third)
		require.NoError(t, err)
		require.Empty(t, rows, "the block's rows are its mined step's to write")
		require.Empty(t, c.segments())
	})

	t.Run("a dry run with no gaps and a block whose mined step has not run", func(t *testing.T) {
		c := newLaneConversionHarness(t)
		store := newFakeConversionStore(c)
		_, third := c.storeBlock(false, true)

		// The block's rows list its one transaction's position, so the audit finds no gap in it.
		txid := store.add("held", third, false)
		store.txs[txid].pos, store.txs[txid].coinPos = lane.Pack(3, 1), lane.Pack(3, 1)
		rows, err := lane.BuildMapRows(3, roaring64.BitmapOf(1))
		require.NoError(t, err)
		require.NoError(t, c.chain.InsertLaneMapRows(c.ctx, third, rows))

		out, err := c.runWith(c.chain, store.scan(), laneConversionOptions{dryRun: true, writes: true})
		require.ErrorContains(t, err, "mined step has not run", out)
		require.NotContains(t, out, "gap: ", "the store has no gap")

		_, err = c.runWriting(c.chain, store, "m")
		require.ErrorContains(t, err, "mined step has not run", "the writing run refuses the same")
		require.Empty(t, c.segments())
	})

	t.Run("the best block moves during the scan", func(t *testing.T) {
		c, store := setup(t)
		scan := store.scan()
		moving := func(ctx context.Context, chain *audit.Chain, numbering *backfill.SourceIndex) (*audit.Tally, error) {
			c.storeBlock(true, true)
			return scan(ctx, chain, numbering)
		}

		out, err := c.runWith(c.chain, moving, laneConversionOptions{manifest: c.dir + "/m", writes: true, writer: store})
		require.ErrorContains(t, err, "the best block moved", out)
		require.NotContains(t, out, "repair: block ", "teranode is running, so the run stops before the repair")

		rows, err := c.chain.LaneMapRows(c.ctx, c.first)
		require.NoError(t, err)
		require.Equal(t, holedOrWhole(t, 3, 5), rows, "nothing repaired")
	})

	t.Run("a store whose conversion writes nothing", func(t *testing.T) {
		c, store := setup(t)

		out, err := c.run(c.chain, store.scan(), "m", false)
		require.ErrorContains(t, err, "need repairing and this store's run writes none", out)
		require.Empty(t, c.segments())
	})

	t.Run("a position another block lists", func(t *testing.T) {
		c, store := setup(t)
		short := audit.Record{Kind: "test", Own: lane.Pack(3, 6), BlockIDs: []uint32{c.first}, Parents: audit.ParentsPresent}
		store.extra, store.repairs = []audit.Record{short}, []audit.Record{short}

		out, err := c.runWriting(c.chain, store, "m")
		require.ErrorContains(t, err, "position 6 first", out)

		rows, err := c.chain.LaneMapRows(c.ctx, c.first)
		require.NoError(t, err)
		require.Equal(t, holedOrWhole(t, 3, 5), rows, "nothing repaired")
	})

	t.Run("a position two blocks miss", func(t *testing.T) {
		c, store := setup(t)
		other := audit.Record{Kind: "test", Own: lane.Pack(3, 9), BlockIDs: []uint32{c.second}, Parents: audit.ParentsPresent}
		store.extra = append(store.extra, other)
		store.repairs = append(store.repairs, other)

		out, err := c.runWriting(c.chain, store, "m")
		require.ErrorContains(t, err, "or another block's repair adds, position 9 first", out)
		require.Zero(t, strings.Count(out, "repair: "), "neither block is repaired")

		rows, err := c.chain.LaneMapRows(c.ctx, c.first)
		require.NoError(t, err)
		require.Equal(t, holedOrWhole(t, 3, 5), rows, "nothing repaired")
	})

	for _, bad := range []struct {
		name  string
		chain func(c *laneConversionHarness) *killChain
	}{
		{name: "a block whose rows fail their check", chain: func(c *laneConversionHarness) *killChain { return &killChain{SQL: c.chain, badRows: c.second} }},
		{name: "a block whose rows do not decode", chain: func(c *laneConversionHarness) *killChain { return &killChain{SQL: c.chain, undecodable: c.second} }},
	} {
		t.Run(bad.name, func(t *testing.T) {
			c, store := setup(t)

			out, err := c.runWriting(bad.chain(c), store, "m")
			require.Error(t, err, out)
			require.Contains(t, out, repairLine, "the repair is listed")

			rows, err := c.chain.LaneMapRows(c.ctx, c.first)
			require.NoError(t, err)
			require.Equal(t, holedOrWhole(t, 3, 5), rows, "and not written")
		})
	}

	t.Run("a scan with a fault", func(t *testing.T) {
		c, store := setup(t)
		store.extra = append(store.extra, audit.Record{Kind: "test", Own: lane.Pack(3, 0), BlockIDs: []uint32{c.first}, Parents: audit.ParentsPresent})

		out, err := c.runWriting(c.chain, store, "m")
		require.ErrorContains(t, err, "faults", out)
		require.NotContains(t, err.Error(), "the repair wrote")

		rows, err := c.chain.LaneMapRows(c.ctx, c.first)
		require.NoError(t, err)
		require.Equal(t, holedOrWhole(t, 3, 5), rows, "nothing repaired")
	})
}

// A mined block without rows above the first with rows that no record or coin names a position in, as
// mainnet's coinbase-only blocks mined before coinbases took lane 254, is numbered like a block before
// shadow and gets its coinbase row; a store that writes nothing refuses it.
func TestRunLaneConversionNumbersAMinedBlockWithoutRows(t *testing.T) {
	for _, tc := range []struct {
		name  string
		held  func(store *fakeConversionStore, block uint32)
		lanes map[uint8]bool
	}{
		{name: "its coinbase long spent", held: func(*fakeConversionStore, uint32) {}, lanes: map[uint8]bool{lane.CoinbaseLane: true}},
		{name: "its coinbase held", held: func(s *fakeConversionStore, b uint32) { s.add("coinbase", b, true) }, lanes: map[uint8]bool{lane.CoinbaseLane: true}},
		{name: "a transaction held", held: func(s *fakeConversionStore, b uint32) { s.add("a", b, false) }, lanes: map[uint8]bool{lane.CoinbaseLane: true, lane.BackfillLane: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newLaneConversionHarness(t)
			_, rowless := c.storeBlock(true, true)

			store := newFakeConversionStore(c)
			tc.held(store, rowless)

			out, err := c.runWith(c.chain, store.scan(), laneConversionOptions{dryRun: true, writes: true})
			require.NoError(t, err, out)
			require.Contains(t, out, "faults: 0")
			require.Contains(t, out, string(audit.BlocksGapNothingQueued))

			for i := 0; i < 3 && !c.finished(); i++ {
				out, err = c.runWriting(c.chain, store, "m")
				require.NoError(t, err, out)
			}

			require.True(t, c.finished(), out)

			rows, err := c.chain.LaneMapRows(c.ctx, rowless)
			require.NoError(t, err)

			lanes := map[uint8]bool{}
			for _, r := range rows {
				lanes[r.Lane] = true
			}

			require.Equal(t, tc.lanes, lanes, "its transactions are numbered and its coinbase listed in its rows")
			require.Equal(t, []uint64{uint64(rowless)}, c.coinbaseRow(rowless), "the row lists the block's own ID")
			c.requireCoinbaseRows()
		})
	}

	c := newLaneConversionHarness(t)
	c.storeBlock(true, true)

	out, err := c.run(c.chain, c.scan(), "m", false)
	require.Error(t, err, out)
	require.Contains(t, out, string(audit.BlocksGapMined), "a store whose conversion writes nothing")
	require.Empty(t, c.segments())
}

// A cancelled context stops the coinbase row fill with its error, writing no row and printing no
// summary, whether it writes or only counts.
func TestFillCoinbaseRowsReturnsACancelledContext(t *testing.T) {
	for _, write := range []bool{true, false} {
		t.Run(fmt.Sprintf("write %t", write), func(t *testing.T) {
			c := newLaneConversionHarness(t)

			ctx, cancel := context.WithCancel(c.ctx)
			cancel()

			var out bytes.Buffer

			fill, err := fillCoinbaseRows(ctx, c.chain, []audit.Block{{ID: c.first, Height: 1, MinedSet: true}, {ID: c.second, Height: 2, MinedSet: true}}, write, &out)
			require.ErrorIs(t, err, context.Canceled)
			require.Equal(t, coinbaseFill{}, fill)
			require.Empty(t, out.String())
			require.Empty(t, c.coinbaseRow(c.first))
			require.Empty(t, c.coinbaseRow(c.second))
		})
	}
}

// A dry run on a store whose conversion writes positions says what a run would write, and writes
// nothing.
func TestRunLaneConversionDryRunWrites(t *testing.T) {
	c := newLaneConversionHarness(t)
	store := newFakeConversionStore(c)
	store.add("a", c.first, false)
	store.add("coinbase", c.second, true)

	out, err := c.runWith(c.chain, store.scan(), laneConversionOptions{dryRun: true, writes: true})
	require.NoError(t, err, out)
	require.Contains(t, out, "dry run: a run would number 1 transactions in main-chain blocks and 0 in the suffix as segment 1 from position 2, give 1 coinbases")
	require.Zero(t, store.writeCalls)
	require.Empty(t, c.segments())

	// A store whose conversion writes positions has no fill, so a missing parent copy's hint names none.
	store.counts = map[audit.Count]int64{audit.ParentsMissing: 1}
	out, err = c.runWith(c.chain, store.scan(), laneConversionOptions{dryRun: true, writes: true})
	require.NoError(t, err, out)
	require.Contains(t, out, "what to do: parent copies not yet written")
	require.NotContains(t, out, "fill: lines")
}

func holedOrWhole(t *testing.T, l uint8, positions ...uint64) []lane.MapRow {
	t.Helper()

	rows, err := lane.BuildMapRows(l, roaring64.BitmapOf(positions...))
	require.NoError(t, err)

	return rows
}

// A block listing a lane 254 position is left alone, a block whose mined step has not run is left, and
// block ID 0 is skipped; the other blocks get their row, in batches of conversionRowBatch, and a
// count writes nothing.
func TestFillCoinbaseRowsWritesInBatches(t *testing.T) {
	conversionRowBatch = 2
	t.Cleanup(func() { conversionRowBatch = 1_000 })

	c := newLaneConversionHarness(t)

	// The first block lists another lane 254 position, as a block holding a coinbase of its own would.
	_, _, err := c.chain.AddLaneMapPositions(c.ctx, c.first, lane.CoinbaseLane, roaring64.BitmapOf(7))
	require.NoError(t, err)

	added := make([]uint32, 1, 6)
	added[0] = c.second

	for range 5 {
		_, id := c.storeBlock(true, true)
		added = append(added, id)
	}

	_, unfinished := c.storeBlock(false, true)

	walked, _, err := audit.WalkMainChain(c.ctx, c.chain, 0)
	require.NoError(t, err)

	kill := &killChain{SQL: c.chain}

	var out bytes.Buffer

	fill, err := fillCoinbaseRows(c.ctx, kill, walked.Blocks, false, &out)
	require.NoError(t, err)
	require.Equal(t, coinbaseFill{present: 1, added: int64(len(added)), left: 1}, fill, "a count")
	require.Empty(t, kill.calls, "a count writes nothing")

	fill, err = fillCoinbaseRows(c.ctx, kill, walked.Blocks, true, &out)
	require.NoError(t, err)
	require.Equal(t, coinbaseFill{present: 1, added: int64(len(added)), left: 1}, fill)
	require.Len(t, kill.calls, 3, "six blocks go in three calls of two")
	require.Equal(t, []uint64{7}, c.coinbaseRow(c.first), "a block listing a lane 254 position is left alone")
	require.Nil(t, c.coinbaseRow(unfinished), "a block whose mined step has not run is left")
	require.Nil(t, c.coinbaseRow(0), "block ID 0 is skipped")

	for _, id := range added {
		require.Equal(t, []uint64{uint64(id)}, c.coinbaseRow(id))
	}

	fill, err = fillCoinbaseRows(c.ctx, kill, walked.Blocks, true, &out)
	require.NoError(t, err)
	require.Equal(t, coinbaseFill{present: int64(len(added)) + 1, left: 1}, fill, "a second fill adds nothing")
	require.Len(t, kill.calls, 3)
}

// Two coinbases that name one block give it one lane 254 row, written once.
func TestRunLaneConversionTwoCoinbasesOfOneBlock(t *testing.T) {
	c := newLaneConversionHarness(t)
	store := newFakeConversionStore(c)
	first := store.add("coinbase 1", c.second, true)
	second := store.add("coinbase 2", c.second, true)

	kill := &killChain{SQL: c.chain}

	out, err := c.runWriting(kill, store, "m")
	require.NoError(t, err, out)
	require.True(t, c.finished(), out)
	require.Equal(t, lane.CoinbasePosition(c.second), store.txs[first].pos)
	require.Equal(t, lane.CoinbasePosition(c.second), store.txs[second].pos)
	require.Equal(t, []uint64{uint64(c.second)}, c.coinbaseRow(c.second))

	var listed int

	for _, call := range kill.calls {
		listed += strings.Count(fmt.Sprint(call), fmt.Sprintf("{%d %d}", lane.CoinbaseLane, c.second))
	}

	require.Equal(t, 1, listed, "the block's lane 254 row is written in one call")
}

// A second pass that writes again means the store changed under the run or the writes do not
// converge: the run stops without completing, and a run again finishes.
func TestRunLaneConversionStopsWhenTheAuditPassWritesAgain(t *testing.T) {
	c := newLaneConversionHarness(t)
	store := newFakeConversionStore(c)
	store.add("a", c.first, false)
	store.fillWrites = 1

	out, err := c.runWriting(c.chain, store, "m")
	require.ErrorContains(t, err, "did not converge", out)
	require.ErrorContains(t, err, "again with the same --manifest")
	require.Contains(t, out, "the audit of the written store starts")
	require.Equal(t, 2, store.scanCalls, "no third pass")
	require.False(t, c.finished())

	store.fillWrites = 0

	out, err = c.runWriting(c.chain, store, "m")
	require.NoError(t, err, out)
	require.True(t, c.finished(), out)
}

// The store a dry run or a count reads through refuses a batch write, so neither can write rows, and
// the run that writes reads and writes through the blockchain store itself.
func TestDryRunRowsRefusesBatchWrites(t *testing.T) {
	c := newLaneConversionHarness(t)
	view := &dryRunRows{laneConversionChain: c.chain}

	rows, err := lane.BuildMapRows(lane.CoinbaseLane, roaring64.BitmapOf(uint64(c.first)))
	require.NoError(t, err)

	changed, err := view.WriteLaneMapBatch(c.ctx, lane.RowsUnion, []lane.BlockRowSet{{BlockID: c.first, Rows: rows}})
	require.ErrorContains(t, err, "writes no lane map rows")
	require.Zero(t, changed)
	require.Nil(t, c.coinbaseRow(c.first))

	walked, _, err := audit.WalkMainChain(c.ctx, c.chain, 0)
	require.NoError(t, err)

	_, err = fillCoinbaseRows(c.ctx, view, walked.Blocks, true, io.Discard)
	require.ErrorContains(t, err, "writes no lane map rows")
	require.Nil(t, c.coinbaseRow(c.first))
	require.Nil(t, c.coinbaseRow(c.second))

	require.Same(t, c.chain, laneConversionSource(c.chain, view, true).(*blockchainsql.SQL), "a run that writes goes to the store")
	require.Same(t, view, laneConversionSource(c.chain, view, false), "a dry run or a count reads through the view")
}

// syncBuffer is a buffer the progress writer and the run both write to.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.buf.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.buf.String()
}

// The scan of the second pass prints its progress too, through the command's own progress writer,
// which the first scan's end stopped.
func TestRunLaneConversionPrintsProgressOfBothScans(t *testing.T) {
	c := newLaneConversionHarness(t)
	store := newFakeConversionStore(c)
	store.add("a", c.first, false)

	out := &syncBuffer{}
	say, stop := laneAuditProgress(out)
	inner := store.scan()
	scan := func(ctx context.Context, chain *audit.Chain, _ laneMapRowInserter, numbering *backfill.SourceIndex) (*audit.Tally, *aerospike.LaneFillReport, error) {
		say("scan progress\n")

		tally, err := inner(ctx, chain, numbering)

		return tally, nil, err
	}

	view := &dryRunRows{laneConversionChain: c.chain}
	opts := laneConversionOptions{manifest: c.dir + "/m", writes: true, writer: store, samples: 5, seenCacheMiB: backfill.ScratchCacheMiB, workDir: c.dir}

	require.NoError(t, runLaneConversion(c.ctx, laneConversionSource(c.chain, view, true), conversionScanThen(scan, c.chain, view, stop, out), opts, out))
	stop()

	require.True(t, c.finished(), out.String())
	require.Equal(t, 2, strings.Count(out.String(), "scan progress\n"), out.String())
}

// A block whose transactions only a seeded copy places gets its lane 255 row, and its coinbase's lane
// 254 row, tagged seeded, whenever the kill falls; a block of real transactions gets untagged rows.
func TestRunLaneConversionTagsTheRowsOfSeededBlocks(t *testing.T) {
	conversionWriteBlocks, conversionRowBatch, laneMapAddTimeout = 1, 1, 100*time.Millisecond
	t.Cleanup(func() { conversionWriteBlocks, conversionRowBatch, laneMapAddTimeout = 10_000, 1_000, 2*time.Minute })

	for _, tc := range []struct {
		name  string
		chain func(c *laneConversionHarness, k *killChain)
		store func(*fakeConversionStore)
	}{
		{name: "no kill"},
		{name: "mid lane 255 rows", chain: func(c *laneConversionHarness, k *killChain) {
			k.failRow, k.after = laneRow{lane.BackfillLane, c.second}, laneRow{lane.BackfillLane, c.first}
		}},
		{name: "after the lane 255 rows, before the lane 254 rows", chain: func(c *laneConversionHarness, k *killChain) {
			k.failRow, k.after = laneRow{lane.CoinbaseLane, c.second}, laneRow{lane.BackfillLane, c.second}
		}},
		{name: "mid record positions", store: func(f *fakeConversionStore) { f.failMidRecords = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newLaneConversionHarness(t)
			_, third := c.storeBlock(true, true)
			c.addRows(third, 7)

			walked, _, err := audit.WalkMainChain(c.ctx, c.chain, 0)
			require.NoError(t, err)

			heights := map[uint32]uint32{}
			for _, b := range walked.Blocks {
				heights[b.ID] = b.Height
			}

			store := newFakeConversionStore(c)
			store.addSeeded("a", c.first, heights[c.first], false)
			store.addSeeded("b", c.first, heights[c.first], false)
			store.addSeeded("c", c.second, heights[c.second], false)
			store.addSeeded("coinbase", c.second, heights[c.second], true)
			store.add("real", third, false)

			kill := &killChain{SQL: c.chain}
			if tc.chain != nil {
				tc.chain(c, kill)
			}

			if tc.store != nil {
				tc.store(store)
			}

			out, err := c.runWriting(kill, store, "m")
			if tc.chain != nil || tc.store != nil {
				require.ErrorContains(t, err, "killed", out)

				store.failMidRecords, store.writeCalls, store.scanCalls = false, 0, 0

				out, err = c.runWriting(c.chain, store, "m")
			}

			require.NoError(t, err, out)
			require.True(t, c.finished(), out)

			tagOf := func(blockID uint32, l uint8) lane.RowTag {
				rows, rErr := c.chain.LaneMapRows(c.ctx, blockID)
				require.NoError(t, rErr)

				for _, r := range rows {
					if r.Lane == l {
						return r.Tag
					}
				}

				require.Failf(t, "no row", "block %d lane %d", blockID, l)

				return 0
			}

			require.Equal(t, lane.RowTagSeededRange, tagOf(c.first, lane.BackfillLane))
			require.Equal(t, lane.RowTagSeededRange, tagOf(c.second, lane.BackfillLane))
			require.Equal(t, lane.RowTagSeededRange, tagOf(c.second, lane.CoinbaseLane), "the seeded coinbase's row")
			require.Equal(t, lane.RowTagRange, tagOf(third, lane.BackfillLane), "a block of real transactions")
			require.Equal(t, lane.RowTagRange, tagOf(third, lane.CoinbaseLane))
		})
	}
}

// seededAtOff is a chain of eight blocks and the UTXO set a snapshot holds over it, seeded at
// utxostore_laneMigration off into a blockchain store and a utxoset store on PostgreSQL.
type seededAtOff struct {
	t         *testing.T
	settings  *settings.Settings
	chainDSN  string
	utxoDSN   string
	tip       chainhash.Hash
	tipHeight uint32
	records   []*utxopersister.UTXOWrapper
	blockIDs  []uint32 // by height
}

// seededHeights is the height of each seeded record; a coinbase takes every seventh.
var seededHeights = []uint32{3, 1, 3, 5, 2, 5, 5, 1, 4, 3, 6, 2, 6, 1, 3, 5, 2, 4}

// newDatabase returns the DSN of a PostgreSQL database of its own.
func newDatabase(t *testing.T) string {
	t.Helper()

	dsn, teardown, err := tpostgres.SetupTestPostgresContainer()
	if err != nil {
		test.SkipIfContainerUnavailable(t, err)
		require.NoError(t, err)
	}

	t.Cleanup(func() { _ = teardown() })

	return dsn
}

func mustParseURL(t *testing.T, raw string) *url.URL {
	t.Helper()

	u, err := url.Parse(raw)
	require.NoError(t, err)

	return u
}

// utxosetURLOf is the utxoset store's URL on dsn, with the seeding route on or off.
func utxosetURLOf(t *testing.T, dsn string, seeding bool) *url.URL {
	t.Helper()

	u := mustParseURL(t, dsn)
	u.Scheme = utxo.NettingStoreScheme

	if seeding {
		q := u.Query()
		q.Set("seeding", "true")
		u.RawQuery = q.Encode()
	}

	return u
}

// seedAtOff writes a snapshot's headers and UTXO set files and runs the seeder over them at off.
func seedAtOff(t *testing.T, seeding bool) *seededAtOff {
	t.Helper()

	ctx := t.Context()

	s := test.CreateBaseTestSettings(t)
	s.ProfilerAddr = ""
	s.UtxoStore.LaneMigration = settings.LaneMigrationOff
	s.Block.BlockStore = mustParseURL(t, "file://"+t.TempDir())

	f := &seededAtOff{t: t, settings: s, chainDSN: newDatabase(t), utxoDSN: newDatabase(t), tipHeight: 8}
	s.BlockChain.StoreURL = mustParseURL(t, f.chainDSN)
	s.UtxoStore.UtxoStore = utxosetURLOf(t, f.utxoDSN, seeding)

	genesisStore, err := blockchainsql.New(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory", Path: fmt.Sprintf("/seeded-genesis-%d", laneConversionStores.Add(1))}, s)
	require.NoError(t, err)

	genesis, err := genesisStore.GetBlockByID(ctx, 0)
	require.NoError(t, err)
	require.NoError(t, genesisStore.Close(ctx))

	indexRecord := func(block *model.Block) []byte {
		var buf bytes.Buffer

		bi := &utxopersister.BlockIndex{Hash: block.Header.Hash(), Height: block.Height, TxCount: block.TransactionCount, BlockHeader: block.Header, CoinbaseTx: block.CoinbaseTx}
		require.NoError(t, bi.Serialise(&buf))

		return buf.Bytes()
	}

	headers := []byte(nil)
	headers = append(headers, indexRecord(genesis)...)
	prev := genesis.Header.Hash()

	for h := uint32(1); h <= f.tipHeight; h++ {
		cb := auditCoinbase(t, byte(h))
		block := &model.Block{
			Header: &model.BlockHeader{Version: 1, Timestamp: 1_700_000_000 + h, Nonce: h, HashPrevBlock: prev,
				HashMerkleRoot: cb.TxIDChainHash(), Bits: genesis.Header.Bits},
			CoinbaseTx: cb, TransactionCount: 3, Height: h,
		}

		headers = append(headers, indexRecord(block)...)
		prev = block.Header.Hash()
	}

	f.tip = *prev

	for i, h := range seededHeights {
		f.records = append(f.records, &utxopersister.UTXOWrapper{
			TxID: chainhash.HashH([]byte{byte(i), byte(h), 0x5e}), Height: h, Coinbase: i%7 == 6,
			UTXOs: []*utxopersister.UTXO{{Index: 0, Value: uint64(1_000 + i), Script: []byte{0x51}}},
		})
	}

	// One transaction with three outputs, which the seeder stores as several records.
	wide := &utxopersister.UTXOWrapper{TxID: chainhash.HashH([]byte("wide")), Height: 4}
	for i := uint32(0); i < 3; i++ {
		wide.UTXOs = append(wide.UTXOs, &utxopersister.UTXO{Index: i * uint32(max(s.UtxoStore.UtxoBatchSize, 1)), Value: 7, Script: []byte{0x51}})
	}

	f.records = append(f.records, wide)
	sort.Slice(f.records, func(i, j int) bool { return bytes.Compare(f.records[i].TxID[:], f.records[j].TxID[:]) < 0 })

	input := t.TempDir()
	name := f.tip.String()
	snapshotHeader := func(kind fileformat.FileType) []byte {
		data := fileformat.NewHeader(kind).Bytes()
		data = append(data, f.tip[:]...)

		return binary.LittleEndian.AppendUint32(data, f.tipHeight)
	}

	require.NoError(t, os.WriteFile(filepath.Join(input, name+".utxo-headers"), append(snapshotHeader(fileformat.FileTypeUtxoHeaders), headers...), 0o600))

	set := append(snapshotHeader(fileformat.FileTypeUtxoSet), make([]byte, 32)...)

	var outputs uint64

	for _, w := range f.records {
		set = append(set, w.Bytes()...)
		outputs += uint64(len(w.UTXOs))
	}

	set = binary.LittleEndian.AppendUint64(set, uint64(len(f.records)))
	set = binary.LittleEndian.AppendUint64(set, outputs)
	require.NoError(t, os.WriteFile(filepath.Join(input, name+".utxo-set"), set, 0o600))

	// Spend 100 block IDs first, so a block's ID is its height plus 100 and cannot pass for a height.
	chainStore, err := blockchainsql.New(ulogger.TestLogger{}, s.BlockChain.StoreURL, s)
	require.NoError(t, err)

	for i := range 100 {
		_, err = chainStore.AssignBlockID(ctx, &chainhash.Hash{0xAB, byte(i)})
		require.NoError(t, err)
	}

	_, err = chainStore.ClearBlockIDReservations(ctx)
	require.NoError(t, err)
	require.NoError(t, chainStore.Close(ctx))

	require.NoError(t, seeder.Seeder(ulogger.TestLogger{}, s, input, name, false, false, false, false, true))

	chainStore = f.chainStore()
	_, metas, err := chainStore.GetBlockHeadersByHeight(ctx, 0, f.tipHeight)
	require.NoError(t, err)
	require.Len(t, metas, int(f.tipHeight)+1)

	f.blockIDs = make([]uint32, len(metas))
	for _, m := range metas {
		f.blockIDs[m.Height] = m.ID
	}

	return f
}

// chainStore opens the blockchain store, closed with the test.
func (f *seededAtOff) chainStore() *blockchainsql.SQL {
	f.t.Helper()

	store, err := blockchainsql.New(ulogger.TestLogger{}, f.settings.BlockChain.StoreURL, f.settings)
	require.NoError(f.t, err)
	f.t.Cleanup(func() { _ = store.Close(context.Background()) })

	return store
}

// postSeedTx is a transaction a node at off took after the seed, and the block it mined it in.
type postSeedTx struct {
	tx      *bt.Tx
	blockID uint32
	parents []chainhash.Hash
}

// spendTx spends output 0 of each parent, which holds value satoshis behind OP_TRUE.
func spendTx(t *testing.T, parents map[chainhash.Hash]uint64, order []chainhash.Hash) *bt.Tx {
	t.Helper()

	tx := bt.NewTx()

	var total uint64

	for _, p := range order {
		require.NoError(t, tx.From(p.String(), 0, "51", parents[p]))
		total += parents[p]
	}

	script, err := bscript.NewFromHexString("51")
	require.NoError(t, err)

	tx.AddOutput(&bt.Output{Satoshis: total - 100, LockingScript: script})

	unlocking, err := bscript.NewFromHexString("00")
	require.NoError(t, err)

	for _, in := range tx.Inputs {
		in.UnlockingScript = unlocking
	}

	return tx
}

// mineAfterSeed stores three blocks above the seed's tip and, through the utxoset store's own calls,
// three transactions mined in them: one spending a seeded output, one spending that one's output,
// and one spending two seeded outputs. It returns them in block order.
func (f *seededAtOff) mineAfterSeed() []postSeedTx {
	f.t.Helper()

	var (
		ctx       = f.t.Context()
		spendable []*utxopersister.UTXOWrapper
	)

	for _, w := range f.records {
		if !w.Coinbase && len(w.UTXOs) == 1 {
			spendable = append(spendable, w)
		}
	}

	require.GreaterOrEqual(f.t, len(spendable), 3)

	value := func(w *utxopersister.UTXOWrapper) map[chainhash.Hash]uint64 {
		return map[chainhash.Hash]uint64{w.TxID: w.UTXOs[0].Value}
	}

	first := spendTx(f.t, value(spendable[0]), []chainhash.Hash{spendable[0].TxID})
	second := spendTx(f.t, map[chainhash.Hash]uint64{*first.TxIDChainHash(): first.Outputs[0].Satoshis}, []chainhash.Hash{*first.TxIDChainHash()})
	third := spendTx(f.t, map[chainhash.Hash]uint64{spendable[1].TxID: spendable[1].UTXOs[0].Value, spendable[2].TxID: spendable[2].UTXOs[0].Value},
		[]chainhash.Hash{spendable[1].TxID, spendable[2].TxID})

	spenders := []postSeedTx{
		{tx: first, parents: []chainhash.Hash{spendable[0].TxID}},
		{tx: second, parents: []chainhash.Hash{*first.TxIDChainHash()}},
		{tx: third, parents: []chainhash.Hash{spendable[1].TxID, spendable[2].TxID}},
	}

	chainStore := f.chainStore()
	prev := f.tip

	for i := range spenders {
		height := f.tipHeight + 1 + uint32(i) //nolint:gosec // a small index
		cb := auditCoinbase(f.t, byte(height))

		block := &model.Block{
			Header: &model.BlockHeader{Version: 1, Timestamp: 1_700_000_000 + height, Nonce: height, HashPrevBlock: &prev,
				HashMerkleRoot: cb.TxIDChainHash(), Bits: mustNBit(f.t)},
			CoinbaseTx: cb, TransactionCount: 2,
		}

		id, _, err := chainStore.StoreBlock(ctx, block, "peer", blockchainoptions.WithMinedSet(true))
		require.NoError(f.t, err)

		spenders[i].blockID = uint32(id) //nolint:gosec // a test store's IDs are small
		prev = *block.Hash()
	}

	// The node's own store, at off and not on the seeding route.
	store, err := utxoset.New(ctx, ulogger.TestLogger{}, f.settings, utxosetURLOf(f.t, f.utxoDSN, false))
	require.NoError(f.t, err)
	require.NoError(f.t, store.PrepareLaneSchema(ctx))

	defer func() { require.NoError(f.t, store.Close(ctx)) }()

	for i, s := range spenders {
		height := f.tipHeight + 1 + uint32(i) //nolint:gosec // a small index

		_, _, err = store.SpendAndCreate(ctx, s.tx, height)
		require.NoError(f.t, err)

		_, err = store.SetMinedMulti(ctx, []*chainhash.Hash{s.tx.TxIDChainHash()}, utxo.MinedBlockInfo{BlockID: s.blockID, BlockHeight: height, OnLongestChain: true})
		require.NoError(f.t, err)
	}

	return spenders
}

// convert runs convert-lane-history over both stores, in this process, and fails the test when it
// does not end within limit.
func (f *seededAtOff) convert(manifest string, limit time.Duration) (string, error) {
	f.t.Helper()

	fs := flag.NewFlagSet(laneConversionCommand, flag.ContinueOnError)
	flags := registerLaneConversionFlags(fs)
	require.NoError(f.t, fs.Parse([]string{"--manifest", manifest}))

	var (
		out  syncBuffer
		done = make(chan error, 1)
	)

	go func() { done <- laneConversionExecute(ulogger.TestLogger{}, f.settings, flags, &out)(nil) }()

	select {
	case err := <-done:
		return out.String(), err
	case <-time.After(limit):
		require.FailNow(f.t, "the conversion did not end", "after %s; output so far:\n%s", limit, out.String())
		return "", nil
	}
}

// tallyCount is the count the audit of the written store lists for c, the part of the output after
// "the audit of the written store starts", and zero when it lists none.
func tallyCount(t *testing.T, out string, c audit.Count) int64 {
	t.Helper()

	_, written, found := strings.Cut(out, "the audit of the written store starts")
	require.True(t, found, out)

	matches := regexp.MustCompile(`(?m)^\s*`+regexp.QuoteMeta(string(c))+`\s+(\d+)\s*$`).FindAllStringSubmatch(written, -1)
	if len(matches) == 0 {
		return 0
	}

	n, err := strconv.ParseInt(matches[len(matches)-1][1], 10, 64)
	require.NoError(t, err)

	return n
}

// A store seeded at off, with no lane row and no position, converts: each record and unspent output
// takes a position, each seeded block's rows carry the seeded tag, a parent copy names the seeded
// parent's position, and a repeat run finds nothing to do. Both seeds are accepted: the seeding route
// stores no inpoints, the plain one stores inpoints that list no parent.
func TestConvertLaneHistoryOfAStoreSeededAtOff(t *testing.T) {
	restore := databaseFreeDisk
	t.Cleanup(func() { databaseFreeDisk = restore })

	// The test database has no disk of its own to read.
	databaseFreeDisk = func(*pgxpool.Pool) func(context.Context) (uint64, string, error) {
		return func(context.Context) (uint64, string, error) { return 1 << 60, "test", nil }
	}

	for _, tc := range []struct {
		name    string
		seeding bool
	}{
		{name: "seeding route", seeding: true},
		{name: "plain seed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			f := seedAtOff(t, tc.seeding)
			spenders := f.mineAfterSeed()

			// The command opens the stores a node at off opens, not the seeding route.
			f.settings.UtxoStore.UtxoStore = utxosetURLOf(t, f.utxoDSN, false)

			manifest := filepath.Join(t.TempDir(), "manifest")
			out, err := f.convert(manifest, 5*time.Minute)
			require.NoError(t, err, out)

			chain := f.chainStore()

			segments, err := chain.LaneConversionSegments(ctx)
			require.NoError(t, err)
			require.Len(t, segments, 1)

			done, err := chain.LaneConversionComplete(ctx, segments[0].ID)
			require.NoError(t, err)
			require.True(t, done, out)

			// The seeding route writes coins only, so no seeded record has a copy to count. A plain seed
			// writes an identity row and a containment row for each seeded record that is not a coinbase.
			var seededRows int64

			for _, w := range f.records {
				if !w.Coinbase && !tc.seeding {
					seededRows += 2
				}
			}

			require.Equal(t, seededRows, tallyCount(t, out, audit.ParentsSeededNoInputs), out)
			require.Zero(t, tallyCount(t, out, audit.ParentsNoInputs), out)
			require.Zero(t, tallyCount(t, out, audit.ParentsMissing), out)

			for run := 2; run <= 3; run++ {
				again, aErr := f.convert(manifest, 5*time.Minute)
				require.NoError(t, aErr, again)
				require.Contains(t, again, "nothing to do", "run %d", run)
			}

			pool, err := pgxpool.New(ctx, f.utxoDSN)
			require.NoError(t, err)
			t.Cleanup(pool.Close)

			for _, table := range []string{"tx_ident", "tx_mined", "utxo", "spend_journal"} {
				var rows, without int64

				require.NoError(t, pool.QueryRow(ctx, "SELECT count(*), count(*) FILTER (WHERE lane_position IS NULL) FROM "+table).Scan(&rows, &without))
				require.Positive(t, rows, table)
				require.Zero(t, without, "%s rows without a position", table)
			}

			rowOf := func(blockID uint32, l uint8) *lane.MapRow {
				rows, rErr := chain.LaneMapRows(ctx, blockID)
				require.NoError(t, rErr)

				for _, r := range rows {
					if r.Lane == l {
						return &r
					}
				}

				return nil
			}

			// Seeded blocks: a lane 255 row where the snapshot holds a record other than a coinbase, a
			// lane 254 row where it holds a coinbase, each tagged as the seeder tags them.
			seeded := map[uint32][2]bool{} // by height: has a record, has a coinbase

			for _, w := range f.records {
				have := seeded[w.Height]
				have[map[bool]int{false: 0, true: 1}[w.Coinbase]] = true
				seeded[w.Height] = have
			}

			for height := uint32(1); height <= f.tipHeight; height++ {
				id := f.blockIDs[height]

				if seeded[height][0] {
					row := rowOf(id, lane.BackfillLane)
					require.NotNil(t, row, "height %d lane 255", height)
					require.Equal(t, lane.RowTagSeededRange, row.Tag, "height %d lane 255", height)
				} else {
					require.Nil(t, rowOf(id, lane.BackfillLane), "height %d holds no record but a coinbase", height)
				}

				if seeded[height][1] {
					row := rowOf(id, lane.CoinbaseLane)
					require.NotNil(t, row, "height %d lane 254", height)
					require.Equal(t, lane.RowTagSeededRange, row.Tag, "height %d lane 254", height)
				}
			}

			// A transaction's position is on its identity row, or on its coins when the seeding route wrote no row.
			positionOf := func(txid chainhash.Hash) uint64 {
				var positions []int64

				require.NoError(t, pool.QueryRow(ctx, `SELECT array_agg(DISTINCT lane_position) FROM (
					SELECT lane_position FROM tx_ident WHERE txid = $1 UNION ALL SELECT lane_position FROM utxo WHERE txid = $1
					UNION ALL SELECT lane_position FROM spend_journal WHERE txid = $1) p`, txid[:]).Scan(&positions))
				require.Len(t, positions, 1, "one position for %s", txid)

				return lane.FromSigned(positions[0])
			}

			byTxID := map[chainhash.Hash]*utxopersister.UTXOWrapper{}
			for _, w := range f.records {
				byTxID[w.TxID] = w
			}

			// Blocks mined after the seed: untagged rows, and each transaction's parent copy names its
			// parents' positions, a seeded parent's one inside its block's seeded row.
			for _, s := range spenders {
				for _, l := range []uint8{lane.BackfillLane, lane.CoinbaseLane} {
					row := rowOf(s.blockID, l)
					require.NotNil(t, row, "block %d lane %d", s.blockID, l)
					require.Equal(t, lane.RowTagRange, row.Tag, "block %d lane %d", s.blockID, l)
				}

				var copied []byte

				require.NoError(t, pool.QueryRow(ctx, "SELECT parent_lane_positions FROM tx_ident WHERE txid = $1", s.tx.TxIDChainHash()[:]).Scan(&copied))

				entries, _, rErr := lane.ReadPositions(copied, len(copied)/lane.PositionSize)
				require.NoError(t, rErr)

				var want []uint64

				for _, p := range s.parents {
					position := positionOf(p)
					want = append(want, position)

					if w, ok := byTxID[p]; ok {
						l, n := lane.Unpack(position)
						require.Equal(t, lane.BackfillLane, l)

						row := rowOf(f.blockIDs[w.Height], lane.BackfillLane)
						require.NotNil(t, row)
						require.True(t, n >= row.First && n <= row.Last, "seeded parent %s takes position %d outside its block's row %d to %d", p, n, row.First, row.Last)
					}
				}

				require.ElementsMatch(t, want, entries, "the parent copy of %s", s.tx.TxIDChainHash())
			}
		})
	}
}
