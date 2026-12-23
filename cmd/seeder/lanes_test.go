package seeder

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"math/rand"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockassembly"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/utxopersister"
	"github.com/bsv-blockchain/teranode/settings"
	bloboptions "github.com/bsv-blockchain/teranode/stores/blob/options"
	blockchain_store "github.com/bsv-blockchain/teranode/stores/blockchain"
	blockchainoptions "github.com/bsv-blockchain/teranode/stores/blockchain/options"
	blockchainsql "github.com/bsv-blockchain/teranode/stores/blockchain/sql"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	utxofactory "github.com/bsv-blockchain/teranode/stores/utxo/factory"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/utxoset"
	testAerospike "github.com/bsv-blockchain/teranode/test/utils/aerospike"
	tpostgres "github.com/bsv-blockchain/teranode/test/utils/postgres"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/test"
	usql "github.com/bsv-blockchain/teranode/util/usql"
	"github.com/klauspost/compress/zstd"
	"github.com/ordishs/gocore"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// The layout pinned by hand: A and C at height 7, B at 9, coinbase D at 7, E at 8, from 100. D takes
// its block's coinbase lane position, the others the next position of their height's stretch.
func TestSeedLayoutHandsOutPositionsByHeight(t *testing.T) {
	w := func(name string, height uint32, coinbase bool) *utxopersister.UTXOWrapper {
		return &utxopersister.UTXOWrapper{TxID: chainhash.HashH([]byte(name)), Height: height, Coinbase: coinbase,
			UTXOs: []*utxopersister.UTXO{{Index: 0, Value: 1, Script: []byte{0x51}}}}
	}

	// A block ID that is not its height, so a position taken from the height instead fails.
	blockIDs := make([]uint32, 201)
	for h := range blockIDs {
		blockIDs[h] = uint32(h) + 4200 //nolint:gosec // a test height
	}

	path := writeCompleteSnapshotFile(t, []*utxopersister.UTXOWrapper{w("A", 7, false), w("B", 9, false), w("C", 7, false), w("D", 7, true), w("E", 8, false)})

	layout, err := countSeedLayout(context.Background(), ulogger.TestLogger{}, path)
	require.NoError(t, err)
	require.Equal(t, uint64(5), layout.total())
	require.Equal(t, uint64(4), layout.grantRecords(), "the coinbase takes no position from the grant")

	lanes := &seededLanes{layout: layout, grant: lane.Grant{Lane: 3, First: 100, Last: 103}, blockIDs: blockIDs}
	got := positionsInFileOrder(t, path, lanes)
	require.Equal(t, []uint64{lane.Pack(3, 100), lane.Pack(3, 103), lane.Pack(3, 101), lane.CoinbasePosition(4207), lane.Pack(3, 102)}, got)

	// A second pass gives each record the same position.
	require.Equal(t, got, positionsInFileOrder(t, path, lanes))

	// A file of only coinbases still takes one position.
	only, err := countSeedLayout(context.Background(), ulogger.TestLogger{}, writeCompleteSnapshotFile(t, []*utxopersister.UTXOWrapper{w("F", 7, true), w("G", 8, true)}))
	require.NoError(t, err)
	require.Equal(t, uint64(2), only.total())
	require.Equal(t, uint64(1), only.grantRecords())

	// Two coinbases at one height would take one position.
	_, err = countSeedLayout(context.Background(), ulogger.TestLogger{}, writeCompleteSnapshotFile(t, []*utxopersister.UTXOWrapper{w("D", 7, true), w("H", 7, true)}))
	require.ErrorContains(t, err, "second coinbase at height 7")

	// A coinbase of a block with ID 0 has no coinbase lane position.
	genesisIDs := slices.Clone(blockIDs)
	genesisIDs[7] = 0
	p := (&seededLanes{layout: layout, grant: lanes.grant, blockIDs: genesisIDs}).positioner()

	for _, frame := range []*utxopersister.UTXOWrapper{w("A", 7, false), w("B", 9, false), w("C", 7, false)} {
		_, err = p.next(frame.Bytes())
		require.NoError(t, err)
	}

	_, err = p.next(w("D", 7, true).Bytes())
	require.ErrorContains(t, err, "block ID 0")

	// A coinbase where the count saw none is refused.
	p = lanes.positioner()
	_, err = p.next(w("D", 8, true).Bytes())
	require.ErrorContains(t, err, "coinbase at height 8 that was not counted")
}

// positionsInFileOrder returns the packed lane positions one pass gives the file's records, in order.
func positionsInFileOrder(t *testing.T, path string, lanes *seededLanes) []uint64 {
	t.Helper()

	s, _, _, err := openUTXOSetFile(path, false)
	require.NoError(t, err)

	defer func() { _ = s.Close() }()

	reader := s.reader

	p := lanes.positioner()

	var out []uint64

	for {
		frame, _, readErr := utxopersister.ReadUTXOWrapperFrame(reader, nil)
		if readErr != nil {
			break
		}

		packed, posErr := p.next(frame)
		require.NoError(t, posErr)

		out = append(out, packed)
	}

	return out
}

// The count refuses what it cannot place, and a pass refuses a record the count did not see.
func TestSeedLayoutRefusesWhatItCannotPlace(t *testing.T) {
	one := func(height uint32) []*utxopersister.UTXOWrapper {
		return []*utxopersister.UTXOWrapper{{TxID: chainhash.HashH([]byte{byte(height)}), Height: height,
			UTXOs: []*utxopersister.UTXO{{Index: 0, Value: 1, Script: []byte{0x51}}}}}
	}

	// writeCompleteSnapshotFile's tip is height 200.
	_, err := countSeedLayout(context.Background(), ulogger.TestLogger{}, writeCompleteSnapshotFile(t, one(201)))
	require.ErrorContains(t, err, "above the file's tip")

	path := writeCompleteSnapshotFile(t, one(5))
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	binary.LittleEndian.PutUint64(data[len(data)-16:], 2) // the footer claims two records
	require.NoError(t, os.WriteFile(path, data, 0o600))
	_, err = countSeedLayout(context.Background(), ulogger.TestLogger{}, path)
	require.ErrorContains(t, err, "the footer says 2 transactions")

	// A tip height above the cap is refused before anything is sized from it.
	path = writeCompleteSnapshotFile(t, one(5))
	data, err = os.ReadFile(path)
	require.NoError(t, err)
	binary.LittleEndian.PutUint32(data[len(fileformat.NewHeader(fileformat.FileTypeUtxoSet).Bytes())+32:], maxSeedTipHeight+1)
	require.NoError(t, os.WriteFile(path, data, 0o600))
	_, err = countSeedLayout(context.Background(), ulogger.TestLogger{}, path)
	require.ErrorContains(t, err, "above the")

	// A footer whose UTXO count disagrees is refused too.
	path = writeCompleteSnapshotFile(t, one(5))
	data, err = os.ReadFile(path)
	require.NoError(t, err)
	binary.LittleEndian.PutUint64(data[len(data)-8:], 9)
	require.NoError(t, os.WriteFile(path, data, 0o600))
	_, err = countSeedLayout(context.Background(), ulogger.TestLogger{}, path)
	require.ErrorContains(t, err, "9 UTXOs")

	// A count that is cancelled stops.
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = countSeedLayout(cancelled, ulogger.TestLogger{}, writeCompleteSnapshotFile(t, one(5)))
	require.ErrorIs(t, err, context.Canceled)

	// The check for stale records refuses a file that no longer matches its count.
	stale := writeCompleteSnapshotFile(t, one(5))
	empty := &seededLanes{layout: &seedLayout{counts: make([]uint32, 201), base: make([]uint64, 201)}, grant: lane.Grant{Lane: 1, First: 1, Last: 1}}
	require.ErrorContains(t, checkExistingPositions(context.Background(), nil, stale, empty, missingPass), "more records at height 5")

	// A pipe, read once, is refused before it is opened, here and by the whole seeder at shadow
	// before its first read.
	fifo := filepath.Join(t.TempDir(), "snapshot.utxo-set")
	require.NoError(t, syscall.Mkfifo(fifo, 0o600))
	_, err = countSeedLayout(context.Background(), ulogger.TestLogger{}, fifo)
	require.ErrorContains(t, err, "named pipe")

	f := newSeedFixture(t, settings.LaneMigrationShadow, 2, []uint32{1})
	require.NoError(t, os.Remove(f.utxoFile()))
	require.NoError(t, syscall.Mkfifo(f.utxoFile(), 0o600))
	require.ErrorContains(t, Seeder(ulogger.TestLogger{}, f.settings, f.dir, f.name, true, false, false, false, false), "named pipe")

	layout, err := countSeedLayout(context.Background(), ulogger.TestLogger{}, writeCompleteSnapshotFile(t, one(5)))
	require.NoError(t, err)

	p := (&seededLanes{layout: layout, grant: lane.Grant{Lane: 1, First: 1, Last: 1}}).positioner()
	frame := one(5)[0].Bytes()
	_, err = p.next(frame)
	require.NoError(t, err)
	_, err = p.next(frame)
	require.ErrorContains(t, err, "more records at height 5")

	cb := one(6)[0]
	cb.Coinbase = true
	_, err = p.next(cb.Bytes())
	require.ErrorContains(t, err, "coinbase at height 6 that was not counted")

	// The count saw coinbases at heights 7 and 8, and the pass reads two at height 7.
	first, second := one(7)[0], one(8)[0]
	first.Coinbase, second.Coinbase = true, true
	layout, err = countSeedLayout(context.Background(), ulogger.TestLogger{}, writeCompleteSnapshotFile(t, []*utxopersister.UTXOWrapper{first, second}))
	require.NoError(t, err)

	p = (&seededLanes{layout: layout, blockIDs: slices.Repeat([]uint32{9}, len(layout.counts))}).positioner()
	_, err = p.next(first.Bytes())
	require.NoError(t, err)

	second.Height = 7
	_, err = p.next(second.Bytes())
	require.ErrorContains(t, err, "second coinbase at height 7")
}

// seedFixture is a chain of headers and a UTXO set for whole-seeder tests, with stores that
// outlive one seeder run.
type seedFixture struct {
	t        *testing.T
	settings *settings.Settings
	dir      string
	name     string
	tip      chainhash.Hash
	tipH     uint32
	records  []*utxopersister.UTXOWrapper
	// compressed is set once the set is replaced by a directory of zstd pieces.
	compressed bool
}

// newSeedFixture writes blocks 1 to tipHeight on genesis and a UTXO set of records at the given
// heights, sorted by txid as a real snapshot is; every coinbaseEvery-th record is a coinbase.
func newSeedFixture(t *testing.T, migration settings.LaneMigration, tipHeight uint32, heights []uint32) *seedFixture {
	t.Helper()

	s := test.CreateBaseTestSettings(t)
	s.ProfilerAddr = ""
	s.UtxoStore.LaneMigration = migration

	dbs := t.TempDir()
	s.BlockChain.StoreURL = mustURL(t, "sqlite:///"+filepath.Join(dbs, "blockchain"))
	s.UtxoStore.UtxoStore = mustURL(t, "sqlite:///"+filepath.Join(dbs, "utxo"))
	s.Block.BlockStore = mustURL(t, "file://"+t.TempDir())

	genesisStore := newTestBlockchainStore(t)
	genesis, err := genesisStore.GetBlockByID(context.Background(), 0)
	require.NoError(t, err)

	genesisRecord, err := blockToIndexBytes(t, genesis, genesis.Header.Hash())
	require.NoError(t, err)

	headerRecords := [][]byte{genesisRecord}
	prev := genesis.Header.Hash()

	for h := uint32(1); h <= tipHeight; h++ {
		cb := makeCoinbaseTx(t, byte(h), byte(h>>8))
		block := &model.Block{
			Header: &model.BlockHeader{Version: 1, Timestamp: 1700000000 + h, Nonce: h, HashPrevBlock: prev,
				HashMerkleRoot: cb.TxIDChainHash(), Bits: genesis.Header.Bits},
			CoinbaseTx:       cb,
			TransactionCount: 3,
			Height:           h,
		}

		rec, recErr := blockToIndexBytes(t, block, block.Header.Hash())
		require.NoError(t, recErr)

		headerRecords = append(headerRecords, rec)
		prev = block.Header.Hash()
	}

	f := &seedFixture{t: t, settings: s, dir: t.TempDir(), name: prev.String(), tip: *prev, tipH: tipHeight}

	for i, h := range heights {
		f.records = append(f.records, &utxopersister.UTXOWrapper{
			TxID: chainhash.HashH([]byte{byte(i), byte(i >> 8), byte(h), byte(h >> 8), 0x5e}), Height: h, Coinbase: i%7 == 6,
			UTXOs: []*utxopersister.UTXO{{Index: 0, Value: uint64(1000 + i), Script: []byte{0x51}}},
		})
	}

	// One transaction whose outputs span several store records, so the import's second pass,
	// which creates only those, must give it the position the first pass would.
	wide := &utxopersister.UTXOWrapper{TxID: chainhash.HashH([]byte("wide")), Height: min(4, tipHeight)}
	for i := uint32(0); i < 3; i++ {
		wide.UTXOs = append(wide.UTXOs, &utxopersister.UTXO{Index: i * uint32(max(s.UtxoStore.UtxoBatchSize, 1)), Value: 7, Script: []byte{0x51}})
	}

	f.records = append(f.records, wide)

	sort.Slice(f.records, func(i, j int) bool { return bytes.Compare(f.records[i].TxID[:], f.records[j].TxID[:]) < 0 })

	f.writeHeaders(headerRecords)
	f.writeSet()

	// Spend 100 block IDs first, so the blocks above genesis get their height plus 100 as their ID
	// and an ID cannot pass for a height.
	chainStore, err := blockchainsql.New(ulogger.TestLogger{}, s.BlockChain.StoreURL, s)
	require.NoError(t, err)

	for i := range 100 {
		_, err = chainStore.AssignBlockID(t.Context(), &chainhash.Hash{0xAB, byte(i)})
		require.NoError(t, err)
	}

	_, err = chainStore.ClearBlockIDReservations(t.Context())
	require.NoError(t, err)
	require.NoError(t, chainStore.Close(t.Context()))

	return f
}

func mustURL(t *testing.T, s string) *url.URL {
	u, err := url.Parse(s)
	require.NoError(t, err)

	return u
}

func (f *seedFixture) writeHeaders(records [][]byte) {
	data := fileformat.NewHeader(fileformat.FileTypeUtxoHeaders).Bytes()
	data = append(data, f.tip[:]...)
	data = binary.LittleEndian.AppendUint32(data, f.tipH)

	for _, r := range records {
		data = append(data, r...)
	}

	require.NoError(f.t, os.WriteFile(filepath.Join(f.dir, f.name+".utxo-headers"), data, 0o600))
}

func (f *seedFixture) writeSet() {
	data := fileformat.NewHeader(fileformat.FileTypeUtxoSet).Bytes()
	data = append(data, f.tip[:]...)
	data = binary.LittleEndian.AppendUint32(data, f.tipH)
	data = append(data, make([]byte, 32)...)

	var utxos uint64

	for _, w := range f.records {
		data = append(data, w.Bytes()...)
		utxos += uint64(len(w.UTXOs))
	}

	data = binary.LittleEndian.AppendUint64(data, uint64(len(f.records)))
	data = binary.LittleEndian.AppendUint64(data, utxos)

	require.NoError(f.t, os.WriteFile(f.utxoFile(), data, 0o600))
}

func (f *seedFixture) utxoFile() string {
	if f.compressed {
		return filepath.Join(f.dir, f.name+".utxo-set"+compressedUTXOSetExtension)
	}

	return filepath.Join(f.dir, f.name+".utxo-set")
}

// compress replaces the fixture's UTXO set with a directory of zstd pieces of pieceSize bytes.
func (f *seedFixture) compress(pieceSize int) {
	f.t.Helper()

	plain := f.utxoFile()

	data, err := os.ReadFile(plain)
	require.NoError(f.t, err)

	enc, err := zstd.NewWriter(nil)
	require.NoError(f.t, err)

	defer func() { _ = enc.Close() }()

	dir := plain + compressedUTXOSetExtension
	require.NoError(f.t, os.Mkdir(dir, 0o700))

	for i, off := 0, 0; off < len(data); i, off = i+1, off+pieceSize {
		piece := enc.EncodeAll(data[off:min(off+pieceSize, len(data))], nil)
		require.NoError(f.t, os.WriteFile(filepath.Join(dir, fmt.Sprintf("piece_%04d.zst", i)), piece, 0o600))
	}

	require.NoError(f.t, os.Remove(plain))

	f.compressed = true
}

// seed runs the whole seeder over the fixture.
func (f *seedFixture) seed(force bool) error {
	return Seeder(ulogger.TestLogger{}, f.settings, f.dir, f.name, false, false, force, false, true)
}

func (f *seedFixture) blockchainStore() blockchain_store.Store {
	store, err := blockchain_store.NewStore(ulogger.TestLogger{}, f.settings.BlockChain.StoreURL, f.settings)
	require.NoError(f.t, err)
	f.t.Cleanup(func() { _ = store.Close(context.Background()) })

	return store
}

func (f *seedFixture) utxoStore() utxo.Store {
	store, err := utxofactory.NewStore(context.Background(), ulogger.TestLogger{}, f.settings, "seeder-test", false)
	require.NoError(f.t, err)

	return store
}

// blockIDs is the block ID of each height of the fixture's chain, as the blockchain store holds them.
func (f *seedFixture) blockIDs() []uint32 {
	f.t.Helper()

	_, metas, err := f.blockchainStore().GetBlockHeadersByHeight(context.Background(), 0, f.tipH)
	require.NoError(f.t, err)
	require.Len(f.t, metas, int(f.tipH)+1)

	ids := make([]uint32, len(metas))
	for _, m := range metas {
		ids[m.Height] = m.ID
	}

	return ids
}

// wantPositions is the packed lane position each record takes. A record that is not a coinbase takes
// the next offset of its height's stretch from the grant's first position, by height and in file
// order within a height; a coinbase takes the coinbase lane position of its block.
func (f *seedFixture) wantPositions(grant lane.Grant, blockIDs []uint32) map[chainhash.Hash]uint64 {
	byHeight := map[uint32][]chainhash.Hash{}
	out := map[chainhash.Hash]uint64{}

	for _, w := range f.records {
		if w.Coinbase {
			out[w.TxID] = lane.CoinbasePosition(blockIDs[w.Height])
		} else {
			byHeight[w.Height] = append(byHeight[w.Height], w.TxID)
		}
	}

	var next uint64

	for h := uint32(0); h <= f.tipH; h++ {
		for _, id := range byHeight[h] {
			out[id] = lane.Pack(grant.Lane, grant.First+next)
			next++
		}
	}

	return out
}

// grantRecords is the size of the grant the seed takes: one position for each record that is not a
// coinbase, and at least one.
func (f *seedFixture) grantRecords() uint64 {
	var n uint64

	for _, w := range f.records {
		if !w.Coinbase {
			n++
		}
	}

	return max(n, 1)
}

// requireStamped checks every record carries its position, and every block above genesis its
// coinbase lane row and, when it holds a record that is not a coinbase, its row in the seed's lane.
func (f *seedFixture) requireStamped(grant lane.Grant) {
	ctx := context.Background()
	store := f.utxoStore()
	bc := f.blockchainStore()

	_, metas, err := bc.GetBlockHeadersByHeight(ctx, 0, f.tipH)
	require.NoError(f.t, err)
	require.Len(f.t, metas, int(f.tipH)+1)

	ids := make([]uint32, len(metas))
	for _, m := range metas {
		ids[m.Height] = m.ID
	}

	want := f.wantPositions(grant, ids)

	for _, w := range f.records {
		md, err := store.Get(ctx, &w.TxID, fields.LanePosition)
		require.NoError(f.t, err)
		require.Equal(f.t, want[w.TxID], md.LanePosition, "record at height %d, coinbase %t", w.Height, w.Coinbase)

		if w.Coinbase {
			require.Equal(f.t, lane.CoinbasePosition(ids[w.Height]), md.LanePosition, "the coinbase at height %d takes its block's coinbase lane position", w.Height)
		}
	}

	for _, m := range metas {
		var first, last uint64

		n := 0

		for _, w := range f.records {
			if w.Height == m.Height && !w.Coinbase {
				_, p := lane.Unpack(want[w.TxID])
				if n == 0 || p < first {
					first = p
				}

				last = max(last, p)
				n++
			}
		}

		var wantRows []lane.MapRow

		if n > 0 {
			wantRows = append(wantRows, lane.MapRow{Lane: grant.Lane, First: first, Last: last, Tag: lane.RowTagSeededRange})
			require.Equal(f.t, uint64(n), last-first+1, "height %d's stretch holds exactly its records", m.Height)
		}

		if m.ID != 0 {
			wantRows = append(wantRows, lane.MapRow{Lane: lane.CoinbaseLane, First: uint64(m.ID), Last: uint64(m.ID), Tag: lane.RowTagSeededRange})
		}

		rows, err := bc.LaneMapRows(ctx, m.ID)
		require.NoError(f.t, err)

		if len(wantRows) == 0 {
			require.Empty(f.t, rows, "the genesis block has no coinbase position, so no row")

			continue
		}

		require.Equal(f.t, wantRows, rows, "height %d", m.Height)
	}
}

func (f *seedFixture) recordedGrant() lane.Grant {
	r, ok, err := readSeederGrant(context.Background(), f.blockchainStore(), f.tip)
	require.NoError(f.t, err)
	require.True(f.t, ok)
	require.Equal(f.t, f.tip, r.tip)
	require.Equal(f.t, f.grantRecords(), r.grant.Len())
	var ordinary uint64
	for _, w := range f.records {
		if !w.Coinbase {
			ordinary++
		}
	}
	require.Equal(f.t, ordinary, r.records)

	return r.grant
}

// fixtureHeights spreads records over a short chain: several at some heights, none at others.
var fixtureHeights = []uint32{3, 1, 3, 5, 2, 5, 5, 1, 4, 3, 6, 2, 6, 1, 3, 5, 2, 4}

// manyFixtureHeights spreads 300 records over heights 1 to 100. newSeedFixture makes every seventh
// record a coinbase, and each of those takes a height of its own, as a block has one coinbase.
func manyFixtureHeights() []uint32 {
	rng := rand.New(rand.NewSource(11)) //nolint:gosec // a fixed test sequence

	heights := make([]uint32, 300)

	for i := range heights {
		if i%7 == 6 {
			heights[i] = uint32(1 + i/7) //nolint:gosec // a test height

			continue
		}

		heights[i] = uint32(1 + rng.Intn(100)) //nolint:gosec // a test height
	}

	return heights
}

// A seed at shadow gives every record a position by height from one grant recorded at height 0,
// writes one seeded row per block, and a second run over the same stores takes no new grant.
func TestSeederStampsLanePositionsAndRows(t *testing.T) {
	// The second snapshot holds fewer records than the check for stale records reads. Postgres is
	// the blockchain store mainnet runs.
	cases := []struct {
		name     string
		heights  []uint32
		tip      uint32
		postgres bool
		// pieceSize cuts the set into zstd pieces of that many bytes; 0 leaves it plain.
		pieceSize int
		// sideBySide asserts the count read the pieces side by side, so the pieces hold enough records.
		sideBySide bool
	}{
		{"sqlite", fixtureHeights, 8, false, 0, false},
		{"sqlite short snapshot", fixtureHeights[:3], 8, false, 0, false},
		{"postgres", fixtureHeights, 8, true, 0, false},
		// Every read the seed makes goes through the decoder, across piece boundaries. Each piece
		// holds a record or two, so the count in pieces gives way to the count in one pass.
		{"sqlite compressed in pieces", fixtureHeights, 8, false, 97, false},
		// Pieces of dozens of records, counted side by side; each record takes the position the
		// layout of the count in one pass gives it.
		{"sqlite compressed in pieces counted side by side", manyFixtureHeights(), 100, false, 4001, true},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			// A hang fails by the case's name.
			hang := time.AfterFunc(5*time.Minute, func() { panic(t.Name() + " did not finish in 5 minutes") })
			t.Cleanup(func() { hang.Stop() })

			seedStampsPositionsAndRows(t, c.heights, c.tip, c.postgres, c.pieceSize, c.sideBySide)
		})
	}
}

// handoutCount returns how many grants the blockchain store has handed out.
func handoutCount(t *testing.T, store blockchain_store.Store) int {
	t.Helper()

	withDB, ok := store.(interface{ GetDB() *usql.DB })
	require.True(t, ok)

	var n int

	require.NoError(t, withDB.GetDB().QueryRowContext(context.Background(), `SELECT COUNT(*) FROM lane_handout`).Scan(&n))

	return n
}

// requireCleanClose checks the seed's lease closed clean with every position of grant counted used.
func requireCleanClose(t *testing.T, store blockchain_store.Store, grant lane.Grant) {
	t.Helper()

	withDB, ok := store.(interface{ GetDB() *usql.DB })
	require.True(t, ok)

	var (
		kind string
		last int64
	)

	require.NoError(t, withDB.GetDB().QueryRowContext(context.Background(), `SELECT kind, last FROM lane_close WHERE lane = $1`, int(grant.Lane)).Scan(&kind, &last))
	require.Equal(t, "clean", kind)
	require.Equal(t, grant.Last, lane.FromSigned(last), "the close counts the whole grant used")
}

func seedStampsPositionsAndRows(t *testing.T, heights []uint32, tip uint32, postgres bool, pieceSize int, sideBySide bool) {
	f := newSeedFixture(t, settings.LaneMigrationShadow, tip, heights)

	if pieceSize > 0 {
		f.compress(pieceSize)
	}

	if sideBySide {
		withCountWorkers(t, 3)

		serial, err := countSeedLayoutSerial(context.Background(), f.utxoFile(), "")
		require.NoError(t, err)

		layout, taken, err := countSeedLayoutParallel(context.Background(), ulogger.TestLogger{}, f.utxoFile(), "")
		require.NoError(t, err)
		require.True(t, taken, "the pieces hold enough records to be counted side by side")
		require.Equal(t, serial, layout)
	}

	if postgres {
		dsn, teardown, err := tpostgres.SetupTestPostgresContainer()
		test.SkipIfContainerUnavailable(t, err)
		require.NoError(t, err)
		t.Cleanup(func() { _ = teardown() })

		f.settings.BlockChain.StoreURL = mustURL(t, dsn)
	}

	require.NoError(t, f.seed(false))

	grant := f.recordedGrant()
	require.Equal(t, f.grantRecords(), grant.Len())
	f.requireStamped(grant)
	requireCleanClose(t, f.blockchainStore(), grant)

	ctx := context.Background()
	bc := f.blockchainStore()

	// The grant is the only one, recorded at height 0.
	first, ok, err := bc.LaneGrantAtOrAbove(ctx, 0)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, grant.Lane, first.Lane)
	require.Equal(t, grant.First, first.First)

	_, ok, err = bc.LaneGrantAtOrAbove(ctx, 1)
	require.NoError(t, err)
	require.False(t, ok)

	// Block assembly's restart leaves the seed's grant out of its cap grants: every record it
	// numbers is mined.
	capped, err := bc.LaneCap(ctx, nil, 0)
	require.NoError(t, err)
	require.Empty(t, capped.Grants)
	require.Empty(t, capped.Unknown)
	require.Equal(t, 1, handoutCount(t, bc))

	exists, err := blockAssemblerStateExists(ctx, bc)
	require.NoError(t, err)
	require.True(t, exists)

	require.NoError(t, f.seed(true), "a forced re-run over the same stores")
	require.Equal(t, grant, f.recordedGrant())
	f.requireStamped(grant)

	require.Equal(t, 1, handoutCount(t, f.blockchainStore()), "the re-run took no new grant")

	// A done seed whose records were since spent and pruned is still done on a plain re-run, but
	// one of its records imported again since, at off or from another grant, is refused.
	require.NoError(t, f.utxoStore().Delete(ctx, &f.records[0].TxID))
	require.NoError(t, f.seed(false))

	if !postgres {
		f.settings.UtxoStore.LaneMigration = settings.LaneMigrationOff
		require.NoError(t, processUTXO(ctx, f.utxoStore(), f.records[0], nil, false, lane.None))
		f.settings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
		require.ErrorContains(t, f.seed(false), "imported again at off, or from another grant")
		require.NoError(t, f.utxoStore().Delete(ctx, &f.records[0].TxID))

		require.NoError(t, processUTXO(ctx, f.utxoStore(), f.records[0], nil, false, lane.Pack(grant.Lane, grant.Last+1)))
		require.ErrorContains(t, f.seed(false), "outside this seed's grant")
		require.NoError(t, f.utxoStore().Delete(ctx, &f.records[0].TxID))

		// Each bound of the grant counts: the records the store holds now sit inside the real
		// grant, and outside one in another lane or starting above them.
		check := func(g lane.Grant) error {
			return checkRecordsHavePositions(ctx, ulogger.TestLogger{}, f.settings, f.utxoFile(), g)
		}

		require.NoError(t, check(grant))
		require.ErrorContains(t, check(lane.Grant{Lane: grant.Lane + 1, First: grant.First, Last: grant.Last}), "outside this seed's grant")
		require.ErrorContains(t, check(lane.Grant{Lane: grant.Lane, First: grant.Last, Last: grant.Last}), "outside this seed's grant")

		// A coinbase record must hold a position in the coinbase lane, which no grant covers.
		cb := &utxopersister.UTXOWrapper{TxID: chainhash.HashH([]byte("a coinbase")), Height: 3, Coinbase: true,
			UTXOs: []*utxopersister.UTXO{{Index: 0, Value: 50, Script: []byte{0x51}}}}
		cbFile := writeCompleteSnapshotFile(t, []*utxopersister.UTXOWrapper{cb})
		checkCoinbase := func() error {
			return checkRecordsHavePositions(ctx, ulogger.TestLogger{}, f.settings, cbFile, grant)
		}

		require.NoError(t, processUTXO(ctx, f.utxoStore(), cb, nil, false, lane.Pack(grant.Lane, grant.First)))
		require.ErrorContains(t, checkCoinbase(), "outside the coinbase lane")
		require.NoError(t, f.utxoStore().Delete(ctx, &cb.TxID))

		require.NoError(t, processUTXO(ctx, f.utxoStore(), cb, nil, false, lane.CoinbasePosition(3)))
		require.NoError(t, checkCoinbase())
		require.NoError(t, f.utxoStore().Delete(ctx, &cb.TxID))
	}

	// Another snapshot cannot seed into this database, whose blocks already hold this seed's rows,
	// and asking leaves this seed's grant recorded.
	other, err := blockchain_store.NewStore(ulogger.TestLogger{}, f.settings.BlockChain.StoreURL, f.settings)
	require.NoError(t, err)
	_, err = takeSeederGrant(ctx, ulogger.TestLogger{}, other, f.settings, chainhash.HashH([]byte("another snapshot")), 3)
	require.ErrorContains(t, err, "has handed out lane positions before")

	// A tip that shares the state key's hash prefix is another seed, not this one.
	colliding := f.tip
	colliding[31] ^= 0xff
	_, ok, err = readSeederGrant(ctx, other, colliding)
	require.NoError(t, err)
	require.False(t, ok)

	// Preparing a forced import leaves the completed seed valid if the run stops before
	// removing the old import marker or importing any record.
	imported, err := seedImported(ctx, other, f.tip)
	require.NoError(t, err)
	require.True(t, imported)

	_, err = prepareSeedLanes(ctx, ulogger.TestLogger{}, f.settings, other, f.utxoStore(), f.utxoFile(), f.tip, "")
	require.NoError(t, err)

	imported, err = seedImported(ctx, other, f.tip)
	require.NoError(t, err)
	require.True(t, imported)
	written, err := seededRowsWritten(ctx, other, f.tip)
	require.NoError(t, err)
	require.True(t, written)
	require.NoError(t, f.seed(false))

	// A forced run that stops while removing the old import markers keeps the lane completion
	// records set: here the tip record goes and lastProcessed.dat, a non-empty directory, cannot.
	marker := filepath.Join(f.settings.Block.BlockStore.Path, "lastProcessed.dat")
	saved, err := os.ReadFile(marker)
	require.NoError(t, err)
	require.NoError(t, os.Remove(marker))
	require.NoError(t, os.MkdirAll(filepath.Join(marker, "held"), 0o700))

	restored := false
	restore := func() {
		if !restored {
			restored = true
			require.NoError(t, os.RemoveAll(marker))
			require.NoError(t, os.WriteFile(marker, saved, 0o600))
		}
	}
	t.Cleanup(restore)

	_, err = processUTXOs(ctx, ulogger.TestLogger{}, f.settings, other, f.utxoFile(), "", true, false, "")
	require.ErrorContains(t, err, "failed to clear lastProcessed.dat")
	requireSeedRecords(t, other, f.tip, true)

	// At off too: the records still describe what the stopped run left in the UTXO store.
	f.settings.UtxoStore.LaneMigration = settings.LaneMigrationOff
	_, err = processUTXOs(ctx, ulogger.TestLogger{}, f.settings, other, f.utxoFile(), "", true, false, "")
	f.settings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
	require.ErrorContains(t, err, "failed to clear lastProcessed.dat")
	requireSeedRecords(t, other, f.tip, true)

	held, err := holdsSeedRecords(ctx, other, f.utxoFile())
	require.NoError(t, err)
	require.True(t, held)

	restore()

	// A forced run whose import starts and stops clears both records first, so neither
	// vouches for the records it left.
	runUTXOImport = func(context.Context, ulogger.Logger, utxo.Store, string, importOptions) error {
		return errors.NewProcessingError("import stopped")
	}
	t.Cleanup(func() { runUTXOImport = importUTXOSet })
	_, err = processUTXOs(ctx, ulogger.TestLogger{}, f.settings, other, f.utxoFile(), "", true, false, "")
	runUTXOImport = importUTXOSet
	require.ErrorContains(t, err, "import stopped")
	requireSeedRecords(t, other, f.tip, false)

	// A forced import that starts clears the rows-done record, and a plain re-run then
	// writes the rows and the checkpoint again.
	_, err = processUTXOs(ctx, ulogger.TestLogger{}, f.settings, other, f.utxoFile(), "", true, false, "")
	require.NoError(t, err)

	written, err = seededRowsWritten(ctx, other, f.tip)
	require.NoError(t, err)
	require.False(t, written)
	// A node ran since and moved the checkpoint above the snapshot's tip.
	tipHeader, _, err := other.GetBlockHeader(ctx, &f.tip)
	require.NoError(t, err)
	require.NoError(t, other.SetState(ctx, blockassembly.StateKey, blockassembly.EncodeState(tipHeader, f.tipH+10)))
	require.NoError(t, other.Close(ctx))
	require.Equal(t, grant, f.recordedGrant())

	// A plain re-run writes the rows and keeps that checkpoint.
	require.NoError(t, f.seed(false))

	written, err = seededRowsWritten(ctx, f.blockchainStore(), f.tip)
	require.NoError(t, err)
	require.True(t, written)
	f.requireStamped(grant)

	above, height, err := checkpointAbove(ctx, f.blockchainStore(), f.tipH)
	require.NoError(t, err)
	require.True(t, above)
	require.Equal(t, f.tipH+10, height)

	// A checkpoint that does not decode stops the same re-run, and stays as it was.
	corrupt, err := blockchain_store.NewStore(ulogger.TestLogger{}, f.settings.BlockChain.StoreURL, f.settings)
	require.NoError(t, err)
	require.NoError(t, setSeededRowsWritten(ctx, corrupt, f.tip, false))
	require.NoError(t, corrupt.SetState(ctx, blockassembly.StateKey, []byte{1, 2, 3}))
	require.NoError(t, corrupt.Close(ctx))
	require.ErrorContains(t, f.seed(false), "failed to read the BlockAssembler state")

	stored, err := f.blockchainStore().GetState(ctx, blockassembly.StateKey)
	require.NoError(t, err)
	require.Equal(t, []byte{1, 2, 3}, stored)

	// The run stopped before it recorded its rows as written, so the next one stops there too.
	written, err = seededRowsWritten(ctx, f.blockchainStore(), f.tip)
	require.NoError(t, err)
	require.False(t, written)
	require.ErrorContains(t, f.seed(false), "failed to read the BlockAssembler state")

	// A checkpoint that cannot be read stops the run the same way, and stays as it was.
	unread, err := blockchain_store.NewStore(ulogger.TestLogger{}, f.settings.BlockChain.StoreURL, f.settings)
	require.NoError(t, err)
	require.NoError(t, unread.SetState(ctx, blockassembly.StateKey, blockassembly.EncodeState(tipHeader, f.tipH-1)))
	require.NoError(t, unread.Close(ctx))

	openBlockchainStore = func(logger ulogger.Logger, s *settings.Settings) (blockchain_store.Store, error) {
		store, err := newBlockchainStore(logger, s)
		return &failCheckpointReadStore{Store: store, failAt: 3}, err
	}
	t.Cleanup(func() { openBlockchainStore = newBlockchainStore })

	require.ErrorContains(t, f.seed(false), "failed to read the BlockAssembler state")
	openBlockchainStore = newBlockchainStore

	stored, err = f.blockchainStore().GetState(ctx, blockassembly.StateKey)
	require.NoError(t, err)
	require.Equal(t, blockassembly.EncodeState(tipHeader, f.tipH-1), stored)

	written, err = seededRowsWritten(ctx, f.blockchainStore(), f.tip)
	require.NoError(t, err)
	require.False(t, written)

	// Over a checkpoint below the tip, the same re-run writes the tip's.
	below, err := blockchain_store.NewStore(ulogger.TestLogger{}, f.settings.BlockChain.StoreURL, f.settings)
	require.NoError(t, err)
	require.NoError(t, setSeededRowsWritten(ctx, below, f.tip, false))
	require.NoError(t, below.SetState(ctx, blockassembly.StateKey, blockassembly.EncodeState(tipHeader, f.tipH-1)))
	require.NoError(t, below.Close(ctx))

	// That re-run refuses while the imported-tip record names another snapshot, whose import since
	// may have left this seed's records in place.
	blockStore := openTestBlockStore(t, f.settings)
	tipRecord := func(record []byte) {
		require.NoError(t, blockStore.Set(ctx, nil, fileformat.FileTypeDat, record,
			bloboptions.WithFilename(importedTipFilename), bloboptions.WithNoHashPrefix(), bloboptions.WithAllowOverwrite(true)))
	}
	savedTip, err := blockStore.Get(ctx, nil, fileformat.FileTypeDat, bloboptions.WithFilename(importedTipFilename), bloboptions.WithNoHashPrefix())
	require.NoError(t, err)
	tipRecord([]byte(fmt.Sprintf("%d %s\n", f.tipH, chainhash.HashH([]byte("another snapshot")))))
	require.ErrorContains(t, f.seed(false), "imported-tip record does not name it")
	tipRecord(savedTip)

	// It refuses a UTXO store that holds none of the probed records, but not one missing a record a
	// node spent and pruned since.
	importedStore := f.settings.UtxoStore.UtxoStore
	f.settings.UtxoStore.UtxoStore = mustURL(t, "sqlite:///"+filepath.Join(t.TempDir(), "empty"))
	require.ErrorContains(t, f.seed(false), "holds none of the first")
	f.settings.UtxoStore.UtxoStore = importedStore

	written, err = seededRowsWritten(ctx, f.blockchainStore(), f.tip)
	require.NoError(t, err)
	require.False(t, written, "neither refusal records the rows as written")

	firstInFile := func() chainhash.Hash {
		s, _, _, err := openUTXOSetFile(f.utxoFile(), false)
		require.NoError(t, err)

		defer func() { _ = s.Close() }()

		frame, _, err := utxopersister.ReadUTXOWrapperFrame(s.reader, nil)
		require.NoError(t, err)

		var txid chainhash.Hash

		copy(txid[:], frame[:32])

		return txid
	}()
	require.NoError(t, f.utxoStore().Delete(ctx, &firstInFile))
	require.NoError(t, f.seed(false))

	_, height, err = checkpointAbove(ctx, f.blockchainStore(), 0)
	require.NoError(t, err)
	require.Equal(t, f.tipH, height)

	// A forced re-run imports again and writes the tip's checkpoint over a later one.
	later, err := blockchain_store.NewStore(ulogger.TestLogger{}, f.settings.BlockChain.StoreURL, f.settings)
	require.NoError(t, err)
	require.NoError(t, later.SetState(ctx, blockassembly.StateKey, blockassembly.EncodeState(tipHeader, f.tipH+10)))
	require.NoError(t, later.Close(ctx))
	require.NoError(t, f.seed(true))

	_, height, err = checkpointAbove(ctx, f.blockchainStore(), 0)
	require.NoError(t, err)
	require.Equal(t, f.tipH, height)
}

// requireSeedRecords checks the seed's imported and rows-done records are both set, or both not.
func requireSeedRecords(t *testing.T, store blockchain_store.Store, tip chainhash.Hash, want bool) {
	t.Helper()

	imported, err := seedImported(context.Background(), store, tip)
	require.NoError(t, err)
	require.Equal(t, want, imported, "imported record")

	written, err := seededRowsWritten(context.Background(), store, tip)
	require.NoError(t, err)
	require.Equal(t, want, written, "rows-done record")
}

// The stores lanes runs on take every record's position from the seed, the transactions that
// span several records and the external-blob path included; utxoset first needs its lane columns.
func TestSeederStampsPositionsOnTheLaneStores(t *testing.T) {
	backends := map[string]func(t *testing.T, s *settings.Settings){
		"aerospike": func(t *testing.T, s *settings.Settings) {
			aerospikeURL, teardown, err := testAerospike.InitAerospikeContainer()
			test.SkipIfContainerUnavailable(t, err)
			t.Cleanup(func() { _ = teardown() })

			u := mustURL(t, aerospikeURL)
			q := u.Query()
			q.Set("externalStore", "file://"+t.TempDir())
			u.RawQuery = q.Encode()
			s.UtxoStore.UtxoStore = u
		},
		"utxoset": func(t *testing.T, s *settings.Settings) {
			s.UtxoStore.UtxoStore = utxosetURL(t, false)
		},
		// The seeding route writes coins alone, with no identity row.
		"utxoset seeding": func(t *testing.T, s *settings.Settings) {
			s.UtxoStore.UtxoStore = utxosetURL(t, true)
		},
	}

	for name, use := range backends {
		t.Run(name, func(t *testing.T) {
			f := newSeedFixture(t, settings.LaneMigrationShadow, 8, fixtureHeights)
			use(t, f.settings)

			done := make(chan error, 1)
			go func() { done <- f.seed(false) }()

			select {
			case err := <-done:
				if strings.HasPrefix(name, "utxoset") {
					require.ErrorContains(t, err, "prepare-lane-schema")
					requireNoHeaderStored(t, f)

					store, err := utxoset.New(context.Background(), ulogger.TestLogger{}, f.settings, f.settings.UtxoStore.UtxoStore)
					require.NoError(t, err)
					require.NoError(t, store.PrepareLaneSchema(context.Background()))
					require.NoError(t, store.Close(context.Background()))
					require.NoError(t, f.seed(false))
				} else {
					require.NoError(t, err)
				}
			case <-time.After(3 * time.Minute):
				t.Fatal("the seed did not finish")
			}

			f.requireStamped(f.recordedGrant())
		})
	}
}

// A seed whose import finished but whose run stopped before its rows and checkpoint is finished by
// -recover-checkpoint at shadow: from the recorded grant without importing, or, for an import made
// at off, with the checkpoint alone, as before the seeder stamped positions.
func TestSeederRecoverCheckpointAtShadow(t *testing.T) {
	for _, importedAt := range []settings.LaneMigration{settings.LaneMigrationShadow, settings.LaneMigrationOff} {
		t.Run(string(importedAt), func(t *testing.T) {
			f := newSeedFixture(t, importedAt, 8, fixtureHeights)
			ctx := context.Background()

			bc, err := blockchain_store.NewStore(ulogger.TestLogger{}, f.settings.BlockChain.StoreURL, f.settings)
			require.NoError(t, err)
			require.NoError(t, processHeaders(ctx, ulogger.TestLogger{}, bc, filepath.Join(f.dir, f.name+".utxo-headers")))

			tip, err := processUTXOs(ctx, ulogger.TestLogger{}, f.settings, bc, f.utxoFile(), "", false, false, "")
			require.NoError(t, err)

			if importedAt == settings.LaneMigrationShadow {
				require.NotNil(t, tip.lanes)

				// The recorded grant is this snapshot's; another tip has none.
				_, ok, grantErr := readSeederGrant(ctx, bc, chainhash.HashH([]byte("another tip")))
				require.NoError(t, grantErr)
				require.False(t, ok)
			}

			require.NoError(t, bc.Close(ctx))

			f.settings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
			recoverCheckpoint := func() error {
				return Seeder(ulogger.TestLogger{}, f.settings, f.dir, f.name, false, false, false, true, true)
			}

			if importedAt == settings.LaneMigrationOff {
				require.NoError(t, recoverCheckpoint())

				exists, err := blockAssemblerStateExists(ctx, f.blockchainStore())
				require.NoError(t, err)
				require.True(t, exists)

				_, ok, err := readSeederGrant(ctx, f.blockchainStore(), f.tip)
				require.NoError(t, err)
				require.False(t, ok)

				return
			}

			// Recovery is refused while no import with the grant is recorded as run to its end.
			bc2, err := blockchain_store.NewStore(ulogger.TestLogger{}, f.settings.BlockChain.StoreURL, f.settings)
			require.NoError(t, err)
			require.NoError(t, setSeedImported(ctx, bc2, f.tip, false))
			require.NoError(t, bc2.Close(ctx))
			require.ErrorContains(t, recoverCheckpoint(), "no import with it that ran to its end")

			bc2, err = blockchain_store.NewStore(ulogger.TestLogger{}, f.settings.BlockChain.StoreURL, f.settings)
			require.NoError(t, err)
			require.NoError(t, setSeedImported(ctx, bc2, f.tip, true))
			require.NoError(t, bc2.Close(ctx))

			// Recovery over a UTXO store that lost the import is refused.
			imported := f.settings.UtxoStore.UtxoStore
			f.settings.UtxoStore.UtxoStore = mustURL(t, "sqlite:///"+filepath.Join(t.TempDir(), "empty"))
			require.ErrorContains(t, recoverCheckpoint(), "does not hold")

			f.settings.UtxoStore.UtxoStore = imported
			require.NoError(t, recoverCheckpoint())
			f.requireStamped(tip.lanes.grant)
		})
	}
}

// Recovery must compare the imported ordinary-record count even when zero and one both take a
// grant of one position. An unchanged all-coinbase set remains recoverable.
func TestSeederRecoverCheckpointOrdinaryCount(t *testing.T) {
	for _, tc := range []struct {
		name     string
		ordinary bool
		changed  bool
	}{
		{"changed from one to zero", true, true},
		{"unchanged all coinbase", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSeedFixture(t, settings.LaneMigrationShadow, 8, fixtureHeights)
			f.records = f.records[:2]
			f.records[0].Coinbase = false
			f.records[1].Coinbase = true
			if !tc.ordinary {
				f.records = f.records[1:]
			}
			f.writeSet()

			ctx := context.Background()
			bc, err := blockchain_store.NewStore(ulogger.TestLogger{}, f.settings.BlockChain.StoreURL, f.settings)
			require.NoError(t, err)
			require.NoError(t, processHeaders(ctx, ulogger.TestLogger{}, bc, filepath.Join(f.dir, f.name+".utxo-headers")))
			_, err = processUTXOs(ctx, ulogger.TestLogger{}, f.settings, bc, f.utxoFile(), "", false, false, "")
			require.NoError(t, err)
			require.NoError(t, bc.Close(ctx))

			if tc.changed {
				f.records = f.records[1:]
				f.writeSet()
			}
			err = Seeder(ulogger.TestLogger{}, f.settings, f.dir, f.name, false, false, false, true, true)
			if tc.changed {
				require.ErrorContains(t, err, "ordinary records")
				written, stateErr := seededRowsWritten(ctx, f.blockchainStore(), f.tip)
				require.NoError(t, stateErr)
				require.False(t, written)
				// Zero and one ordinary record take a grant of the same length, so only the count refuses.
				require.ErrorContains(t, f.seed(true), "taken for 1 ordinary records, and this file of that tip holds 0: seed it into a blockchain database and UTXO store that are both empty")
				return
			}
			require.NoError(t, err)
			written, stateErr := seededRowsWritten(ctx, f.blockchainStore(), f.tip)
			require.NoError(t, stateErr)
			require.True(t, written)
		})
	}
}

func utxoStoreHasRecord(t *testing.T, f *seedFixture, txid *chainhash.Hash) bool {
	_, err := f.utxoStore().Get(context.Background(), txid)
	if err != nil {
		require.ErrorIs(t, err, errors.ErrTxNotFound)

		return false
	}

	return true
}

// failStateStore is a blockchain store whose write of a set value under prefix fails.
type failStateStore struct {
	blockchain_store.Store
	prefix string
}

func (s failStateStore) SetState(ctx context.Context, key string, data []byte) error {
	if strings.HasPrefix(key, s.prefix) && len(data) > 0 {
		return errors.NewStorageError("refused")
	}

	return s.Store.SetState(ctx, key, data)
}

// A seed that cannot record its import as run to its end, or its rows as written, fails without a
// checkpoint and leaves that record unset; -recover-checkpoint then finishes a seed whose import ran.
func TestSeederFailsWhenItCannotRecordItsProgress(t *testing.T) {
	cases := []struct {
		name    string
		prefix  string
		recover bool
	}{
		{"import", seederImportedKeyPrefix, false},
		{"rows", seederRowsKeyPrefix, true},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newSeedFixture(t, settings.LaneMigrationShadow, 8, fixtureHeights)
			ctx := context.Background()

			openBlockchainStore = func(logger ulogger.Logger, s *settings.Settings) (blockchain_store.Store, error) {
				store, err := newBlockchainStore(logger, s)

				return failStateStore{Store: store, prefix: c.prefix}, err
			}
			t.Cleanup(func() { openBlockchainStore = newBlockchainStore })

			require.ErrorContains(t, f.seed(false), "refused")
			openBlockchainStore = newBlockchainStore

			bc := f.blockchainStore()

			exists, err := blockAssemblerStateExists(ctx, bc)
			require.NoError(t, err)
			require.False(t, exists, "no checkpoint")

			record, err := readState(ctx, bc, seederStateKey(c.prefix, f.tip))
			require.NoError(t, err)
			require.Empty(t, record)

			if !c.recover {
				_, metas, err := bc.GetBlockHeadersByHeight(ctx, 0, f.tipH)
				require.NoError(t, err)

				for _, m := range metas {
					rows, err := bc.LaneMapRows(ctx, m.ID)
					require.NoError(t, err)
					require.Empty(t, rows, "no row for height %d", m.Height)
				}

				return
			}

			require.NoError(t, Seeder(ulogger.TestLogger{}, f.settings, f.dir, f.name, false, false, false, true, true))
			f.requireStamped(f.recordedGrant())

			written, err := seededRowsWritten(ctx, f.blockchainStore(), f.tip)
			require.NoError(t, err)
			require.True(t, written)

			state, err := f.blockchainStore().GetState(ctx, blockassembly.StateKey)
			require.NoError(t, err)
			require.NotEmpty(t, state, "recovery wrote the checkpoint")
		})
	}
}

// A lease whose grant committed but was never recorded, as when a run stops between the two, does
// not block the seed's next run; without that run's pending record, an earlier grant does.
func TestSeederGrantAfterAnUnrecordedOne(t *testing.T) {
	ctx := context.Background()
	store := newTestBlockchainStore(t)
	s := test.CreateBaseTestSettings(t)
	tip := chainhash.HashH([]byte("stopped seed"))

	// Two runs' leases commit, and recording each one's grant fails.
	for range 2 {
		_, err := takeSeederGrant(ctx, ulogger.TestLogger{}, &failGrantRecordStore{Store: store}, s, tip, 5)
		require.ErrorContains(t, err, "could not record the seeder's lane grant")
	}

	require.Equal(t, 2, handoutCount(t, store), "the two stopped runs each left a grant")

	g, err := takeSeederGrant(ctx, ulogger.TestLogger{}, store, s, tip, 5)
	require.NoError(t, err)
	require.Equal(t, uint64(5), g.Len())

	// A node that ran since the stopped run took grants of its own: the pending record does not
	// let a run of the seed past them.
	other := newTestBlockchainStore(t)
	otherTip := chainhash.HashH([]byte("stopped then node ran"))
	_, err = takeSeederGrant(ctx, ulogger.TestLogger{}, &failGrantRecordStore{Store: other}, s, otherTip, 5)
	require.Error(t, err)
	_, _, _, err = other.OpenLaneLease(ctx, blockchainoptions.LaneLeaseOpen{Holder: "node", Height: 3, GrantMin: 10, CloseAfter: time.Minute})
	require.NoError(t, err)
	_, err = takeSeederGrant(ctx, ulogger.TestLogger{}, other, s, otherTip, 5)
	require.ErrorContains(t, err, "has handed out lane positions before")

	// Once recorded, the grant clears the pending record, and a file of that tip with another
	// record count is refused rather than given a second grant.
	pending, err := readState(ctx, store, seederStateKey(seederPendingKeyPrefix, tip))
	require.NoError(t, err)
	require.Empty(t, pending)

	_, err = takeSeederGrant(ctx, ulogger.TestLogger{}, store, s, tip, 6)
	require.ErrorContains(t, err, "taken for 5 ordinary records, and this file of that tip holds 6")

	_, err = takeSeederGrant(ctx, ulogger.TestLogger{}, store, s, chainhash.HashH([]byte("another seed")), 5)
	require.ErrorContains(t, err, "has handed out lane positions before")

	// A seed that recorded its pending record and stopped before its lease opened takes no grant
	// once another snapshot's seed has taken one in the same database.
	shared := newTestBlockchainStore(t)
	stopped := chainhash.HashH([]byte("stopped before its lease"))
	require.NoError(t, shared.SetState(ctx, seederStateKey(seederPendingKeyPrefix, stopped), stopped[:]))

	_, err = takeSeederGrant(ctx, ulogger.TestLogger{}, shared, s, chainhash.HashH([]byte("finished seed")), 5)
	require.NoError(t, err)

	_, err = takeSeederGrant(ctx, ulogger.TestLogger{}, shared, s, stopped, 5)
	require.ErrorContains(t, err, "opened its lease after this seed")
}

// failGrantRecordStore is a blockchain store whose write of a seeder grant record fails.
type failGrantRecordStore struct {
	blockchain_store.Store
}

func (s *failGrantRecordStore) SetState(ctx context.Context, key string, data []byte) error {
	if strings.HasPrefix(key, seederGrantKeyPrefix) {
		return errors.NewStorageError("refused")
	}

	return s.Store.SetState(ctx, key, data)
}

// errStateStore is a blockchain store whose GetState fails.
type errStateStore struct {
	blockchain_store.Store
}

func (errStateStore) GetState(context.Context, string) ([]byte, error) {
	return nil, errors.NewStorageError("refused")
}

// A grant record that does not read back whole, or a store that cannot be read, is an error, never
// taken as no grant.
func TestSeederGrantRecordIsChecked(t *testing.T) {
	ctx := context.Background()
	store := newTestBlockchainStore(t)
	tip := chainhash.HashH([]byte("checked"))
	key := seederStateKey(seederGrantKeyPrefix, tip)

	good := encodeSeederGrant(tip, 3, lane.Grant{Lane: 2, First: 10, Last: 12})

	corrupt := map[string]func([]byte) []byte{
		"version": func(b []byte) []byte { b[0] = 4; return b },
		"length":  func(b []byte) []byte { return b[:len(b)-1] },
		"records": func(b []byte) []byte { binary.LittleEndian.PutUint64(b[33:41], 4); return b },
		// First 0 to last 2 is still three positions, so only the position check refuses it.
		"zero position": func(b []byte) []byte {
			binary.LittleEndian.PutUint64(b[42:50], 0)
			binary.LittleEndian.PutUint64(b[50:58], 2)

			return b
		},
	}

	for name, f := range corrupt {
		require.NoError(t, store.SetState(ctx, key, f(append([]byte(nil), good...))))
		_, _, err := readSeederGrant(ctx, store, tip)
		require.Error(t, err, name)
	}

	require.NoError(t, store.SetState(ctx, key, good))
	r, ok, err := readSeederGrant(ctx, store, tip)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, lane.Grant{Lane: 2, First: 10, Last: 12}, r.grant)

	_, _, err = readSeederGrant(ctx, errStateStore{Store: store}, tip)
	require.ErrorContains(t, err, "refused")

	// A version 1 or 2 record was written by an earlier build: it is refused, naming its version and
	// the tip, with the wipe to do.
	for _, version := range []byte{1, 2} {
		old := append([]byte(nil), good...)
		old[0] = version
		require.NoError(t, store.SetState(ctx, key, old))

		_, ok, err = readSeederGrant(ctx, store, tip)
		require.False(t, ok, "version %d", version)
		require.ErrorContains(t, err, fmt.Sprintf("is version %d, from an earlier build", version))
		require.ErrorContains(t, err, tip.String())
		require.ErrorContains(t, err, "wipe the UTXO store, the blockchain database AND the block store, then run the seeder again without -force")
	}
}

// failCheckpointReadStore is a blockchain store whose failAt-th read of the BlockAssembler
// checkpoint fails: the check before the header pass reads it first, the skip check second, a
// rows-only re-run third.
type failCheckpointReadStore struct {
	blockchain_store.Store
	reads  atomic.Int64
	failAt int64
}

func (s *failCheckpointReadStore) GetState(ctx context.Context, key string) ([]byte, error) {
	if key == blockassembly.StateKey && s.reads.Add(1) == s.failAt {
		return nil, errors.NewStorageError("refused")
	}

	return s.Store.GetState(ctx, key)
}

// headerOrderStore records whether the seeder cleared a seed's done records while its header pass
// was still storing blocks. Its first StoreBlock waits for that clear, or a few seconds, so a run
// that does not finish the header pass first is caught.
type headerOrderStore struct {
	blockchain_store.Store
	tip     chainhash.Hash
	first   atomic.Bool
	storing atomic.Bool
	overlap atomic.Bool
	once    sync.Once
	cleared chan struct{}
}

func (s *headerOrderStore) StoreBlock(ctx context.Context, block *model.Block, peerID string, opts ...blockchainoptions.StoreBlockOption) (uint64, uint32, error) {
	s.storing.Store(true)
	defer s.storing.Store(false)

	if s.first.CompareAndSwap(false, true) {
		select {
		case <-s.cleared:
		case <-time.After(3 * time.Second):
		}
	}

	return s.Store.StoreBlock(ctx, block, peerID, opts...)
}

func (s *headerOrderStore) SetState(ctx context.Context, key string, data []byte) error {
	if len(data) == 0 && (key == seederStateKey(seederRowsKeyPrefix, s.tip) || key == seederStateKey(seederImportedKeyPrefix, s.tip)) {
		if s.storing.Load() {
			s.overlap.Store(true)
		}

		s.once.Do(func() { close(s.cleared) })
	}

	return s.Store.SetState(ctx, key, data)
}

// blockingStore is a blockchain store whose nth call named block, the first when nth is 0, waits
// until its context ends.
type blockingStore struct {
	blockchain_store.Store
	block string
	nth   int64
	calls atomic.Int64
	// bound is how long the blocked call's context had left when the call began.
	bound time.Duration
}

func (s *blockingStore) wait(ctx context.Context, name string) error {
	if s.block != name || s.calls.Add(1) != max(s.nth, 1) {
		return nil
	}

	if deadline, ok := ctx.Deadline(); ok {
		s.bound = time.Until(deadline)
	}

	<-ctx.Done()

	return ctx.Err()
}

func (s *blockingStore) GetState(ctx context.Context, key string) ([]byte, error) {
	if err := s.wait(ctx, "GetState"); err != nil {
		return nil, err
	}

	return s.Store.GetState(ctx, key)
}

func (s *blockingStore) SetState(ctx context.Context, key string, data []byte) error {
	if err := s.wait(ctx, "SetState"); err != nil {
		return err
	}

	return s.Store.SetState(ctx, key, data)
}

func (s *blockingStore) StoreBlock(ctx context.Context, block *model.Block, peerID string, opts ...blockchainoptions.StoreBlockOption) (uint64, uint32, error) {
	if err := s.wait(ctx, "StoreBlock"); err != nil {
		return 0, 0, err
	}

	return s.Store.StoreBlock(ctx, block, peerID, opts...)
}

func (s *blockingStore) StoreSeedHeaders(ctx context.Context, blocks []*model.Block, peerID string, opts ...blockchainoptions.StoreBlockOption) (bool, error) {
	if err := s.wait(ctx, "StoreSeedHeaders"); err != nil {
		return false, err
	}

	if storer, ok := s.Store.(seedHeaderStorer); ok {
		return storer.StoreSeedHeaders(ctx, blocks, peerID, opts...)
	}

	return false, nil
}

func (s *blockingStore) LaneGrantAtOrAbove(ctx context.Context, height uint32) (lane.CapGrant, bool, error) {
	if err := s.wait(ctx, "LaneGrantAtOrAbove"); err != nil {
		return lane.CapGrant{}, false, err
	}

	return s.Store.LaneGrantAtOrAbove(ctx, height)
}

func (s *blockingStore) OpenLaneLease(ctx context.Context, req blockchainoptions.LaneLeaseOpen) (lane.LeaseID, lane.Grant, int, error) {
	if err := s.wait(ctx, "OpenLaneLease"); err != nil {
		return lane.LeaseID{}, lane.Grant{}, 0, err
	}

	return s.Store.OpenLaneLease(ctx, req)
}

func (s *blockingStore) ReleaseLaneLease(ctx context.Context, req blockchainoptions.LaneLeaseRelease) (bool, error) {
	if err := s.wait(ctx, "ReleaseLaneLease"); err != nil {
		return false, err
	}

	return s.Store.ReleaseLaneLease(ctx, req)
}

func (s *blockingStore) GetBlockHeaders(ctx context.Context, hash *chainhash.Hash, count uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	if err := s.wait(ctx, "GetBlockHeaders"); err != nil {
		return nil, nil, err
	}

	return s.Store.GetBlockHeaders(ctx, hash, count)
}

func (s *blockingStore) GetBlockHeader(ctx context.Context, hash *chainhash.Hash) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	if err := s.wait(ctx, "GetBlockHeader"); err != nil {
		return nil, nil, err
	}

	return s.Store.GetBlockHeader(ctx, hash)
}

func (s *blockingStore) GetBlockHeadersByHeight(ctx context.Context, lo, hi uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	if err := s.wait(ctx, "GetBlockHeadersByHeight"); err != nil {
		return nil, nil, err
	}

	return s.Store.GetBlockHeadersByHeight(ctx, lo, hi)
}

func (s *blockingStore) WriteLaneMapBatch(ctx context.Context, mode lane.RowsMode, blocks []lane.BlockRowSet) (int, error) {
	if err := s.wait(ctx, "WriteLaneMapBatch"); err != nil {
		return 0, err
	}

	return s.Store.WriteLaneMapBatch(ctx, mode, blocks)
}

// Each blockchain store call the seed's lanes make fails once the bound passes when it never
// answers, except the lease release and the floor step's reads, which only log and let the seed
// complete.
func TestSeederLaneStoreCallsAreBounded(t *testing.T) {
	saved := seederDBTimeout
	require.Equal(t, 2*time.Minute, saved, "the bound in production")

	// Long enough for the real SQLite calls before the blocked one, under -race and on CI too.
	seederDBTimeout = time.Second

	t.Cleanup(func() { seederDBTimeout = saved })

	// A grant reads its record and whether any grant was handed out; after a stopped attempt, also
	// its pending record, whether any later grant was, and the last seed to open a lease. It then
	// writes the pending record, the last-lease record, the grant record and the pending record's
	// clear, in that order.
	cases := []struct {
		block   string
		nth     int64
		rows    bool
		wantErr bool
		// pending sets up a stopped earlier attempt, so the grant looks up later grants again.
		pending bool
		// stage names a step outside the lanes: headers (a batch, from a store that takes one), fallback
		// (one StoreBlock call each), checkpointRead, tipHeader or checkpointWrite.
		stage string
		// wantText is text the error must hold.
		wantText string
	}{
		{"LaneGrantAtOrAbove", 2, false, true, true, "", ""},
		{"GetState", 1, false, true, false, "", ""},
		{"GetState", 2, false, true, true, "", ""},
		{"GetState", 3, false, true, true, "", ""},
		{"LaneGrantAtOrAbove", 1, false, true, false, "", ""},
		{"SetState", 1, false, true, false, "", ""},
		{"SetState", 2, false, true, false, "", ""},
		{"SetState", 3, false, true, false, "", ""},
		{"SetState", 4, false, true, false, "", ""},
		{"OpenLaneLease", 1, false, true, false, "", ""},
		{"ReleaseLaneLease", 1, false, false, false, "", ""},
		{"GetBlockHeadersByHeight", 1, true, true, false, "", ""},
		{"WriteLaneMapBatch", 1, true, true, false, "", ""},
		{"SetState", 1, true, true, false, "", ""},
		{"GetBlockHeaders", 1, true, false, false, "", ""},
		{"GetBlockHeader", 1, true, false, false, "", ""},
		{"StoreSeedHeaders", 2, false, true, false, "headers", "heights 5 to 8 ran out of time"},
		{"StoreBlock", 3, false, true, false, "fallback", "header at height 3 ran out of time"},
		{"GetState", 1, false, true, false, "checkpointRead", ""},
		{"GetBlockHeader", 1, false, true, false, "tipHeader", ""},
		{"SetState", 1, false, true, false, "checkpointWrite", ""},
	}

	lowerSeedHeadersBatch(t, 4)

	for _, c := range cases {
		t.Run(c.block+" "+strconv.FormatInt(c.nth, 10)+map[bool]string{true: " pending", false: ""}[c.pending]+" "+c.stage, func(t *testing.T) {
			f := newSeedFixture(t, settings.LaneMigrationShadow, 8, fixtureHeights)

			// An unbounded blocked call ends at this deadline, so it fails the test by name instead of hanging.
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()

			bc := f.blockchainStore()
			headersFile := filepath.Join(f.dir, f.name+".utxo-headers")

			if c.stage != "headers" && c.stage != "fallback" {
				require.NoError(t, processHeaders(ctx, ulogger.TestLogger{}, bc, headersFile))
			}

			if c.pending {
				require.NoError(t, bc.SetState(ctx, seederStateKey(seederPendingKeyPrefix, f.tip), f.tip[:]))
				_, _, _, err := bc.OpenLaneLease(ctx, blockchainoptions.LaneLeaseOpen{Holder: "seeder@test", GrantMin: 5, CloseAfter: time.Minute})
				require.NoError(t, err)
			}

			store := &blockingStore{Store: bc, block: c.block, nth: c.nth}
			start := time.Now()

			var err error

			if c.rows {
				layout, countErr := countSeedLayout(ctx, ulogger.TestLogger{}, f.utxoFile())
				require.NoError(t, countErr)

				ids, idsErr := readSeededBlockIDs(ctx, bc, f.tip, f.tipH)
				require.NoError(t, idsErr)

				lanes := &seededLanes{layout: layout, grant: lane.Grant{Lane: 9, First: 1, Last: layout.grantRecords()}, blockIDs: ids}

				if c.block == "GetBlockHeadersByHeight" {
					_, err = readSeededBlockIDs(ctx, store, f.tip, f.tipH)
				} else {
					// The floor step needs a depth below the tip's height of 8.
					depth := f.settings.LaneDepth()
					if c.block == "GetBlockHeaders" || c.block == "GetBlockHeader" {
						depth = 3
					}

					err = writeSeededRows(ctx, ulogger.TestLogger{}, store, lanes, &utxoSetTip{hash: f.tip, height: f.tipH}, depth)
				}
			} else {
				switch c.stage {
				case "headers":
					err = processHeaders(ctx, ulogger.TestLogger{}, store, headersFile)
				case "fallback":
					// A store without StoreSeedHeaders, so each block goes through StoreBlock.
					err = processHeaders(ctx, ulogger.TestLogger{}, &struct{ blockchain_store.Store }{store}, headersFile)
				case "checkpointRead":
					_, err = blockAssemblerStateExists(ctx, store)
				case "tipHeader", "checkpointWrite":
					err = writeBlockAssemblerState(ctx, ulogger.TestLogger{}, store, &utxoSetTip{hash: f.tip, height: f.tipH})
				default:
					_, err = takeSeederGrant(ctx, ulogger.TestLogger{}, store, f.settings, f.tip, f.grantRecords())
				}
			}

			if c.wantText != "" {
				require.ErrorContains(t, err, c.wantText)
			}

			if c.wantErr {
				require.ErrorContains(t, err, "deadline exceeded")
			} else {
				require.NoError(t, err)
			}

			require.Less(t, time.Since(start), 4*time.Second, "within a few times the 1 s bound")
			require.LessOrEqual(t, store.bound, seederDBTimeout, "the blocked call had no more than the configured bound")
			require.Greater(t, store.bound, seederDBTimeout-200*time.Millisecond, "the blocked call had the configured bound")
		})
	}
}

// Another session holds a lock on PostgreSQL: the header pass, the first checkpoint read, the tip header
// read and the checkpoint write give up at the bound with an error, and a run again after the
// lock is released does the work.
func TestSeederStepsGiveUpOnALockAnotherSessionHolds(t *testing.T) {
	saved := seederDBTimeout
	seederDBTimeout = time.Second

	t.Cleanup(func() { seederDBTimeout = saved })

	lowerSeedHeadersBatch(t, 4)

	cases := []struct {
		name string
		// lock is the SQL the other session runs to hold its lock, given the hash of the block at height 3.
		lock    func(hash chainhash.Hash) (string, []any)
		headers bool
		// run makes the call the lock stops and returns its error.
		run     func(ctx context.Context, f *seedFixture, store blockchain_store.Store) error
		wantErr string
	}{
		{
			// The session's uncommitted row has the hash of the third block, so the batch's insert of
			// it waits for the session after the first two are written in the batch's transaction.
			name: "a batch of headers",
			lock: func(hash chainhash.Hash) (string, []any) {
				return `INSERT INTO blocks (parent_id, version, hash, previous_hash, merkle_root, block_time, n_bits, nonce, height,
					chain_work, tx_count, size_in_bytes, subtree_count, subtrees, coinbase_tx, peer_id)
					VALUES (0, 1, $1, $2, $2, 0, $2, 0, 3, $2, 0, 0, 0, $2, $2, 'lock')`, []any{hash[:], make([]byte, 32)}
			},
			headers: true,
			run: func(ctx context.Context, f *seedFixture, store blockchain_store.Store) error {
				return processHeaders(ctx, ulogger.TestLogger{}, store, filepath.Join(f.dir, f.name+".utxo-headers"))
			},
			wantErr: "heights 1 to 4 ran out of time",
		},
		{
			name: "the first checkpoint read",
			lock: func(chainhash.Hash) (string, []any) { return "LOCK TABLE state IN ACCESS EXCLUSIVE MODE", nil },
			run: func(ctx context.Context, f *seedFixture, store blockchain_store.Store) error {
				_, err := blockAssemblerStateExists(ctx, store)

				return err
			},
			wantErr: "deadline exceeded",
		},
		{
			name: "the tip header read",
			lock: func(chainhash.Hash) (string, []any) { return "LOCK TABLE blocks IN ACCESS EXCLUSIVE MODE", nil },
			run: func(ctx context.Context, f *seedFixture, store blockchain_store.Store) error {
				return writeBlockAssemblerState(ctx, ulogger.TestLogger{}, store, &utxoSetTip{hash: f.tip, height: f.tipH})
			},
			wantErr: "deadline exceeded",
		},
		{
			name: "the checkpoint write",
			lock: func(chainhash.Hash) (string, []any) { return "LOCK TABLE state IN SHARE MODE", nil },
			run: func(ctx context.Context, f *seedFixture, store blockchain_store.Store) error {
				return writeBlockAssemblerState(ctx, ulogger.TestLogger{}, store, &utxoSetTip{hash: f.tip, height: f.tipH})
			},
			wantErr: "deadline exceeded",
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newSeedFixture(t, settings.LaneMigrationShadow, 8, fixtureHeights)

			dsn, teardown, err := tpostgres.SetupTestPostgresContainer()
			test.SkipIfContainerUnavailable(t, err)
			require.NoError(t, err)
			t.Cleanup(func() { _ = teardown() })

			f.settings.BlockChain.StoreURL = mustURL(t, dsn)

			// An unbounded blocked call ends at this deadline, so it fails the test by name instead of hanging.
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			headersFile := filepath.Join(f.dir, f.name+".utxo-headers")

			// The hash of the third block, from the same file stored in a store of its own.
			scratch := newTestBlockchainStore(t)
			require.NoError(t, processHeaders(ctx, ulogger.TestLogger{}, scratch, headersFile))

			third, err := scratch.GetBlockByID(ctx, 3)
			require.NoError(t, err)

			holder := f.blockchainStore()
			store := f.blockchainStore()

			if !c.headers {
				require.NoError(t, processHeaders(ctx, ulogger.TestLogger{}, holder, headersFile))
			}

			session, err := holder.(*blockchainsql.SQL).GetDB().BeginTx(ctx, nil)
			require.NoError(t, err)

			defer func() { _ = session.Rollback() }()

			query, args := c.lock(*third.Hash())
			_, err = session.ExecContext(ctx, query, args...)
			require.NoError(t, err)

			start := time.Now()

			err = c.run(ctx, f, store)
			require.ErrorContains(t, err, c.wantErr)
			require.NotErrorIs(t, err, errors.ErrBlockExists)
			require.Less(t, time.Since(start), 5*time.Second, "within a few times the 1 s bound")

			require.NoError(t, session.Rollback())

			if c.headers {
				var stored int
				require.NoError(t, store.(*blockchainsql.SQL).GetDB().QueryRowContext(ctx, `SELECT COUNT(*) FROM blocks`).Scan(&stored))
				require.Equal(t, 1, stored, "only genesis: the batch was cut off at its third block, before its commit")
			}

			require.NoError(t, c.run(ctx, f, f.blockchainStore()))

			if c.headers {
				best, _, bestErr := f.blockchainStore().GetBestBlockHeader(ctx)
				require.NoError(t, bestErr)
				require.Equal(t, f.tip, *best.Hash(), "the run again stores every header")
			}
		})
	}
}

// mainChainStore is a blockchain store whose main chain reads leave out the block at height omit, or
// give the block at height zeroAt the ID 0. A value of -1 names no height.
type mainChainStore struct {
	blockchain_store.Store
	omit, zeroAt int64
}

func (s mainChainStore) GetBlockHeadersByHeight(ctx context.Context, lo, hi uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	headers, metas, err := s.Store.GetBlockHeadersByHeight(ctx, lo, hi)
	if err != nil {
		return nil, nil, err
	}

	var (
		keptHeaders []*model.BlockHeader
		keptMetas   []*model.BlockHeaderMeta
	)

	for i, m := range metas {
		if int64(m.Height) == s.omit {
			continue
		}

		if int64(m.Height) == s.zeroAt {
			zeroed := *m
			zeroed.ID = 0
			m = &zeroed
		}

		keptHeaders = append(keptHeaders, headers[i])
		keptMetas = append(keptMetas, m)
	}

	return keptHeaders, keptMetas, nil
}

// The block IDs are read before the seed records anything, and a main chain that cannot name them
// is refused: one without the snapshot's tip, with a height missing, with block ID 0 above genesis,
// or whose genesis block holds a coinbase record, which has no coinbase lane position.
func TestSeededRowsCheckTheirBlocksBeforeAnyInsert(t *testing.T) {
	f := newSeedFixture(t, settings.LaneMigrationShadow, 8, fixtureHeights)
	ctx := context.Background()
	bc := f.blockchainStore()
	require.NoError(t, processHeaders(ctx, ulogger.TestLogger{}, bc, filepath.Join(f.dir, f.name+".utxo-headers")))

	ids, err := readSeededBlockIDs(ctx, bc, f.tip, f.tipH)
	require.NoError(t, err)
	require.Equal(t, f.blockIDs(), ids)
	require.Zero(t, ids[0], "genesis is block ID 0")

	_, err = readSeededBlockIDs(ctx, bc, chainhash.HashH([]byte("other")), f.tipH)
	require.ErrorContains(t, err, "does not hold the snapshot's tip")

	_, err = readSeededBlockIDs(ctx, bc, f.tip, f.tipH+3)
	require.ErrorContains(t, err, "does not hold the snapshot's tip")

	_, err = readSeededBlockIDs(ctx, mainChainStore{Store: bc, omit: 5, zeroAt: -1}, f.tip, f.tipH)
	require.ErrorContains(t, err, "no block at height 5")

	_, err = readSeededBlockIDs(ctx, mainChainStore{Store: bc, omit: -1, zeroAt: 5}, f.tip, f.tipH)
	require.ErrorContains(t, err, "block ID 0 at height 5")

	// The grant is taken after the read, so a refused read leaves nothing recorded.
	_, err = prepareSeedLanes(ctx, ulogger.TestLogger{}, f.settings, mainChainStore{Store: bc, omit: 5, zeroAt: -1}, f.utxoStore(), f.utxoFile(), f.tip, "")
	require.ErrorContains(t, err, "no block at height 5")
	require.Zero(t, handoutCount(t, bc))

	_, ok, err := readSeederGrant(ctx, bc, f.tip)
	require.NoError(t, err)
	require.False(t, ok)

	// A coinbase record at height 0, whose block is genesis, is refused the same way.
	g := newSeedFixture(t, settings.LaneMigrationShadow, 8, []uint32{1, 1, 1, 1, 1, 1, 0})
	require.ErrorContains(t, g.seed(false), "coinbase at height 0")
	require.Zero(t, handoutCount(t, g.blockchainStore()))

	_, ok, err = readSeederGrant(ctx, g.blockchainStore(), g.tip)
	require.NoError(t, err)
	require.False(t, ok)

	_, metas, err := bc.GetBlockHeadersByHeight(ctx, 0, f.tipH)
	require.NoError(t, err)

	for _, m := range metas {
		rows, err := bc.LaneMapRows(ctx, m.ID)
		require.NoError(t, err)
		require.Empty(t, rows, "height %d", m.Height)
	}
}

// utxosetURL starts a database for utxoset and returns its URL, with the seeding route on or off.
func utxosetURL(t *testing.T, seeding bool) *url.URL {
	dsn, teardown, err := tpostgres.SetupTestPostgresContainer()
	test.SkipIfContainerUnavailable(t, err)
	require.NoError(t, err)
	t.Cleanup(func() { _ = teardown() })

	u := mustURL(t, dsn)
	u.Scheme = "utxoset"

	if seeding {
		q := u.Query()
		q.Set("seeding", "true")
		u.RawQuery = q.Encode()
	}

	return u
}

// On a store whose lane conversion is complete, the seeder refuses a UTXO import at off before it
// imports anything; a headers-only run at off, and an import at shadow, are not refused for it.
func TestSeederRefusesAnImportAtOffAfterTheLaneConversion(t *testing.T) {
	for _, tt := range []struct {
		name        string
		migration   settings.LaneMigration
		skipUTXOs   bool
		wantRefused bool
	}{
		{name: "import at off", migration: settings.LaneMigrationOff, wantRefused: true},
		{name: "headers only at off", migration: settings.LaneMigrationOff, skipUTXOs: true},
		{name: "import at shadow", migration: settings.LaneMigrationShadow},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newSeedFixture(t, tt.migration, 8, fixtureHeights)

			bc, err := blockchain_store.NewStore(ulogger.TestLogger{}, f.settings.BlockChain.StoreURL, f.settings)
			require.NoError(t, err)

			// The store's startup on_main_chain rebuild writes in the background; on a SQLite file it
			// would hold the write lock against the inserts below.
			ctx := context.Background()
			require.NoError(t, bc.(interface{ WaitForMainChainRebuild(context.Context) error }).WaitForMainChainRebuild(ctx))
			require.NoError(t, bc.InsertLaneConversionSegment(ctx, lane.ConversionSegment{
				ID: 1, First: lane.BackfillFirstPosition, PrefixLast: lane.BackfillFirstPosition - 1, Last: lane.BackfillFirstPosition - 1,
				SourceTipBlockID: 1, SourceTipHash: chainhash.Hash{1}, ManifestDigest: chainhash.Hash{1},
			}))
			require.NoError(t, bc.CompleteLaneConversionSegment(ctx, 1, chainhash.Hash{2}))
			require.NoError(t, bc.Close(ctx))

			err = Seeder(ulogger.TestLogger{}, f.settings, f.dir, f.name, false, tt.skipUTXOs, false, false, true)

			if !tt.wantRefused {
				require.NoError(t, err)

				bc, err = blockchain_store.NewStore(ulogger.TestLogger{}, f.settings.BlockChain.StoreURL, f.settings)
				require.NoError(t, err)

				best, _, err := bc.GetBestBlockHeader(ctx)
				require.NoError(t, err)
				require.Equal(t, f.tip, *best.Hash(), "the headers are stored")
				require.NoError(t, bc.Close(ctx))

				_, err = f.utxoStore().Get(ctx, &f.records[0].TxID, fields.LanePosition)
				if tt.skipUTXOs {
					require.Error(t, err, "a headers-only run imports no record")
				} else {
					require.NoError(t, err, "the import ran")
				}

				return
			}

			require.ErrorIs(t, err, errors.ErrConfiguration)
			require.ErrorContains(t, err, "convert-lane-history --reopen")

			_, err = f.utxoStore().Get(ctx, &f.records[0].TxID, fields.LanePosition)
			require.Error(t, err, "nothing was imported")
		})
	}
}

// At off the seeder takes no lease, gives no position and writes no row.
func TestSeederAtOffStampsNothing(t *testing.T) {
	f := newSeedFixture(t, settings.LaneMigrationOff, 8, fixtureHeights)
	require.NoError(t, f.seed(false))

	ctx := context.Background()
	store := f.utxoStore()

	for _, w := range f.records {
		md, err := store.Get(ctx, &w.TxID, fields.LanePosition)
		require.NoError(t, err)
		require.Equal(t, lane.None, md.LanePosition)
	}

	bc := f.blockchainStore()

	_, ok, err := readSeederGrant(ctx, bc, f.tip)
	require.NoError(t, err)
	require.False(t, ok)

	// An import at off writes no seeder state when no shadow seed was recorded.
	for _, prefix := range []string{seederRowsKeyPrefix, seederImportedKeyPrefix} {
		_, err = bc.GetState(ctx, seederStateKey(prefix, f.tip))
		require.True(t, isNoState(err), "no %s record", prefix)
	}

	capped, err := bc.LaneCap(ctx, nil, 0)
	require.NoError(t, err)
	require.Empty(t, capped.Grants)

	_, metas, err := bc.GetBlockHeadersByHeight(ctx, 0, f.tipH)
	require.NoError(t, err)

	for _, m := range metas {
		rows, err := bc.LaneMapRows(ctx, m.ID)
		require.NoError(t, err)
		require.Empty(t, rows)
	}
}

// failAfterStore creates through the real store until limit creates, then fails every create.
type failAfterStore struct {
	utxo.Store
	creates atomic.Int64
	limit   int64
}

func (s *failAfterStore) SpendAndCreate(ctx context.Context, tx *bt.Tx, height uint32, opts ...utxo.CreateOption) (*meta.Data, []*utxo.Spend, error) {
	if s.creates.Add(1) > s.limit {
		return nil, nil, errors.NewStorageError("stopped after %d creates", s.limit)
	}

	return s.Store.SpendAndCreate(ctx, tx, height, opts...)
}

// A seed stopped part way and run again gives every record the position the first run gave or
// would have given it, from the first run's grant: a position is never taken twice for a record.
func TestSeederResumesAnInterruptedSeedWithTheSamePositions(t *testing.T) {
	f := newSeedFixture(t, settings.LaneMigrationShadow, 8, fixtureHeights)
	ctx := context.Background()

	// Opened apart from blockchainStore, whose cleanup would close it a second time.
	bc, err := blockchain_store.NewStore(ulogger.TestLogger{}, f.settings.BlockChain.StoreURL, f.settings)
	require.NoError(t, err)

	require.NoError(t, processHeaders(ctx, ulogger.TestLogger{}, bc, filepath.Join(f.dir, f.name+".utxo-headers")))

	store := f.utxoStore()

	lanes, err := prepareSeedLanes(ctx, ulogger.TestLogger{}, f.settings, bc, store, f.utxoFile(), f.tip, "")
	require.NoError(t, err)

	opts := testImportOptions()
	opts.workerCount, opts.multiRecordWorkerCount, opts.channelSize = 1, 1, 1
	opts.lanes = lanes

	err = importUTXOSet(ctx, ulogger.TestLogger{}, &failAfterStore{Store: store, limit: 7}, f.utxoFile(), opts)
	require.ErrorContains(t, err, "stopped after 7 creates")
	require.NoError(t, bc.Close(ctx))

	require.NoError(t, f.seed(false))
	require.Equal(t, lanes.grant, f.recordedGrant(), "the re-run reuses the first run's grant")
	f.requireStamped(lanes.grant)
}

// A seed at shadow refuses records it cannot stamp: a store already holding this file's records
// from an import at off, and a completed seed made at off.
func TestSeederAtShadowRefusesAnImportMadeAtOff(t *testing.T) {
	t.Run("records already in the UTXO store", func(t *testing.T) {
		f := newSeedFixture(t, settings.LaneMigrationOff, 8, fixtureHeights)
		require.NoError(t, f.seed(false))

		f.settings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
		require.ErrorContains(t, f.seed(true), "import made at off or from another grant")
	})

	t.Run("records past the first ones the check reads", func(t *testing.T) {
		f := newSeedFixture(t, settings.LaneMigrationOff, 8, fixtureHeights)
		require.Greater(t, len(f.records), probedRecords)

		// An import at off that stopped having created only records the check does not read.
		store := f.utxoStore()
		for _, w := range f.records[probedRecords:] {
			require.NoError(t, processUTXO(context.Background(), store, w, nil, false, lane.None))
		}

		f.settings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
		require.ErrorContains(t, f.seed(true), "import made at off or from another grant")
	})

	t.Run("a done shadow seed imported again at off into a new store", func(t *testing.T) {
		f := newSeedFixture(t, settings.LaneMigrationShadow, 8, fixtureHeights)
		require.NoError(t, f.seed(false))

		// The records the import at off clears are there, so on SQLite its header pass runs first.
		held, err := holdsSeedRecords(context.Background(), f.blockchainStore(), f.utxoFile())
		require.NoError(t, err)
		require.True(t, held)

		f.settings.UtxoStore.LaneMigration = settings.LaneMigrationOff
		f.settings.UtxoStore.UtxoStore = mustURL(t, "sqlite:///"+filepath.Join(t.TempDir(), "rebuilt"))

		var order *headerOrderStore

		openBlockchainStore = func(logger ulogger.Logger, s *settings.Settings) (blockchain_store.Store, error) {
			store, err := newBlockchainStore(logger, s)
			order = &headerOrderStore{Store: store, tip: f.tip, cleared: make(chan struct{})}

			return order, err
		}
		t.Cleanup(func() { openBlockchainStore = newBlockchainStore })

		require.NoError(t, f.seed(true))
		openBlockchainStore = newBlockchainStore
		require.False(t, order.overlap.Load(), "the header pass finished before the import cleared the seed's records")

		written, err := seededRowsWritten(context.Background(), f.blockchainStore(), f.tip)
		require.NoError(t, err)
		require.False(t, written, "the import at off cleared the rows-done record")

		held, err = holdsSeedRecords(context.Background(), f.blockchainStore(), f.utxoFile())
		require.NoError(t, err)
		require.False(t, held)

		f.settings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
		require.ErrorContains(t, f.seed(false), "no import with it that ran to its end")
	})

	t.Run("skipStore", func(t *testing.T) {
		f := newSeedFixture(t, settings.LaneMigrationShadow, 8, fixtureHeights)

		gocore.Config().Set("skipStore", "true")
		t.Cleanup(func() { gocore.Config().Set("skipStore", "false") })

		require.ErrorContains(t, f.seed(false), "skipStore cannot be used")
	})

	t.Run("a completed seed", func(t *testing.T) {
		f := newSeedFixture(t, settings.LaneMigrationOff, 8, fixtureHeights)
		require.NoError(t, f.seed(false))

		f.settings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
		require.ErrorContains(t, f.seed(false), "records no lane grant for the seed")
	})

	for _, version := range []byte{1, 2} {
		t.Run(fmt.Sprintf("a completed seed of an older build, grant version %d", version), func(t *testing.T) {
			f := newSeedFixture(t, settings.LaneMigrationShadow, 8, fixtureHeights)
			require.NoError(t, f.seed(false))

			// The grant record with the version byte an earlier build wrote.
			ctx := context.Background()
			key := seederStateKey(seederGrantKeyPrefix, f.tip)
			setState := func(key string, data []byte) {
				bc, err := blockchain_store.NewStore(ulogger.TestLogger{}, f.settings.BlockChain.StoreURL, f.settings)
				require.NoError(t, err)
				require.NoError(t, bc.SetState(ctx, key, data))
				require.NoError(t, bc.Close(ctx))
			}

			record, err := f.blockchainStore().GetState(ctx, key)
			require.NoError(t, err)

			old := slices.Clone(record)
			old[0] = version
			setState(key, old)

			requireRefused := func(route string, err error) {
				require.ErrorContains(t, err, fmt.Sprintf("is version %d, from an earlier build", version), route)
				require.ErrorContains(t, err, f.tip.String(), route)
				require.ErrorContains(t, err, "wipe the UTXO store, the blockchain database AND the block store", route)
			}

			requireRefused("a plain re-run", f.seed(false))
			requireRefused("-force", f.seed(true))

			// Recovering the checkpoint needs none to exist.
			setState(blockassembly.StateKey, []byte{})
			requireRefused("-recover-checkpoint", Seeder(ulogger.TestLogger{}, f.settings, f.dir, f.name, false, false, false, true, true))

			stored, err := f.blockchainStore().GetState(ctx, key)
			require.NoError(t, err)
			require.Equal(t, old, stored, "no refusal replaces the record")
			require.Equal(t, 1, handoutCount(t, f.blockchainStore()), "no refusal takes a new grant")
		})
	}

	t.Run("a completed seed after a refused forced one", func(t *testing.T) {
		f := newSeedFixture(t, settings.LaneMigrationOff, 8, fixtureHeights)
		require.NoError(t, f.seed(false))

		// The refused run took and recorded a grant before it found the old records.
		f.settings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
		require.ErrorContains(t, f.seed(true), "import made at off or from another grant")
		require.ErrorContains(t, f.seed(false), "no import with it that ran to its end")
	})
}

// A file of only coinbases takes a grant of one position, and each coinbase its block's position.
func TestSeederSeedsAFileOfOnlyCoinbases(t *testing.T) {
	f := newSeedFixture(t, settings.LaneMigrationShadow, 8, fixtureHeights)
	f.records = nil

	for i, h := range []uint32{3, 5, 8} {
		f.records = append(f.records, &utxopersister.UTXOWrapper{TxID: chainhash.HashH([]byte{byte(i), 0xcb}), Height: h, Coinbase: true,
			UTXOs: []*utxopersister.UTXO{{Index: 0, Value: 50, Script: []byte{0x51}}}})
	}

	sort.Slice(f.records, func(i, j int) bool { return bytes.Compare(f.records[i].TxID[:], f.records[j].TxID[:]) < 0 })
	f.writeSet()

	require.NoError(t, f.seed(false))

	grant := f.recordedGrant()
	require.Equal(t, uint64(1), grant.Len())
	f.requireStamped(grant)

	require.NoError(t, f.seed(false), "a plain re-run of the completed seed")
	require.NoError(t, f.seed(true), "a forced re-run")
	f.requireStamped(grant)
}

// The lane reader answers a seeded parent, a coinbase included, by its row or by the floor, and the
// pruner's lane rule settles it once its block is deep enough; no block above genesis is without rows.
func TestSeededParentsThroughTheLaneReaderAndPruner(t *testing.T) {
	const tipHeight = 400

	// Indexes 6 and 13, at heights 50 and 396, are the coinbases (newSeedFixture).
	f := newSeedFixture(t, settings.LaneMigrationShadow, tipHeight, []uint32{50, 200, 250, 390, 395, 300, 50, 120, 130, 140, 150, 160, 170, 396})

	// A lane depth of 100, mainnet's coinbase maturity: blocks 100 or more deep fold into the floor,
	// and the seed anchors its first floors 100 blocks below the tip.
	f.useLaneDepth100()
	require.NoError(t, f.seed(false))

	grant := f.recordedGrant()
	want := f.wantPositions(grant, f.blockIDs())
	pos := func(i int) uint64 { return want[f.records[i].TxID] }

	of := func(height uint32, coinbase bool) int {
		for i, w := range f.records {
			if w.Height == height && w.Coinbase == coinbase {
				return i
			}
		}

		t.Fatalf("no record at height %d, coinbase %t", height, coinbase)

		return -1
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	client, err := blockchain.NewLocalClient(ulogger.TestLogger{}, f.settings, f.blockchainStore(), nil, nil)
	require.NoError(t, err)

	r := lanereader.Start(ctx, ulogger.TestLogger{}, f.settings, client)
	require.NotNil(t, r)
	require.Eventually(t, func() bool { return r.Snapshot() != nil && r.Snapshot().TipHeight() == tipHeight }, 30*time.Second, 50*time.Millisecond)

	v := r.MainView()

	deep := v.Lookup(pos(of(200, false)))
	require.True(t, deep.Mined)
	require.Equal(t, lane.ViaFloor, deep.Via, "a block more than the settle depth deep is folded into the floor")

	shallow := v.Lookup(pos(of(395, false)))
	require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaRow, BlockID: shallow.BlockID, Height: 395, Seeded: true}, shallow)

	judge := r.PruneJudge(lanereader.PruneStoreUtxoset)
	defer judge.Done()

	verdict := func(c lanereader.PruneCandidate) lanereader.PruneVerdict {
		return judge.Judge(lanereader.TodayDelete, &c)
	}

	require.Equal(t, lanereader.PruneVerdict{Lanes: lanereader.PruneDelete, Reason: lanereader.ReasonSettled},
		verdict(lanereader.PruneCandidate{ParentPos: pos(of(200, false)), Spenders: []lanereader.PruneSpender{{Pos: pos(of(250, false))}}}),
		"a seeded parent and spender in folded blocks are settled")

	require.Equal(t, lanereader.PruneVerdict{Lanes: lanereader.PruneKeep, Reason: lanereader.ReasonParentShallow},
		verdict(lanereader.PruneCandidate{ParentPos: pos(of(395, false))}))

	require.Equal(t, lanereader.PruneVerdict{Lanes: lanereader.PruneKeep, Reason: lanereader.ReasonSpenderShallow},
		verdict(lanereader.PruneCandidate{ParentPos: pos(of(200, false)), Spenders: []lanereader.PruneSpender{{Pos: pos(of(390, false))}}}),
		"a spender ten blocks deep is not settled yet")

	require.Equal(t, lanereader.PruneVerdict{Lanes: lanereader.PruneDelete, Reason: lanereader.ReasonSettled},
		verdict(lanereader.PruneCandidate{ParentPos: pos(of(50, false))}),
		"block 50 is folded by the walk from genesis")

	// A seeded coinbase is judged by the row of its block, or by the floor once the block is folded.
	deepCoinbase := v.Lookup(pos(of(50, true)))
	require.True(t, deepCoinbase.Mined)
	require.Equal(t, lane.ViaFloor, deepCoinbase.Via)

	shallowCoinbase := v.Lookup(pos(of(396, true)))
	require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaRow, BlockID: shallowCoinbase.BlockID, Height: 396, Seeded: true}, shallowCoinbase)

	require.Equal(t, lanereader.PruneVerdict{Lanes: lanereader.PruneDelete, Reason: lanereader.ReasonSettled},
		verdict(lanereader.PruneCandidate{ParentPos: pos(of(50, true)), Coinbase: true}),
		"a settled, fully spent seeded coinbase may be deleted instead of answering coinbase")

	require.Equal(t, lanereader.PruneVerdict{Lanes: lanereader.PruneKeep, Reason: lanereader.ReasonParentShallow},
		verdict(lanereader.PruneCandidate{ParentPos: pos(of(396, true)), Coinbase: true}))

	// Today's mined block list names the seeder's stand-in block 0 for a seeded coinbase, which is
	// not a disagreement with its row.
	answered := laneAnswers(t)
	r.CompareBlocks(lanereader.ReaderBlockParent, r.MainView(), f.records[of(396, true)].TxID, pos(of(396, true)), []uint32{0})

	for key, n := range laneAnswers(t) {
		if key == lanereader.ReaderBlockParent+"/"+lanereader.KindSeeded+"/row" {
			require.Equal(t, answered[key]+1, n, "the seeded coinbase counts as seeded")
		} else {
			require.Equal(t, answered[key], n, "nothing else is counted: %s", key)
		}
	}

	// No block of the chain is without rows, so the duplicate check judges a position no block took
	// instead of answering no_rows, and finds a seeded one, a coinbase included, taken.
	fresh, err := lane.BuildMapRows(grant.Lane, roaring64.BitmapOf(grant.Last+1000))
	require.NoError(t, err)

	taken, unjudged, err := r.BlockRepeats(ctx, f.tip, fresh)
	require.NoError(t, err)
	require.Zero(t, taken)
	require.Empty(t, unjudged, "no block above genesis is without rows")

	for _, i := range []int{of(395, false), of(200, false)} {
		_, position := lane.Unpack(pos(i))

		repeat, err := lane.BuildMapRows(grant.Lane, roaring64.BitmapOf(position))
		require.NoError(t, err)

		taken, unjudged, err = r.BlockRepeats(ctx, f.tip, repeat)
		require.NoError(t, err)
		require.Equal(t, uint64(1), taken, "a seeded position, by its row or by the floor, is taken")
		require.Empty(t, unjudged)
	}

	for _, i := range []int{of(396, true), of(50, true)} {
		_, position := lane.Unpack(pos(i))

		repeat, err := lane.BuildMapRows(lane.CoinbaseLane, roaring64.BitmapOf(position))
		require.NoError(t, err)

		taken, unjudged, err = r.BlockRepeats(ctx, f.tip, repeat)
		require.NoError(t, err)
		require.Equal(t, uint64(1), taken, "a seeded coinbase position is taken")
		require.Empty(t, unjudged)
	}

	// Height 100 holds no record, and has its coinbase row all the same.
	_, metas, err := f.blockchainStore().GetBlockHeadersByHeight(ctx, 100, 100)
	require.NoError(t, err)
	require.Len(t, metas, 1)

	rows, err := f.blockchainStore().LaneMapRows(ctx, metas[0].ID)
	require.NoError(t, err)
	require.Equal(t, []lane.MapRow{{Lane: lane.CoinbaseLane, First: uint64(metas[0].ID), Last: uint64(metas[0].ID), Tag: lane.RowTagSeededRange}}, rows)

	// The seed stored the first floors at the anchor the lane depth below the tip, for the seed's lane
	// and the coinbase lane.
	bc := f.blockchainStore()
	anchorID := f.blockIDs()[tipHeight-100]

	anchors, err := bc.LaneFloorAnchors(ctx, 0)
	require.NoError(t, err)

	floorLanes := map[uint8]bool{}

	for _, a := range anchors {
		require.Equal(t, anchorID, a.AnchorBlockID, "lane %d", a.Lane)
		require.Equal(t, uint32(tipHeight-100), a.AnchorHeight, "lane %d", a.Lane)

		floorLanes[a.Lane] = true
	}

	require.Equal(t, map[uint8]bool{grant.Lane: true, lane.CoinbaseLane: true}, floorLanes)

	coinbaseFloor, err := bc.LaneFloor(ctx, lane.CoinbaseLane, anchorID)
	require.NoError(t, err)

	// The 100 block IDs the fixture spent hold no block, so no coinbase takes positions 1 to 100;
	// every coinbase at or below the anchor is taken, none is stuck.
	listed, err := coinbaseFloor.Check()
	require.NoError(t, err)

	unused := roaring64.New()
	unused.AddRange(1, 101)
	require.True(t, unused.Equals(listed), "listed %v", listed)

	// A reader built from the stored floors gives the answers of one built with none, at the seed's
	// lane depth and at a smaller and a larger one, and the first reads no block below the walk's
	// start; at the larger depth the floors lie below the anchor and are not used.
	ids := f.blockIDs()
	positions := map[string]uint64{
		"an ordinary seeded position":    pos(of(200, false)),
		"a shallow seeded position":      pos(of(395, false)),
		"a seeded coinbase position":     pos(of(50, true)),
		"a shallow coinbase position":    pos(of(396, true)),
		"a position past the grant":      lane.Pack(grant.Lane, grant.Last+1),
		"a coinbase position past a tip": lane.CoinbasePosition(ids[tipHeight] + 1),
	}

	startReader := func(depth uint32, noFloors bool) (*lanereader.Reader, *floorSource) {
		s := *f.settings
		s.UtxoStore.AllowRetentionBelowReorgDepth = true
		s.GlobalBlockHeightRetention = depth
		s.UtxoStore.BlockHeightRetentionAdjustment = 0
		require.Equal(t, depth, s.LaneDepth())

		source := &floorSource{Source: client, noFloors: noFloors, reads: map[uint32]int{}}
		reader := lanereader.Start(ctx, ulogger.TestLogger{}, &s, source)
		require.NotNil(t, reader)
		require.Eventually(t, func() bool { return reader.Snapshot() != nil && reader.Snapshot().TipHeight() == tipHeight }, 30*time.Second, 50*time.Millisecond)

		return reader, source
	}

	for _, depth := range []uint32{50, 100, 200} {
		withFloors, floored := startReader(depth, false)
		withoutFloors, unfloored := startReader(depth, true)

		// Blocks 1 to 100 lie below the 288 blocks a build walks at least, so only a walk from genesis reads them.
		require.Positive(t, unfloored.readsAt(ids[1:101]), "without floors the build walks from genesis, depth %d", depth)

		if depth < 200 {
			require.Zero(t, floored.readsAt(ids[1:101]), "the stored floors spare the walk below them, depth %d", depth)
		} else {
			require.Positive(t, floored.readsAt(ids[1:101]), "a floor anchored above the reader's anchor is not used, depth %d", depth)
		}

		for name, position := range positions {
			require.Equal(t, withoutFloors.MainView().Lookup(position), withFloors.MainView().Lookup(position), "%s, depth %d", name, depth)
		}
	}

	f.requireStamped(grant)
}

// floorSource is a lane reader's source that counts the blocks whose rows it reads, and can hide
// every stored floor.
type floorSource struct {
	lanereader.Source
	noFloors bool
	mu       sync.Mutex
	reads    map[uint32]int
}

func (s *floorSource) LaneFloorAnchors(ctx context.Context, minAnchorHeight uint32) ([]lane.FloorAnchor, error) {
	if s.noFloors {
		return nil, nil
	}

	return s.Source.LaneFloorAnchors(ctx, minAnchorHeight)
}

func (s *floorSource) LaneMapRows(ctx context.Context, blockID uint32) ([]lane.MapRow, error) {
	s.mu.Lock()
	s.reads[blockID]++
	s.mu.Unlock()

	return s.Source.LaneMapRows(ctx, blockID)
}

// readsAt returns how many reads the rows of the blocks with these IDs took.
func (s *floorSource) readsAt(blockIDs []uint32) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	var n int
	for _, id := range blockIDs {
		n += s.reads[id]
	}

	return n
}

// useLaneDepth100 sets the lane depth to 100, mainnet's coinbase maturity.
func (f *seedFixture) useLaneDepth100() {
	f.t.Helper()

	params := *f.settings.ChainCfgParams
	params.CoinbaseMaturity = 100
	f.settings.ChainCfgParams = &params
	f.settings.UtxoStore.AllowRetentionBelowReorgDepth = false
	require.Equal(f.t, uint32(100), f.settings.LaneDepth())
}

// floorInsertStore is a blockchain store whose InsertLaneFloors first runs before, and fails with
// its error.
type floorInsertStore struct {
	blockchain_store.Store
	before func(ctx context.Context) error
}

func (s floorInsertStore) InsertLaneFloors(ctx context.Context, anchorBlockID uint32, lateRows uint64, floors []lane.Floor) error {
	if err := s.before(ctx); err != nil {
		return err
	}

	return s.Store.InsertLaneFloors(ctx, anchorBlockID, lateRows, floors)
}

// The seed stores the first lane floors after its last row. A failed insert is logged and the seed
// completes; a cancelled context leaves it not recorded complete, and a re-run stores the floors
// without a late row; a chain no taller than the lane depth gets none.
func TestSeederStoresItsFirstLaneFloors(t *testing.T) {
	ctx := context.Background()
	heights := []uint32{50, 200, 250, 390, 395, 300, 50, 120, 130, 140, 150, 160, 170, 396}

	floorAnchors := func(f *seedFixture) []lane.FloorAnchor {
		anchors, err := f.blockchainStore().LaneFloorAnchors(ctx, 0)
		require.NoError(t, err)

		return anchors
	}

	t.Run("a failed insert leaves the seed complete without floors", func(t *testing.T) {
		f := newSeedFixture(t, settings.LaneMigrationShadow, 400, heights)
		f.useLaneDepth100()

		openBlockchainStore = func(logger ulogger.Logger, s *settings.Settings) (blockchain_store.Store, error) {
			store, err := newBlockchainStore(logger, s)

			return floorInsertStore{Store: store, before: func(context.Context) error { return errors.NewStorageError("refused") }}, err
		}
		t.Cleanup(func() { openBlockchainStore = newBlockchainStore })

		require.NoError(t, f.seed(false))
		openBlockchainStore = newBlockchainStore

		require.Empty(t, floorAnchors(f))

		written, err := seededRowsWritten(ctx, f.blockchainStore(), f.tip)
		require.NoError(t, err)
		require.True(t, written, "the seed is recorded complete")

		exists, err := blockAssemblerStateExists(ctx, f.blockchainStore())
		require.NoError(t, err)
		require.True(t, exists)

		f.requireStamped(f.recordedGrant())
	})

	t.Run("a cancelled context leaves the seed not complete and a re-run stores the floors", func(t *testing.T) {
		f := newSeedFixture(t, settings.LaneMigrationShadow, 400, heights)
		f.useLaneDepth100()

		bc, err := blockchain_store.NewStore(ulogger.TestLogger{}, f.settings.BlockChain.StoreURL, f.settings)
		require.NoError(t, err)
		require.NoError(t, processHeaders(ctx, ulogger.TestLogger{}, bc, filepath.Join(f.dir, f.name+".utxo-headers")))

		tip, err := processUTXOs(ctx, ulogger.TestLogger{}, f.settings, bc, f.utxoFile(), "", false, false, "")
		require.NoError(t, err)

		cancelled, cancel := context.WithCancel(ctx)
		defer cancel()

		stopped := floorInsertStore{Store: bc, before: func(ctx context.Context) error {
			cancel()

			return ctx.Err()
		}}

		err = writeSeededRows(cancelled, ulogger.TestLogger{}, stopped, tip.lanes, tip, f.settings.LaneDepth())
		require.Equal(t, context.Canceled, err, "the cancellation is returned as it is, not as a warning and a later failure")

		written, err := seededRowsWritten(ctx, bc, f.tip)
		require.NoError(t, err)
		require.False(t, written, "the cancelled seed is not recorded complete")
		require.Empty(t, floorAnchors(f))

		lateBefore, err := bc.LaneLateRows(ctx)
		require.NoError(t, err)
		require.NoError(t, bc.Close(ctx))

		// The re-run that finishes an imported seed writes the same rows as nothing, which bumps no
		// late-rows count, and stores the floors.
		require.NoError(t, Seeder(ulogger.TestLogger{}, f.settings, f.dir, f.name, false, false, false, true, true))

		lateAfter, err := f.blockchainStore().LaneLateRows(ctx)
		require.NoError(t, err)
		require.Equal(t, lateBefore, lateAfter, "rows written again as nothing are not late rows")
		require.Len(t, floorAnchors(f), 2)

		written, err = seededRowsWritten(ctx, f.blockchainStore(), f.tip)
		require.NoError(t, err)
		require.True(t, written)

		// Floors already stored are stored again as nothing.
		again := &utxoSetTip{hash: f.tip, height: 400, lanes: tip.lanes}
		require.NoError(t, writeSeededRows(ctx, ulogger.TestLogger{}, f.blockchainStore(), tip.lanes, again, f.settings.LaneDepth()))
		require.Len(t, floorAnchors(f), 2)
		f.requireStamped(f.recordedGrant())
	})

	// A tip at or below the lane depth has no anchor.
	for _, tipHeight := range []uint32{8, 100} {
		t.Run(fmt.Sprintf("a chain of %d blocks stores no floors", tipHeight), func(t *testing.T) {
			f := newSeedFixture(t, settings.LaneMigrationShadow, tipHeight, fixtureHeights)
			f.useLaneDepth100()

			require.NoError(t, f.seed(false))
			require.Empty(t, floorAnchors(f))

			written, err := seededRowsWritten(ctx, f.blockchainStore(), f.tip)
			require.NoError(t, err)
			require.True(t, written)
			f.requireStamped(f.recordedGrant())
		})
	}
}

// failBatchStore fails its failAt-th WriteLaneMapBatch call, as a seed killed between batches stops.
type failBatchStore struct {
	blockchain_store.Store
	failAt int64
	calls  atomic.Int64
}

func (s *failBatchStore) WriteLaneMapBatch(ctx context.Context, mode lane.RowsMode, blocks []lane.BlockRowSet) (int, error) {
	if s.calls.Add(1) == s.failAt {
		return 0, errors.NewStorageError("stopped at batch %d", s.failAt)
	}

	return s.Store.WriteLaneMapBatch(ctx, mode, blocks)
}

// A row batch outside 1 to lane.MaxRowsBatch blocks is refused as a configuration error, before any
// WriteLaneMapBatch call.
func TestSeederRefusesARowsBatchOutOfBounds(t *testing.T) {
	saved := seededRowsBatch

	t.Cleanup(func() { seededRowsBatch = saved })

	for _, size := range []int{0, lane.MaxRowsBatch + 1} {
		seededRowsBatch = size

		f := newSeedFixture(t, settings.LaneMigrationShadow, 50, []uint32{10, 20})
		f.useLaneDepth100()

		var counting *failBatchStore

		openBlockchainStore = func(logger ulogger.Logger, s *settings.Settings) (blockchain_store.Store, error) {
			store, err := newBlockchainStore(logger, s)
			counting = &failBatchStore{Store: store}

			return counting, err
		}
		t.Cleanup(func() { openBlockchainStore = newBlockchainStore })

		err := f.seed(false)
		require.ErrorContains(t, err, "outside 1 to", "batch of %d", size)
		require.ErrorIs(t, err, errors.ErrConfiguration, "batch of %d", size)
		require.Zero(t, counting.calls.Load(), "batch of %d: nothing is written", size)
	}
}

// schemaStore answers whether a UTXO store's lane columns are installed.
type schemaStore struct {
	utxo.Store

	installed bool
	err       error
}

func (s *schemaStore) LaneSchemaInstalled(context.Context) (bool, error) { return s.installed, s.err }

// A store with no lane columns, or that cannot say, is refused; one that has them, or has no way to
// say, is not.
func TestCheckLaneSchema(t *testing.T) {
	ctx := context.Background()

	require.NoError(t, checkLaneSchema(ctx, utxostoreNoSchemaChecker{}))
	require.NoError(t, checkLaneSchema(ctx, &schemaStore{installed: true}))
	require.ErrorContains(t, checkLaneSchema(ctx, &schemaStore{}), "prepare-lane-schema")
	require.ErrorContains(t, checkLaneSchema(ctx, &schemaStore{err: errors.NewStorageError("down")}), "could not check")
}

// utxostoreNoSchemaChecker is a UTXO store that cannot report its lane columns.
type utxostoreNoSchemaChecker struct{ utxo.Store }

// A snapshot's block IDs and heights that disagree in number are refused before any row is written.
func TestSeededRowsRefuseBlockIDsThatDisagreeWithTheLayout(t *testing.T) {
	lanes := &seededLanes{layout: &seedLayout{counts: make([]uint32, 3)}, blockIDs: make([]uint32, 2)}

	err := writeSeededRows(context.Background(), ulogger.TestLogger{}, nil, lanes, &utxoSetTip{}, 0)
	require.ErrorContains(t, err, "the seed holds 2 block IDs for 3 heights")
}

// A seed killed between row batches leaves the rows already in and does not record the rows as written.
// A re-run with -recover-checkpoint writes the rest and ends with the rows of an uninterrupted seed.
func TestSeederKilledBetweenRowBatchesFinishesOnRerun(t *testing.T) {
	ctx := context.Background()
	heights := []uint32{50, 200, 250, 390, 395, 300, 50, 120, 130, 140, 150, 160, 170, 396}

	saved := seededRowsBatch
	seededRowsBatch = 20

	t.Cleanup(func() { seededRowsBatch = saved })

	newFixture := func() *seedFixture {
		f := newSeedFixture(t, settings.LaneMigrationShadow, 400, heights)
		f.useLaneDepth100()

		return f
	}

	whole := newFixture()
	require.NoError(t, whole.seed(false))

	f := newFixture()

	openBlockchainStore = func(logger ulogger.Logger, s *settings.Settings) (blockchain_store.Store, error) {
		store, err := newBlockchainStore(logger, s)

		return &failBatchStore{Store: store, failAt: 3}, err
	}
	t.Cleanup(func() { openBlockchainStore = newBlockchainStore })

	require.ErrorContains(t, f.seed(false), "stopped at batch 3")
	openBlockchainStore = newBlockchainStore

	ids := f.blockIDs()
	require.NotEqual(t, uint32(1), ids[1], "block IDs differ from heights")

	bc := f.blockchainStore()

	// Every block above genesis has its coinbase row: 20 blocks in each of the two batches that went in.
	for h := 1; h <= int(f.tipH); h++ {
		rows, err := bc.LaneMapRows(ctx, ids[h])
		require.NoError(t, err)

		if h <= 40 {
			require.NotEmpty(t, rows, "height %d is in a batch that went in", h)
		} else {
			require.Empty(t, rows, "height %d is in a batch that did not", h)
		}
	}

	written, err := seededRowsWritten(ctx, bc, f.tip)
	require.NoError(t, err)
	require.False(t, written, "the rows are not recorded as written")

	anchors, err := bc.LaneFloorAnchors(ctx, 0)
	require.NoError(t, err)
	require.Empty(t, anchors, "no floors before the last batch")

	// With no checkpoint written, the run that writes the rows again is the one with -recover-checkpoint.
	require.NoError(t, Seeder(ulogger.TestLogger{}, f.settings, f.dir, f.name, false, false, false, true, true))

	written, err = seededRowsWritten(ctx, f.blockchainStore(), f.tip)
	require.NoError(t, err)
	require.True(t, written)

	wantIDs, wholeStore, gotStore := whole.blockIDs(), whole.blockchainStore(), f.blockchainStore()
	require.Equal(t, wantIDs, f.blockIDs())

	for h := range wantIDs {
		want, err := wholeStore.LaneMapRows(ctx, wantIDs[h])
		require.NoError(t, err)

		got, err := gotStore.LaneMapRows(ctx, ids[h])
		require.NoError(t, err)
		require.Equal(t, want, got, "height %d", h)
	}

	wantAnchors, err := wholeStore.LaneFloorAnchors(ctx, 0)
	require.NoError(t, err)
	require.NotEmpty(t, wantAnchors)

	gotAnchors, err := gotStore.LaneFloorAnchors(ctx, 0)
	require.NoError(t, err)
	require.Equal(t, wantAnchors, gotAnchors, "the re-run stored the floors")

	f.requireStamped(f.recordedGrant())
}

// laneAnswers returns the lane reader's answer counters by reader, kind and what answered.
func laneAnswers(t *testing.T) map[string]float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	out := map[string]float64{}

	for _, family := range families {
		if family.GetName() != "teranode_lane_reader_answers_total" {
			continue
		}

		for _, m := range family.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}

			out[labels["reader"]+"/"+labels["kind"]+"/"+labels["via"]] = m.GetCounter().GetValue()
		}
	}

	return out
}

// withCountWorkers sets how many pieces the side-by-side count reads at once, for the test.
func withCountWorkers(t *testing.T, workers int) {
	t.Helper()

	saved := countWorkers
	countWorkers = workers

	t.Cleanup(func() { countWorkers = saved })
}

// recordingLogger keeps what a count logs at the levels the side-by-side count uses.
type recordingLogger struct {
	ulogger.TestLogger

	mu    sync.Mutex
	infos []string
	warns []string
}

func (l *recordingLogger) Infof(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.infos = append(l.infos, fmt.Sprintf(format, args...))
}

func (l *recordingLogger) Warnf(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.warns = append(l.warns, fmt.Sprintf(format, args...))
}

// removingLogger removes dir once the side-by-side count logs its line: after the workers have ended.
type removingLogger struct {
	recordingLogger

	dir string
}

func (l *removingLogger) Infof(format string, args ...any) {
	l.recordingLogger.Infof(format, args...)
	_ = os.RemoveAll(l.dir)
}

// pieceSnapshot is a snapshot whose records vary in size, for cutting into pieces: starts[k] is
// where record k starts in data, and starts[len(records)] where the footer starts.
type pieceSnapshot struct {
	records []*utxopersister.UTXOWrapper
	data    []byte
	starts  []int
}

// pieceSnapshotRecords makes n records the count has to tell apart: a coinbase at a height of its own
// for every eleventh, many outputs for every 37th, a 2,000 byte script for every 53rd, no output at
// all for records 1, 151, 301 and 451 (counting from 0), and the rest with one to three outputs. Every first output
// has a script of five bytes or more. Heights go up to 200, the tip writeCompleteSnapshotFile gives.
func pieceSnapshotRecords(n int) []*utxopersister.UTXOWrapper {
	rng := rand.New(rand.NewSource(7)) //nolint:gosec // a fixed test sequence

	script := func(size int) []byte {
		b := make([]byte, size)
		_, _ = rng.Read(b)

		return b
	}

	records := make([]*utxopersister.UTXOWrapper, n)

	for i := range records {
		w := &utxopersister.UTXOWrapper{TxID: chainhash.HashH([]byte(fmt.Sprintf("piece snapshot %d", i)))}

		if i%11 == 10 {
			w.Coinbase, w.Height = true, uint32(1+i/11) //nolint:gosec // a test height
		} else {
			w.Height = uint32(rng.Intn(201)) //nolint:gosec // a test height
		}

		outputs := 1 + rng.Intn(3)

		switch {
		case i%150 == 1:
			outputs = 0
		case i%37 == 36:
			outputs = 60
		}

		for j := range outputs {
			size := 5 + rng.Intn(76)
			if i%53 == 52 && j == 0 {
				size = 2000
			}

			w.UTXOs = append(w.UTXOs, &utxopersister.UTXO{Index: uint32(j), Value: rng.Uint64() >> 8, Script: script(size)}) //nolint:gosec // a test index
		}

		records[i] = w
	}

	return records
}

func newPieceSnapshot(t testing.TB, records []*utxopersister.UTXOWrapper) *pieceSnapshot {
	t.Helper()

	data, err := os.ReadFile(writeCompleteSnapshotFile(t, records))
	require.NoError(t, err)

	s := &pieceSnapshot{records: records, data: data}

	// The header, then the tip hash, height and previous block hash.
	offset := len(fileformat.NewHeader(fileformat.FileTypeUtxoSet).Bytes()) + 68

	for _, w := range records {
		s.starts = append(s.starts, offset)
		offset += len(w.Bytes())
	}

	s.starts = append(s.starts, offset)
	require.Equal(t, len(data)-utxopersister.FooterSize, offset)

	return s
}

// writeSnapshotPieces writes data cut at the offsets cuts, each piece compressed on its own, into a
// directory of pieces, and returns its path.
func writeSnapshotPieces(t testing.TB, data []byte, cuts ...int) string {
	t.Helper()

	dir := filepath.Join(t.TempDir(), "snapshot.utxo-set"+compressedUTXOSetExtension)
	require.NoError(t, os.Mkdir(dir, 0o700))

	enc, err := zstd.NewWriter(nil)
	require.NoError(t, err)

	defer func() { _ = enc.Close() }()

	bounds := append(append([]int{0}, cuts...), len(data))

	for i := 0; i+1 < len(bounds); i++ {
		require.LessOrEqual(t, bounds[i], bounds[i+1])
		require.NoError(t, os.WriteFile(filepath.Join(dir, fmt.Sprintf("piece_%04d.zst", i)), enc.EncodeAll(data[bounds[i]:bounds[i+1]], nil), 0o600))
	}

	return dir
}

// requireSideBySideLayout counts the pieces at path side by side and in one pass, and requires that the
// first took the count, and that the layouts match field for field, as does the layout countSeedLayout gives.
// With again of zero or more, it also requires the log to say that many pieces were counted again.
func requireSideBySideLayout(t *testing.T, path string, records, again int) {
	t.Helper()

	ctx := context.Background()

	serial, err := countSeedLayoutSerial(ctx, path, "")
	require.NoError(t, err)
	require.Equal(t, uint64(records), serial.total())

	logger := &recordingLogger{}

	layout, taken, err := countSeedLayoutParallel(ctx, logger, path, "")
	require.NoError(t, err, "the count side by side must not give way")
	require.True(t, taken)
	require.Equal(t, serial, layout)

	if again >= 0 {
		require.Contains(t, logger.infos[0], fmt.Sprintf("(%d counted again from the previous piece's end)", again))
	}

	got, err := countSeedLayout(ctx, logger, path)
	require.NoError(t, err)
	require.Equal(t, serial, got)
	require.Empty(t, logger.warns)
	require.Len(t, logger.infos, 2)

	// With the sidecar of the set, the same count, its hash read beside it.
	sum := setSHA256(t, path)
	hashed := &recordingLogger{}

	layout, taken, err = countSeedLayoutParallel(ctx, hashed, path, sum)
	require.NoError(t, err, "a set with a sidecar is counted side by side")
	require.True(t, taken)
	require.Equal(t, serial, layout)
	require.Len(t, hashed.infos, 2)
	require.Contains(t, hashed.infos[1], "checked the checksum of")

	got, err = countSeedLayoutWithChecksum(ctx, hashed, path, sum)
	require.NoError(t, err)
	require.Equal(t, serial, got)
	require.Empty(t, hashed.warns)

	// With another, the damage is the answer: the one pass would read the set to refuse it again.
	wrong := strings.Repeat("0", len(sum))
	refused := &recordingLogger{}

	layout, taken, err = countSeedLayoutParallel(ctx, refused, path, wrong)
	require.ErrorContains(t, err, "checksum mismatch")
	require.True(t, taken)
	require.Nil(t, layout)

	got, err = countSeedLayoutWithChecksum(ctx, refused, path, wrong)
	require.ErrorContains(t, err, "checksum mismatch")
	require.Nil(t, got)
	require.Empty(t, refused.warns, "a set known to be damaged is not counted again in one pass")
}

// setSHA256 is the hex SHA-256 of the uncompressed stream of the pieces at path.
func setSHA256(t *testing.T, path string) string {
	t.Helper()

	dec, err := zstd.NewReader(nil)
	require.NoError(t, err)

	defer dec.Close()

	sum := sha256.New()

	for _, piece := range mustPieces(t, path) {
		compressed, readErr := os.ReadFile(piece)
		require.NoError(t, readErr)

		plain, decodeErr := dec.DecodeAll(compressed, nil)
		require.NoError(t, decodeErr)

		_, _ = sum.Write(plain)
	}

	return hex.EncodeToString(sum.Sum(nil))
}

// Pieces counted side by side give the layout the count in one pass gives, wherever the pieces are cut
// in a record, and the count side by side is the one that gives it.
func TestCountSeedLayoutParallelMatchesSerial(t *testing.T) {
	withCountWorkers(t, 3)

	s := newPieceSnapshot(t, pieceSnapshotRecords(600))
	require.Greater(t, len(s.data), 100_000)

	// Record k starts at s.starts[k]: its txid takes 32 bytes, its height 4, its output count 4, and
	// its first output's index, value and script length 16 more, then the script of 5 bytes or more.
	cases := []struct {
		name  string
		first int
		delta int
	}{
		{"at record boundaries", 150, 0},
		{"one byte before a boundary", 150, -1},
		{"one byte after a boundary", 150, 1},
		{"inside a txid", 150, 17},
		{"inside a height", 150, 34},
		{"inside an output count", 150, 38},
		{"inside a script", 150, 60},
		{"a leftover of exactly 16 bytes", 150, 16},
		{"a head of exactly 16 bytes", 150, -16},
		{"a record with no output at the start of a piece", 151, 0},
		{"a record with no output cut inside", 151, 20},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			path := writeSnapshotPieces(t, s.data, s.starts[c.first]+c.delta, s.starts[c.first+150]+c.delta, s.starts[c.first+300]+c.delta)

			requireSideBySideLayout(t, path, len(s.records), -1)
		})
	}

	t.Run("random cut points", func(t *testing.T) {
		rng := rand.New(rand.NewSource(20261221)) //nolint:gosec // a fixed test sequence

		for trial := range 120 {
			cuts := 1 + rng.Intn(6)
			spread := (len(s.records) - 45) / cuts

			at := make([]int, 0, cuts)

			for j := range cuts {
				record := 20 + j*spread + rng.Intn(spread-30)
				at = append(at, s.starts[record]+rng.Intn(s.starts[record+1]-s.starts[record]+1))
			}

			t.Run(fmt.Sprintf("trial %d", trial), func(t *testing.T) {
				requireSideBySideLayout(t, writeSnapshotPieces(t, s.data, at...), len(s.records), -1)
			})
		}
	})

	// Cuts through a record of 2 MiB, bigger than the guess limit, lowered to 1 MiB, and elsewhere.
	t.Run("random cut points through a big record", func(t *testing.T) {
		withCountHeadMax(t, 1<<20)

		records := bigScriptRecords(300, 100, 4, 512<<10)
		big := newPieceSnapshot(t, records)
		rng := rand.New(rand.NewSource(20261222)) //nolint:gosec // a fixed test sequence

		for trial := range 16 {
			cuts := make([]int, 1, 5)
			cuts[0] = big.starts[100] + rng.Intn(big.starts[101]-big.starts[100]+1)

			for range rng.Intn(4) {
				record := 20 + rng.Intn(260)
				cuts = append(cuts, big.starts[record]+rng.Intn(big.starts[record+1]-big.starts[record]+1))
			}

			slices.Sort(cuts)

			t.Run(fmt.Sprintf("trial %d", trial), func(t *testing.T) {
				requireSideBySideLayout(t, writeSnapshotPieces(t, big.data, cuts...), len(records), -1)
			})
		}
	})

	// countSeedLayout returns the answer of the count side by side: the set is not read again.
	t.Run("the answer is kept", func(t *testing.T) {
		path := writeSnapshotPieces(t, s.data, s.starts[150]+17, s.starts[300]+17)

		serial, err := countSeedLayoutSerial(context.Background(), path, "")
		require.NoError(t, err)

		logger := &removingLogger{dir: path}
		got, err := countSeedLayout(context.Background(), logger, path)
		require.NoError(t, err)
		require.Equal(t, serial, got)
		require.Len(t, logger.infos, 1)
		require.NoDirExists(t, path)
	})

	// A record whose script holds more than the first megabyte a piece's start is looked for in has
	// its start found only once the buffer has doubled.
	t.Run("a start after the first megabyte", func(t *testing.T) {
		records := pieceSnapshotRecords(200)
		records[100].UTXOs[0].Script = bytes.Repeat([]byte{0xAB}, 3<<20)
		big := newPieceSnapshot(t, records)

		requireSideBySideLayout(t, writeSnapshotPieces(t, big.data, big.starts[100]+100), len(records), -1)
	})
}

// bigScriptRecords is n records with the record at index big holding outputs outputs of scripts of
// size bytes each, which compress to nothing.
func bigScriptRecords(n, big, outputs, size int) []*utxopersister.UTXOWrapper {
	records := pieceSnapshotRecords(n)
	script := bytes.Repeat([]byte{0xAB}, size)
	records[big].UTXOs = nil

	for j := range outputs {
		records[big].UTXOs = append(records[big].UTXOs, &utxopersister.UTXO{Index: uint32(j), Value: 1, Script: script}) //nolint:gosec // a test index
	}

	return records
}

// withCountHeadMax sets the most bytes a piece's first record start is looked for in, for the test.
func withCountHeadMax(t *testing.T, limit int) {
	t.Helper()

	saved := countHeadMax
	countHeadMax = limit

	t.Cleanup(func() { countHeadMax = saved })
}

// A record bigger than the guess limit, lowered to 4 MiB, is counted side by side, wherever the cuts fall
// in it, and the pieces it runs over are counted again or dropped.
func TestCountSeedLayoutParallelBigRecords(t *testing.T) {
	withCountWorkers(t, 3)
	withCountHeadMax(t, 4<<20)

	records := bigScriptRecords(600, 310, 10, 1<<20)
	s := newPieceSnapshot(t, records)
	require.Greater(t, s.starts[311]-s.starts[310], countHeadMax)

	cases := []struct {
		name  string
		cuts  []int
		again int
	}{
		// The piece after the cut starts 9 MiB before the next record: past what its guess reads.
		{"a record that runs from one piece into the next", []int{s.starts[310] + 1<<20}, 1},
		{"a record inside one piece", []int{s.starts[100] + 17, s.starts[500] + 17}, 0},
		// The last piece starts 3 MiB before the next record, which its guess reaches.
		{"pieces inside one record", []int{s.starts[310] + 1<<20, s.starts[310] + 3<<20, s.starts[310] + 7<<20}, 0},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			requireSideBySideLayout(t, writeSnapshotPieces(t, s.data, c.cuts...), len(records), c.again)
		})
	}

	// The skip of a script bigger than countDiscardChunk looks at the context between chunks.
	t.Run("a skip stops after its first chunk when its context is cancelled", func(t *testing.T) {
		saved := countDiscardChunk
		countDiscardChunk = 1 << 20

		t.Cleanup(func() { countDiscardChunk = saved })

		pieces := mustPieces(t, writeSnapshotPieces(t, s.data, s.starts[310]+1<<20))

		worker, err := newCountWorker(200)
		require.NoError(t, err)

		defer worker.close()

		ctx, cancel := context.WithCancel(context.Background())
		chain := &pieceChain{ctx: ctx, worker: worker, pieces: pieces}

		defer chain.close()

		require.NoError(t, chain.open(1))
		cancel()
		require.ErrorIs(t, chain.Discard(int64(countDiscardChunk)+1), context.Canceled)
		require.Equal(t, int64(countDiscardChunk), chain.offset, "the first chunk is skipped, the check comes before the second")
	})
}

// A record of more than 64 MiB across a cut, with the real guess limit: the piece after the cut starts
// further in than the guess reads, as on mainnet, and is counted again.
func TestCountSeedLayoutParallelBigRecordAtRealScale(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector slows the search for a start over 64 MiB too much; the rows of TestCountSeedLayoutParallelBigRecords reach the same paths at 4 MiB")
	}

	withCountWorkers(t, 3)

	records := bigScriptRecords(600, 310, 10, 7<<20)
	s := newPieceSnapshot(t, records)
	require.Greater(t, s.starts[311]-s.starts[310], countHeadMax)

	requireSideBySideLayout(t, writeSnapshotPieces(t, s.data, s.starts[310]+1<<20), len(records), 1)
}

// fakeRecords is n records of height 9 and one output with a one byte script, which parse and look
// right as the start of a set, 57 bytes each.
func fakeRecords(n int) []byte {
	fake := make([]byte, 0, 57*n)

	for i := range n {
		fake = append(fake, (&utxopersister.UTXOWrapper{TxID: chainhash.HashH([]byte{byte(i)}), Height: 9,
			UTXOs: []*utxopersister.UTXO{{Index: 0, Value: 1, Script: []byte{0x51}}}}).Bytes()...)
	}

	return fake
}

// A piece whose first record start cannot be told, or is told wrong, is counted again from where the
// record before it ends, and the layout is still the one the count in one pass gives.
func TestCountSeedLayoutParallelCountsAgain(t *testing.T) {
	withCountWorkers(t, 3)

	s := newPieceSnapshot(t, pieceSnapshotRecords(600))
	footer := s.starts[len(s.records)]

	// A carrier record whose script holds 20 records that parse and look right, and ends where the
	// carrier does. A piece cut at the start of its script has a first start that is wrong.
	records := pieceSnapshotRecords(600)
	records[200].UTXOs = []*utxopersister.UTXO{{Index: 0, Value: 1, Script: fakeRecords(20)}}
	carrier := newPieceSnapshot(t, records)

	// A carrier whose script holds 19 such records and a 20th whose script is as long as records 201
	// to 207, which the carrier does not hold: from the start of the script, the walk ends in the next
	// piece at another place than the walk from the record's true start does.
	longFake := func(skipped int) *pieceSnapshot {
		script := fakeRecords(19)
		last := (&utxopersister.UTXOWrapper{TxID: chainhash.HashH([]byte{19}), Height: 9,
			UTXOs: []*utxopersister.UTXO{{Index: 0, Value: 1}}}).Bytes()
		script = append(script, last...)

		records := pieceSnapshotRecords(600)
		records[200].UTXOs = []*utxopersister.UTXO{{Index: 0, Value: 1, Script: script}}
		first := newPieceSnapshot(t, records)

		binary.LittleEndian.PutUint32(script[len(script)-4:], uint32(first.starts[201+skipped]-first.starts[201])) //nolint:gosec // a test length

		return newPieceSnapshot(t, records)
	}
	long := longFake(7)

	// A carrier whose script holds 16 such records and a 17th at a height above the tip: from the start
	// of the script, the count of the piece fails on a record.
	failing := pieceSnapshotRecords(600)
	failing[200].UTXOs = []*utxopersister.UTXO{{Index: 0, Value: 1, Script: append(fakeRecords(16),
		(&utxopersister.UTXOWrapper{TxID: chainhash.HashH([]byte{16}), Height: 250, UTXOs: []*utxopersister.UTXO{{Index: 0, Value: 1, Script: []byte{0x51}}}}).Bytes()...)}}
	failingSnapshot := newPieceSnapshot(t, failing)

	// A script of outputs that look like a record at every 24th offset, in a piece the cut starts inside.
	// The budget is lowered so that the search for a start in it gives up at once.
	defer func(steps int) { countStartSteps = steps }(countStartSteps)

	countStartSteps = 1 << 20
	hostile := pieceSnapshotRecords(600)
	hostile[200].UTXOs = []*utxopersister.UTXO{{Index: 0, Value: 1, Script: hostileOutputs(1000, 65_000)[recordHeaderBytes:]}}
	hostileSnapshot := newPieceSnapshot(t, hostile)

	cases := []struct {
		name  string
		path  string
		again int
	}{
		{"a piece that looks like records at every offset", writeSnapshotPieces(t, hostileSnapshot.data, hostileSnapshot.starts[200]+100), 1},
		// The record the pieces share is counted by the first, and the piece between has no record.
		{"a piece smaller than one record", writeSnapshotPieces(t, s.data, s.starts[200]+10, s.starts[200]+20), 0},
		{"a piece of fewer than 16 records", writeSnapshotPieces(t, s.data, s.starts[200], s.starts[210]), 1},
		// Record 301 has no output, which the search for a start refuses, so a piece that starts at 300 is
		// counted again whatever follows it.
		{"a last piece of fewer than 16 records", writeSnapshotPieces(t, s.data, s.starts[300], s.starts[590]), 2},
		{"a last piece of the footer alone", writeSnapshotPieces(t, s.data, s.starts[300], footer), 2},
		{"a cut inside the footer", writeSnapshotPieces(t, s.data, s.starts[300], footer+8), 1},
		// The first start found in the second piece is the one inside the carrier's script.
		{"scripts that look like records at the start of a piece", writeSnapshotPieces(t, carrier.data, carrier.starts[200]+56), 1},
		{"a wrong start whose count fails on a record", writeSnapshotPieces(t, failingSnapshot.data, failingSnapshot.starts[200]+56), 1},
		// The pieces between are cut inside the carrier's script, and hold records of its fake ones.
		{"a piece that is all of one record's script", writeSnapshotPieces(t, carrier.data, carrier.starts[200]+56, carrier.starts[200]+56+len(fakeRecords(20))), 0},
		{"an empty piece", writeSnapshotPieces(t, s.data, s.starts[200], s.starts[200]), 0},
		{"a wrong start whose record ends elsewhere in the next piece", writeSnapshotPieces(t, long.data, long.starts[200]+56, long.starts[205]+17, long.starts[400]+17), 1},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			requireSideBySideLayout(t, c.path, len(s.records), c.again)
		})
	}
}

// The steps of the search for a start are one budget over all the buffer sizes: a piece whose first
// 1.5 MiB are random bytes finds its start in the second, after the steps of the first and of the second,
// and with fewer steps than both it finds none.
func TestCountSeedLayoutParallelSharesItsStepsAcrossBufferSizes(t *testing.T) {
	withCountWorkers(t, 3)

	defer func(steps int) { countStartSteps = steps }(countStartSteps)

	noise := make([]byte, 3<<19)
	_, err := rand.New(rand.NewSource(20261221)).Read(noise) //nolint:gosec // a fixed test sequence
	require.NoError(t, err)

	records := pieceSnapshotRecords(300)
	records[100].UTXOs[0].Script = noise
	s := newPieceSnapshot(t, records)
	path := writeSnapshotPieces(t, s.data, s.starts[100]+60)

	// Found within the steps: the piece is counted from its start. Not found: counted from where the
	// record before it ends.
	countStartSteps = 3 << 20
	requireSideBySideLayout(t, path, len(records), 0)

	countStartSteps = 2 << 20
	requireSideBySideLayout(t, path, len(records), 1)

	// With the steps used up in the first megabyte, the search ends there, and the piece is not read on.
	countStartSteps = 1 << 19
	pieces := mustPieces(t, path)
	tip, err := readPieceTip(pieces[0])
	require.NoError(t, err)

	worker, err := newCountWorker(tip)
	require.NoError(t, err)

	defer worker.close()

	chain := &pieceChain{ctx: context.Background(), worker: worker, pieces: pieces}
	defer chain.close()

	require.NoError(t, chain.open(1))

	_, found, err := worker.findStart(context.Background(), chain)
	require.NoError(t, err)
	require.False(t, found)

	rest, err := io.Copy(io.Discard, worker.reader)
	require.NoError(t, err)
	require.Equal(t, int64(len(s.data)-(s.starts[100]+60)-countHeadStart), rest)
}

// A set the count side by side does not apply to is counted in one pass without a warning.
func TestCountSeedLayoutParallelAppliesToPiecesOnly(t *testing.T) {
	withCountWorkers(t, 3)

	s := newPieceSnapshot(t, pieceSnapshotRecords(100))

	onePiece := writeSnapshotPieces(t, s.data)
	oneFile := filepath.Join(t.TempDir(), "snapshot.utxo-set"+compressedUTXOSetExtension)
	compressed, err := os.ReadFile(filepath.Join(onePiece, "piece_0000.zst"))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(oneFile, compressed, 0o600))

	plain := filepath.Join(t.TempDir(), "snapshot.utxo-set")
	require.NoError(t, os.WriteFile(plain, s.data, 0o600))

	// Pieces in a directory that is not named as a compressed set are no set to count side by side.
	unnamed := filepath.Join(t.TempDir(), "snapshot.utxo-set")
	require.NoError(t, os.Rename(writeSnapshotPieces(t, s.data, s.starts[50]), unnamed))

	for name, path := range map[string]string{"a plain file": plain, "one compressed file": oneFile, "a directory of one piece": onePiece} {
		t.Run(name, func(t *testing.T) {
			logger := &recordingLogger{}

			layout, taken, err := countSeedLayoutParallel(context.Background(), logger, path, "")
			require.NoError(t, err)
			require.False(t, taken)
			require.Nil(t, layout)

			got, err := countSeedLayout(context.Background(), logger, path)
			require.NoError(t, err)
			require.Equal(t, uint64(100), got.total())
			require.Empty(t, logger.warns)
			require.Empty(t, logger.infos)
		})
	}

	_, untaken, unnamedErr := countSeedLayoutParallel(context.Background(), ulogger.TestLogger{}, unnamed, "")
	require.NoError(t, unnamedErr)
	require.False(t, untaken, "a directory not named as a compressed set")

	// With one worker there is nothing to read side by side.
	pieces := writeSnapshotPieces(t, s.data, s.starts[50])
	countWorkers = 1
	_, taken, err := countSeedLayoutParallel(context.Background(), ulogger.TestLogger{}, pieces, "")
	require.NoError(t, err)
	require.False(t, taken)

	// A tip above the most is left to the count in one pass, which refuses it, without a warning.
	countWorkers = 3
	high := bytes.Clone(s.data)
	binary.LittleEndian.PutUint32(high[len(fileformat.NewHeader(fileformat.FileTypeUtxoSet).Bytes())+32:], maxSeedTipHeight+1)

	logger := &recordingLogger{}
	tall := writeSnapshotPieces(t, high, s.starts[50])

	layout, taken, err := countSeedLayoutParallel(context.Background(), logger, tall, "")
	require.NoError(t, err)
	require.False(t, taken)
	require.Nil(t, layout)
	require.Empty(t, logger.infos, "nothing was counted")

	_, err = countSeedLayout(context.Background(), logger, tall)
	require.ErrorContains(t, err, "names tip height")
	require.Empty(t, logger.warns)

	// So many pieces for the tip that a counter for each would hold more than countCounterBytesMax: the
	// one pass, with one counter, counts them, without a warning.
	var cuts []int
	for record := 5; record < 65; record += 5 {
		cuts = append(cuts, s.starts[record])
	}

	atMostTip := bytes.Clone(s.data)
	binary.LittleEndian.PutUint32(atMostTip[len(fileformat.NewHeader(fileformat.FileTypeUtxoSet).Bytes())+32:], maxSeedTipHeight)

	logger = &recordingLogger{}
	many := writeSnapshotPieces(t, atMostTip, cuts...)

	layout, taken, err = countSeedLayoutParallel(context.Background(), logger, many, "")
	require.NoError(t, err)
	require.False(t, taken)
	require.Nil(t, layout)

	got, err := countSeedLayout(context.Background(), logger, many)
	require.NoError(t, err)
	require.Equal(t, uint64(100), got.total())
	require.Empty(t, logger.warns)
	require.Empty(t, logger.infos)

	// The limit itself is met: four pieces of a tip of 200 hold 4 x 5 x 201 bytes.
	defer func(limit uint64) { countCounterBytesMax = limit }(countCounterBytesMax)

	four := writeSnapshotPieces(t, s.data, s.starts[20], s.starts[40], s.starts[60])

	countCounterBytesMax = 4 * 5 * 201
	_, taken, err = countSeedLayoutParallel(context.Background(), ulogger.TestLogger{}, four, "")
	require.NoError(t, err)
	require.True(t, taken)

	countCounterBytesMax--
	_, taken, err = countSeedLayoutParallel(context.Background(), ulogger.TestLogger{}, four, "")
	require.NoError(t, err)
	require.False(t, taken)
}

// What the count in one pass refuses, the count in pieces refuses with the same error: the side-by-side
// count gives way, for the reason its own error gives, and the one pass finds the fault.
func TestCountSeedLayoutParallelRefusesWhatSerialRefuses(t *testing.T) {
	withCountWorkers(t, 3)

	s := newPieceSnapshot(t, pieceSnapshotRecords(600))
	cuts := func(s *pieceSnapshot) []int {
		return []int{s.starts[150] + 17, s.starts[300] + 17, s.starts[450] + 17}
	}

	withRecords := func(change func(records []*utxopersister.UTXOWrapper)) string {
		records := pieceSnapshotRecords(600)
		change(records)
		snapshot := newPieceSnapshot(t, records)

		return writeSnapshotPieces(t, snapshot.data, cuts(snapshot)...)
	}

	piece := func(dir string, i int) string { return filepath.Join(dir, fmt.Sprintf("piece_%04d.zst", i)) }

	// A second coinbase at height 190, where the other of the pair is a record the cut runs through.
	coinbaseAt := func(record int) func(records []*utxopersister.UTXOWrapper) {
		return func(records []*utxopersister.UTXOWrapper) {
			records[record].Coinbase, records[record].Height = true, 190
		}
	}

	cases := []struct {
		name   string
		build  func() string
		reason string
	}{
		{"a damaged piece", func() string {
			dir := writeSnapshotPieces(t, s.data, cuts(s)...)
			damaged, err := os.ReadFile(piece(dir, 2))
			require.NoError(t, err)

			for i := len(damaged) / 2; i < len(damaged)/2+16; i++ {
				damaged[i] ^= 0xFF
			}

			require.NoError(t, os.WriteFile(piece(dir, 2), damaged, 0o600))

			return dir
		}, "reading the"},
		{"a missing middle piece", func() string {
			dir := writeSnapshotPieces(t, s.data, cuts(s)...)
			require.NoError(t, os.Remove(piece(dir, 1)))

			return dir
		}, "the footer says"},
		{"a truncated last piece", func() string {
			dir := writeSnapshotPieces(t, s.data, cuts(s)...)
			last, err := os.ReadFile(piece(dir, 3))
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(piece(dir, 3), last[:len(last)/2], 0o600))

			return dir
		}, "reading the"},
		{"a wrong footer", func() string {
			data := bytes.Clone(s.data)
			binary.LittleEndian.PutUint64(data[len(data)-16:], uint64(len(s.records))+1)

			return writeSnapshotPieces(t, data, cuts(s)...)
		}, "the footer says"},
		{"a wrong footer UTXO count", func() string {
			data := bytes.Clone(s.data)
			binary.LittleEndian.PutUint64(data[len(data)-8:], binary.LittleEndian.Uint64(data[len(data)-8:])+1)

			return writeSnapshotPieces(t, data, cuts(s)...)
		}, "the footer says"},
		{"a last record cut short", func() string {
			return writeSnapshotPieces(t, s.data[:len(s.data)-utxopersister.FooterSize-5], cuts(s)...)
		}, "the set ends inside the script of a record"},
		// With no sidecar only the decoder's end shows this damage, in the last piece.
		{"a next frame header cut short after the last piece's data", func() string {
			dir := writeSnapshotPieces(t, s.data, cuts(s)...)
			last, err := os.ReadFile(piece(dir, 3))
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(piece(dir, 3), append(last, 0x28, 0xb5, 0x2f, 0xfd), 0o600))

			return dir
		}, "reading the"},
		{"a footer cut short", func() string {
			return writeSnapshotPieces(t, s.data[:len(s.data)-5], cuts(s)...)
		}, "the set ends inside the txid of a record"},
		{"a footer of 16 bytes less 16 bytes of footer", func() string {
			return writeSnapshotPieces(t, s.data[:len(s.data)-utxopersister.FooterSize], cuts(s)...)
		}, "the records ended without a footer"},
		{"a last record cut in its txid", func() string {
			return writeSnapshotPieces(t, s.data[:s.starts[599]+20], cuts(s)...)
		}, "the set ends inside the txid of a record"},
		{"a last record cut in its height and outputs", func() string {
			return writeSnapshotPieces(t, s.data[:s.starts[599]+34], cuts(s)...)
		}, "the set ends inside the height and number of outputs of a record"},
		{"a last record cut in an output", func() string {
			return writeSnapshotPieces(t, s.data[:s.starts[599]+recordHeaderBytes+5], cuts(s)...)
		}, "the set ends inside the output of a record"},
		{"a last record cut leaving 16 bytes, which a footer is", func() string {
			return writeSnapshotPieces(t, s.data[:s.starts[599]+utxopersister.FooterSize], cuts(s)...)
		}, "the footer says"},
		{"a height above the tip", func() string {
			return withRecords(func(records []*utxopersister.UTXOWrapper) { records[400].Height = 250 })
		}, "above the tip"},
		{"a height above the tip after the first records of a piece", func() string {
			records := pieceSnapshotRecords(600)
			records[220].Height = 250
			snapshot := newPieceSnapshot(t, records)

			return writeSnapshotPieces(t, snapshot.data, snapshot.starts[200], snapshot.starts[300]+17, snapshot.starts[450]+17)
		}, "above the tip"},
		{"two coinbases at one height in different pieces", func() string {
			return withRecords(func(records []*utxopersister.UTXOWrapper) { coinbaseAt(100)(records); coinbaseAt(400)(records) })
		}, "a second coinbase at height 190"},
		{"two coinbases at one height, one of them cut through", func() string {
			return withRecords(func(records []*utxopersister.UTXOWrapper) { coinbaseAt(150)(records); coinbaseAt(400)(records) })
		}, "a second coinbase at height 190, in another piece"},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			path := c.build()
			ctx := context.Background()

			_, wantErr := countSeedLayoutSerial(ctx, path, "")
			require.Error(t, wantErr)

			_, taken, parErr := countSeedLayoutParallel(ctx, ulogger.TestLogger{}, path, "")
			require.False(t, taken)
			require.ErrorContains(t, parErr, c.reason)
			require.NotEqual(t, wantErr.Error(), parErr.Error(), "the side-by-side count words its own reasons")

			logger := &recordingLogger{}
			_, gotErr := countSeedLayout(ctx, logger, path)
			require.Error(t, gotErr)
			require.Equal(t, wantErr.Error(), gotErr.Error())
			require.Len(t, logger.warns, 1)
		})
	}
}

// A piece whose zstd frame is cut short or damaged is a fault of the bytes read, not the end of a piece
// and not a start that failed: countPiece returns it as an error, for a piece with or without a start found.
func TestCountPieceRefusesAPieceItCannotReadToItsEnd(t *testing.T) {
	rng := rand.New(rand.NewSource(20261221)) //nolint:gosec // a fixed test sequence
	records := pieceSnapshotRecords(300)

	// Scripts of random bytes, so that each piece holds many blocks and a cut or a flip falls in one,
	// the second past the first megabyte the second piece's start is looked for in.
	for _, record := range []int{50, 200} {
		script := make([]byte, 4<<20)
		_, err := rng.Read(script)
		require.NoError(t, err)

		records[record].UTXOs[0].Script = script
	}

	s := newPieceSnapshot(t, records)
	cut := s.starts[150] + 17
	dir := writeSnapshotPieces(t, s.data, cut)
	pieces := mustPieces(t, dir)

	dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
	require.NoError(t, err)

	defer dec.Close()

	tip, err := readPieceTip(pieces[0])
	require.NoError(t, err)

	damage := func(compressed []byte) []byte {
		flipped := bytes.Clone(compressed)
		for i := len(flipped) / 2; i < len(flipped)/2+16; i++ {
			flipped[i] ^= 0xFF
		}

		return flipped
	}

	cases := []struct {
		name  string
		index int
		data  func(compressed []byte) []byte
		err   string
	}{
		{"a first piece that ends cleanly", 0, func(c []byte) []byte { return c }, ""},
		{"a first piece with a truncated frame", 0, func(c []byte) []byte { return c[:len(c)/2] }, "reading the records"},
		{"a first piece with a damaged frame", 0, damage, "reading the records"},
		{"a second piece that ends cleanly", 1, func(c []byte) []byte { return c }, ""},
		{"a second piece with a truncated frame", 1, func(c []byte) []byte { return c[:len(c)/2] }, "reading the"},
		{"a second piece with a damaged frame", 1, damage, "reading the"},
		{"a second piece cut short in its first megabyte", 1, func(c []byte) []byte { return c[:100] }, "reading the start of the piece"},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			compressed, err := os.ReadFile(pieces[c.index])
			require.NoError(t, err)

			path := filepath.Join(t.TempDir(), "piece.zst")
			require.NoError(t, os.WriteFile(path, c.data(compressed), 0o600))

			set := slices.Clone(pieces)
			set[c.index] = path

			worker := &countWorker{dec: dec, reader: bufio.NewReaderSize(nil, countReadBuffer), tipHeight: tip}
			result, err := worker.countPiece(context.Background(), set, c.index)

			if c.err != "" {
				var streamErr *countStreamError

				require.ErrorContains(t, err, c.err)
				require.ErrorAs(t, err, &streamErr)
				require.Nil(t, result.counter)

				return
			}

			require.NoError(t, err)
			require.NotNil(t, result.counter)

			if c.index == 0 {
				// The record the cut runs through ends in the second piece, where the next starts.
				require.Equal(t, walkEnd{piece: 1, offset: int64(s.starts[151] - cut)}, result.end)

				return
			}

			// Record 151 has no output, so the first start found is that of record 152.
			require.Equal(t, int64(s.starts[152]-cut), result.start)
			require.True(t, result.end.ended)
			require.Len(t, result.end.footer, utxopersister.FooterSize)
		})
	}
}

// A cancelled count returns the context's error and leaves no goroutine, and so does one a piece
// stops, which the other workers must stop for.
func TestCountSeedLayoutParallelStops(t *testing.T) {
	withCountWorkers(t, 4)

	s := newPieceSnapshot(t, pieceSnapshotRecords(600))
	path := writeSnapshotPieces(t, s.data, s.starts[100]+17, s.starts[200]+17, s.starts[300]+17, s.starts[400]+17, s.starts[500]+17)

	damaged := writeSnapshotPieces(t, s.data, s.starts[100]+17, s.starts[200]+17, s.starts[300]+17, s.starts[400]+17, s.starts[500]+17)
	piece, err := os.ReadFile(filepath.Join(damaged, "piece_0002.zst"))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(damaged, "piece_0002.zst"), piece[:len(piece)/2], 0o600))

	goroutines := runtime.NumGoroutine()
	requireNoneLeft := func() {
		t.Helper()

		// Polled here, not through require.Eventually, which runs its condition on goroutines of its own.
		for deadline := time.Now().Add(5 * time.Second); runtime.NumGoroutine() > goroutines; time.Sleep(10 * time.Millisecond) {
			if time.Now().After(deadline) {
				buf := make([]byte, 1<<20)
				require.Failf(t, "a goroutine outlived the count", "%d goroutines, %d before:\n%s", runtime.NumGoroutine(), goroutines, buf[:runtime.Stack(buf, true)])
			}
		}
	}

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()

	_, taken, err := countSeedLayoutParallel(cancelled, ulogger.TestLogger{}, path, "")
	require.False(t, taken)
	require.ErrorIs(t, err, context.Canceled)

	logger := &recordingLogger{}
	_, err = countSeedLayout(cancelled, logger, path)
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, logger.warns, "a cancelled count does not fall back")
	requireNoneLeft()

	// With a sidecar, the hash beside the count stops with it.
	sum := setSHA256(t, path)

	_, taken, err = countSeedLayoutParallel(cancelled, ulogger.TestLogger{}, path, sum)
	require.False(t, taken)
	require.ErrorIs(t, err, context.Canceled)

	_, err = countSeedLayoutWithChecksum(cancelled, logger, path, sum)
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, logger.warns, "a cancelled count does not fall back")

	for range 20 {
		running, stop := context.WithCancel(context.Background())
		timer := time.AfterFunc(time.Millisecond, stop)
		_, taken, err = countSeedLayoutParallel(running, ulogger.TestLogger{}, path, sum)

		if err != nil {
			require.False(t, taken, "a hash that was cancelled says nothing of the set")
			require.ErrorIs(t, err, context.Canceled)
		}

		timer.Stop()
		stop()
	}

	requireNoneLeft()

	// The hash beside the count is waited for on every way out. Here it ends 100 ms after its context is
	// cancelled, or after the count's answer, so a call that returned without waiting would show it.
	var returned atomic.Bool

	defer func(verify func(context.Context, string, string) (*utxoSetTip, error)) { verifySetBesideCount = verify }(verifySetBesideCount)

	verifySetBesideCount = func(ctx context.Context, _, _ string) (*utxoSetTip, error) {
		defer returned.Store(true)

		select {
		case <-ctx.Done():
		case <-time.After(100 * time.Millisecond):
		}

		time.Sleep(100 * time.Millisecond)

		return nil, nil //nolint:nilnil // a check that found nothing wrong
	}

	for name, set := range map[string]string{"a count that fails": damaged, "a count that answers": path} {
		returned.Store(false)

		_, _, _ = countSeedLayoutParallel(context.Background(), ulogger.TestLogger{}, set, sum)
		require.True(t, returned.Load(), "the call returned before the hash ended after %s", name)
	}

	// A hash the caller's cancellation stops after the count has answered says nothing of the set.
	verifySetBesideCount = func(ctx context.Context, _, _ string) (*utxoSetTip, error) {
		<-ctx.Done()

		return nil, ctx.Err()
	}

	var (
		counted  = &recordingLogger{}
		finished = make(chan struct{})
		gotTaken bool
		gotErr   error
	)

	running, stopRunning := context.WithCancel(context.Background())
	defer stopRunning()

	go func() {
		defer close(finished)

		_, gotTaken, gotErr = countSeedLayoutParallel(running, counted, path, sum)
	}()

	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(time.Millisecond) {
		counted.mu.Lock()
		answered := len(counted.infos) > 0
		counted.mu.Unlock()

		if answered {
			break
		}

		require.True(t, time.Now().Before(deadline), "the count did not answer")
	}

	stopRunning()
	<-finished
	require.False(t, gotTaken)
	require.ErrorIs(t, gotErr, context.Canceled)

	// A count cancelled while the workers run.
	for range 20 {
		running, stop := context.WithCancel(context.Background())
		timer := time.AfterFunc(time.Millisecond, stop)
		_, _, _, err = countSeedPieces(running, mustPieces(t, path), 200, 4)

		if err != nil {
			require.ErrorIs(t, err, context.Canceled)
		}

		timer.Stop()
		stop()
	}

	requireNoneLeft()

	// A context cancelled before the workers start is no success: no piece was counted.
	_, _, _, err = countSeedPieces(cancelled, mustPieces(t, path), 200, 4)
	require.ErrorIs(t, err, context.Canceled)

	_, taken, err = countSeedLayoutParallel(context.Background(), ulogger.TestLogger{}, damaged, "")
	require.False(t, taken)
	require.Error(t, err)
	requireNoneLeft()
}

func mustPieces(t *testing.T, path string) []string {
	t.Helper()

	pieces, err := utxoSetPieces(path)
	require.NoError(t, err)

	return pieces
}
