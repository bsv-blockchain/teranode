package lanereader

import (
	"context"
	"fmt"
	"net/url"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/settings"
	blockchainstore "github.com/bsv-blockchain/teranode/stores/blockchain"
	blockchainsql "github.com/bsv-blockchain/teranode/stores/blockchain/sql"
	"github.com/bsv-blockchain/teranode/test/utils/postgres"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// testFoldDepth is the fold depth most reader tests run at: the lane depth at mainnet's coinbase
// maturity with a retention at or below it.
const testFoldDepth uint32 = 100

const coinbaseHex = "01000000010000000000000000000000000000000000000000000000000000000000000000ffffffff17030100002f6d312d65752f29c267ffea1adb87f33b398fffffffff03ac505763000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88acaa505763000000001976a9143c22b6d9ba7b50b6d6e615c69d11ecb2ba3db14588acaa505763000000001976a914b7177c7deb43f3869eabc25cfd9f618215f34d5588ac00000000"

// engineTimeout bounds each engine's case, store setup included.
const engineTimeout = 5 * time.Minute

// engines runs fn against a real SQLite blockchain store and a real Postgres one in a container.
// A case still running after engineTimeout panics the test binary with the case's name, so a
// hung store call fails by name.
func engines(t *testing.T, fn func(t *testing.T, store blockchainstore.Store)) {
	enginesWith(t, test.CreateBaseTestSettings(t), fn)
}

// enginesWith is engines with the stores' settings tSettings.
func enginesWith(t *testing.T, tSettings *settings.Settings, fn func(t *testing.T, store blockchainstore.Store)) {
	for _, engine := range []string{"sqlite", "postgres"} {
		t.Run(engine, func(t *testing.T) {
			name := t.Name()
			timer := time.AfterFunc(engineTimeout, func() { panic(name + " ran past " + engineTimeout.String()) })

			defer timer.Stop()

			fn(t, newStoreWith(t, engine, tSettings))
		})
	}
}

func newStore(t *testing.T, engine string) blockchainstore.Store {
	t.Helper()

	return newStoreWith(t, engine, test.CreateBaseTestSettings(t))
}

func newStoreWith(t *testing.T, engine string, tSettings *settings.Settings) blockchainstore.Store {
	t.Helper()

	storeURL := "sqlitememory:///"

	if engine == "postgres" {
		connStr, teardown, err := postgres.SetupTestPostgresContainer()
		if err != nil {
			t.Skipf("PostgreSQL container not available: %v", err)
		}

		t.Cleanup(func() { _ = teardown() })

		storeURL = connStr
	}

	u, err := url.Parse(storeURL)
	require.NoError(t, err)

	s, err := blockchainsql.New(ulogger.TestLogger{}, u, tSettings)
	require.NoError(t, err)

	t.Cleanup(func() { _ = s.Close(context.Background()) })

	return s
}

// chain stores blocks for a test.
type chain struct {
	t       *testing.T
	store   blockchainstore.Store
	nonce   uint32
	genesis *model.BlockHeader
}

func newChain(t *testing.T, store blockchainstore.Store) *chain {
	header, _, err := store.GetBestBlockHeader(context.Background())
	require.NoError(t, err)

	return &chain{t: t, store: store, nonce: 1_000, genesis: header}
}

// stored is a block a test stored.
type stored struct {
	hash   chainhash.Hash
	id     uint32
	height uint32
}

// add stores a block on parent (genesis when nil) with rows. It holds a transaction besides its
// coinbase, so with no rows it stands for a block quick validation took.
func (c *chain) add(parent *stored, rows ...[]lane.MapRow) *stored {
	c.t.Helper()

	return c.addBlock(parent, 2, rows...)
}

// addCoinbaseOnly stores a block of only its coinbase on parent, as from before the coinbase lane:
// no rows, and its mined step finished.
func (c *chain) addCoinbaseOnly(parent *stored) *stored {
	c.t.Helper()

	b := c.addBlock(parent, 1)
	require.NoError(c.t, c.store.SetBlockMinedSet(context.Background(), &b.hash, nil))

	return b
}

func (c *chain) addBlock(parent *stored, txCount uint64, rows ...[]lane.MapRow) *stored {
	c.t.Helper()

	coinbase, err := bt.NewTxFromString(coinbaseHex)
	require.NoError(c.t, err)

	bits, err := model.NewNBitFromString("207fffff")
	require.NoError(c.t, err)

	prev, height := c.genesis.Hash(), uint32(1)
	if parent != nil {
		prev, height = &parent.hash, parent.height+1
	}

	c.nonce++

	blk := &model.Block{
		Header: &model.BlockHeader{
			Version:        1,
			Timestamp:      1729259727 + c.nonce,
			Nonce:          c.nonce,
			HashPrevBlock:  prev,
			HashMerkleRoot: &chainhash.Hash{},
			Bits:           *bits,
		},
		Height:           height,
		CoinbaseTx:       coinbase,
		TransactionCount: txCount,
	}

	var all []lane.MapRow
	for _, r := range rows {
		all = append(all, r...)
	}

	id, h, err := c.store.StoreBlock(context.Background(), blk, "")
	require.NoError(c.t, err)

	if len(all) > 0 {
		require.NoError(c.t, c.store.InsertLaneMapRows(context.Background(), uint32(id), all)) //nolint:gosec // test block IDs are small
	}

	return &stored{hash: *blk.Hash(), id: uint32(id), height: h} //nolint:gosec // test block IDs are small
}

// mined stores a block on parent with rows and finishes its mined step.
func (c *chain) mined(parent *stored, rows ...[]lane.MapRow) *stored {
	c.t.Helper()

	b := c.add(parent, rows...)
	require.NoError(c.t, c.store.SetBlockMinedSet(context.Background(), &b.hash, nil))

	return b
}

// minedLine stores n mined blocks without rows on parent and returns the last.
func (c *chain) minedLine(parent *stored, n int) *stored {
	for range n {
		parent = c.mined(parent)
	}

	return parent
}

// line stores n blocks on parent without rows and returns the last.
func (c *chain) line(parent *stored, n int) *stored {
	for range n {
		parent = c.add(parent)
	}

	return parent
}

func takes(t *testing.T, laneNum uint8, positions ...uint64) []lane.MapRow {
	t.Helper()

	bm := roaring64.New()
	bm.AddMany(positions)

	rows, err := lane.BuildMapRows(laneNum, bm)
	require.NoError(t, err)

	return rows
}

// seedFloor stores at anchor a floor of lane 0 that settles nothing, so a reader built on that
// chain starts from a stored floor and walks down only to it, not to genesis.
func seedFloor(t *testing.T, store blockchainstore.Store, anchor *stored) {
	t.Helper()

	require.NoError(t, store.InsertLaneFloors(context.Background(), anchor.id, 0, []lane.Floor{{Lane: 0, Position: 1}}))
}

// follow runs one follower step and requires it to reach the best block.
func follow(t *testing.T, r *Reader) {
	t.Helper()

	header, _, err := r.source.GetBestBlockHeader(context.Background())
	require.NoError(t, err)

	tip, err := r.step(context.Background(), chainhash.Hash{})
	require.NoError(t, err)
	require.Equal(t, *header.Hash(), tip)
}

func answers(reader, kind string, via lane.Via) float64 {
	initMetrics()

	return testutil.ToFloat64(answerCounters[reader][kind][via])
}

// requireCounted runs fn and requires it to count exactly one answer, of kind via via.
func requireCounted(t *testing.T, reader, kind string, via lane.Via, fn func()) {
	t.Helper()

	before := answers(reader, kind, via)

	total := func() float64 {
		var sum float64

		for _, k := range kinds {
			for _, v := range []lane.Via{lane.ViaNone, lane.ViaRow, lane.ViaFloor, lane.ViaUnread} {
				sum += answers(reader, k, v)
			}
		}

		return sum
	}

	all := total()

	fn()

	require.Equal(t, before+1, answers(reader, kind, via), "reader %s kind %s via %s", reader, kind, via)
	require.Equal(t, all+1, total(), "exactly one answer counted")
}

// failingSource fails the test on any call.
type failingSource struct{ t *testing.T }

func (f failingSource) GetBestBlockHeader(context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	f.t.Error("GetBestBlockHeader called at off")

	return nil, nil, nil
}

func (f failingSource) GetBlockHeaders(context.Context, *chainhash.Hash, uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	f.t.Error("GetBlockHeaders called at off")

	return nil, nil, nil
}

func (f failingSource) GetBlockHeader(context.Context, *chainhash.Hash) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	f.t.Error("GetBlockHeader called at off")

	return nil, nil, nil
}

func (f failingSource) LaneMapRows(context.Context, uint32) ([]lane.MapRow, error) {
	f.t.Error("LaneMapRows called at off")

	return nil, nil
}

func (f failingSource) GetBlockByID(context.Context, uint64) (*model.Block, error) {
	f.t.Error("GetBlockByID called at off")

	return nil, nil
}

func (f failingSource) CheckBlockIsAncestorOfBlock(context.Context, []uint32, *chainhash.Hash) (bool, error) {
	f.t.Error("CheckBlockIsAncestorOfBlock called at off")

	return false, nil
}

func (f failingSource) LaneMapRowsEndingAbove(context.Context, uint8, uint64, uint32) ([]lane.BlockMapRow, error) {
	f.t.Error("LaneMapRowsEndingAbove called at off")

	return nil, nil
}

func (f failingSource) LaneHasRowsAtOrBelow(context.Context, uint8, uint32) (bool, error) {
	f.t.Error("LaneHasRowsAtOrBelow called at off")

	return false, nil
}

func (f failingSource) LaneFloorAnchors(context.Context, uint32) ([]lane.FloorAnchor, error) {
	f.t.Error("LaneFloorAnchors called at off")

	return nil, nil
}

func (f failingSource) LaneMapRowsEndingAboveFloors(context.Context, []lane.RowsAbove) ([]lane.BlockMapRow, error) {
	f.t.Error("LaneMapRowsEndingAboveFloors called at off")

	return nil, nil
}

func (f failingSource) NewestLaneFloors(context.Context, uint32) ([]lane.StoredFloor, error) {
	f.t.Error("NewestLaneFloors called at off")

	return nil, nil
}

func (f failingSource) LaneFloor(context.Context, uint8, uint32) (*lane.StoredFloor, error) {
	f.t.Error("LaneFloor called at off")

	return nil, nil
}

// At off there is no Reader: nothing is read, no goroutine runs, and every method does nothing.
func TestReaderAtOffDoesNothing(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	require.False(t, tSettings.UtxoStore.LaneMigration.Stamps())

	goroutines := runtime.NumGoroutine()

	r := Start(t.Context(), ulogger.TestLogger{}, tSettings, failingSource{t: t})
	require.Nil(t, r)
	require.Nil(t, Current())

	time.Sleep(50 * time.Millisecond)
	require.LessOrEqual(t, runtime.NumGoroutine(), goroutines)

	require.Nil(t, r.Snapshot())
	require.Nil(t, r.MainView())
	require.Nil(t, r.BlockParents(t.Context(), chainhash.Hash{}))

	_, ok := prepareView(r, t.Context(), chainhash.Hash{})
	require.False(t, ok)

	initMetrics()

	total := func() float64 {
		var sum float64

		for _, reader := range readers {
			for _, k := range kinds {
				for _, v := range []lane.Via{lane.ViaNone, lane.ViaRow, lane.ViaFloor, lane.ViaUnread} {
					sum += answers(reader, k, v)
				}
			}
		}

		return sum
	}

	before := total()

	r.BlockParents(t.Context(), chainhash.Hash{}).ObserveParent(chainhash.Hash{}, lane.Pack(1, 1), []uint32{1}, false)
	r.CompareHeight(ReaderValidator, chainhash.Hash{}, lane.Pack(1, 1), true, 1)
	r.CompareBlocks(ReaderBlockParent, nil, chainhash.Hash{}, lane.Pack(1, 1), []uint32{1})
	r.compareDuplicates(nil, KindNotReady, chainhash.Hash{}, 1, false)
	r.ShadowDuplicates(t.Context(), chainhash.Hash{}, 1, false)

	require.Equal(t, before, total(), "a nil reader counts nothing")
}

// Each kind of comparison is counted once, under its reader and what answered.
func TestReaderCountsEachKind(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newChain(t, store)

		// b1 takes lane 3's 1 to 10; b2 takes 11 to 20 but not 15; b3 has no rows.
		b1 := c.add(nil, takes(t, 3, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10))
		b2 := c.add(b1, takes(t, 3, 11, 12, 13, 14, 16, 17, 18, 19, 20))
		b3 := c.add(b2)
		// b4 holds only its coinbase and was mined before the coinbase lane, so it has no row.
		b4 := c.addCoinbaseOnly(b3)

		r := newReader(ulogger.TestLogger{}, store, 100)

		requireCounted(t, ReaderValidator, KindNotReady, lane.ViaNone, func() {
			r.CompareHeight(ReaderValidator, chainhash.Hash{}, lane.Pack(3, 5), true, b1.height)
		})

		follow(t, r)

		h := chainhash.Hash{1}

		// The validator's form: today mined at a height, or not.
		cases := []struct {
			kind        string
			via         lane.Via
			pos         uint64
			todayMined  bool
			todayHeight uint32
		}{
			{KindAgree, lane.ViaRow, lane.Pack(3, 5), true, b1.height},
			{KindAgree, lane.ViaNone, lane.Pack(3, 15), false, 0},
			{KindLanesOnly, lane.ViaRow, lane.Pack(3, 5), false, 0},
			{KindTodayOnly, lane.ViaNone, lane.Pack(3, 15), true, b2.height},
			{KindDifferentBlock, lane.ViaRow, lane.Pack(3, 5), true, b2.height},
			{KindNoPosition, lane.ViaNone, 0, true, b1.height},
			{KindNoRows, lane.ViaNone, lane.Pack(3, 99), true, b3.height},
			{KindNotLoaded, lane.ViaNone, lane.Pack(3, 99), true, 5_000},
		}

		for _, tc := range cases {
			requireCounted(t, ReaderValidator, tc.kind, tc.via, func() {
				r.CompareHeight(ReaderValidator, h, tc.pos, tc.todayMined, tc.todayHeight)
			})
		}

		// The block-list form, on the main chain.
		v := r.MainView()
		listCases := []struct {
			kind  string
			via   lane.Via
			pos   uint64
			today []uint32
		}{
			{KindAgree, lane.ViaRow, lane.Pack(3, 5), []uint32{b1.id}},
			{KindAgree, lane.ViaNone, lane.Pack(3, 15), nil},
			{KindLanesOnly, lane.ViaRow, lane.Pack(3, 5), nil},
			{KindTodayOnly, lane.ViaNone, lane.Pack(3, 15), []uint32{b2.id}},
			{KindDifferentBlock, lane.ViaRow, lane.Pack(3, 5), []uint32{b2.id}},
			{KindNoPosition, lane.ViaNone, 0, []uint32{b1.id}},
			{KindNoRows, lane.ViaNone, lane.Pack(3, 99), []uint32{b3.id}},
			{KindNotLoaded, lane.ViaNone, lane.Pack(3, 99), []uint32{b3.id + 1_000}},
			// Two blocks on the chain: the row's block first or second still agrees, and the
			// first block decides no_rows.
			{KindAgree, lane.ViaRow, lane.Pack(3, 5), []uint32{b1.id, b2.id}},
			{KindAgree, lane.ViaRow, lane.Pack(3, 5), []uint32{b2.id, b1.id}},
			{KindNoRows, lane.ViaNone, lane.Pack(3, 99), []uint32{b3.id, b2.id}},
			{KindTodayOnly, lane.ViaNone, lane.Pack(3, 99), []uint32{b2.id, b3.id}},
			// A block of only its coinbase from before the coinbase lane has complete rows, so a
			// position no row takes is judged, not no_rows.
			{KindTodayOnly, lane.ViaNone, lane.Pack(3, 99), []uint32{b4.id}},
		}

		for _, tc := range listCases {
			requireCounted(t, ReaderSubtreeAlreadyMined, tc.kind, tc.via, func() {
				r.CompareBlocks(ReaderSubtreeAlreadyMined, v, h, tc.pos, tc.today)
			})
		}

		requireCounted(t, ReaderBlockParent, KindNotReady, lane.ViaNone, func() {
			r.CompareBlocks(ReaderBlockParent, nil, h, lane.Pack(3, 5), []uint32{b1.id})
		})
	})
}

// A block loaded with no rows before its mined step is read again after a poll finds the best block
// mined, until it takes the rows its mined step inserted or a minute passes; a coinbase-only block
// too. Blocks loaded mined or with rows are not read again.
func TestReaderReadsALateBlocksRowsOnceTheBestBlockIsMined(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		ctx := t.Context()
		c := newChain(t, store)

		b1 := c.add(nil, takes(t, 3, 1, 2))
		minedEmpty := c.add(b1)
		require.NoError(t, store.SetBlockMinedSet(ctx, &minedEmpty.hash, nil))

		late := c.add(minedEmpty)
		early := c.add(late)
		empty := c.add(early)
		coinbaseOnly := c.addBlock(empty, 1)

		source := &countingRows{Store: store, reads: map[uint32]int{}}
		r := newReader(ulogger.TestLogger{}, source, 100)
		h := chainhash.Hash{1}
		lateRows := testutil.ToFloat64(prometheusLaneReaderLateRows)

		loaded := time.Now()
		r.now = func() time.Time { return loaded }

		follow(t, r)
		r.rereadRows(ctx)
		require.Equal(t, 1, source.of(late.id), "not read again while the best block is not mined")

		requireCounted(t, ReaderValidator, KindNoRows, lane.ViaNone, func() {
			r.CompareHeight(ReaderValidator, h, lane.CoinbasePosition(coinbaseOnly.id), true, coinbaseOnly.height)
		})

		require.NoError(t, store.InsertLaneMapRows(ctx, late.id, takes(t, 3, 7, 8)))
		require.NoError(t, store.InsertLaneMapRows(ctx, coinbaseOnly.id, takes(t, lane.CoinbaseLane, uint64(coinbaseOnly.id))))
		require.NoError(t, store.SetBlockMinedSet(ctx, &coinbaseOnly.hash, nil))
		follow(t, r)

		source.failing.Store(true)
		r.rereadRows(ctx)
		source.failing.Store(false)
		require.Equal(t, 1, source.of(late.id), "a failed read is not counted")

		r.rereadRows(ctx)
		require.Equal(t, 2, source.of(late.id))
		require.Equal(t, 2, source.of(early.id))
		require.Equal(t, 2, source.of(coinbaseOnly.id))
		require.InDelta(t, lateRows+2, testutil.ToFloat64(prometheusLaneReaderLateRows), 0)
		requireCounted(t, ReaderValidator, KindAgree, lane.ViaRow, func() {
			r.CompareHeight(ReaderValidator, h, lane.Pack(3, 7), true, late.height)
		})
		requireCounted(t, ReaderValidator, KindAgree, lane.ViaRow, func() {
			r.CompareHeight(ReaderValidator, h, lane.CoinbasePosition(coinbaseOnly.id), true, coinbaseOnly.height)
		})

		// early was read before its own mined step inserted its rows, as a fork block's can be.
		require.NoError(t, store.InsertLaneMapRows(ctx, early.id, takes(t, 3, 30)))

		r.rereadRows(ctx)
		require.Equal(t, 3, source.of(early.id))
		requireCounted(t, ReaderValidator, KindAgree, lane.ViaRow, func() {
			r.CompareHeight(ReaderValidator, h, lane.Pack(3, 30), true, early.height)
		})

		// A block whose rows have not come is read again however long it takes, until a read finds its
		// mined step finished without rows.
		r.now = func() time.Time { return loaded.Add(time.Hour) }
		r.rereadRows(ctx)
		require.Equal(t, 4, source.of(empty.id), "no time limit")

		// A read during which the block's mined_set is cleared keeps it, also when the mined step
		// has run again by the second metadata read: it may have inserted rows after the row read.
		for i, remine := range []bool{false, true} {
			require.NoError(t, store.SetBlockMinedSet(ctx, &empty.hash, nil))

			r.source = &clearOnRowRead{Store: source, clear: empty, remine: remine}
			r.rereadRows(ctx)
			r.source = source
			require.Equal(t, 5+i, source.of(empty.id), "mined again during the read: %t", remine)
		}

		finished := testutil.ToFloat64(prometheusLaneReaderLoads.WithLabelValues("mined_without_rows"))
		ok := testutil.ToFloat64(prometheusLaneReaderLoads.WithLabelValues("ok"))

		require.NoError(t, store.SetBlockMinedSet(ctx, &empty.hash, nil))
		require.Equal(t, uint64(1), r.MainView().RowsPendingBelow(empty.height+1))
		r.rereadRows(ctx)
		require.Zero(t, r.MainView().RowsPendingBelow(empty.height+1), "published without a tip move, for a reload that waits on it")
		r.rereadRows(ctx)
		require.Equal(t, 7, source.of(empty.id), "dropped once its mined step finished without rows")
		require.InDelta(t, finished+1, testutil.ToFloat64(prometheusLaneReaderLoads.WithLabelValues("mined_without_rows")), 0)
		require.InDelta(t, ok+1, testutil.ToFloat64(prometheusLaneReaderLoads.WithLabelValues("ok")), 0, "the read that drops the block also counts ok")
		require.Equal(t, 3, source.of(early.id), "a block that took its rows is not read again")
		require.Equal(t, 2, source.of(late.id))
		require.Equal(t, 1, source.of(b1.id), "a block with rows is not read again")
		require.Equal(t, 2, source.of(minedEmpty.id), "a block loaded mined with no rows is read once more, then dropped")
		require.Equal(t, 2, source.of(coinbaseOnly.id))
		requireCounted(t, ReaderValidator, KindNoRows, lane.ViaNone, func() {
			r.CompareHeight(ReaderValidator, h, lane.Pack(3, 99), true, empty.height)
		})

		// At lanes the same holds: a late block's rows are read once the best block is mined.
		tail := c.add(coinbaseOnly)
		lanes := newReader(ulogger.TestLogger{}, source, 100)
		lanes.minedWriteStopped = true
		follow(t, lanes)

		tailReads := source.of(tail.id)
		lanes.rereadRows(ctx)
		require.Equal(t, tailReads, source.of(tail.id), "not read again while the best block is not mined")

		require.NoError(t, store.InsertLaneMapRows(ctx, tail.id, takes(t, 3, 200)))
		require.NoError(t, store.SetBlockMinedSet(ctx, &tail.hash, nil))
		follow(t, lanes)
		lanes.rereadRows(ctx)
		require.Equal(t, tailReads+1, source.of(tail.id))
		require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaRow, BlockID: tail.id, Height: tail.height}, lanes.MainView().Lookup(lane.Pack(3, 200)))
	})
}

// A block loaded as mined, whose mined_set is cleared while the reader reads its rows, is mined
// again and gets its rows: the reader waits for them and takes them, also when the block is mined
// again before the reader's second read of its mined_set, for a block of only its coinbase or more.
func TestReaderWaitsForTheRowOfABlockMinedAgainDuringItsLoad(t *testing.T) {
	for _, txCount := range []uint64{1, 2} {
		for _, mineAgain := range []bool{false, true} {
			t.Run(fmt.Sprintf("transactions=%d/mined again during the load=%t", txCount, mineAgain), func(t *testing.T) {
				engines(t, func(t *testing.T, store blockchainstore.Store) {
					waitsForTheRowOfABlockMinedAgain(t, store, txCount, mineAgain)
				})
			})
		}
	}
}

func waitsForTheRowOfABlockMinedAgain(t *testing.T, store blockchainstore.Store, txCount uint64, mineAgain bool) {
	ctx := t.Context()
	old := minedBelowAMinedTip(t, store, txCount)

	pos := lane.CoinbasePosition(old.id)
	row := takes(t, lane.CoinbaseLane, uint64(old.id))

	if txCount > 1 {
		pos, row = lane.Pack(3, 50), takes(t, 3, 50)
	}

	source := &clearOnRowRead{Store: store, clear: old}

	if mineAgain {
		source.mine = row
	}

	r := newReader(ulogger.TestLogger{}, source, 100)
	h := chainhash.Hash{1}

	follow(t, r)

	state, _ := r.Snapshot().Block(old.id)
	require.Equal(t, lane.BlockNoRows, state, "its mined_set was cleared during the load")

	if !mineAgain {
		require.NoError(t, store.InsertLaneMapRows(ctx, old.id, row))
		require.NoError(t, store.SetBlockMinedSet(ctx, &old.hash, nil))
	}

	r.rereadRows(ctx)
	requireCounted(t, ReaderValidator, KindAgree, lane.ViaRow, func() {
		r.CompareHeight(ReaderValidator, h, pos, true, old.height)
	})
}

// minedBelowAMinedTip stores a mined block of txCount transactions with no rows, below a mined tip.
func minedBelowAMinedTip(t *testing.T, store blockchainstore.Store, txCount uint64) *stored {
	t.Helper()

	c := newChain(t, store)
	old := c.addBlock(c.add(nil, takes(t, 3, 1)), txCount)
	require.NoError(t, store.SetBlockMinedSet(t.Context(), &old.hash, nil))

	tip := c.add(old, takes(t, 3, 2))
	require.NoError(t, store.SetBlockMinedSet(t.Context(), &tip.hash, nil))

	return old
}

// A load that cannot read a coinbase-only block's mined_set before or after its rows fails, so the
// block is not taken as complete on a mined_set it never saw.
func TestReaderFailsALoadThatCannotReadACoinbaseOnlyBlocksMinedSet(t *testing.T) {
	for _, c := range []struct {
		name    string
		failOn  int
		nilMeta bool
	}{
		{name: "before its rows", failOn: 1},
		{name: "after its rows", failOn: 2},
		{name: "no metadata", failOn: 1, nilMeta: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			engines(t, func(t *testing.T, store blockchainstore.Store) {
				ctx := t.Context()
				old := coinbaseOnlyBelowAMinedTip(t, store)

				r := newReader(ulogger.TestLogger{}, &failMetaRead{Store: store, hash: old.hash, failOn: c.failOn, nilMeta: c.nilMeta}, 100)

				_, err := r.step(ctx, chainhash.Hash{})
				require.Error(t, err)
			})
		})
	}
}

// coinbaseOnlyBelowAMinedTip stores a block with rows, a block of only its coinbase from before the
// coinbase lane on it, and a mined tip on that, and returns the coinbase-only block.
func coinbaseOnlyBelowAMinedTip(t *testing.T, store blockchainstore.Store) *stored {
	t.Helper()

	return minedBelowAMinedTip(t, store, 1)
}

// failMetaRead fails the failOn-th GetBlockHeader of block hash, or answers it with no metadata.
type failMetaRead struct {
	blockchainstore.Store
	hash    chainhash.Hash
	failOn  int
	nilMeta bool
	calls   int
}

func (f *failMetaRead) GetBlockHeader(ctx context.Context, hash *chainhash.Hash) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	if *hash == f.hash {
		if f.calls++; f.calls == f.failOn {
			if f.nilMeta {
				return nil, nil, nil
			}

			return nil, nil, errors.NewStorageError("metadata read failed")
		}
	}

	return f.Store.GetBlockHeader(ctx, hash)
}

// clearOnRowRead clears the mined_set of block clear when the reader reads its rows, after taking
// the rows; with mine set it then stores those rows and sets mined_set again, as a mined step would,
// and with remine set it sets mined_set again with no rows.
type clearOnRowRead struct {
	blockchainstore.Store
	clear  *stored
	mine   []lane.MapRow
	remine bool
}

func (c *clearOnRowRead) LaneMapRows(ctx context.Context, id uint32) ([]lane.MapRow, error) {
	rows, err := c.Store.LaneMapRows(ctx, id)
	if err != nil || id != c.clear.id {
		return rows, err
	}

	if err = c.Store.ClearBlockMinedSet(ctx, &c.clear.hash); err != nil {
		return nil, err
	}

	if c.mine != nil {
		if err = c.Store.InsertLaneMapRows(ctx, id, c.mine); err != nil {
			return nil, err
		}
	}

	if c.mine != nil || c.remine {
		if err = c.Store.SetBlockMinedSet(ctx, &c.clear.hash, nil); err != nil {
			return nil, err
		}
	}

	return rows, nil
}

// countingRows counts each block's successful row reads, and fails every read while failing is set.
type countingRows struct {
	blockchainstore.Store
	mu      sync.Mutex
	reads   map[uint32]int
	failing atomic.Bool
}

func (c *countingRows) LaneMapRows(ctx context.Context, id uint32) ([]lane.MapRow, error) {
	if c.failing.Load() {
		return nil, errors.NewServiceError("rows read failed")
	}

	c.mu.Lock()
	c.reads[id]++
	c.mu.Unlock()

	return c.Store.LaneMapRows(ctx, id)
}

func (c *countingRows) of(id uint32) int {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.reads[id]
}

// A best block can have rows before its mined write lands: until that write has finished, a
// lanes_only answer from the best block's row is counted mined_pending.
func TestReaderCountsTheMinedWriteWindowApart(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		ctx := t.Context()
		c := newChain(t, store)

		b1 := c.add(nil, takes(t, 3, 5))
		b2 := c.add(b1, takes(t, 3, 6))
		require.NoError(t, store.SetBlockMinedSet(ctx, &b1.hash, nil))

		logger := &warnLogger{}
		r := newReader(logger, store, 100)
		clock := storedAt(t, store, b2.hash)
		r.now = func() time.Time { return clock }
		follow(t, r)

		// b2 is the best block, and its mined write has not finished.
		requireCounted(t, ReaderValidator, KindMinedPending, lane.ViaRow, func() {
			r.CompareHeight(ReaderValidator, chainhash.Hash{}, lane.Pack(3, 6), false, 0)
		})
		requireCounted(t, ReaderSubtreePrefetch, KindMinedPending, lane.ViaRow, func() {
			r.CompareBlocks(ReaderSubtreePrefetch, r.MainView(), chainhash.Hash{}, lane.Pack(3, 6), nil)
		})

		// b1's has finished, so its row against today's unmined is a disagreement.
		requireCounted(t, ReaderValidator, KindLanesOnly, lane.ViaRow, func() {
			r.CompareHeight(ReaderValidator, chainhash.Hash{}, lane.Pack(3, 5), false, 0)
		})

		// Once b2's has finished too, so is its row's.
		require.NoError(t, store.SetBlockMinedSet(ctx, &b2.hash, nil))

		_, err := r.step(ctx, b2.hash)
		require.NoError(t, err)

		requireCounted(t, ReaderValidator, KindLanesOnly, lane.ViaRow, func() {
			r.CompareHeight(ReaderValidator, chainhash.Hash{}, lane.Pack(3, 6), false, 0)
		})

		// A cleared flag on the same best block, as a reorg's clear leaves it, counts pending again.
		require.NoError(t, store.ClearBlockMinedSet(ctx, &b2.hash))

		_, err = r.step(ctx, b2.hash)
		require.NoError(t, err)

		requireCounted(t, ReaderValidator, KindMinedPending, lane.ViaRow, func() {
			r.CompareHeight(ReaderValidator, chainhash.Hash{}, lane.Pack(3, 6), false, 0)
		})

		require.NoError(t, store.SetBlockMinedSet(ctx, &b2.hash, nil))

		// b3 arrives with its mined write unfinished; then a read of its flag fails, or comes back
		// empty. The failure is counted and leaves no block pending.
		b3 := c.add(b2, takes(t, 3, 7))
		stored3 := storedAt(t, store, b3.hash)
		clock = stored3

		for _, failing := range []Source{headerFailingSource{store}, headerMissingSource{store}} {
			r.source = store

			_, err = r.step(ctx, b2.hash)
			require.NoError(t, err)

			requireCounted(t, ReaderValidator, KindMinedPending, lane.ViaRow, func() {
				r.CompareHeight(ReaderValidator, chainhash.Hash{}, lane.Pack(3, 7), false, 0)
			})

			r.source = failing
			r.prepareWarned = nil
			errorsBefore := testutil.ToFloat64(prometheusLaneReaderFollowErrors)

			_, err = r.step(ctx, b3.hash)
			require.NoError(t, err)
			require.Equal(t, errorsBefore+1, testutil.ToFloat64(prometheusLaneReaderFollowErrors))
			require.Contains(t, logger.last(), "reading best block "+b3.hash.String()+"'s mined_set flag failed")

			requireCounted(t, ReaderValidator, KindLanesOnly, lane.ViaRow, func() {
				r.CompareHeight(ReaderValidator, chainhash.Hash{}, lane.Pack(3, 7), false, 0)
			})
		}

		// b3 pending, then invalidated so b2 is best again: a view still holding b3 counts its row
		// lanes_only, since b3 is no longer the best block.
		r.source = store

		_, err = r.step(ctx, b3.hash)
		require.NoError(t, err)

		held := r.MainView()

		requireCounted(t, ReaderSubtreePrefetch, KindMinedPending, lane.ViaRow, func() {
			r.CompareBlocks(ReaderSubtreePrefetch, held, chainhash.Hash{}, lane.Pack(3, 7), nil)
		})

		_, err = store.InvalidateBlock(ctx, &b3.hash)
		require.NoError(t, err)

		_, err = r.step(ctx, b3.hash)
		require.NoError(t, err)

		requireCounted(t, ReaderSubtreePrefetch, KindLanesOnly, lane.ViaRow, func() {
			r.CompareBlocks(ReaderSubtreePrefetch, held, chainhash.Hash{}, lane.Pack(3, 7), nil)
		})

		// b4 is best and its write unfinished. Its rows count pending until a minute after it was
		// stored, with no poll needed, as when the best block cannot be read.
		b4 := c.add(b2, takes(t, 3, 8))
		stored4 := storedAt(t, store, b4.hash)
		clock = stored4

		_, err = r.step(ctx, b2.hash)
		require.NoError(t, err)

		clock = stored4.Add(59 * time.Second)

		requireCounted(t, ReaderValidator, KindMinedPending, lane.ViaRow, func() {
			r.CompareHeight(ReaderValidator, chainhash.Hash{}, lane.Pack(3, 8), false, 0)
		})

		clock = stored4.Add(60 * time.Second)

		requireCounted(t, ReaderValidator, KindLanesOnly, lane.ViaRow, func() {
			r.CompareHeight(ReaderValidator, chainhash.Hash{}, lane.Pack(3, 8), false, 0)
		})

		// b5 replaces b4 as best and is invalidated: b4 is best again, still past its minute.
		b5 := c.add(b4, takes(t, 3, 9))

		_, err = r.step(ctx, b4.hash)
		require.NoError(t, err)

		_, err = store.InvalidateBlock(ctx, &b5.hash)
		require.NoError(t, err)

		r.prepareWarned = nil

		_, err = r.step(ctx, b5.hash)
		require.NoError(t, err)
		require.Contains(t, logger.last(), "best block "+b4.hash.String()+"'s mined write has not finished")

		requireCounted(t, ReaderValidator, KindLanesOnly, lane.ViaRow, func() {
			r.CompareHeight(ReaderValidator, chainhash.Hash{}, lane.Pack(3, 8), false, 0)
		})

		// At lanes the mined write has stopped: b4, best and not mined_set, is never pending, within
		// the minute or past it, and no write that has not finished is warned about.
		lanesLogger := &warnLogger{}
		lanes := newReader(lanesLogger, store, 100)
		lanes.minedWriteStopped = true
		lanes.now = func() time.Time { return stored4.Add(10 * time.Second) }
		follow(t, lanes)
		require.Nil(t, lanes.minedPending.Load())

		requireCounted(t, ReaderValidator, KindLanesOnly, lane.ViaRow, func() {
			lanes.CompareHeight(ReaderValidator, chainhash.Hash{}, lane.Pack(3, 8), false, 0)
		})

		lanes.now = func() time.Time { return stored4.Add(time.Hour) }
		_, err = lanes.step(ctx, b4.hash)
		require.NoError(t, err)
		require.Nil(t, lanes.minedPending.Load())

		for _, line := range lanesLogger.lines {
			require.NotContains(t, line, "mined write has not finished", "no mined write is waited for")
		}

		// A failed read of the flag is still counted and warned about, worded for the late rows it
		// stops the follower reading.
		lanes.source = headerFailingSource{store}
		errorsBefore := testutil.ToFloat64(prometheusLaneReaderFollowErrors)

		_, err = lanes.step(ctx, b4.hash)
		require.NoError(t, err)
		require.Equal(t, errorsBefore+1, testutil.ToFloat64(prometheusLaneReaderFollowErrors))
		require.Contains(t, lanesLogger.last(), "late rows are not read until a read succeeds")
		require.Nil(t, lanes.minedPending.Load())
	})
}

// storedAt is when the store saved block hash, the start of its mined write's minute.
func storedAt(t *testing.T, store blockchainstore.Store, hash chainhash.Hash) time.Time {
	t.Helper()

	_, meta, err := store.GetBlockHeader(t.Context(), &hash)
	require.NoError(t, err)

	return time.Unix(int64(meta.Timestamp), 0)
}

// headerFailingSource is a Source whose GetBlockHeader fails.
type headerFailingSource struct{ blockchainstore.Store }

func (headerFailingSource) GetBlockHeader(context.Context, *chainhash.Hash) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	return nil, nil, errors.NewServiceUnavailableError("blockchain service down")
}

// headerMissingSource is a Source whose GetBlockHeader returns no metadata and no error.
type headerMissingSource struct{ blockchainstore.Store }

func (headerMissingSource) GetBlockHeader(context.Context, *chainhash.Hash) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	return nil, nil, nil
}

// A reorg moves the answer: once the fork is the main chain, its block's rows answer and the old
// block's do not.
func TestReaderFollowsAReorg(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newChain(t, store)

		b1 := c.add(nil)
		b2 := c.add(b1, takes(t, 4, 5))

		r := newReader(ulogger.TestLogger{}, store, 100)
		follow(t, r)

		require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaRow, BlockID: b2.id, Height: 2}, r.MainView().Lookup(lane.Pack(4, 5)))

		// A rival to b2 takes 6, and its child makes it the longer chain.
		rival := c.add(b1, takes(t, 4, 6))
		c.add(rival)
		follow(t, r)

		v := r.MainView()
		require.Equal(t, lane.Answer{}, v.Lookup(lane.Pack(4, 5)))
		require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaRow, BlockID: rival.id, Height: 2}, v.Lookup(lane.Pack(4, 6)))

		requireCounted(t, ReaderValidator, KindAgree, lane.ViaRow, func() {
			r.CompareHeight(ReaderValidator, chainhash.Hash{}, lane.Pack(4, 6), true, 2)
		})

		// A store still reporting the replaced block's height is not a disagreement: its block at
		// that height, off the main chain now, took the position.
		requireCounted(t, ReaderValidator, KindOffChain, lane.ViaNone, func() {
			r.CompareHeight(ReaderValidator, chainhash.Hash{}, lane.Pack(4, 5), true, 2)
		})

		// Judged by block list, the replaced block is simply off the chain.
		requireCounted(t, ReaderSubtreePrefetch, KindAgree, lane.ViaNone, func() {
			r.CompareBlocks(ReaderSubtreePrefetch, v, chainhash.Hash{}, lane.Pack(4, 5), []uint32{b2.id})
		})
	})
}

// Below the floor a position is answered by the floor, and a listed one is not.
func TestReaderFloorAnswersBelowIt(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newChain(t, store)

		b1 := c.add(nil, takes(t, 2, 10, 11, 13))
		c.line(b1, 3)

		r := newReader(ulogger.TestLogger{}, store, 2)
		follow(t, r)

		s := r.Snapshot()
		require.Equal(t, uint32(2), s.AnchorHeight())
		require.Equal(t, 0, s.Stats().Rows)

		deeper := newReader(ulogger.TestLogger{}, store, 2)
		deeper.foldDepth = 3 // as StartConnecting sets it from a retention above the settle depth
		follow(t, deeper)
		require.Equal(t, uint32(1), deeper.Snapshot().AnchorHeight(), "the build anchors at the fold depth, not the settle depth")

		v := r.MainView()
		require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaFloor}, v.Lookup(lane.Pack(2, 11)))
		require.Equal(t, lane.Answer{}, v.Lookup(lane.Pack(2, 12)), "a hole stays listed")

		requireCounted(t, ReaderValidator, KindAgree, lane.ViaFloor, func() {
			r.CompareHeight(ReaderValidator, chainhash.Hash{}, lane.Pack(2, 13), true, b1.height)
		})

		// Today's block at the anchor's height is settled too; one above it is not.
		requireCounted(t, ReaderValidator, KindAgree, lane.ViaFloor, func() {
			r.CompareHeight(ReaderValidator, chainhash.Hash{}, lane.Pack(2, 13), true, s.AnchorHeight())
		})
		requireCounted(t, ReaderValidator, KindDifferentBlock, lane.ViaFloor, func() {
			r.CompareHeight(ReaderValidator, chainhash.Hash{}, lane.Pack(2, 13), true, s.AnchorHeight()+1)
		})
	})
}

// A deleted block's rows stay in the map but are never used, and a fork block's rows count only on
// the fork's own chain.
func TestReaderUsesOnlyRowsOfBlocksOnTheJudgedChain(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newChain(t, store)

		b1 := c.add(nil)
		deleted := c.add(b1, takes(t, 5, 7))
		require.NoError(t, store.DeleteBlock(context.Background(), &deleted.hash))

		rows, err := store.LaneMapRows(context.Background(), deleted.id)
		require.NoError(t, err)
		require.NotEmpty(t, rows, "DeleteBlock leaves the block's rows")

		b2 := c.add(b1)
		c.add(b2)

		fork := c.add(b1, takes(t, 5, 8))

		r := newReader(ulogger.TestLogger{}, store, 100)
		follow(t, r)

		v := r.MainView()
		require.Equal(t, lane.Answer{}, v.Lookup(lane.Pack(5, 7)), "the deleted block's row")
		require.Equal(t, lane.Answer{}, v.Lookup(lane.Pack(5, 8)), "the fork block's row, off the main chain")

		forkView, ok := prepareView(r, context.Background(), fork.hash)
		require.True(t, ok)
		require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaRow, BlockID: fork.id, Height: 2}, forkView.Lookup(lane.Pack(5, 8)))
		require.Equal(t, lane.Answer{}, forkView.Lookup(lane.Pack(5, 7)))
	})
}

// Block validation loads a block's ancestry itself, before the follower has moved.
func TestReaderPrepareLoadsAnAncestryTheFollowerHasNotSeen(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newChain(t, store)

		b1 := c.add(nil)

		r := newReader(ulogger.TestLogger{}, store, 100)
		follow(t, r)

		b2 := c.add(b1, takes(t, 6, 1, 2))
		b3 := c.add(b2, takes(t, 6, 3))

		v, ok := prepareView(r, context.Background(), b3.hash)
		require.True(t, ok)
		require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaRow, BlockID: b2.id, Height: 2}, v.Lookup(lane.Pack(6, 2)))

		// A block re-taking b2's position 2 is counted as a duplicate on its chain.
		b4 := c.add(b3, takes(t, 6, 2, 4))

		v, ok = prepareView(r, context.Background(), b4.hash)
		require.True(t, ok)

		requireCounted(t, ReaderBlockDuplicate, KindAgree, lane.ViaRow, func() {
			r.compareDuplicates(v, KindNotReady, b4.hash, b4.id, true)
		})
		requireCounted(t, ReaderBlockDuplicate, KindLanesOnly, lane.ViaRow, func() {
			r.compareDuplicates(v, KindNotReady, b4.hash, b4.id, false)
		})

		// A block of only its coinbase from before the coinbase lane has complete, empty rows: it
		// re-takes nothing.
		b5 := c.addCoinbaseOnly(b4)

		v, ok = prepareView(r, context.Background(), b5.hash)
		require.True(t, ok)

		requireCounted(t, ReaderBlockDuplicate, KindAgree, lane.ViaNone, func() {
			r.compareDuplicates(v, KindNotReady, b5.hash, b5.id, false)
		})

		v, ok = prepareView(r, context.Background(), b3.hash)
		require.True(t, ok)

		// setMined found a duplicate the index cannot see: its earlier block may be older than the
		// index's start.
		requireCounted(t, ReaderBlockDuplicate, KindNotLoaded, lane.ViaNone, func() {
			r.compareDuplicates(v, KindNotReady, b3.hash, b3.id, true)
		})
		requireCounted(t, ReaderBlockDuplicate, KindNoRows, lane.ViaNone, func() {
			r.compareDuplicates(v, KindNotReady, b1.hash, b1.id, false)
		})
	})
}

// The parent check's shadow holds parents told of before the block's chain is loaded and answers
// them once it is.
func TestBlockParentsAnswersHeldParentsOnceTheChainIsIn(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newChain(t, store)

		b1 := c.add(nil)

		r := newReader(ulogger.TestLogger{}, store, 100)
		follow(t, r)

		// The mined step lists b2's coinbase at b2's ID in the coinbase lane; a new store hands out
		// IDs in order, so b2 takes the one after b1's.
		b2ID := b1.id + 1
		b2 := c.add(b1, takes(t, 8, 9), takes(t, lane.CoinbaseLane, uint64(b2ID)))
		require.Equal(t, b2ID, b2.id)

		before := answers(ReaderBlockParent, KindAgree, lane.ViaRow)

		bp := r.BlockParents(context.Background(), b2.hash)
		bp.ObserveParent(chainhash.Hash{2}, lane.Pack(8, 9), []uint32{b2.id}, false)

		require.Eventually(t, func() bool {
			return answers(ReaderBlockParent, KindAgree, lane.ViaRow) == before+1
		}, 5*time.Second, 10*time.Millisecond)

		bp.ObserveParent(chainhash.Hash{3}, lane.Pack(8, 9), []uint32{b2.id}, false)
		require.Equal(t, before+2, answers(ReaderBlockParent, KindAgree, lane.ViaRow))

		// A coinbase in the coinbase lane is compared like any other parent: its block's row lists it.
		requireCounted(t, ReaderBlockParent, KindAgree, lane.ViaRow, func() {
			bp.ObserveParent(chainhash.Hash{7}, lane.CoinbasePosition(b2.id), []uint32{b2.id}, true)
		})

		// A coinbase outside the coinbase lane, from before it, is in no row: it counts coinbase,
		// where an ordinary parent at such a position counts today_only.
		requireCounted(t, ReaderBlockParent, KindCoinbase, lane.ViaNone, func() {
			bp.ObserveParent(chainhash.Hash{4}, lane.Pack(8, 10), []uint32{b2.id}, true)
		})
		requireCounted(t, ReaderBlockParent, KindTodayOnly, lane.ViaNone, func() {
			bp.ObserveParent(chainhash.Hash{5}, lane.Pack(8, 10), []uint32{b2.id}, false)
		})

		// A coinbase parent needs no chain, so it is counted before the chain's rows are in.
		requireCounted(t, ReaderBlockParent, KindCoinbase, lane.ViaNone, func() {
			r.BlockParents(context.Background(), b2.hash).ObserveParent(chainhash.Hash{6}, lane.Pack(8, 10), []uint32{b2.id}, true)
		})
	})
}

// At lanes the parent check and the duplicate check act on the index's answer, judged on the
// chain ending at the block's parent. A block of that chain still without rows is read again
// once; while it has none, an answer that needs it is not given.
func TestReaderAtLanesJudgesParentsAndRepeatsOnTheBlocksChain(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		ctx := t.Context()
		c := newChain(t, store)

		b1 := c.mined(nil, takes(t, 8, 1))

		r := newReader(ulogger.TestLogger{}, store, 100)
		follow(t, r)

		b2 := c.mined(b1, takes(t, 8, 9, 10))
		fork := c.mined(b1, takes(t, 8, 20))

		// A taker off the chain is named only once the index has loaded it, as a check on its chain
		// loads it.
		_, ok := prepareView(r, ctx, fork.hash)
		require.True(t, ok)

		judge := r.ParentJudge(ctx, b2.hash)
		h := chainhash.Hash{1}

		require.Equal(t, model.LaneParentVerdict{Mined: true}, judge.JudgeParent(h, lane.Pack(8, 9), false))
		require.Equal(t, model.LaneParentVerdict{OffChain: true, OffChainBlockID: fork.id}, judge.JudgeParent(h, lane.Pack(8, 20), false))
		require.Equal(t, model.LaneParentVerdict{}, judge.JudgeParent(h, lane.Pack(8, 30), false), "taken by no block")
		require.Equal(t, model.LaneParentVerdict{Unjudged: KindNoPosition}, judge.JudgeParent(h, 0, false))
		require.Equal(t, model.LaneParentVerdict{ByRecord: true}, judge.JudgeParent(h, lane.Pack(8, 30), true), "a coinbase outside the coinbase lane")

		// The duplicate check counts the positions of a block's rows its parent's chain took.
		taken, unjudged, err := r.BlockRepeats(ctx, b2.hash, takes(t, 8, 10, 11))
		require.NoError(t, err)
		require.Empty(t, unjudged)
		require.Equal(t, uint64(1), taken)

		taken, unjudged, err = r.BlockRepeats(ctx, b2.hash, takes(t, 8, 11))
		require.NoError(t, err)
		require.Empty(t, unjudged)
		require.Zero(t, taken)

		taken, unjudged, err = r.BlockRepeats(ctx, fork.hash, takes(t, 8, 9))
		require.NoError(t, err)
		require.Empty(t, unjudged)
		require.Zero(t, taken, "b2's row is off the fork's chain")

		// A parent the index does not hold judges nothing.
		_, unjudged, err = r.BlockRepeats(ctx, chainhash.Hash{9}, takes(t, 8, 11))
		require.NoError(t, err)
		require.NotEmpty(t, unjudged)
		require.NotEmpty(t, r.ParentJudge(ctx, chainhash.Hash{9}).JudgeParent(h, lane.Pack(8, 9), false).Unjudged)

		// b3 is loaded before its mined step inserted its rows: an answer that needs them is not
		// given, a mined one still is.
		b3 := c.add(b2)
		follow(t, r)

		judge = r.ParentJudge(ctx, b3.hash)
		require.Equal(t, model.LaneParentVerdict{Unjudged: KindNoRows}, judge.JudgeParent(h, lane.Pack(8, 40), false))
		require.Equal(t, model.LaneParentVerdict{Mined: true}, judge.JudgeParent(h, lane.Pack(8, 9), false))

		_, unjudged, err = r.BlockRepeats(ctx, b3.hash, takes(t, 8, 41))
		require.NoError(t, err)
		require.Equal(t, KindNoRows, unjudged)

		taken, _, err = r.BlockRepeats(ctx, b3.hash, takes(t, 8, 9))
		require.NoError(t, err)
		require.Equal(t, uint64(1), taken, "a repeat seen in the rows held is a repeat")

		// Once its mined step finishes, the next check reads its rows again and judges.
		require.NoError(t, store.InsertLaneMapRows(ctx, b3.id, takes(t, 8, 40)))
		require.NoError(t, store.SetBlockMinedSet(ctx, &b3.hash, nil))

		judge = r.ParentJudge(ctx, b3.hash)
		require.Equal(t, model.LaneParentVerdict{Mined: true}, judge.JudgeParent(h, lane.Pack(8, 40), false))

		taken, unjudged, err = r.BlockRepeats(ctx, b3.hash, takes(t, 8, 40, 41))
		require.NoError(t, err)
		require.Empty(t, unjudged)
		require.Equal(t, uint64(1), taken)
	})
}

// A block a reread found mined with no rows, as quick validation's at shadow can be, is read again by
// a check at lanes, so rows its mined step stores later, after its mined_set was cleared, are found.
func TestReaderAtLanesReadsAgainABlockFoundMinedWithNoRows(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		ctx := t.Context()
		c := newChain(t, store)

		b1 := c.mined(nil, takes(t, 4, 1))
		bare := c.mined(b1)
		tip := c.mined(bare, takes(t, 4, 3))

		r := newReader(ulogger.TestLogger{}, store, 100)
		follow(t, r)
		r.rereadRows(ctx)
		require.NotContains(t, r.rowsDue, bare.id, "the reread found bare mined with no rows")

		taken, unjudged, err := r.BlockRepeats(ctx, tip.hash, takes(t, 4, 2))
		require.NoError(t, err)
		require.Zero(t, taken)
		require.Equal(t, KindNoRows, unjudged)

		require.NoError(t, store.InsertLaneMapRows(ctx, bare.id, takes(t, 4, 2)))

		taken, unjudged, err = r.BlockRepeats(ctx, tip.hash, takes(t, 4, 2))
		require.NoError(t, err)
		require.Empty(t, unjudged)
		require.Equal(t, uint64(1), taken, "bare's late rows are read")
	})
}

// The lanes checks for a block whose parent is below the anchor judge on the parent's own chain, so
// a block run again after it was folded into the floors, b2, does not meet its own positions.
func TestReaderAtLanesJudgesBelowTheAnchorOnTheParentsChain(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		ctx := t.Context()
		c := newChain(t, store)

		b1 := c.mined(nil, takes(t, 2, 10))
		b2 := c.mined(b1, takes(t, 2, 20))

		tip := b2
		for i := range 3 {
			tip = c.mined(tip, takes(t, 2, uint64(30+i))) //nolint:gosec // a small test position
		}

		r := newReader(ulogger.TestLogger{}, store, 2)
		follow(t, r)
		require.Greater(t, r.Snapshot().AnchorHeight(), b2.height, "b2 is folded into the floors")

		h := chainhash.Hash{1}

		// Above the anchor the floors answer: b2's position is taken, an unused one is not.
		taken, unjudged, err := r.BlockRepeats(ctx, tip.hash, takes(t, 2, 20))
		require.NoError(t, err)
		require.Empty(t, unjudged)
		require.Equal(t, uint64(1), taken)

		taken, unjudged, err = r.BlockRepeats(ctx, tip.hash, takes(t, 2, 99))
		require.NoError(t, err)
		require.Empty(t, unjudged)
		require.Zero(t, taken)
		require.Equal(t, model.LaneParentVerdict{}, r.ParentJudge(ctx, tip.hash).JudgeParent(h, lane.Pack(2, 99), false))

		// From b1, below the anchor, the reader loads b1's own chain: b2, run again there, does not
		// meet its own folded positions, and b1's position is still taken.
		taken, unjudged, err = r.BlockRepeats(ctx, b1.hash, takes(t, 2, 20))
		require.NoError(t, err)
		require.Empty(t, unjudged)
		require.Zero(t, taken, "b2's own positions are not a repeat on b1's chain")

		taken, unjudged, err = r.BlockRepeats(ctx, b1.hash, takes(t, 2, 10))
		require.NoError(t, err)
		require.Empty(t, unjudged)
		require.Equal(t, uint64(1), taken)

		judge := r.ParentJudge(ctx, b1.hash)
		require.Equal(t, model.LaneParentVerdict{Mined: true}, judge.JudgeParent(h, lane.Pack(2, 10), false))
		require.Equal(t, model.LaneParentVerdict{}, judge.JudgeParent(h, lane.Pack(2, 20), false), "b2 is not on b1's chain")
	})
}

// A reorg past rows already folded into the floors rebuilds the index on the new chain.
func TestReaderRebuildsOnAReorgPastTheAnchor(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newChain(t, store)

		b1 := c.add(nil)
		old := c.add(b1, takes(t, 9, 1))
		c.line(old, 3)

		r := newReader(ulogger.TestLogger{}, store, 2)
		follow(t, r)
		require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaFloor}, r.MainView().Lookup(lane.Pack(9, 1)))

		rebuilds := testutil.ToFloat64(prometheusLaneReaderRebuilds.WithLabelValues("deep_reorg"))

		// A rival chain from b1, longer than the old one, takes 2 and not 1.
		rival := c.add(b1, takes(t, 9, 2))
		c.line(rival, 5)
		follow(t, r)

		require.Equal(t, rebuilds+1, testutil.ToFloat64(prometheusLaneReaderRebuilds.WithLabelValues("deep_reorg")))

		v := r.MainView()
		require.Equal(t, lane.Answer{}, v.Lookup(lane.Pack(9, 1)))
		require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaFloor}, v.Lookup(lane.Pack(9, 2)))
	})
}

// A fork that leaves the main chain below the anchor cannot use the main index's floors: it is
// judged on a side index built from the floors valid on its own chain, here none, so from genesis,
// and a parent mined in a block the main index folded agrees, from the side index's row of it.
func TestReaderJudgesAForkBelowTheAnchorOnASideIndex(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newChain(t, store)

		b1 := c.add(nil, takes(t, 2, 50))
		tip := c.line(b1, 4)

		r := newReader(ulogger.TestLogger{}, store, 2)
		follow(t, r)
		require.True(t, r.Snapshot().Folded(b1.id))

		fork := c.add(b1)

		fallbacks := testutil.ToFloat64(prometheusLaneReaderRebuilds.WithLabelValues("fork_fallback"))

		v, ok := prepareView(r, context.Background(), fork.hash)
		require.True(t, ok)
		require.True(t, v.FloorValid())
		require.NotSame(t, r.Snapshot(), v.Snapshot(), "the side index's view")

		requireCounted(t, ReaderBlockParent, KindAgree, lane.ViaRow, func() {
			r.CompareBlocks(ReaderBlockParent, v, chainhash.Hash{}, lane.Pack(2, 50), []uint32{b1.id})
		})

		// A second check of the same chain reuses the side index.
		_, ok = prepareView(r, context.Background(), fork.hash)
		require.True(t, ok)
		require.InDelta(t, fallbacks+1, testutil.ToFloat64(prometheusLaneReaderRebuilds.WithLabelValues("fork_fallback")), 0)

		// The side index goes once the main tip is the fold depth past the tip it was built at.
		next := c.add(tip)
		follow(t, r)
		require.NotNil(t, r.side, "one block past, the side index stays")

		c.add(next)
		follow(t, r)
		require.Nil(t, r.side, "the fold depth past, it goes")
	})
}

// A load waiting for another gives up when its caller's context ends.
func TestReaderPrepareGivesUpWaitingForAnotherLoad(t *testing.T) {
	store := newStore(t, "sqlite")
	c := newChain(t, store)
	b1 := c.add(nil)

	r := newReader(ulogger.TestLogger{}, store, 100)
	follow(t, r)

	b2 := c.add(b1)

	r.loading <- struct{}{} // another load holds the token

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, ok := prepareView(r, ctx, b2.hash)
	require.False(t, ok)
	require.Less(t, time.Since(start), 5*time.Second)

	<-r.loading

	_, ok = prepareView(r, context.Background(), b2.hash)
	require.True(t, ok)
}

// setMined's backlog can reach a block already folded into the floors, whose rows' bitmaps have
// left memory: the duplicate check counts it not_loaded, whatever the verdict.
func TestReaderCountsTheDuplicateCheckOfAFoldedBlockNotLoaded(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newChain(t, store)

		b1 := c.add(nil, takes(t, 2, 50))
		c.line(b1, 4)

		r := newReader(ulogger.TestLogger{}, store, 2)
		follow(t, r)
		require.True(t, r.Snapshot().Folded(b1.id))

		for _, verdict := range []bool{false, true} {
			requireCounted(t, ReaderBlockDuplicate, KindNotLoaded, lane.ViaNone, func() {
				r.compareDuplicates(r.MainView(), KindNotReady, b1.hash, b1.id, verdict)
			})
		}
	})
}

// Subtree validation's check judges on the block IDs of the chain it validates against, so a
// block a reorg replaced, still on that chain, answers by its row.
func TestReaderJudgesOnTheChainOfTheCallersBlockIDs(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newChain(t, store)

		b1 := c.add(nil)
		b2 := c.add(b1, takes(t, 4, 5))

		r := newReader(ulogger.TestLogger{}, store, 100)
		follow(t, r)

		rival := c.add(b1)
		c.add(rival)
		follow(t, r)

		requireCounted(t, ReaderSubtreeAlreadyMined, KindAgree, lane.ViaRow, func() {
			r.CompareBlocks(ReaderSubtreeAlreadyMined, r.ViewOfIDs(map[uint32]bool{b1.id: true, b2.id: true}), chainhash.Hash{}, lane.Pack(4, 5), []uint32{b2.id})
		})
		requireCounted(t, ReaderSubtreeAlreadyMined, KindLanesOnly, lane.ViaRow, func() {
			r.CompareBlocks(ReaderSubtreeAlreadyMined, r.ViewOfIDs(map[uint32]bool{b1.id: true, b2.id: true}), chainhash.Hash{}, lane.Pack(4, 5), nil)
		})
	})
}

// countingSource counts the header reads a Reader makes.
type countingSource struct {
	Source
	headerReads int
}

func (c *countingSource) GetBlockHeaders(ctx context.Context, h *chainhash.Hash, n uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	c.headerReads++

	return c.Source.GetBlockHeaders(ctx, h, n)
}

// A fork whose older ancestry the index has forgotten cannot say a block is not on its chain: a
// parent mined in such a block, and a duplicate check finding nothing, count not_loaded.
func TestReaderCountsMissesOnADisconnectedForkNotLoaded(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newChain(t, store)

		b1 := c.add(nil, takes(t, 2, 50, 60))
		b5 := c.line(b1, 4)

		r := newReader(ulogger.TestLogger{}, store, 2)
		follow(t, r) // anchor 3

		// A fork from b1, loaded for its validation, then the main chain moves on: the fork's
		// blocks at or below the new anchor are forgotten, f5 stays with no parent loaded.
		f := c.line(b1, 3)
		f5 := c.add(f, takes(t, 2, 50))

		_, ok := prepareView(r, context.Background(), f5.hash)
		require.True(t, ok)

		c.add(b5)
		follow(t, r) // anchor 4

		s, ok := r.Snapshot().ViewFrom(f5.hash)
		require.True(t, ok)
		require.True(t, s.Disconnected(), "the main index has lost the fork's older blocks")

		// So the fork is judged on a side index built for its chain, which holds them.
		v, ok := prepareView(r, context.Background(), f5.hash)
		require.True(t, ok)
		require.False(t, v.Disconnected())
		require.True(t, v.FloorValid())

		requireCounted(t, ReaderBlockParent, KindAgree, lane.ViaFloor, func() {
			r.CompareBlocks(ReaderBlockParent, v, chainhash.Hash{}, lane.Pack(2, 60), []uint32{b1.id})
		})
		requireCounted(t, ReaderBlockDuplicate, KindAgree, lane.ViaFloor, func() {
			r.compareDuplicates(v, KindNotReady, f5.hash, f5.id, true)
		})

		// The lanes checks give no "not taken" on the disconnected view.
		taken, unjudged, err := repeatsOn(s, takes(t, 2, 99), 0)
		require.NoError(t, err)
		require.Zero(t, taken)
		require.Equal(t, KindNotLoaded, unjudged)

		judge := &ParentJudge{r: r, view: s}
		judge.once.Do(func() {})
		require.Equal(t, model.LaneParentVerdict{Unjudged: KindNotLoaded}, judge.JudgeParent(chainhash.Hash{1}, lane.Pack(2, 99), false))
	})
}

// A block below the index's start counts not_loaded at once, without walking back for an
// ancestor the index cannot hold.
func TestReaderCountsABlockBelowItsStartNotLoadedWithoutAWalk(t *testing.T) {
	store := newStore(t, "sqlite")
	c := newChain(t, store)

	b1 := c.add(nil)
	b2 := c.add(b1, takes(t, 3, 1))
	anchor := c.line(b2, 6)
	require.NoError(t, store.InsertLaneFloors(t.Context(), anchor.id, 0, []lane.Floor{{Lane: 0, Position: 1}, {Lane: 3, Position: 2}}))
	c.line(anchor, 2)

	source := &countingSource{Source: store}
	r := newReader(ulogger.TestLogger{}, source, 2)
	r.startBlocks = 3
	follow(t, r)
	require.Greater(t, r.Snapshot().StartHeight(), b2.height)

	reads := source.headerReads

	requireCounted(t, ReaderBlockDuplicate, KindNotLoaded, lane.ViaNone, func() {
		r.ShadowDuplicates(context.Background(), b2.hash, b2.id, false)
	})
	require.Equal(t, reads+1, source.headerReads, "one header read, no walk")

	state, _ := r.Snapshot().Block(b2.id)
	require.Equal(t, lane.BlockNotLoaded, state, "nothing below the start is loaded")
}

// Once a reorg's losing block leaves the index, a store still reporting its height cannot be told
// from the winner at that height: it counts not_loaded, not a disagreement.
func TestReaderCountsAForgottenForkHeightNotLoaded(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newChain(t, store)

		b1 := c.add(nil)
		lost := c.add(b1, takes(t, 4, 5))

		r := newReader(ulogger.TestLogger{}, store, 2)
		follow(t, r)

		won := c.add(b1, takes(t, 4, 6))
		c.line(won, 3)
		follow(t, r)

		state, _ := r.Snapshot().Block(lost.id)
		require.Equal(t, lane.BlockNotLoaded, state, "the losing block is forgotten")
		require.True(t, r.Snapshot().ForkAt(2))

		requireCounted(t, ReaderValidator, KindNotLoaded, lane.ViaNone, func() {
			r.CompareHeight(ReaderValidator, chainhash.Hash{}, lane.Pack(4, 5), true, 2)
		})

		// The winner's own position at that height still agrees, below the floor.
		requireCounted(t, ReaderValidator, KindAgree, lane.ViaFloor, func() {
			r.CompareHeight(ReaderValidator, chainhash.Hash{}, lane.Pack(4, 6), true, 2)
		})
	})
}

// While a reorg's loser is still loaded with its rows, it is judged: a position neither it nor the
// winner took is a disagreement. A loaded loser with no rows cannot be judged.
func TestReaderJudgesALoadedForkHeightByItsRows(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newChain(t, store)

		b1 := c.add(nil)
		c.add(b1, takes(t, 4, 5))
		lostNoRows := c.add(b1)

		r := newReader(ulogger.TestLogger{}, store, 100)
		follow(t, r)

		_, ok := prepareView(r, context.Background(), lostNoRows.hash)
		require.True(t, ok)

		won := c.add(b1, takes(t, 4, 6))
		c.line(won, 2)
		follow(t, r)

		require.False(t, r.Snapshot().ForkAt(3))

		// At height 2 the losers are one with rows and one without: the height cannot be judged.
		requireCounted(t, ReaderValidator, KindNotLoaded, lane.ViaNone, func() {
			r.CompareHeight(ReaderValidator, chainhash.Hash{}, lane.Pack(4, 7), true, 2)
		})
	})
}

// Only the loser with rows at a height: a position it did not take is judged, today_only.
func TestReaderCountsAPositionNoLoadedBlockAtTheHeightTookTodayOnly(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newChain(t, store)

		b1 := c.add(nil)
		c.add(b1, takes(t, 4, 5))

		r := newReader(ulogger.TestLogger{}, store, 100)
		follow(t, r)

		won := c.add(b1, takes(t, 4, 6))
		c.line(won, 2)
		follow(t, r)

		require.False(t, r.Snapshot().ForkAt(2), "the loaded loser has rows")

		requireCounted(t, ReaderValidator, KindTodayOnly, lane.ViaNone, func() {
			r.CompareHeight(ReaderValidator, chainhash.Hash{}, lane.Pack(4, 7), true, 2)
		})
	})
}

// Subtree validation's block-ID set covers a recent window. A parent mined in a folded block
// outside it, answered by the floor, agrees, rather than reading as off the chain.
func TestReaderTreatsAFoldedBlockOutsideTheCallersWindowAsUnknown(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newChain(t, store)

		b1 := c.add(nil, takes(t, 2, 50))
		b2 := c.add(b1)
		b3 := c.add(b2)
		b4 := c.add(b3)
		b5 := c.add(b4)

		r := newReader(ulogger.TestLogger{}, store, 2)
		follow(t, r) // anchor 3: b1 folded

		window := map[uint32]bool{b3.id: true, b4.id: true, b5.id: true}

		requireCounted(t, ReaderSubtreeAlreadyMined, KindAgree, lane.ViaFloor, func() {
			r.CompareBlocks(ReaderSubtreeAlreadyMined, r.ViewOfIDs(window), chainhash.Hash{}, lane.Pack(2, 50), []uint32{b1.id})
		})
	})
}

// On a chain given as a window of block IDs, a parent mined only in a rival block, loaded and not
// yet folded, is off the chain: both answers say not mined, and agree.
func TestReaderCountsAForkMinedParentOnAnIDWindowAgree(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newChain(t, store)

		b1 := c.add(nil)
		b2 := c.add(b1)
		rival := c.add(b1, takes(t, 2, 70))

		r := newReader(ulogger.TestLogger{}, store, 100)
		follow(t, r)

		_, ok := prepareView(r, context.Background(), rival.hash)
		require.True(t, ok)

		requireCounted(t, ReaderSubtreeAlreadyMined, KindAgree, lane.ViaNone, func() {
			r.CompareBlocks(ReaderSubtreeAlreadyMined, r.ViewOfIDs(map[uint32]bool{b1.id: true, b2.id: true}), chainhash.Hash{}, lane.Pack(2, 70), []uint32{rival.id})
		})
	})
}

// failingHeaders fails every header read once failing is set.
type failingHeaders struct {
	Source
	failing bool
}

func (f *failingHeaders) GetBlockHeaders(ctx context.Context, h *chainhash.Hash, n uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	if f.failing {
		return nil, nil, errors.NewServiceError("blockchain service down")
	}

	return f.Source.GetBlockHeaders(ctx, h, n)
}

func prepareFailures(reason string) float64 {
	initMetrics()

	return testutil.ToFloat64(prometheusLaneReaderPrepareFailures.WithLabelValues(reason))
}

// A failed read while loading a block's ancestry is counted as a prepare failure, and the block's
// checks not_ready.
func TestReaderCountsAFailedAncestryReadAsAPrepareFailure(t *testing.T) {
	store := newStore(t, "sqlite")
	c := newChain(t, store)

	b1 := c.add(nil)

	source := &failingHeaders{Source: store}
	r := newReader(ulogger.TestLogger{}, source, 100)
	follow(t, r)

	b2 := c.add(b1)
	source.failing = true

	before := prepareFailures("read_error")

	requireCounted(t, ReaderBlockDuplicate, KindNotReady, lane.ViaNone, func() {
		r.ShadowDuplicates(context.Background(), b2.hash, b2.id, false)
	})
	require.Equal(t, before+1, prepareFailures("read_error"))
}

// A walk that finds no held block within its limit counts not_loaded and a prepare failure, and
// a later check of the same block does not walk again until the tip moves.
func TestReaderRemembersABlockWithNoHeldAncestor(t *testing.T) {
	store := newStore(t, "sqlite")
	c := newChain(t, store)

	b1 := c.add(nil)
	c.add(nil) // a side block, so block IDs and heights differ
	anchor := c.line(b1, 6)
	seedFloor(t, store, anchor)
	parent := c.add(anchor)
	tip := c.add(parent)
	require.NotEqual(t, tip.id, tip.height)

	source := &countingSource{Source: store}
	r := newReader(ulogger.TestLogger{}, source, 2)
	r.startBlocks, r.maxWalk, r.walkBatch = 3, 2, 2
	follow(t, r)
	require.Equal(t, tip.height-2, r.Snapshot().StartHeight())

	// A fork from b1, its tip above the index's start and below the main tip, with more blocks
	// back to a held one than the walk looks at.
	fork := c.line(b1, 7)

	before := prepareFailures("no_held_ancestor")

	requireCounted(t, ReaderBlockDuplicate, KindNotLoaded, lane.ViaNone, func() {
		r.ShadowDuplicates(context.Background(), fork.hash, fork.id, false)
	})
	require.Equal(t, before+1, prepareFailures("no_held_ancestor"))

	reads := source.headerReads

	requireCounted(t, ReaderBlockDuplicate, KindNotLoaded, lane.ViaNone, func() {
		r.ShadowDuplicates(context.Background(), fork.hash, fork.id, false)
	})
	require.Equal(t, reads, source.headerReads, "the same block at the same tip is not walked again")

	// A reorg to a sibling of the tip, at the same height: the block is walked again.
	sibling := c.add(parent)
	_, err := store.InvalidateBlock(context.Background(), &tip.hash)
	require.NoError(t, err)
	follow(t, r)
	require.Equal(t, sibling.id, r.Snapshot().TipID())
	require.Equal(t, tip.height, r.Snapshot().TipHeight())

	reads = source.headerReads

	r.ShadowDuplicates(context.Background(), fork.hash, fork.id, false)
	require.Greater(t, source.headerReads, reads, "after a same-height reorg the walk runs again")

	// Once the tip moves up, the block is walked again.
	c.add(sibling)
	follow(t, r)

	reads = source.headerReads

	r.ShadowDuplicates(context.Background(), fork.hash, fork.id, false)
	require.Greater(t, source.headerReads, reads, "after the tip moved the walk runs again")
}

// Two checks of the same unreachable block that overlap walk once: the second, waiting for the
// load token, finds the first's result when it gets it.
func TestReaderWalksAnUnreachableBlockOnceForOverlappingChecks(t *testing.T) {
	store := newStore(t, "sqlite")
	c := newChain(t, store)

	b1 := c.add(nil)
	c.line(b1, 8)

	source := &countingSource{Source: store}
	r := newReader(ulogger.TestLogger{}, source, 100)
	r.startBlocks, r.maxWalk, r.walkBatch = 3, 2, 2
	follow(t, r)

	fork := c.line(b1, 7)

	// Hold the load token, start the first check, and let it queue behind the token.
	require.True(t, r.lockLoad(context.Background()))

	reads := source.headerReads
	done := make(chan string, 2)

	for range 2 {
		go func() {
			_, kind := r.prepare(context.Background(), fork.hash)
			done <- kind
		}()
	}

	time.Sleep(50 * time.Millisecond)
	r.unlockLoad()

	require.Equal(t, KindNotLoaded, <-done)
	require.Equal(t, KindNotLoaded, <-done)
	require.Equal(t, reads+1, source.headerReads, "one walk, not two")
}

// failingRows fails every row read with a processing error, as a stored row that fails its check
// does.
type failingRows struct {
	Source
	failing bool
}

func (f *failingRows) LaneMapRows(ctx context.Context, id uint32) ([]lane.MapRow, error) {
	if f.failing {
		return nil, errors.NewServiceError("reading the lane map rows of block %d", id, errors.NewProcessingError("stored lane map row of block %d", id))
	}

	return f.Source.LaneMapRows(ctx, id)
}

// A processing error in an ancestry load is a read error, not a block below the index's start:
// it counts as a prepare failure, and the block's checks not_ready.
func TestReaderCountsAProcessingErrorInAnAncestryLoadAsAReadError(t *testing.T) {
	store := newStore(t, "sqlite")
	c := newChain(t, store)

	b1 := c.add(nil)

	source := &failingRows{Source: store}
	r := newReader(ulogger.TestLogger{}, source, 100)
	follow(t, r)

	b2 := c.add(b1, takes(t, 3, 1))
	source.failing = true

	before := prepareFailures("read_error")

	requireCounted(t, ReaderBlockDuplicate, KindNotReady, lane.ViaNone, func() {
		r.ShadowDuplicates(context.Background(), b2.hash, b2.id, false)
	})
	require.Equal(t, before+1, prepareFailures("read_error"))
}

// A block whose chain cannot be loaded has its held and later parents counted not_ready.
func TestBlockParentsCountsNotReadyWhenTheChainCannotLoad(t *testing.T) {
	store := newStore(t, "sqlite")
	c := newChain(t, store)
	c.add(nil)

	r := newReader(ulogger.TestLogger{}, store, 100)
	follow(t, r)

	before := answers(ReaderBlockParent, KindNotReady, lane.ViaNone)

	bp := r.BlockParents(context.Background(), chainhash.Hash{9, 9})
	bp.ObserveParent(chainhash.Hash{2}, lane.Pack(8, 9), []uint32{1}, false)

	require.Eventually(t, func() bool {
		return answers(ReaderBlockParent, KindNotReady, lane.ViaNone) == before+1
	}, 5*time.Second, 10*time.Millisecond)

	bp.ObserveParent(chainhash.Hash{3}, lane.Pack(8, 9), []uint32{1}, false)
	require.Equal(t, before+2, answers(ReaderBlockParent, KindNotReady, lane.ViaNone))
}

// badRows hands back a row the index refuses for block id bad.
type badRows struct {
	Source
	bad uint32
}

func (b *badRows) LaneMapRows(ctx context.Context, id uint32) ([]lane.MapRow, error) {
	if id == b.bad {
		return []lane.MapRow{{Lane: 3, First: 5, Last: 9, FirstHole: 6, Tag: lane.RowTagRoaring64, HoleData: []byte{1, 2, 3}}}, nil
	}

	return b.Source.LaneMapRows(ctx, id)
}

// A row the index refuses fails the follower's step, and the block is not loaded.
func TestReaderStepFailsOnARowTheIndexRefuses(t *testing.T) {
	store := newStore(t, "sqlite")
	c := newChain(t, store)

	b1 := c.add(nil)

	source := &badRows{Source: store, bad: ^uint32(0)}
	r := newReader(ulogger.TestLogger{}, source, 100)
	follow(t, r)

	b2 := c.add(b1)
	source.bad = b2.id

	_, err := r.step(context.Background(), chainhash.Hash{})
	require.Error(t, err)
	require.Contains(t, err.Error(), "does not parse", "the refused row's error, not a later one")

	state, _ := r.Snapshot().Block(b2.id)
	require.Equal(t, lane.BlockNotLoaded, state)
}

// A new tip with no held block within the walk's reach, as after a fast catch-up between polls,
// rebuilds the index on it instead of leaving it on the old tip.
func TestReaderRebuildsWhenTheNewTipIsOutOfReach(t *testing.T) {
	store := newStore(t, "sqlite")
	c := newChain(t, store)

	b1 := c.add(nil)

	r := newReader(ulogger.TestLogger{}, store, 100)
	r.maxWalk, r.walkBatch = 2, 2
	follow(t, r)

	b2 := c.add(b1, takes(t, 6, 3))
	tip := c.line(b2, 4)

	rebuilds := testutil.ToFloat64(prometheusLaneReaderRebuilds.WithLabelValues("gap"))

	follow(t, r)

	require.Equal(t, rebuilds+1, testutil.ToFloat64(prometheusLaneReaderRebuilds.WithLabelValues("gap")))
	require.Equal(t, tip.height, r.Snapshot().TipHeight())
	require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaRow, BlockID: b2.id, Height: b2.height}, r.MainView().Lookup(lane.Pack(6, 3)))
}

// noStoredFloors is the store with no floor stored, so a reader over it folds every row from genesis.
type noStoredFloors struct{ blockchainstore.Store }

func (noStoredFloors) LaneFloorAnchors(context.Context, uint32) ([]lane.FloorAnchor, error) {
	return nil, nil
}

// A reader starts from the stored floor valid at its tip and reads no block below its anchor. A
// transaction mined late below the floor keeps its row, kept by block, until that block folds, and
// every answer equals that of a reader that folded every row from genesis.
func TestReaderStartsFromTheStoredFloors(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newChain(t, store)

		// Lane 7: 600 is a stuck transaction when the floor is written.
		b1 := c.mined(nil, takes(t, 7, append(span(1, 599), span(601, 1_000)...)...))
		a1 := c.minedLine(b1, 3)
		writeFloors(t, store, a1, computeFloors(t, store, a1))

		late := c.mined(a1, takes(t, 7, append([]uint64{600}, span(1_001, 1_100)...)...))
		tip := c.minedLine(late, 1)

		source := &countingRows{Store: store, reads: map[uint32]int{}}
		r := newReader(ulogger.TestLogger{}, source, 2)
		r.startBlocks = 0
		follow(t, r)

		require.Zero(t, source.of(b1.id), "a block below the floor's anchor is not read")
		require.Equal(t, a1.height, r.Snapshot().AnchorHeight())

		v := r.MainView()
		require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaFloor}, v.Lookup(lane.Pack(7, 5)))
		require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaRow, BlockID: late.id, Height: late.height}, v.Lookup(lane.Pack(7, 600)), "mined late below the floor")
		require.Equal(t, lane.Answer{}, v.Lookup(lane.Pack(7, 1_101)))
		require.False(t, r.Snapshot().BeforeStart(lane.Pack(7, 1)))

		// On the view, the lanes duplicate check finds a repeat below the floor, and judges a position
		// in a lane with no floor and no row, which no block of the chain took.
		for _, c := range []struct {
			rows  []lane.MapRow
			taken uint64
		}{{takes(t, 7, 5), 1}, {takes(t, 7, 1_101), 0}, {takes(t, 9, 1), 0}} {
			taken, unjudged, err := repeatsOn(v, c.rows, 0)
			require.NoError(t, err)
			require.Empty(t, unjudged)
			require.Equal(t, c.taken, taken)
		}

		// The parent check, with every block's rows read, answers "not mined" above the lane's floor
		// and in a lane the index never saw, which the start proved no block at or below the anchor took.
		judge := &ParentJudge{r: r, view: v}
		judge.once.Do(func() {})
		require.Equal(t, model.LaneParentVerdict{}, judge.JudgeParent(chainhash.Hash{1}, lane.Pack(7, 1_101), false))
		require.Equal(t, model.LaneParentVerdict{}, judge.JudgeParent(chainhash.Hash{1}, lane.Pack(9, 1), false))

		full := newReader(ulogger.TestLogger{}, noStoredFloors{store}, 2)
		follow(t, full)

		for p := uint64(1); p <= 1_102; p++ {
			require.Equal(t, full.MainView().Lookup(lane.Pack(7, p)), v.Lookup(lane.Pack(7, p)), "position %d", p)
		}

		// Once the late block folds, 600 leaves the floor's list.
		c.minedLine(tip, 1)
		follow(t, r)
		require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaFloor}, r.MainView().Lookup(lane.Pack(7, 600)))
	})
}

// A floor whose anchor a reorg orphaned is not used: the reader starts from the older floor on its
// chain, and the orphaned chain's positions read unmined.
func TestReaderSkipsAFloorWhoseAnchorIsOrphaned(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newChain(t, store)

		a1 := c.minedLine(c.mined(nil, takes(t, 7, 1, 2, 3)), 2)
		writeFloors(t, store, a1, computeFloors(t, store, a1))

		// A fork takes 4 to 6 and gets a floor, then loses to a longer chain that took 4 only.
		forkAnchor := c.minedLine(c.mined(a1, takes(t, 7, 4, 5, 6)), 2)
		writeFloors(t, store, forkAnchor, computeFloors(t, store, forkAnchor))

		m4 := c.mined(a1, takes(t, 7, 4))
		c.minedLine(m4, 4)

		r := newReader(ulogger.TestLogger{}, store, 2)
		follow(t, r)

		v := r.MainView()
		require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaFloor}, v.Lookup(lane.Pack(7, 2)))
		require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaFloor}, v.Lookup(lane.Pack(7, 4)))
		require.Equal(t, lane.Answer{}, v.Lookup(lane.Pack(7, 5)), "the orphaned floor settled it")
	})
}

// A reset of the chain below the newest floor's anchor builds the index again from the older
// floor still on the chain, and a block above the reset reads unmined.
func TestReaderBuildsFromAnOlderFloorAfterAHistoricalReset(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newChain(t, store)

		a1 := c.minedLine(c.mined(nil, takes(t, 7, 1, 2, 3)), 2) // height 3
		writeFloors(t, store, a1, computeFloors(t, store, a1))

		b4 := c.mined(a1, takes(t, 7, 4, 5)) // height 4
		h5 := c.mined(b4)
		a2 := c.mined(h5, takes(t, 7, 6)) // height 6
		writeFloors(t, store, a2, computeFloors(t, store, a2))
		c.minedLine(a2, 3)

		r := newReader(ulogger.TestLogger{}, store, 2)
		follow(t, r)
		require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaFloor}, r.MainView().Lookup(lane.Pack(7, 6)))

		rebuilds := testutil.ToFloat64(prometheusLaneReaderRebuilds.WithLabelValues("deep_reorg"))

		// The reset: the best block goes back to height 5, so the floor anchored at 6 is off the chain.
		_, err := store.InvalidateBlock(context.Background(), &a2.hash)
		require.NoError(t, err)
		follow(t, r)
		require.Equal(t, h5.id, r.Snapshot().TipID())
		require.InDelta(t, rebuilds+1, testutil.ToFloat64(prometheusLaneReaderRebuilds.WithLabelValues("deep_reorg")), 0)

		v := r.MainView()
		require.Equal(t, a1.height, r.Snapshot().AnchorHeight())
		require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaFloor}, v.Lookup(lane.Pack(7, 3)))
		require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaRow, BlockID: b4.id, Height: b4.height}, v.Lookup(lane.Pack(7, 5)))
		require.Equal(t, lane.Answer{}, v.Lookup(lane.Pack(7, 6)), "taken above the reset")
	})
}

// slowHistory holds a read of every row of one lane until its deadline, as reading a long history
// can take longer than one read's deadline.
type slowHistory struct {
	Source
	lane uint8
}

func (s *slowHistory) LaneMapRowsEndingAbove(ctx context.Context, laneNum uint8, above uint64, maxHeight uint32) ([]lane.BlockMapRow, error) {
	if laneNum == s.lane {
		<-ctx.Done()

		return nil, ctx.Err()
	}

	return s.Source.LaneMapRowsEndingAbove(ctx, laneNum, above, maxHeight)
}

// A lane with a long history and no floor, all of it below every stored anchor, is found at start
// by a read of at most one row, so the start finishes even when reading the lane's whole history
// would pass its deadline.
func TestReaderFindsALongHistoryLaneWithNoFloorWithinTheDeadline(t *testing.T) {
	saved := readTimeout
	readTimeout = time.Second

	t.Cleanup(func() { readTimeout = saved })

	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newChain(t, store)

		b1 := c.mined(nil)
		rows := make([]lane.MapRow, 20_000)

		for i := range rows {
			// One row a 65,536-position chunk, as the map holds them.
			rows[i] = lane.MapRow{Lane: 3, First: uint64(i)<<16 + 1, Last: uint64(i)<<16 + 2, Tag: lane.RowTagRange} //nolint:gosec // i is small
		}

		require.NoError(t, store.InsertLaneMapRows(t.Context(), b1.id, rows))

		anchor := c.minedLine(b1, 3)
		seedFloor(t, store, anchor) // lane 0's floor only
		c.minedLine(anchor, 2)

		r := newReader(ulogger.TestLogger{}, &slowHistory{Source: store, lane: 3}, 2)
		r.startBlocks = 0

		_, err := r.step(context.Background(), chainhash.Hash{})
		require.NoError(t, err)
		last := uint64(len(rows)-1)<<16 + 2
		require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaFloor}, r.MainView().Lookup(lane.Pack(3, last)), "the lane's last row, folded from genesis")
		require.Equal(t, lane.Answer{}, r.MainView().Lookup(lane.Pack(3, last+1)))
	})
}

// A lane with no valid floor sends the walk to genesis, so every row of the lane on the chain is
// folded and the lane's floor holds it from position 1: found by a row the walk reads, or by the
// start's check of each lane with no floor when all its rows sit below every stored anchor.
func TestReaderWalksToGenesisForALaneWithNoFloor(t *testing.T) {
	for _, rowAbove := range []bool{true, false} {
		t.Run(fmt.Sprintf("a row above the anchor=%t", rowAbove), func(t *testing.T) {
			engines(t, func(t *testing.T, store blockchainstore.Store) {
				walksToGenesisForALaneWithNoFloor(t, store, rowAbove)
			})
		})
	}
}

func walksToGenesisForALaneWithNoFloor(t *testing.T, store blockchainstore.Store, rowAbove bool) {
	t.Helper()

	c := newChain(t, store)

	b1 := c.mined(nil, takes(t, 3, 5, 6))
	anchor := c.minedLine(b1, 3)
	seedFloor(t, store, anchor) // lane 0's floor only

	// The conversion's placeholder row: lane 255 position 1, at genesis only.
	placeholder := lane.Pack(lane.BackfillLane, lane.BackfillSlotSentinel)
	require.NoError(t, store.InsertLaneMapRows(context.Background(), 0, takes(t, lane.BackfillLane, lane.BackfillSlotSentinel)))

	var above []lane.MapRow
	if rowAbove {
		above = takes(t, 3, 7)
	}

	top := c.minedLine(c.mined(anchor, above), 2)
	if rowAbove {
		c.mined(top, takes(t, 5, 50)) // a lane with only a held row
	}

	source := &countingRows{Store: store, reads: map[uint32]int{}}
	r := newReader(ulogger.TestLogger{}, source, 2)
	r.startBlocks = 0
	follow(t, r)

	require.Equal(t, 1, source.of(b1.id), "the walk reached the lane's first row")

	v := r.MainView()
	require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaFloor}, v.Lookup(lane.Pack(3, 5)))
	require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaFloor}, v.Lookup(placeholder), "the placeholder's genesis row")
	took7 := lane.Answer{}
	if rowAbove {
		took7 = lane.Answer{Mined: true, Via: lane.ViaFloor}
	}

	require.Equal(t, took7, v.Lookup(lane.Pack(3, 7)))
	require.Equal(t, lane.Answer{}, v.Lookup(lane.Pack(3, 1)))
	require.False(t, r.Snapshot().BeforeStart(lane.Pack(3, 1)), "listed from position 1, not before the start")
	require.False(t, r.Snapshot().BeforeStart(lane.Pack(9, 1)), "a lane with no row on the chain")
	require.False(t, r.Snapshot().BeforeStart(lane.Pack(5, 1)), "a lane with only a held row, or none")

	if rowAbove {
		require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaRow, BlockID: r.Snapshot().TipID(), Height: r.Snapshot().TipHeight()}, v.Lookup(lane.Pack(5, 50)))
	}
}

// A start from stored floors that did not walk to genesis has seen every row of a lane with no floor:
// it proved none at or below the anchor. A position of that lane no row took reads as not mined,
// before and after the lane's first rows fold, never as unjudged.
func TestReaderFloorsStartReadsAnUnseenLaneAsNotMined(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newChain(t, store)

		anchor := c.minedLine(c.mined(nil), 3)
		seedFloor(t, store, anchor) // lane 0's floor only, and no lane has a row
		top := c.minedLine(anchor, 3)

		r := newReader(ulogger.TestLogger{}, store, 2)
		r.startBlocks = 0
		follow(t, r)
		require.Equal(t, anchor.height, r.Snapshot().StartHeight(), "the walk stopped at the floor's anchor")

		notMined := func(pos uint64, why string) {
			t.Helper()

			p := r.PlaceOnMain(pos)
			require.Empty(t, p.Unjudged, why)
			require.False(t, p.Mined, why)
			require.False(t, r.Snapshot().BeforeStart(pos), why)
		}

		notMined(lane.Pack(9, 1), "a lane the index never saw")

		took := c.mined(top, takes(t, 9, 2, 3))
		follow(t, r)
		require.Equal(t, Placement{Mined: true, BlockID: took.id, Height: took.height}, r.PlaceOnMain(lane.Pack(9, 2)))
		notMined(lane.Pack(9, 1), "below the lane's first row")

		c.minedLine(took, 3)
		follow(t, r)
		require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaFloor}, r.MainView().Lookup(lane.Pack(9, 2)), "the row folded")
		notMined(lane.Pack(9, 1), "below the lane's first folded row")
		notMined(lane.Pack(9, 4), "above it")
	})
}

// An older row of the chain ending above a stored floor, such as one the seeder wrote, sends the walk
// down to its block, which folds it; a fork's row ending above it does not.
func TestReaderFoldsOlderRowsEndingAboveTheFloor(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newChain(t, store)

		b1 := c.mined(nil)
		fork := c.mined(nil)
		anchor := c.minedLine(b1, 2)
		require.NoError(t, store.InsertLaneFloors(context.Background(), anchor.id, 0, []lane.Floor{{Lane: 7, Position: 1}}))
		require.NoError(t, store.InsertLaneMapRows(context.Background(), b1.id, takes(t, 7, 1)))
		require.NoError(t, store.InsertLaneMapRows(context.Background(), fork.id, takes(t, 7, 2)))
		c.minedLine(anchor, 3)

		r := newReader(ulogger.TestLogger{}, store, 2)
		r.startBlocks = 0
		follow(t, r)

		v := r.MainView()
		require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaFloor}, v.Lookup(lane.Pack(7, 1)))
		require.Equal(t, lane.Answer{}, v.Lookup(lane.Pack(7, 2)))
	})
}

// A new tip beyond the walk's reach whose chain holds the index's anchor carries on from the
// index's own floors: no block at or below that anchor is read again.
func TestReaderCarriesOnFromItsFloorsPastAGap(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newChain(t, store)

		b1 := c.mined(nil, takes(t, 6, 1))
		pending := c.add(b1)
		old := c.minedLine(c.mined(pending, takes(t, 6, 9)), 3) // a block with rows between pending and the anchor

		source := &countingRows{Store: store, reads: map[uint32]int{}}
		r := newReader(ulogger.TestLogger{}, source, 2)
		r.startBlocks, r.maxWalk, r.walkBatch = 0, 2, 2
		follow(t, r)
		require.Equal(t, 1, source.of(b1.id))

		b5 := c.mined(old, takes(t, 6, 2))
		c.minedLine(b5, 4)

		rebuilds := testutil.ToFloat64(prometheusLaneReaderRebuilds.WithLabelValues("gap"))

		follow(t, r)

		require.InDelta(t, rebuilds+1, testutil.ToFloat64(prometheusLaneReaderRebuilds.WithLabelValues("gap")), 0)
		require.Equal(t, 1, source.of(b1.id), "below the old anchor: not read again")
		require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaFloor}, r.MainView().Lookup(lane.Pack(6, 1)))
		require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaFloor}, r.MainView().Lookup(lane.Pack(6, 2)))

		// The index started from its own floors keeps their claim to hold every lane from position 1, so
		// a lane no row took reads not mined, never unjudged.
		unseen := r.PlaceOnMain(lane.Pack(9, 1))
		require.Empty(t, unseen.Unjudged)
		require.False(t, unseen.Mined)
		require.False(t, r.Snapshot().BeforeStart(lane.Pack(9, 1)))

		// A block below the old anchor still waiting for its rows takes them after the gap.
		require.NoError(t, store.InsertLaneMapRows(t.Context(), pending.id, takes(t, 6, 3)))
		require.NoError(t, store.SetBlockMinedSet(t.Context(), &pending.hash, nil))
		r.rereadRows(t.Context())
		require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaFloor}, r.MainView().Lookup(lane.Pack(6, 3)))
	})
}

// A block loaded before its mined step and folded with no rows takes them when they land, however
// late: its positions leave the floor's list. Until then the lanes checks are not judged.
func TestReaderFoldsTheLateRowsOfAFoldedBlock(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		ctx := t.Context()
		c := newChain(t, store)

		b1 := c.mined(nil, takes(t, 4, 1))
		pending := c.add(b1)
		top := c.mined(pending, takes(t, 5, 1))

		r := newReader(ulogger.TestLogger{}, store, 2)
		follow(t, r)

		// Every other block holds rows, so pending is the only block of the chain without any.
		tip := top
		for i := range 3 {
			tip = c.mined(tip, takes(t, 5, uint64(2+i))) //nolint:gosec // a small test position
		}

		follow(t, r)
		require.True(t, r.Snapshot().Folded(pending.id))
		require.Equal(t, lane.Answer{}, r.MainView().Lookup(lane.Pack(4, 2)))

		// Until its rows come, the lanes checks give no "not taken" on its chain.
		verdict := r.ParentJudge(ctx, tip.hash).JudgeParent(chainhash.Hash{1}, lane.Pack(4, 2), false)
		require.Equal(t, model.LaneParentVerdict{Unjudged: KindNoRows}, verdict)

		taken, unjudged, err := r.BlockRepeats(ctx, tip.hash, takes(t, 4, 2))
		require.NoError(t, err)
		require.Zero(t, taken)
		require.Equal(t, KindNoRows, unjudged)

		// Once they are stored, the duplicate check reads them and finds the repeat.
		require.NoError(t, store.InsertLaneMapRows(ctx, pending.id, takes(t, 4, 2)))
		require.NoError(t, store.SetBlockMinedSet(ctx, &pending.hash, nil))

		taken, unjudged, err = r.BlockRepeats(ctx, tip.hash, takes(t, 4, 2))
		require.NoError(t, err)
		require.Empty(t, unjudged)
		require.Equal(t, uint64(1), taken)

		r.rereadRows(ctx)

		require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaFloor}, r.MainView().Lookup(lane.Pack(4, 2)))
		require.Empty(t, r.rowsDue)
	})
}

type longFloorSource struct {
	Source
	headers []*model.BlockHeader
	metas   []*model.BlockHeaderMeta
	byHash  map[chainhash.Hash]uint32
	rows    map[uint32][]lane.MapRow
	anchor  uint32 // the stored floors' anchor height; 0 means 1
	idBase  uint32 // added to a block's height to give its ID
}

func (s *longFloorSource) anchorHeight() uint32 { return max(s.anchor, 1) }

func (s *longFloorSource) blockID(height uint32) uint32 { return s.idBase + height }

func (s *longFloorSource) GetBlockHeader(_ context.Context, hash *chainhash.Hash) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	h := s.byHash[*hash]
	return s.headers[h], s.metas[h], nil
}

func (s *longFloorSource) GetBlockHeaders(_ context.Context, hash *chainhash.Hash, n uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	from := s.byHash[*hash]
	var headers []*model.BlockHeader
	var metas []*model.BlockHeaderMeta
	for h := from; len(headers) < int(n); h-- {
		headers = append(headers, s.headers[h])
		metas = append(metas, s.metas[h])
		if h == 0 {
			break
		}
	}
	return headers, metas, nil
}

func (s *longFloorSource) LaneMapRows(_ context.Context, id uint32) ([]lane.MapRow, error) {
	return s.rows[id], nil
}

func (s *longFloorSource) LaneFloorAnchors(context.Context, uint32) ([]lane.FloorAnchor, error) {
	a := s.anchorHeight()
	return []lane.FloorAnchor{{Lane: 0, AnchorBlockID: s.blockID(a), AnchorHeight: a, AnchorHash: *s.headers[a].Hash()}}, nil
}

func (s *longFloorSource) LaneFloor(context.Context, uint8, uint32) (*lane.StoredFloor, error) {
	a := s.anchorHeight()
	return &lane.StoredFloor{Floor: lane.Floor{Lane: 0, Position: 1}, AnchorBlockID: s.blockID(a), AnchorHeight: a, AnchorHash: *s.headers[a].Hash()}, nil
}

func (s *longFloorSource) CheckBlockIsAncestorOfBlock(context.Context, []uint32, *chainhash.Hash) (bool, error) {
	return true, nil
}

func (s *longFloorSource) LaneMapRowsEndingAbove(context.Context, uint8, uint64, uint32) ([]lane.BlockMapRow, error) {
	return nil, nil
}

func (s *longFloorSource) LaneHasRowsAtOrBelow(context.Context, uint8, uint32) (bool, error) {
	return false, nil
}

func newLongFloorSource(tipHeight, idBase uint32) *longFloorSource {
	source := &longFloorSource{
		idBase:  idBase,
		headers: make([]*model.BlockHeader, tipHeight+1),
		metas:   make([]*model.BlockHeaderMeta, tipHeight+1),
		byHash:  make(map[chainhash.Hash]uint32, tipHeight+1),
		rows:    map[uint32][]lane.MapRow{},
	}
	for h := uint32(0); h <= tipHeight; h++ {
		header := &model.BlockHeader{Nonce: h, HashPrevBlock: &chainhash.Hash{}, HashMerkleRoot: &chainhash.Hash{}}
		if h > 0 {
			header.HashPrevBlock = source.headers[h-1].Hash()
		}
		source.headers[h] = header
		source.metas[h] = &model.BlockHeaderMeta{ID: idBase + h, Height: h, TxCount: 1, MinedSet: true}
		source.byHash[*header.Hash()] = h
	}

	return source
}

// A reader whose fold depth is past KeepFoldedBlocks keeps the anchor block it starts from.
func TestReaderStartKeepsItsAnchorPastKeepFoldedBlocks(t *testing.T) {
	const foldDepth = lane.KeepFoldedBlocks + 100
	const tipHeight = foldDepth + 4

	source := newLongFloorSource(tipHeight, 10_000) // IDs differ from heights
	source.anchor = tipHeight - foldDepth

	r := newReader(ulogger.TestLogger{}, source, foldDepth)
	r.startBlocks = 0
	idx, _, _, err := r.build(t.Context(), *source.headers[tipHeight].Hash(), nil)
	require.NoError(t, err)

	height, ok := idx.Snapshot().Main().Height(source.blockID(source.anchor))
	require.True(t, ok, "the anchor block at height 4 is kept")
	require.Equal(t, uint32(4), height)
}

func TestReaderFloorsStartRereadsUnfinishedBlockPastMetadataWindow(t *testing.T) {
	const tipHeight = lane.KeepFoldedBlocks + 4
	source := newLongFloorSource(tipHeight, 0)
	source.metas[2].TxCount, source.metas[2].MinedSet = 2, false

	r := newReader(ulogger.TestLogger{}, source, 2)
	r.startBlocks = 0
	idx, due, stats, err := r.build(t.Context(), *source.headers[tipHeight].Hash(), nil)
	require.NoError(t, err)
	require.Equal(t, "stored floors", stats.from)
	require.Equal(t, map[uint32]chainhash.Hash{2: *source.headers[2].Hash()}, due)
	state, _ := idx.Snapshot().Block(2)
	require.Equal(t, lane.BlockNoRows, state)
	require.Equal(t, 1, idx.Snapshot().Main().BlocksWithoutRows())

	source.rows[2] = takes(t, 9, 1)
	source.metas[2].MinedSet = true
	require.True(t, r.rereadInto(t.Context(), idx, due))
	require.Empty(t, due)
	require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaFloor}, idx.Snapshot().Main().Lookup(lane.Pack(9, 1)))

	// A mined step that finishes without rows releases the old block on the next tip update.
	delete(source.rows, 2)
	source.metas[2].MinedSet = false
	idx, due, _, err = r.build(t.Context(), *source.headers[tipHeight].Hash(), nil)
	require.NoError(t, err)
	source.metas[2].MinedSet = true
	require.Equal(t, uint64(1), idx.Snapshot().Main().RowsPendingBelow(3), "a start from stored floors loads it")
	require.True(t, r.rereadInto(t.Context(), idx, due))
	require.Empty(t, due)
	require.Zero(t, idx.Snapshot().Main().RowsPendingBelow(3))

	due[2] = *source.headers[2].Hash()
	require.False(t, r.rereadInto(t.Context(), idx, due), "a finished block read again publishes nothing")
	require.NoError(t, idx.SetTip(*source.headers[tipHeight].Hash()))
	state, _ = idx.Snapshot().Block(2)
	require.Equal(t, lane.BlockNotLoaded, state)
}

// A fork that joins the main chain below the newest stored floor's anchor is judged on a side index
// that starts from the older floor on its chain: the main chain's rows up to the fork point count,
// the rows above it do not.
func TestReaderJudgesADeepForkFromAnOlderFloor(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newChain(t, store)

		a1 := c.minedLine(c.mined(nil, takes(t, 7, 1, 2)), 1) // height 2
		writeFloors(t, store, a1, computeFloors(t, store, a1))

		m3 := c.mined(a1, takes(t, 7, 3))
		m4 := c.mined(m3, takes(t, 7, 4))
		a2 := c.minedLine(m4, 1) // height 5
		writeFloors(t, store, a2, computeFloors(t, store, a2))
		c.minedLine(a2, 4)

		r := newReader(ulogger.TestLogger{}, store, 2)
		follow(t, r)

		f4 := c.add(m3, takes(t, 7, 6))
		f5 := c.add(f4)

		v, ok := prepareView(r, context.Background(), f5.hash)
		require.True(t, ok)
		require.True(t, v.FloorValid())
		require.Equal(t, m3.height, v.Snapshot().AnchorHeight())

		require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaFloor}, v.Lookup(lane.Pack(7, 1)))
		require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaFloor}, v.Lookup(lane.Pack(7, 3)))
		require.Equal(t, lane.Answer{}, v.Lookup(lane.Pack(7, 4)), "the main chain took it above the fork point")
		require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaRow, BlockID: f4.id, Height: f4.height}, v.Lookup(lane.Pack(7, 6)))
		require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaFloor}, r.MainView().Lookup(lane.Pack(7, 4)), "the main index is unchanged")

		// f5's rows land after the side index was built.
		require.NoError(t, store.InsertLaneMapRows(context.Background(), f5.id, takes(t, 7, 8)))
		require.NoError(t, store.SetBlockMinedSet(context.Background(), &f5.hash, nil))
		r.rereadRows(context.Background())

		v, ok = prepareView(r, context.Background(), f5.hash)
		require.True(t, ok)
		require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaRow, BlockID: f5.id, Height: f5.height}, v.Lookup(lane.Pack(7, 8)))
	})
}

// eraReads counts the reads of floor anchors from an era height up.
type eraReads struct {
	blockchainstore.Store
	eras []uint32
	n    atomic.Int32
}

func (s *eraReads) LaneFloorAnchors(ctx context.Context, minAnchorHeight uint32) ([]lane.FloorAnchor, error) {
	if slices.Contains(s.eras, minAnchorHeight) {
		s.n.Add(1)
	}

	return s.Store.LaneFloorAnchors(ctx, minAnchorHeight)
}

// rulesOf is the script-rules height of the floor answer v gives for pos, and why it has none.
func rulesOf(t *testing.T, r *Reader, v *lane.ChainView, pos uint64) (uint32, string) {
	t.Helper()

	p := r.place(v, pos)
	require.True(t, p.Mined && p.Settled, "a floor answer: %+v", p)

	return p.RulesHeight, p.RulesUnknown
}

// requireRules asserts the script-rules height of pos's floor answer on v, 0 for one that is unknown.
func requireRules(t *testing.T, r *Reader, v *lane.ChainView, pos uint64, want uint32) {
	t.Helper()

	height, unknown := rulesOf(t, r, v, pos)
	require.Equal(t, want, height, "position %d", pos)

	if want == 0 {
		require.Equal(t, KindNotLoaded, unknown)
	} else {
		require.Empty(t, unknown)
	}
}

// writeEraSet stores every lane's floor at anchor as the pruner does at an era height: the computed
// floors, and an empty one for every other lane.
func writeEraSet(t *testing.T, store blockchainstore.Store, anchor *stored, computed ...lane.Floor) {
	t.Helper()

	floors := make([]lane.Floor, lane.MaxLane+1)
	for l := range floors {
		floors[l] = lane.EmptyFloor(uint8(l)) //nolint:gosec // l is at most MaxLane
	}

	if len(computed) == 0 {
		for _, f := range computeFloors(t, store, anchor) {
			computed = append(computed, f.Floor)
		}
	}

	for _, f := range computed {
		floors[f.Lane] = f
	}

	count, err := store.LaneLateRows(context.Background())
	require.NoError(t, err)
	require.NoError(t, store.InsertLaneFloors(context.Background(), anchor.id, count, floors))
}

// writeEveryFloor computes the floors at anchor and stores every lane's, as the pruner does.
func writeEveryFloor(t *testing.T, store blockchainstore.Store, anchor *stored) {
	t.Helper()

	computed := computeFloors(t, store, anchor)
	floors := make([]lane.Floor, 0, len(computed))

	for _, f := range computed {
		floors = append(floors, f.Floor)
	}

	require.NoError(t, store.InsertLaneFloors(context.Background(), anchor.id, 0, floors))
}

// A reader loads the floors stored at the era heights on every route that makes its index, and
// until it has them a floor answer that needs one has no script-rules height.
func TestReaderLoadsTheEraFloors(t *testing.T) {
	const genesisEra, chronicleEra uint32 = 3, 8

	// The default retention's late-row depth, so the forks' rows below are not late.
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.GlobalBlockHeightRetention, tSettings.UtxoStore.BlockHeightRetentionAdjustment = 288, 0

	enginesWith(t, tSettings, func(t *testing.T, store blockchainstore.Store) {
		ctx := t.Context()
		c := newChain(t, store)

		// The main block at height h takes position h of lane 7; block 2 also takes lane 8's only one.
		blocks := []*stored{nil}

		var tip *stored

		for h := uint64(1); h <= 14; h++ {
			rows := takes(t, 7, h)
			if h == 2 {
				rows = append(rows, takes(t, 8, 1)...)
			}

			tip = c.mined(tip, rows)
			blocks = append(blocks, tip)
		}

		// Lane 9's only row is on a fork below the era heights, which also has a floor at one.
		fork := c.mined(blocks[2], takes(t, 9, 1))
		require.NoError(t, store.InsertLaneFloors(ctx, fork.id, 0, []lane.Floor{{Lane: 7, Position: 100}}))

		source := &eraReads{Store: store, eras: []uint32{genesisEra, chronicleEra}}
		newEraReader := func() *Reader {
			r := newReader(ulogger.TestLogger{}, source, 2)
			r.eraHeights, r.eraRetry = []uint32{genesisEra, chronicleEra}, 0
			follow(t, r)

			return r
		}

		// Built from genesis, with no floor stored on this chain at an era height.
		r := newEraReader()
		r.loadMainEras(ctx, tip.hash)
		requireRules(t, r, r.MainView(), lane.Pack(7, 2), 0)

		// Only at lanes does an era with no floor stored on the chain warn, once a minute.
		for _, lanes := range []bool{false, true} {
			logger := &warnLogger{}
			warned := newReader(logger, store, 2)
			warned.eraHeights, warned.eraRetry, warned.minedWriteStopped = []uint32{genesisEra, chronicleEra}, 0, lanes
			follow(t, warned)
			warned.loadMainEras(ctx, tip.hash)
			warned.loadMainEras(ctx, tip.hash)

			var missing []string

			for _, line := range logger.lines {
				if strings.Contains(line, "no lane floors are stored") {
					missing = append(missing, line)
				}
			}

			if !lanes {
				require.Empty(t, missing)
				continue
			}

			require.Len(t, missing, 1)
			require.Contains(t, missing[0], fmt.Sprintf("at era height %d on this chain", genesisEra))
		}

		idx := r.idx.Load()
		rebuilds := testutil.ToFloat64(prometheusLaneReaderRebuilds.WithLabelValues("gap")) + testutil.ToFloat64(prometheusLaneReaderRebuilds.WithLabelValues("deep_reorg"))

		followCtx, stop := context.WithCancel(ctx)
		done := make(chan struct{})

		go func() {
			defer close(done)
			r.follow(followCtx)
		}()

		t.Cleanup(func() { stop(); <-done })

		rulesAt := func(pos uint64) uint32 {
			p := r.PlaceOnMain(pos)

			return p.RulesHeight
		}

		// The follower takes the floors stored later, lane 7's only.
		require.NoError(t, store.InsertLaneFloors(ctx, blocks[genesisEra].id, 0, []lane.Floor{{Lane: 7, Position: 4}}))
		require.NoError(t, store.InsertLaneFloors(ctx, blocks[chronicleEra].id, 0, []lane.Floor{{Lane: 7, Position: 9}}))
		require.Eventually(t, func() bool { return rulesAt(lane.Pack(7, 5)) == chronicleEra }, 15*time.Second, 10*time.Millisecond)

		requireRules(t, r, r.MainView(), lane.Pack(7, 2), genesisEra)
		requireRules(t, r, r.MainView(), lane.Pack(7, 10), 12)
		// Lane 8 has no floor at an era height, so its parents are not judged.
		requireRules(t, r, r.MainView(), lane.Pack(8, 1), 0)
		require.Equal(t, []uint32{genesisEra, chronicleEra}, r.Snapshot().ErasDue())

		writeEraSet(t, store, blocks[genesisEra])
		writeEraSet(t, store, blocks[chronicleEra])
		// Each era is published as it is read.
		require.Eventually(t, func() bool { return len(r.Snapshot().ErasDue()) == 0 }, 15*time.Second, 10*time.Millisecond, "every lane has a floor")
		require.Equal(t, genesisEra, rulesAt(lane.Pack(8, 1)))
		require.Same(t, idx, r.idx.Load(), "without a rebuild")
		require.InDelta(t, rebuilds, testutil.ToFloat64(prometheusLaneReaderRebuilds.WithLabelValues("gap"))+testutil.ToFloat64(prometheusLaneReaderRebuilds.WithLabelValues("deep_reorg")), 0)

		reads := source.n.Load()
		time.Sleep(2 * pollInterval)
		require.Equal(t, reads, source.n.Load(), "once loaded, no more reads")

		stop()
		<-done

		// Built from the stored floors.
		writeEveryFloor(t, store, blocks[12])

		r = newEraReader()
		r.loadMainEras(ctx, tip.hash)
		requireRules(t, r, r.MainView(), lane.Pack(7, 2), genesisEra)
		requireRules(t, r, r.MainView(), lane.Pack(7, 5), chronicleEra)

		// Rebuilt from the index's own floors, which carry the era floors: nothing is read again.
		r.maxWalk, r.walkBatch = 1, 1
		gaps := testutil.ToFloat64(prometheusLaneReaderRebuilds.WithLabelValues("gap"))
		reads = source.n.Load()

		longer := c.minedLine(tip, 4)
		follow(t, r)
		r.loadMainEras(ctx, longer.hash)
		require.InDelta(t, gaps+1, testutil.ToFloat64(prometheusLaneReaderRebuilds.WithLabelValues("gap")), 0)
		require.Equal(t, reads, source.n.Load())
		requireRules(t, r, r.MainView(), lane.Pack(7, 2), genesisEra)
		requireRules(t, r, r.MainView(), lane.Pack(7, 5), chronicleEra)

		// Side indexes, for forks that leave the main chain below its anchor. forkFrom is a fork of n
		// blocks from height from; its block at height h takes position 100+h.
		forkFrom := func(from, n int) []*stored {
			out := make([]*stored, 0, n)
			parent := blocks[from]

			for range n {
				parent = c.mined(parent, takes(t, 7, uint64(100+parent.height+1))) //nolint:gosec // small test heights
				out = append(out, parent)
			}

			return out
		}
		r = newEraReader()
		r.loadMainEras(ctx, longer.hash)

		view := func(b *stored) *lane.ChainView {
			v, ok := prepareView(r, ctx, b.hash)
			require.True(t, ok)
			require.True(t, v.FloorValid())
			require.NotSame(t, r.Snapshot(), v.Snapshot(), "the side index's view")

			return v
		}

		// Above both era blocks: the fork's chain holds them.
		above := forkFrom(9, 5)
		v := view(above[len(above)-1])
		requireRules(t, r, v, lane.Pack(7, 2), genesisEra)
		requireRules(t, r, v, lane.Pack(7, 5), chronicleEra)
		requireRules(t, r, v, lane.Pack(7, 110), v.Snapshot().AnchorHeight())

		// Below the Chronicle era block: its floor at that height is the fork's own, not yet written.
		between := forkFrom(5, 7)
		r.eraRetry = time.Hour
		reads = source.n.Load()
		v = view(between[len(between)-1])
		requireRules(t, r, v, lane.Pack(7, 2), genesisEra)
		requireRules(t, r, v, lane.Pack(7, 5), 0)
		requireRules(t, r, v, lane.Pack(7, 106), 0)
		require.Greater(t, source.n.Load(), reads)

		// An ask within eraRetry reads nothing.
		forkEra := between[2]
		require.Equal(t, chronicleEra, forkEra.height)
		writeEraSet(t, store, forkEra)

		reads = source.n.Load()
		requireRules(t, r, view(between[len(between)-1]), lane.Pack(7, 5), 0)
		require.Equal(t, reads, source.n.Load())

		// Rows the side index takes are read for again at once, by either re-read.
		for _, reread := range []func(){
			func() { r.bestMined = true; r.rereadRows(ctx) },
			func() { r.rereadDue(ctx, nil) },
		} {
			pending := c.add(between[len(between)-1])
			view(pending)
			require.NotEmpty(t, r.side.eraNext)
			require.NoError(t, store.InsertLaneMapRows(ctx, pending.id, takes(t, 7, uint64(200+pending.id)))) //nolint:gosec // small test IDs
			reread()
			require.Empty(t, r.side.eraNext)
		}

		r.eraRetry = 0
		v = view(between[len(between)-1])
		requireRules(t, r, v, lane.Pack(7, 5), chronicleEra)
		requireRules(t, r, v, lane.Pack(7, 106), chronicleEra)

		// Below both era blocks, with no floor of its own.
		below := forkFrom(1, 11)
		v = view(below[len(below)-1])
		requireRules(t, r, v, lane.Pack(7, 1), 0)
	})
}

// An anchor that passes an era height on a live index has no floor answer past the earlier eras
// until the follower reads the floors there.
func TestReaderLoadsAnEraTheAnchorPasses(t *testing.T) {
	const genesisEra, chronicleEra uint32 = 3, 8

	engines(t, func(t *testing.T, store blockchainstore.Store) {
		ctx := t.Context()
		c := newChain(t, store)

		blocks := []*stored{nil}

		var tip *stored

		for h := uint64(1); h <= 9; h++ {
			tip = c.mined(tip, takes(t, 7, h))
			blocks = append(blocks, tip)
		}

		writeEraSet(t, store, blocks[genesisEra])
		writeEraSet(t, store, blocks[chronicleEra])

		r := newReader(ulogger.TestLogger{}, store, 2)
		r.eraHeights, r.eraRetry = []uint32{genesisEra, chronicleEra}, 0
		follow(t, r)
		r.loadMainEras(ctx, tip.hash)

		require.Equal(t, uint32(7), r.Snapshot().AnchorHeight())
		requireRules(t, r, r.MainView(), lane.Pack(7, 2), genesisEra)
		requireRules(t, r, r.MainView(), lane.Pack(7, 5), 7)

		idx := r.idx.Load()
		tip = c.minedLine(tip, 2)
		follow(t, r)

		require.Same(t, idx, r.idx.Load())
		require.Equal(t, uint32(9), r.Snapshot().AnchorHeight())
		requireRules(t, r, r.MainView(), lane.Pack(7, 2), genesisEra)
		requireRules(t, r, r.MainView(), lane.Pack(7, 5), 0)

		r.loadMainEras(ctx, tip.hash)
		requireRules(t, r, r.MainView(), lane.Pack(7, 5), chronicleEra)

		// A rebuild reads the eras again at once, however long eraRetry is.
		const era, laterEra uint32 = 4, 6

		r = newReader(ulogger.TestLogger{}, store, 2)
		r.eraHeights, r.eraRetry = []uint32{era, laterEra}, time.Hour
		follow(t, r)
		r.loadMainEras(ctx, tip.hash)
		writeEraSet(t, store, blocks[era])
		r.loadMainEras(ctx, tip.hash)
		requireRules(t, r, r.MainView(), lane.Pack(7, 2), 0)

		r.maxWalk, r.walkBatch = 1, 1
		gaps := testutil.ToFloat64(prometheusLaneReaderRebuilds.WithLabelValues("gap"))
		tip = c.minedLine(tip, 4)
		follow(t, r)
		require.InDelta(t, gaps+1, testutil.ToFloat64(prometheusLaneReaderRebuilds.WithLabelValues("gap")), 0)

		r.loadMainEras(ctx, tip.hash)
		requireRules(t, r, r.MainView(), lane.Pack(7, 2), era)
	})
}

// lateRowChain is the chain the late-row tests use: the block at height h takes position 10h of
// lane 7, but for blocks 5 and 6: block 5's mined step has not run, block 6 holds only its coinbase.
// floorAt stores the era set at the block at height, lane 7's floor past the last position of taken.
func lateRowChain(t *testing.T, store blockchainstore.Store) (c *chain, blocks []*stored, tip *stored, floorAt func(height uint32, taken ...uint64)) {
	t.Helper()

	c = newChain(t, store)
	blocks = []*stored{nil}

	for h := uint64(1); h <= 14; h++ {
		switch h {
		case 5:
			tip = c.add(tip)
		case 6:
			tip = c.addCoinbaseOnly(tip)
		default:
			tip = c.mined(tip, takes(t, 7, 10*h))
		}

		blocks = append(blocks, tip)
	}

	floorAt = func(height uint32, taken ...uint64) {
		t.Helper()

		unused := roaring64.New()
		unused.AddRange(1, taken[len(taken)-1])

		for _, p := range taken {
			unused.Remove(p)
		}

		listed, err := lane.EncodeListed(unused)
		require.NoError(t, err)

		writeEraSet(t, store, blocks[height], lane.Floor{Lane: 7, Position: taken[len(taken)-1] + 1, Listed: listed})
	}

	return c, blocks, tip, floorAt
}

// A late row folded into the floors drops the loaded era floors at its block's height and above,
// which are read again; one the index never sees needs none.
func TestReaderDropsAnEraFloorOnALateRow(t *testing.T) {
	const genesisEra, chronicleEra uint32 = 3, 8

	// A late-row depth of 8.
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.GlobalBlockHeightRetention, tSettings.UtxoStore.BlockHeightRetentionAdjustment = 8, 0

	enginesWith(t, tSettings, func(t *testing.T, store blockchainstore.Store) {
		ctx := t.Context()
		_, blocks, tip, floorAt := lateRowChain(t, store)
		floorAt(genesisEra, 10, 20, 30)
		floorAt(chronicleEra, 10, 20, 30, 40, 70, 80)

		r := newReader(ulogger.TestLogger{}, store, 2)
		r.eraHeights, r.eraRetry = []uint32{genesisEra, chronicleEra}, 0
		follow(t, r)
		r.loadMainEras(ctx, tip.hash)

		requireRules(t, r, r.MainView(), lane.Pack(7, 40), chronicleEra)
		require.False(t, r.PlaceOnMain(lane.Pack(7, 50)).Mined)

		// Both blocks' rows arrive late, 8 or more blocks below the tip.
		require.NoError(t, store.InsertLaneMapRows(ctx, blocks[5].id, takes(t, 7, 50)))
		require.NoError(t, store.InsertLaneMapRows(ctx, blocks[6].id, takes(t, 7, 60)))
		require.NoError(t, store.SetBlockMinedSet(ctx, &blocks[5].hash, nil))

		follow(t, r)
		r.rereadRows(ctx)

		// Before the era floor is read again nothing stands in: the old one did not list 50.
		requireRules(t, r, r.MainView(), lane.Pack(7, 50), 0)
		requireRules(t, r, r.MainView(), lane.Pack(7, 40), 0)
		requireRules(t, r, r.MainView(), lane.Pack(7, 20), genesisEra)
		// Block 6 holds only its coinbase, so its row is never read: not mined, and no era is asked.
		require.Equal(t, Placement{}, r.PlaceOnMain(lane.Pack(7, 60)))

		// The late insert deleted the stored floor at the Chronicle era too.
		r.loadMainEras(ctx, tip.hash)
		requireRules(t, r, r.MainView(), lane.Pack(7, 50), 0)

		floorAt(chronicleEra, 10, 20, 30, 40, 50, 60, 70, 80)
		r.loadMainEras(ctx, tip.hash)
		requireRules(t, r, r.MainView(), lane.Pack(7, 50), chronicleEra)
	})
}

// heldFloor holds the first read of lane 7's floor at block once armed, after it has read it, until
// release is closed.
type heldFloor struct {
	blockchainstore.Store
	block            uint32
	armed            atomic.Bool
	once             sync.Once
	entered, release chan struct{}
}

func (s *heldFloor) LaneFloor(ctx context.Context, laneNum uint8, anchorBlockID uint32) (*lane.StoredFloor, error) {
	f, err := s.Store.LaneFloor(ctx, laneNum, anchorBlockID)

	if laneNum == 7 && anchorBlockID == s.block && s.armed.Load() {
		s.once.Do(func() {
			close(s.entered)
			<-s.release
		})
	}

	return f, err
}

// The follower reads era floors without the load token, so block validation does not wait for them,
// and drops what it read when a late row lands meanwhile.
func TestReaderReadsEraFloorsWithoutTheLoadToken(t *testing.T) {
	const genesisEra, chronicleEra uint32 = 3, 8

	// A late-row depth of 8.
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.GlobalBlockHeightRetention, tSettings.UtxoStore.BlockHeightRetentionAdjustment = 8, 0

	enginesWith(t, tSettings, func(t *testing.T, store blockchainstore.Store) {
		ctx := t.Context()
		c, blocks, tip, floorAt := lateRowChain(t, store)
		floorAt(genesisEra, 10, 20, 30)
		floorAt(chronicleEra, 10, 20, 30, 40, 70, 80)

		source := &heldFloor{Store: store, block: blocks[chronicleEra].id, entered: make(chan struct{}), release: make(chan struct{})}
		r := newReader(ulogger.TestLogger{}, source, 2)
		r.eraHeights, r.eraRetry = []uint32{genesisEra, chronicleEra}, 0
		follow(t, r)
		source.armed.Store(true)

		done := make(chan struct{})

		go func() {
			defer close(done)
			r.loadMainEras(ctx, tip.hash)
		}()

		release := sync.OnceFunc(func() { close(source.release) })

		t.Cleanup(func() {
			release()
			<-done
		})

		select {
		case <-source.entered:
		case <-time.After(10 * time.Second):
			require.Fail(t, "lane 7's floor at the Chronicle era was not read")
		}

		prepareCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()

		_, ok := prepareView(r, prepareCtx, c.mined(tip, takes(t, 7, 150)).hash)
		require.True(t, ok, "block validation is not held up by the read")

		require.NoError(t, store.InsertLaneMapRows(ctx, blocks[5].id, takes(t, 7, 50)))
		require.NoError(t, store.SetBlockMinedSet(ctx, &blocks[5].hash, nil))
		follow(t, r)
		r.rereadRows(ctx)

		release()
		<-done

		// The floor read before the late row lists position 50: stored, it would stand the anchor
		// height in for a coin mined below the Chronicle era.
		requireRules(t, r, r.MainView(), lane.Pack(7, 50), 0)

		floorAt(chronicleEra, 10, 20, 30, 40, 50, 60, 70, 80)
		r.loadMainEras(ctx, tip.hash)
		requireRules(t, r, r.MainView(), lane.Pack(7, 50), chronicleEra)
	})
}

// The process's reader takes its era heights from the chain's params.
func TestReaderStartTakesTheEraHeightsFromTheParams(t *testing.T) {
	store := newStore(t, "sqlite")
	c := newChain(t, store)

	blocks := []*stored{nil}

	var tip *stored

	for h := uint64(1); h <= 110; h++ {
		tip = c.mined(tip, takes(t, 7, h))
		blocks = append(blocks, tip)
	}

	writeEraSet(t, store, blocks[3])
	writeEraSet(t, store, blocks[8])

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
	tSettings.UtxoStore.LaneReaderHoleBudget = 0
	// A lane depth of 100.
	tSettings.GlobalBlockHeightRetention, tSettings.UtxoStore.BlockHeightRetentionAdjustment = 100, 0

	params := *tSettings.ChainCfgParams
	params.GenesisActivationHeight, params.ChronicleActivationHeight = 4, 9
	tSettings.ChainCfgParams = &params

	t.Cleanup(func() { Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil) })

	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)

	r := Start(ctx, ulogger.TestLogger{}, tSettings, store)

	require.Eventually(t, func() bool { return r.PlaceOnMain(lane.Pack(7, 2)).RulesHeight == 3 }, 15*time.Second, 10*time.Millisecond)
}

// pairedFloors holds each floor read until two are in flight at once.
type pairedFloors struct {
	blockchainstore.Store
	inFlight atomic.Int32
	paired   chan struct{}
	once     sync.Once
}

func (s *pairedFloors) LaneFloor(ctx context.Context, laneNum uint8, anchorBlockID uint32) (*lane.StoredFloor, error) {
	if s.inFlight.Add(1) >= 2 {
		s.once.Do(func() { close(s.paired) })
	}
	defer s.inFlight.Add(-1)

	select {
	case <-s.paired:
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	return s.Store.LaneFloor(ctx, laneNum, anchorBlockID)
}

// An era's floors are read several at a time, and come back in lane order.
func TestReaderReadsAnErasFloorsTogether(t *testing.T) {
	saved := readTimeout
	readTimeout = 5 * time.Second

	t.Cleanup(func() { readTimeout = saved })

	store := newStore(t, "sqlite")
	c := newChain(t, store)
	anchor := c.mined(nil, takes(t, 7, 1))
	tip := c.minedLine(anchor, 2)
	writeEraSet(t, store, anchor)

	source := &pairedFloors{Store: store, paired: make(chan struct{})}
	r := newReader(ulogger.TestLogger{}, source, 2)

	floors, ok, err := r.readEra(t.Context(), anchor.height, tip.hash)
	require.NoError(t, err)
	require.True(t, ok)
	require.Len(t, floors, lane.MaxLane+1)

	for l, f := range floors {
		require.Equal(t, l, int(f.Lane))
	}
}

// slowAnchors takes delay to list the floor anchors.
type slowAnchors struct {
	blockchainstore.Store
	delay time.Duration
}

func (s slowAnchors) LaneFloorAnchors(ctx context.Context, minAnchorHeight uint32) ([]lane.FloorAnchor, error) {
	time.Sleep(s.delay)

	return s.Store.LaneFloorAnchors(ctx, minAnchorHeight)
}

// A lane whose newest floor is empty is not floored, so a build does not walk down to it.
func TestReaderBuildPassesOverEmptyFloors(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newChain(t, store)

		blocks := []*stored{nil}

		var tip *stored

		for h := uint64(1); h <= 20; h++ {
			tip = c.mined(tip, takes(t, 7, h))
			blocks = append(blocks, tip)
		}

		writeEraSet(t, store, blocks[3])
		writeFloors(t, store, blocks[15], computeFloors(t, store, blocks[15]))

		source := &countingRows{Store: store, reads: map[uint32]int{}}
		r := newReader(ulogger.TestLogger{}, source, 2)
		r.startBlocks = 2
		follow(t, r)

		require.Positive(t, source.of(blocks[18].id))
		require.Zero(t, source.of(blocks[5].id), "no walk down to the empty floors")
	})
}

// prepareView is prepare reporting whether a view came back, for the tests.
func prepareView(r *Reader, ctx context.Context, hash chainhash.Hash) (*lane.ChainView, bool) {
	v, _ := r.prepare(ctx, hash)

	return v, v != nil
}

// A block block validation loaded before the follower moved the tip is not a reorg's loser: a
// parent the store says is mined at its height counts not_loaded, not off_chain, until the tip
// moves.
func TestReaderDoesNotCountANewBlockAboveTheTipAsOffChain(t *testing.T) {
	store := newStore(t, "sqlite")
	c := newChain(t, store)

	b1 := c.add(nil)

	r := newReader(ulogger.TestLogger{}, store, 100)
	follow(t, r)

	b2 := c.add(b1, takes(t, 4, 5))

	r.ShadowDuplicates(context.Background(), b2.hash, b2.id, false) // loads b2 ahead of the follower

	requireCounted(t, ReaderValidator, KindNotLoaded, lane.ViaNone, func() {
		r.CompareHeight(ReaderValidator, chainhash.Hash{}, lane.Pack(4, 5), true, b2.height)
	})

	follow(t, r)

	requireCounted(t, ReaderValidator, KindAgree, lane.ViaRow, func() {
		r.CompareHeight(ReaderValidator, chainhash.Hash{}, lane.Pack(4, 5), true, b2.height)
	})
}

// gatedHeaders holds every header read until release is closed.
type gatedHeaders struct {
	Source
	release chan struct{}
}

func (g *gatedHeaders) GetBlockHeaders(ctx context.Context, h *chainhash.Hash, n uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	<-g.release

	return g.Source.GetBlockHeaders(ctx, h, n)
}

// While a block's chain loads, its parents are held up to maxPendingParents; one more counts
// not_ready at once, and the held ones are each answered once the chain is in.
func TestBlockParentsHoldsUpToItsCapWhileTheChainLoads(t *testing.T) {
	store := newStore(t, "sqlite")
	c := newChain(t, store)

	b1 := c.add(nil)

	source := &gatedHeaders{Source: store, release: make(chan struct{})}
	close(source.release)

	r := newReader(ulogger.TestLogger{}, source, 100)
	follow(t, r)

	b2 := c.add(b1, takes(t, 8, 9))
	source.release = make(chan struct{})

	notReady := answers(ReaderBlockParent, KindNotReady, lane.ViaNone)
	agree := answers(ReaderBlockParent, KindAgree, lane.ViaRow)

	bp := r.BlockParents(context.Background(), b2.hash)

	const held = 100_000 // the cap the design states, written out so a changed cap fails here

	for i := 0; i <= held; i++ {
		bp.ObserveParent(chainhash.Hash{2}, lane.Pack(8, 9), []uint32{b2.id}, false)
	}

	require.Equal(t, notReady+1, answers(ReaderBlockParent, KindNotReady, lane.ViaNone), "one past the cap counts not_ready")
	require.Equal(t, agree, answers(ReaderBlockParent, KindAgree, lane.ViaRow), "the held ones wait for the chain")

	close(source.release)

	require.Eventually(t, func() bool {
		return answers(ReaderBlockParent, KindAgree, lane.ViaRow) == agree+held
	}, 10*time.Second, 10*time.Millisecond)

	time.Sleep(50 * time.Millisecond)
	require.Equal(t, agree+held, answers(ReaderBlockParent, KindAgree, lane.ViaRow), "each held parent answered once")
}

// A load for block validation publishes the index's size, though the tip has not moved. Under a
// budget of zero the follower's index spills the side block's row.
func TestPrepareUpdatesTheSizeGauges(t *testing.T) {
	store := newStore(t, "sqlite")
	c := newChain(t, store)

	b1 := c.add(nil)

	src := &emptiedRows{Source: store}
	r := newReader(ulogger.TestLogger{}, src, 100)
	r.over = r.newOverflow(0, time.Second)
	follow(t, r)

	c.add(b1)
	fork := c.add(b1, takes(t, 3, 4, 9)) // a side block; the best tip stays the first block at its height

	_, ok := prepareView(r, context.Background(), fork.hash)
	require.True(t, ok)

	st := r.Snapshot().Stats()
	require.Equal(t, float64(st.Blocks), testutil.ToFloat64(prometheusLaneReaderIndexBlocks))
	require.Equal(t, float64(st.Rows), testutil.ToFloat64(prometheusLaneReaderIndexRows))
	require.Equal(t, float64(st.Bytes), testutil.ToFloat64(prometheusLaneReaderIndexBytes))
	require.Equal(t, 1, st.Spilled)
	require.Equal(t, float64(1), testutil.ToFloat64(prometheusLaneReaderSpilledRows))

	// 9 is above the spilled row's first hole, 5: the row is read back from the blockchain store.
	readsOK := testutil.ToFloat64(prometheusLaneReaderOverflowReads.WithLabelValues("ok"))
	v, ok := prepareView(r, context.Background(), fork.hash)
	require.True(t, ok)
	require.Equal(t, lane.ViaUnread, v.Lookup(lane.Pack(3, 9)).Via, "not in memory yet: the read is queued")
	require.Eventually(t, func() bool { return v.Lookup(lane.Pack(3, 9)).Mined }, 5*time.Second, time.Millisecond)
	require.False(t, v.Lookup(lane.Pack(3, 7)).Mined)

	current.Store(r)
	t.Cleanup(func() { current.Store(nil) })
	require.NotZero(t, r.over.Stats().CachedBytes)
	require.Equal(t, float64(r.over.Stats().CachedBytes), testutil.ToFloat64(prometheusLaneReaderOverflowCacheBytes), "read when scraped")
	require.Equal(t, readsOK+1, testutil.ToFloat64(prometheusLaneReaderOverflowReads.WithLabelValues("ok")))

	// A second side block's row reads back missing: it cannot be judged, and it is counted.
	fork2 := c.add(b1, takes(t, 4, 4, 9))
	v2, ok := prepareView(r, context.Background(), fork2.hash)
	require.True(t, ok)

	mismatches := testutil.ToFloat64(prometheusLaneReaderMismatches)
	src.emptied.Store(true)
	require.Equal(t, lane.ViaUnread, v2.Lookup(lane.Pack(4, 9)).Via)
	require.Eventually(t, func() bool { return testutil.ToFloat64(prometheusLaneReaderMismatches) == mismatches+1 }, 5*time.Second, time.Millisecond)
	require.Equal(t, lane.ViaUnread, v2.Lookup(lane.Pack(4, 9)).Via)
}

// emptiedRows is a source whose LaneMapRows returns no rows once emptied is set.
type emptiedRows struct {
	Source
	emptied atomic.Bool
}

func (s *emptiedRows) LaneMapRows(ctx context.Context, blockID uint32) ([]lane.MapRow, error) {
	if s.emptied.Load() {
		return nil, nil
	}

	return s.Source.LaneMapRows(ctx, blockID)
}

// The parent check's shadow gives up on its own deadline while another load holds the token, and
// counts its parents not_ready.
func TestBlockParentsGivesUpOnItsOwnDeadline(t *testing.T) {
	store := newStore(t, "sqlite")
	c := newChain(t, store)

	b1 := c.add(nil)

	r := newReader(ulogger.TestLogger{}, store, 100)
	follow(t, r)

	b2 := c.add(b1)

	old := prepareTimeout
	prepareTimeout = 100 * time.Millisecond

	t.Cleanup(func() { prepareTimeout = old })

	r.loading <- struct{}{} // another load holds the token, and never lets go

	t.Cleanup(func() { <-r.loading })

	before := answers(ReaderBlockParent, KindNotReady, lane.ViaNone)

	bp := r.BlockParents(context.Background(), b2.hash)
	bp.ObserveParent(chainhash.Hash{2}, lane.Pack(8, 9), []uint32{b2.id}, false)

	require.Eventually(t, func() bool {
		return answers(ReaderBlockParent, KindNotReady, lane.ViaNone) == before+1
	}, 3*time.Second, 10*time.Millisecond)
}

// hangingSource holds the named read until its context ends, and records how long the first held
// read's context had left when it began.
type hangingSource struct {
	Source
	hang atomic.Value // the method name to hold, or ""
	left atomic.Int64 // the first held read's time left, in nanoseconds; -1 for no deadline
}

func (h *hangingSource) hold(ctx context.Context, method string) error {
	if name, _ := h.hang.Load().(string); name != method {
		return nil
	}

	left := int64(-1)
	if deadline, ok := ctx.Deadline(); ok {
		left = int64(time.Until(deadline))
	}

	h.left.CompareAndSwap(0, left)

	<-ctx.Done()

	return ctx.Err()
}

func (h *hangingSource) GetBestBlockHeader(ctx context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	if err := h.hold(ctx, "best"); err != nil {
		return nil, nil, err
	}

	return h.Source.GetBestBlockHeader(ctx)
}

func (h *hangingSource) GetBlockHeaders(ctx context.Context, hash *chainhash.Hash, n uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	if err := h.hold(ctx, "headers"); err != nil {
		return nil, nil, err
	}

	return h.Source.GetBlockHeaders(ctx, hash, n)
}

func (h *hangingSource) LaneMapRows(ctx context.Context, id uint32) ([]lane.MapRow, error) {
	if err := h.hold(ctx, "rows"); err != nil {
		return nil, err
	}

	return h.Source.LaneMapRows(ctx, id)
}

func (h *hangingSource) LaneHasRowsAtOrBelow(ctx context.Context, laneNum uint8, maxHeight uint32) (bool, error) {
	if err := h.hold(ctx, "unfloored"); err != nil {
		return false, err
	}

	return h.Source.LaneHasRowsAtOrBelow(ctx, laneNum, maxHeight)
}

func (h *hangingSource) LaneFloorAnchors(ctx context.Context, minAnchorHeight uint32) ([]lane.FloorAnchor, error) {
	if err := h.hold(ctx, "anchors"); err != nil {
		return nil, err
	}

	return h.Source.LaneFloorAnchors(ctx, minAnchorHeight)
}

func (h *hangingSource) LaneFloor(ctx context.Context, laneNum uint8, anchorBlockID uint32) (*lane.StoredFloor, error) {
	if err := h.hold(ctx, "floor"); err != nil {
		return nil, err
	}

	return h.Source.LaneFloor(ctx, laneNum, anchorBlockID)
}

// within runs fn and fails the test if it has not returned within 40 read deadlines, two seconds at
// the test's 50 ms.
func within(t *testing.T, fn func()) {
	t.Helper()

	done := make(chan struct{})

	go func() {
		defer close(done)

		fn()
	}()

	select {
	case <-done:
	case <-time.After(40 * readTimeout):
		t.Fatal("a hung read was not given up at its deadline")
	}
}

// Each read the follower and a block's ancestry load make has its own deadline, so a hung read
// ends without the caller's context ending, gives the load token back, and the next step
// succeeds.
func TestReaderGivesUpAHungRead(t *testing.T) {
	saved := readTimeout
	readTimeout = 50 * time.Millisecond

	t.Cleanup(func() { readTimeout = saved })

	tokenFree := func(t *testing.T, r *Reader) {
		t.Helper()

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()

		require.True(t, r.lockLoad(ctx), "the load token is given back")
		r.unlockLoad()
	}

	for _, method := range []string{"best", "headers", "rows", "anchors", "floor", "unfloored"} {
		t.Run("follower "+method, func(t *testing.T) {
			store := newStore(t, "sqlite")
			c := newChain(t, store)
			anchor := c.line(c.add(nil, takes(t, 2, 7)), 1)
			seedFloor(t, store, anchor)
			c.line(anchor, 2)

			source := &hangingSource{Source: store}
			source.hang.Store(method)

			r := newReader(ulogger.TestLogger{}, source, 2)

			within(t, func() {
				_, err := r.step(context.Background(), chainhash.Hash{})
				require.Error(t, err)
			})
			tokenFree(t, r)

			left := time.Duration(source.left.Load())
			require.Positive(t, left, "the held read had a deadline")
			require.LessOrEqual(t, left, readTimeout, "the held read had its own read deadline")

			source.hang.Store("")
			follow(t, r)
		})
	}

	// An era read has one deadline for all its reads: the floor reads get what the listing left.
	t.Run("era floors", func(t *testing.T) {
		short := readTimeout
		readTimeout = time.Second

		defer func() { readTimeout = short }()

		store := newStore(t, "sqlite")
		c := newChain(t, store)
		anchor := c.mined(nil, takes(t, 2, 7))
		tip := c.minedLine(anchor, 2)
		writeEraSet(t, store, anchor)

		source := &hangingSource{Source: slowAnchors{Store: store, delay: readTimeout / 2}}
		source.hang.Store("floor")
		r := newReader(ulogger.TestLogger{}, source, 2)

		within(t, func() {
			_, _, err := r.readEra(context.Background(), anchor.height, tip.hash)
			require.Error(t, err)
		})

		left := time.Duration(source.left.Load())
		require.Positive(t, left, "the held reads had a deadline")
		require.LessOrEqual(t, left, readTimeout/2, "the era read's, half spent by the listing")
	})

	t.Run("ancestry walk", func(t *testing.T) {
		store := newStore(t, "sqlite")
		c := newChain(t, store)

		b1 := c.add(nil)
		c.line(b1, 8)

		source := &hangingSource{Source: store}
		r := newReader(ulogger.TestLogger{}, source, 100)
		r.startBlocks = 3
		follow(t, r)

		fork := c.line(b1, 7)

		source.hang.Store("headers")

		within(t, func() {
			_, kind := r.prepare(context.Background(), fork.hash)
			require.Equal(t, KindNotReady, kind)
		})
		tokenFree(t, r)

		source.hang.Store("")

		_, kind := r.prepare(context.Background(), fork.hash)
		require.NotEqual(t, KindNotReady, kind)
	})
}

// A walk back whose batch is full and ends at genesis has reached the start of the chain: it loads
// the blocks it read rather than asking for genesis's parent.
func TestReaderWalkEndsAtGenesisInAFullBatch(t *testing.T) {
	store := newStore(t, "sqlite")
	c := newChain(t, store)

	anchor := c.line(c.add(nil), 9) // the main chain, 12 blocks, with a floor at height 10
	seedFloor(t, store, anchor)
	c.line(anchor, 2)

	r := newReader(ulogger.TestLogger{}, store, 2)
	r.startBlocks = 3
	follow(t, r)
	require.Equal(t, uint32(10), r.Snapshot().StartHeight())

	// A fork of 10 blocks from genesis: the walk from its tip reads them and genesis, 11 headers,
	// exactly one batch.
	fork := c.line(c.add(nil, takes(t, 4, 3)), 9)
	require.Equal(t, uint32(10), fork.height)

	r.maxWalk, r.walkBatch = 11, 11

	v, kind := r.prepare(context.Background(), fork.hash)
	require.Empty(t, kind)
	require.NotNil(t, v)
	require.True(t, v.Lookup(lane.Pack(4, 3)).Mined, "the fork's rows are loaded")
}

// While the source connects, the Reader is already the process's, and its parent checks count
// not_ready; a failed connect is retried, and once one succeeds the Reader follows the chain, folding
// at the UTXO store retention with its adjustment.
func TestReaderCountsNotReadyWhileItConnects(t *testing.T) {
	store := newStore(t, "sqlite")
	c := newChain(t, store)
	b1 := c.add(nil, takes(t, 2, 7, 9))

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
	tSettings.UtxoStore.LaneReaderHoleBudget = 0
	tSettings.GlobalBlockHeightRetention, tSettings.UtxoStore.BlockHeightRetentionAdjustment = 200, 88

	t.Cleanup(func() { Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil) })

	ctx, cancel := context.WithCancel(t.Context())

	var attempts atomic.Int32

	release := make(chan struct{})

	r := StartConnecting(ctx, ulogger.TestLogger{}, tSettings, func(ctx context.Context) (Source, error) {
		if attempts.Add(1) == 1 {
			return nil, errors.NewServiceError("not yet")
		}

		select {
		case <-release:
			return store, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}, 10*time.Millisecond)

	require.Same(t, r, Current())
	require.False(t, r.minedWriteStopped, "set from the step: only lanes stops the mined write")

	requireCounted(t, ReaderValidator, KindNotReady, lane.ViaNone, func() {
		Current().CompareHeight(ReaderValidator, chainhash.Hash{}, lane.Pack(2, 7), true, b1.height)
	})

	require.Eventually(t, func() bool { return attempts.Load() >= 2 }, 5*time.Second, 5*time.Millisecond, "a failed connect is retried")

	close(release)

	require.Eventually(t, func() bool { return r.Snapshot() != nil }, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, uint32(288), r.idx.Load().FoldDepth(), "the index folds at global_blockHeightRetention plus the adjustment")

	requireCounted(t, ReaderValidator, KindAgree, lane.ViaRow, func() {
		Current().CompareHeight(ReaderValidator, chainhash.Hash{}, lane.Pack(2, 7), true, b1.height)
	})

	// Ending the Reader's context closes its overflow, which cancels the reads' context: this
	// store's read honours it, so a spilled row's read fails.
	cancel()

	select {
	case <-r.over.Done():
	case <-time.After(5 * time.Second):
		require.Fail(t, "the overflow did not close when the Reader's context ended")
	}

	require.Equal(t, lane.ViaUnread, r.MainView().Lookup(lane.Pack(2, 9)).Via)
	require.Eventually(t, func() bool { return r.over.Stats().Failures == 1 }, 5*time.Second, time.Millisecond)

	// At lanes the Reader is made knowing the mined write has stopped, before it is published.
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
	lanesCtx, lanesCancel := context.WithCancel(t.Context())

	defer lanesCancel()

	lanes := StartConnecting(lanesCtx, ulogger.TestLogger{}, tSettings, func(context.Context) (Source, error) {
		return nil, errors.NewServiceError("never")
	}, time.Hour)
	require.Same(t, lanes, Current())
	require.True(t, lanes.minedWriteStopped)
}

// MinedOnMainChain is the stuck-flag clear's judge at rows and lanes: a position in a row of a block on
// the main chain is mined, and an index not built yet, a missing position or an unlisted one is not.
func TestReaderMinedOnMainChain(t *testing.T) {
	r := newReader(ulogger.TestLogger{}, nil, testFoldDepth)

	mined, reason := r.MinedOnMainChain(lane.Pack(3, 2))
	require.False(t, mined)
	require.Equal(t, "not_ready", reason, "no index yet")

	mined, reason = r.MinedOnMainChain(lane.None)
	require.False(t, mined)
	require.Equal(t, "not_ready", reason, "no index yet, whatever the position")

	var none *Reader

	mined, reason = none.MinedOnMainChain(lane.None)
	require.False(t, mined)
	require.Equal(t, "not_ready", reason, "a nil Reader")

	idx := lane.NewIndex(testFoldDepth)
	require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: 1, Height: 1, Hash: benchBlockHash(1)},
		[]lane.MapRow{{Lane: 3, First: 1, Last: 5, Tag: lane.RowTagRange}}))
	require.NoError(t, idx.SetTip(benchBlockHash(1)))
	r.idx.Store(idx)

	mined, reason = r.MinedOnMainChain(lane.Pack(3, 2))
	require.True(t, mined)
	require.Empty(t, reason)

	mined, reason = r.MinedOnMainChain(lane.Pack(3, 9))
	require.False(t, mined)
	require.Equal(t, "not_mined", reason)

	mined, reason = r.MinedOnMainChain(lane.None)
	require.False(t, mined)
	require.Equal(t, "no_position", reason)
}

// TestUnreadRowCannotJudge: a spilled row whose hole data is not in memory, because the store refuses
// or its read has not landed yet, makes the pruner, the shadow comparisons and the stuck-flag check
// answer "cannot judge", never mined or unmined.
func TestUnreadRowCannotJudge(t *testing.T) {
	t.Cleanup(func() { current.Store(nil) })

	for _, tc := range []struct {
		name    string
		refuses bool
	}{
		{name: "the store refuses the read", refuses: true},
		{name: "the read has not landed yet"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			release := make(chan struct{})

			p := newPruneIndex(t, 100).at(150, laneRows(t, 7, 500)).at(250, laneRows(t, 9, 39, 41, 42)).fork(5000, 249, 250, laneRows(t, 11, 60, 62))

			// More fork blocks at 250 than the overflow's queue holds take lane 11 too.
			for id := uint32(5001); id <= 5070; id++ {
				p = p.fork(id, 249, 250, laneRows(t, 11, 60, 62))
			}
			p.over = lane.NewOverflow(0, func(_ context.Context, id uint32) ([]lane.MapRow, error) {
				if tc.refuses {
					return nil, errors.NewServiceError("the blockchain service is down")
				}

				<-release

				return p.rowsOf(id), nil
			}, time.Minute)

			r := p.build(300)
			current.Store(r)

			dropped := testutil.ToFloat64(prometheusLaneReaderOverflowDropped)

			// 41 is above the row's first hole, 40, so the lookup needs the spilled hole data.
			require.Equal(t, lane.Answer{Via: lane.ViaUnread}, r.MainView().Lookup(lane.Pack(9, 41)))

			requireCounted(t, ReaderValidator, KindNotLoaded, lane.ViaUnread, func() {
				r.CompareHeight(ReaderValidator, spenderHash, lane.Pack(9, 41), false, 0)
			})

			// Today says mined at 250; the main chain has no row, and the fork block at 250 cannot be read.
			requireCounted(t, ReaderValidator, KindNotLoaded, lane.ViaUnread, func() {
				r.CompareHeight(ReaderValidator, spenderHash, lane.Pack(11, 62), true, 250)
			})

			requireCounted(t, ReaderBlockParent, KindNotLoaded, lane.ViaUnread, func() {
				r.CompareBlocks(ReaderBlockParent, r.MainView(), spenderHash, lane.Pack(9, 41), []uint32{250})
			})

			requireCounted(t, ReaderBlockDuplicate, KindNotLoaded, lane.ViaUnread, func() {
				r.compareDuplicates(r.MainView(), KindNotReady, spenderHash, 250, false)
			})

			// Below the first hole the entry answers without a read.
			require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaRow, BlockID: 250, Height: 250}, r.MainView().Lookup(lane.Pack(9, 39)))

			j := r.PruneJudge(PruneStoreUtxoset)
			unread := testutil.ToFloat64(prometheusLanePrunerLookups.WithLabelValues(PruneStoreUtxoset, lane.ViaUnread.String()))
			require.Equal(t, PruneVerdict{PruneCannotJudge, ReasonNotLoaded}, j.Judge(TodayDelete, candidate(lane.Pack(7, 500), lane.Pack(9, 41))))
			require.Equal(t, PruneVerdict{PruneCannotJudge, ReasonNotLoaded}, j.Judge(TodayDelete, candidate(lane.Pack(7, 500), lane.Pack(11, 62))), "only a fork block took it, and its row cannot be read")

			reason2, a := j.position(true, lane.Pack(11, 62), false)
			require.Equal(t, reasonNotLoaded, reason2)
			require.Equal(t, lane.ViaUnread, a.Via, "the answer the pruner logs says why")
			j.Done()
			require.Equal(t, unread+3, testutil.ToFloat64(prometheusLanePrunerLookups.WithLabelValues(PruneStoreUtxoset, lane.ViaUnread.String())))

			mined, reason := r.MinedOnMainChain(lane.Pack(9, 41))
			require.False(t, mined)
			require.Equal(t, "not_loaded", reason)

			if tc.refuses {
				taken, judged := r.JudgeTakenWait(t.Context(), r.Snapshot(), r.MainView(), lane.Pack(9, 41))
				require.Equal(t, []bool{false, false}, []bool{taken, judged}, "a caller that waits still cannot judge a row the store refuses")

				mined, reason = r.MinedOnMainChainWait(t.Context(), lane.Pack(9, 41))
				require.Equal(t, []any{false, "not_loaded"}, []any{mined, reason}, "a caller that waits still cannot judge a row the store refuses")

				return
			}

			require.Zero(t, p.over.Stats().Failures, "a read still running marks nothing")

			// Block 250's read is still running, so the fork blocks past the queue's 64 were dropped.
			first := p.over.Stats().Dropped
			require.NotZero(t, first)
			require.Equal(t, float64(first), testutil.ToFloat64(prometheusLaneReaderOverflowDropped)-dropped)

			// Asking again drops the same blocks again, and the counter counts each drop.
			_, _, _, judged := r.Snapshot().OffMainTaker(lane.Pack(11, 62))
			require.False(t, judged)
			require.Greater(t, p.over.Stats().Dropped, first)
			require.Equal(t, float64(p.over.Stats().Dropped), testutil.ToFloat64(prometheusLaneReaderOverflowDropped)-dropped)

			taken, judged := JudgeTaken(r.Snapshot(), r.MainView(), lane.Pack(9, 41))
			require.Equal(t, []bool{false, false}, []bool{taken, judged}, "the spilled row is not read yet")

			time.AfterFunc(10*time.Millisecond, func() { close(release) })

			taken, judged = r.JudgeTakenWait(t.Context(), r.Snapshot(), r.MainView(), lane.Pack(9, 41))
			require.Equal(t, []bool{true, true}, []bool{taken, judged}, "a caller that waits is judged once the read lands")

			mined, reason = r.MinedOnMainChainWait(t.Context(), lane.Pack(9, 41))
			require.Equal(t, []any{true, ""}, []any{mined, reason}, "a caller that waits gets the answer once the read lands")

			// A read that lands between the first answer and the check of whether to wait is asked about again.
			judgeTakenFirst = func(*lane.IndexSnapshot, *lane.ChainView, uint64) (bool, bool) { return false, false }
			t.Cleanup(func() { judgeTakenFirst = JudgeTaken })

			taken, judged = r.JudgeTakenWait(t.Context(), r.Snapshot(), r.MainView(), lane.Pack(9, 41))
			require.Equal(t, []bool{true, true}, []bool{taken, judged}, "the stale first answer is not returned")
		})
	}
}

// JudgeTaken answers only what the index can tell: a position below what it holds, a view whose
// older blocks it does not hold or whose floors do not hold, or a negative lookup while a block of
// the view has no rows, is not judged.
func TestJudgeTaken(t *testing.T) {
	const (
		onMain = iota
		pendingMain
		disconnectedFork
		forkWithoutRows
		forkBesidePendingMain
		idSet
		belowAnchor
		noView
	)

	view := func(t *testing.T, chain int) (*lane.IndexSnapshot, *lane.ChainView) {
		t.Helper()

		if chain == belowAnchor {
			// Blocks 100 to 105 each take their own height in lane 1; 100 to 103 fold into the floors.
			idx := lane.NewIndex(2)
			for h := uint32(100); h <= 105; h++ {
				require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: h, Height: h, Hash: benchBlockHash(h), Parent: benchBlockHash(h - 1), TxCount: 1}, takes(t, 1, uint64(h))))
				require.NoError(t, idx.SetTip(benchBlockHash(h)))
			}

			snap := idx.Snapshot()
			require.Equal(t, uint32(103), snap.AnchorHeight())

			v, ok := snap.ViewFrom(benchBlockHash(101))
			require.True(t, ok)

			return snap, v
		}

		idx := lane.NewIndex(testFoldDepth)
		require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: 100, Height: 100, Hash: benchBlockHash(100), Parent: benchBlockHash(99), TxCount: 1}, takes(t, 1, 5, 6)))

		tip, from := benchBlockHash(100), benchBlockHash(100)

		switch chain {
		case pendingMain:
			tip, from = benchBlockHash(101), benchBlockHash(101)
			require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: 101, Height: 101, Hash: tip, Parent: benchBlockHash(100), TxCount: 5, RowsPending: true}, nil))
		case disconnectedFork:
			// A fork block whose parent the index never loaded.
			from = benchBlockHash(300)
			require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: 300, Height: 300, Hash: from, Parent: benchBlockHash(299), TxCount: 1}, takes(t, 1, 50)))
		case forkWithoutRows:
			from = benchBlockHash(201)
			require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: 201, Height: 101, Hash: from, Parent: benchBlockHash(100), TxCount: 5, RowsPending: true}, nil))
		case forkBesidePendingMain:
			// The main tip's rows have not come, but the judged fork leaves the main chain below it.
			tip, from = benchBlockHash(101), benchBlockHash(201)
			require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: 101, Height: 101, Hash: tip, Parent: benchBlockHash(100), TxCount: 5, RowsPending: true}, nil))
			require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: 201, Height: 101, Hash: from, Parent: benchBlockHash(100), TxCount: 1}, takes(t, 1, 7)))
		}

		require.NoError(t, idx.SetTip(tip))

		snap := idx.Snapshot()
		if chain == noView {
			return snap, nil
		}

		if chain == idSet {
			return snap, snap.ViewOfIDs(map[uint32]bool{100: true})
		}

		v, ok := snap.ViewFrom(from)
		require.True(t, ok)

		return snap, v
	}

	for _, tc := range []struct {
		name          string
		chain         int
		none          bool
		pos           uint64
		taken, judged bool
	}{
		{"a row takes it", onMain, false, lane.Pack(1, 5), true, true},
		{"no row takes it", onMain, false, lane.Pack(1, 9), false, true},
		{"below what the index holds", onMain, false, lane.Pack(1, 3), false, false},
		{"a main-chain block has no rows yet", pendingMain, false, lane.Pack(1, 9), false, false},
		{"a fork the index holds only part of", disconnectedFork, false, lane.Pack(1, 9), false, false},
		{"a fork block of the view has no rows yet", forkWithoutRows, false, lane.Pack(1, 9), false, false},
		{"a main-chain block above the fork's join has no rows yet", forkBesidePendingMain, false, lane.Pack(1, 9), false, true},
		{"a view given as a set of block IDs", idSet, false, lane.Pack(1, 9), false, false},
		{"a view that ends below the anchor, where the floors do not hold", belowAnchor, false, lane.Pack(1, 101), false, false},
		{"no view of the chain", noView, false, lane.Pack(1, 5), false, false},
		{"an invalid position", onMain, false, 0, false, false},
		{"no snapshot", onMain, true, lane.Pack(1, 5), false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var (
				snap *lane.IndexSnapshot
				v    *lane.ChainView
			)

			if !tc.none {
				snap, v = view(t, tc.chain)
			}

			taken, judged := JudgeTaken(snap, v, tc.pos)
			require.Equal(t, tc.taken, taken)
			require.Equal(t, tc.judged, judged)
		})
	}
}
