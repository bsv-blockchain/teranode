package blockassembly

import (
	"context"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockassembly/subtreeprocessor"
	"github.com/bsv-blockchain/teranode/settings"
	blockchain_store "github.com/bsv-blockchain/teranode/stores/blockchain"
	blockchainoptions "github.com/bsv-blockchain/teranode/stores/blockchain/options"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	utxoaerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/stores/utxo/utxoset"
	testAerospike "github.com/bsv-blockchain/teranode/test/utils/aerospike"
	"github.com/bsv-blockchain/teranode/test/utils/postgres"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/lanereader/lanetest"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/usql"
	"github.com/jellydator/ttlcache/v3"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// laneTestStore is a store the dry run can read the window of.
type laneTestStore interface {
	utxo.Store
	utxo.LaneWindowReader
}

func laneShadowSettings(t *testing.T) *settings.Settings {
	t.Helper()

	ts := test.CreateBaseTestSettings(t)
	ts.UtxoStore.LaneMigration = settings.LaneMigrationShadow

	return ts
}

func newLaneUtxosetStore(t *testing.T) laneTestStore {
	t.Helper()

	return openLaneUtxosetStore(t, false)
}

// newLaneUtxosetCopyStore is newLaneUtxosetStore with every lane column, as after
// prepare-lane-schema and a restart, so a child keeps its parents' positions.
func newLaneUtxosetCopyStore(t *testing.T) laneTestStore {
	t.Helper()

	return openLaneUtxosetStore(t, true)
}

func openLaneUtxosetStore(t *testing.T, prepare bool) laneTestStore {
	t.Helper()

	dsn, cleanup, err := postgres.SetupTestPostgresContainer()
	test.SkipIfContainerUnavailable(t, err)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cleanup() })

	u, err := url.Parse(dsn)
	require.NoError(t, err)

	s, err := utxoset.New(context.Background(), ulogger.TestLogger{}, laneShadowSettings(t), u)
	require.NoError(t, err)

	if prepare {
		require.NoError(t, s.PrepareLaneSchema(context.Background()))
		require.NoError(t, s.Close(context.Background()))

		s, err = utxoset.New(context.Background(), ulogger.TestLogger{}, laneShadowSettings(t), u)
		require.NoError(t, err)
	}

	t.Cleanup(func() { _ = s.Close(context.Background()) })

	return s
}

// laneAerospikeURL starts an Aerospike container for the test and returns its store URL.
func laneAerospikeURL(t *testing.T) *url.URL {
	t.Helper()

	aerospikeURL, cleanup, err := testAerospike.InitAerospikeContainer()
	test.SkipIfContainerUnavailable(t, err)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cleanup() })

	storeURL, err := url.Parse(aerospikeURL)
	require.NoError(t, err)

	return storeURL
}

// openLaneAerospikeStore is utxoaerospike.New, repeated for up to 30s while it times out: its first
// command on a just-started server has a 1s limit that no setting lengthens.
func openLaneAerospikeStore(t *testing.T, tSettings *settings.Settings, storeURL *url.URL) *utxoaerospike.Store {
	t.Helper()

	deadline := time.Now().Add(30 * time.Second)

	for {
		store, err := utxoaerospike.New(context.Background(), ulogger.TestLogger{}, tSettings, storeURL)
		// New keeps only the text of the client's error, so errors.Is cannot find it.
		if err != nil && strings.Contains(err.Error(), "command execution timed out on client") && time.Now().Before(deadline) {
			time.Sleep(200 * time.Millisecond)

			continue
		}

		require.NoError(t, err)

		return store
	}
}

func newLaneAerospikeStore(t *testing.T) laneTestStore {
	t.Helper()

	return openLaneAerospikeStore(t, laneShadowSettings(t), laneAerospikeURL(t))
}

// laneTestTx is a distinct transaction with two outputs.
func laneTestTx(t *testing.T, seed uint32) *bt.Tx {
	t.Helper()

	tx := bt.NewTx()
	require.NoError(t, tx.From("00000000000000000000000000000000000000000000000000000000000000bb", seed,
		"76a914000000000000000000000000000000000000000088ac", 1_000_000))
	require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1_000))
	require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1_000))

	return tx
}

func laneTestChild(t *testing.T, parent *bt.Tx) *bt.Tx {
	t.Helper()

	child := bt.NewTx()
	require.NoError(t, child.FromUTXOs(&bt.UTXO{
		TxIDHash:      parent.TxIDChainHash(),
		Vout:          0,
		LockingScript: parent.Outputs[0].LockingScript,
		Satoshis:      parent.Outputs[0].Satoshis,
	}))
	require.NoError(t, child.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 500))

	return child
}

func laneTestHash(id uint32) chainhash.Hash {
	var h chainhash.Hash

	h[0], h[1], h[2], h[3], h[31] = byte(id), byte(id>>8), byte(id>>16), byte(id>>24), 0xab

	return h
}

// laneTestIndex is a lane index of main-chain blocks 900 to 1010, block ID equal to height, whose
// rows take: lane 1 positions 1 to 10 in block 905 (folded into the floor at tip 1010), 20 in
// block 1003, 61 in block 1004 and 60 in block 1008. The blocks at the pending heights still wait for
// their mined step.
func laneTestIndex(t *testing.T, pending ...uint32) *lane.Index {
	t.Helper()

	idx := lane.NewIndex(lanetest.Depth)

	takes := map[uint32][]uint64{905: {1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, 1003: {20}, 1004: {61}, 1008: {60}}

	for h := uint32(900); h <= 1010; h++ {
		var rows []lane.MapRow

		if ps, ok := takes[h]; ok {
			var err error

			rows, err = lane.BuildMapRows(1, roaring64.BitmapOf(ps...))
			require.NoError(t, err)
		}

		require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: h, Height: h, Hash: laneTestHash(h), Parent: laneTestHash(h - 1), RowsPending: slices.Contains(pending, h)}, rows))
	}

	require.NoError(t, idx.SetTip(laneTestHash(1010)))

	return idx
}

func laneTestIDs(from, to uint32) map[uint32]bool {
	ids := map[uint32]bool{}
	for h := from; h <= to; h++ {
		ids[h] = true
	}

	return ids
}

// TestLaneRestartDryRunCounts dry-runs a reset to block 1005 (tip 1010, cap 10, cap height 995) on
// each store and checks every count. Lane 1's first grant inside the cap starts at 15, lane 2's at
// 1,000; lane 9 has none. Each record's case is beside its write.
func TestLaneRestartDryRunCounts(t *testing.T) {
	if testing.Short() {
		t.Skip("needs Postgres and Aerospike containers")
	}

	for _, tc := range []struct {
		name  string
		store func(t *testing.T) laneTestStore
		// creating: the store has the create-first creating state.
		creating bool
	}{
		{"utxoset", newLaneUtxosetCopyStore, false},
		{"aerospike", newLaneAerospikeStore, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			store := tc.store(t)

			create := func(seed uint32, tx *bt.Tx, height uint32, pos uint64) *bt.Tx {
				if tx == nil {
					tx = laneTestTx(t, seed)
				}

				return createLaneTestTx(t, store, tx, height, pos, true)
			}

			// Before the cap. P is an old parent block 1003 took. B is still waiting, at a position its
			// cap grant does not cap.
			p := create(1, nil, 900, lane.Pack(1, 20))
			create(2, nil, 990, lane.Pack(1, 16))

			handedAt := time.Now().Add(time.Second)

			time.Sleep(2 * time.Second)

			k := create(3, nil, 1000, lane.Pack(1, 30))  // unmined: keep, and in today's pool
			create(4, nil, 1000, lane.Pack(1, 35))       // unmined: keep, not in today's pool (lanes_only)
			x := create(5, nil, 1000, lane.Pack(1, 60))  // block 1008 took it, above the target: keep
			y := create(6, nil, 1000, lane.Pack(1, 61))  // block 1004 took it: mined_row, and in today's pool
			create(7, nil, 1000, lane.Pack(1, 5))        // below lane 1's floor: mined_floor before capped
			i := create(8, nil, 1000, lane.Pack(2, 500)) // an idle grant older than the cap: capped
			create(9, nil, 1000, lane.Pack(9, 5))        // a lane with no readable grant caps nothing: keep
			c := create(10, nil, 1000, lane.Pack(1, 40)) // a double-spend's loser: conflicting

			// Stored without its parent's lane position: no_parent_position.
			_, _, err := store.SpendAndCreate(ctx, laneTestTx(t, 15), 1000, utxo.WithCreateOnly(), utxo.WithLanePosition(lane.Pack(1, 50)))
			require.NoError(t, err)

			if tc.creating {
				// Mid create-first: creating, left out as the unmined scan leaves it out.
				_, err = store.(*utxoaerospike.Store).Create(ctx, laneTestTx(t, 16), 1000, utxo.WithCreating(true),
					utxo.WithLanePosition(lane.Pack(1, 55)), utxo.WithParentLanePositions([]uint64{lane.Pack(9, 1_000_000)}))
				require.NoError(t, err)
			}
			z := create(11, nil, 1000, lane.None) // no_position, and in today's pool

			// The child spends P inside the window, which moves P's last-update time: so
			// Aerospike reads P too, and drops it as mined. The child is kept.
			createLaneTestTx(t, store, laneTestChild(t, p), 1000, lane.Pack(1, 45), false)

			_, _, err = store.SetConflicting(ctx, []chainhash.Hash{*c.TxIDChainHash()}, true)
			require.NoError(t, err)

			started := time.Now()

			time.Sleep(20 * time.Millisecond)
			create(13, nil, 1000, lane.Pack(1, 80)) // after today's reload began: after_reload

			m := laneTestTx(t, 14) // in today's pool and in no store: today_only_not_read

			today := &laneRestartToday{target: laneTestHash(1005), targetHeight: 1005, ids: laneTestIDs(900, 1005), started: started}
			today.noteRead(9)

			var pool []*utxo.UnminedTransaction

			for _, kept := range []struct {
				tx  *bt.Tx
				pos uint64
			}{{k, lane.Pack(1, 30)}, {x, lane.Pack(1, 60)}, {y, lane.Pack(1, 61)}, {i, lane.Pack(2, 500)}, {z, lane.None}, {m, lane.Pack(1, 70)}} {
				pool = append(pool, &utxo.UnminedTransaction{Node: &subtree.Node{Hash: *kept.tx.TxIDChainHash()}, LanePosition: kept.pos})
			}

			today.expect(len(pool))
			today.keep(pool)

			idx := laneTestIndex(t)

			deps := laneRestartDeps{
				logger:    ulogger.TestLogger{},
				window:    store,
				retention: 10,
				laneCap: func(_ context.Context, target *chainhash.Hash, height uint32) (*lane.Cap, error) {
					require.Equal(t, uint32(995), height)
					require.Equal(t, laneTestHash(1005), *target)

					// The window starts at the earliest hand-out, two hours before the cap time.
					return &lane.Cap{Height: height, Time: handedAt, ScanHeight: 995, Grants: []lane.CapGrant{
						{Lane: 2, First: 1_000, Height: 998, HandedAt: handedAt.Add(-time.Hour)},
						{Lane: 1, First: 15, Height: 996, HandedAt: handedAt.Add(-2 * time.Hour)},
					}}, nil
				},
				view: func(_ context.Context, _ uint32, ids map[uint32]bool) *lane.ChainView {
					return idx.Snapshot().ViewOfIDs(ids)
				},
			}
			deps.lastUpdate, _ = utxo.As[utxo.LaneLastUpdateReader](store)

			res := runLaneRestartDryRun(ctx, deps, today)
			require.Equal(t, laneRunDone, res.outcome)

			keep, read := uint64(6), uint64(14)

			want := map[string]uint64{
				laneRecKeep:             keep,
				laneRecMinedRow:         2,
				laneRecMinedFloor:       1,
				laneRecCapped:           1,
				laneRecConflicting:      1,
				laneRecNoPosition:       1,
				laneRecAfterReload:      1,
				laneRecNoParentPosition: 1,
			}

			if tc.creating {
				want[laneRecCreating] = 1
				read++
			}

			require.Equal(t, want, res.records)
			require.Equal(t, read, res.stats.Records)

			require.Equal(t, map[string]uint64{
				laneSampleBoth:            2,
				laneSampleLanesOnly:       keep - 2,
				laneSampleTodayMined:      1,
				laneSampleTodayCapped:     1,
				laneSampleTodayNoPosition: 1,
				laneSampleTodayNotRead:    1,
			}, res.sample)

			require.Equal(t, uint64(9), res.todayRead)
			require.Equal(t, uint64(6), res.todayKept)
			require.Equal(t, uint64(1), res.sampleRate)
			require.Equal(t, handedAt.Add(-2*time.Hour), res.window.From)
			require.Zero(t, res.window.FromHeight)
			require.Equal(t, uint64(1), res.keptWithoutCapGrant, "lane 9's record")

			// Blocks 995 to 1005; only 1003 and 1004 took positions.
			require.Equal(t, uint64(11), res.capBlocks)
			require.Equal(t, uint64(9), res.capBlocksWithoutRows)
			require.GreaterOrEqual(t, res.duration, res.stats.Duration, "the run's duration covers its read")
			require.Positive(t, res.stats.Duration)

			last := map[string]float64{
				laneLastReadRecords:          float64(read),
				laneLastTodayReadRecords:     9,
				laneLastTodayKept:            6,
				laneLastWouldKeep:            float64(keep),
				laneLastReadRatio:            float64(read) / 9,
				laneLastCapBlocks:            11,
				laneLastCapBlocksWithoutRows: 9,
				laneLastSampleRate:           1,
				laneLastUnknownLanes:         0,
				laneLastKeptWithoutCapGrant:  1,
			}

			requireLaneRestartPublished(t, res, last)
		})
	}
}

// createLaneTestTx writes tx at height with lane position pos, spending its inputs unless
// createOnly.
func createLaneTestTx(t *testing.T, store utxo.Store, tx *bt.Tx, height uint32, pos uint64, createOnly bool) *bt.Tx {
	t.Helper()

	var opts []utxo.CreateOption
	if pos != lane.None {
		// Its one parent's position: lane 9's, which no grant caps.
		opts = append(opts, utxo.WithLanePosition(pos), utxo.WithParentLanePositions([]uint64{lane.Pack(9, 1_000_000)}))
	}

	if createOnly {
		opts = append(opts, utxo.WithCreateOnly())
	}

	_, _, err := store.SpendAndCreate(context.Background(), tx, height, opts...)
	require.NoError(t, err)

	return tx
}

// fakeLaneWindow is a window reader for the cases that need no store.
type fakeLaneWindow struct {
	records []utxo.LaneWindowRecord
	called  bool
	block   bool
	// window is the window the read was asked for.
	window utxo.LaneWindow
}

func (f *fakeLaneWindow) ReadLaneWindow(ctx context.Context, w utxo.LaneWindow, fn func([]utxo.LaneWindowRecord) error) (utxo.LaneWindowStats, error) {
	if len(w.Only) > 0 {
		return utxo.LaneWindowStats{}, errors.NewProcessingError("the restart dry run reads the window, never LaneWindow.Only")
	}

	f.called = true
	f.window = w

	if f.block {
		<-ctx.Done()

		return utxo.LaneWindowStats{}, ctx.Err()
	}

	return utxo.LaneWindowStats{Records: uint64(len(f.records))}, fn(f.records)
}

// capWith answers a run's cap read with grants and unknown lanes, a zero cap time and scan height.
func capWith(unknown []uint8, grants ...lane.CapGrant) func(context.Context, *chainhash.Hash, uint32) (*lane.Cap, error) {
	return func(_ context.Context, _ *chainhash.Hash, height uint32) (*lane.Cap, error) {
		return &lane.Cap{Height: height, Grants: grants, Unknown: unknown}, nil
	}
}

// The run's outcomes that need no store: no lane with a grant, no view of the target's chain, a
// store that cannot read the window, a run cancelled during its read, and a sample rate above one.
func TestLaneRestartDryRunOutcomes(t *testing.T) {
	grants := capWith(nil, lane.CapGrant{Lane: 1, First: 15, Height: 900, HandedAt: time.Now()})
	noView := func(context.Context, uint32, map[uint32]bool) *lane.ChainView { return nil }
	idx := laneTestIndex(t)
	view := func(_ context.Context, _ uint32, ids map[uint32]bool) *lane.ChainView {
		return idx.Snapshot().ViewOfIDs(ids)
	}

	// unreadIdx spills every row with holes and cannot read one back: block 1009 took 40 and 42.
	unreadIdx := lane.NewIndexWithOverflow(lanetest.Depth, lane.NewOverflow(0, func(context.Context, uint32) ([]lane.MapRow, error) {
		return nil, context.DeadlineExceeded
	}, time.Second))

	for h := uint32(900); h <= 1010; h++ {
		var rows []lane.MapRow

		if h == 1009 {
			var err error

			rows, err = lane.BuildMapRows(1, roaring64.BitmapOf(40, 42))
			require.NoError(t, err)
		}

		require.NoError(t, unreadIdx.AddBlock(lane.IndexBlock{ID: h, Height: h, Hash: laneTestHash(h), Parent: laneTestHash(h - 1)}, rows))
	}

	require.NoError(t, unreadIdx.SetTip(laneTestHash(1010)))

	unreadView := func(_ context.Context, _ uint32, ids map[uint32]bool) *lane.ChainView {
		return unreadIdx.Snapshot().ViewOfIDs(ids)
	}
	tx := func(id uint32, pos uint64) *utxo.UnminedTransaction {
		return &utxo.UnminedTransaction{Node: &subtree.Node{Hash: laneTestHash(id)}, LanePosition: pos}
	}

	for _, tc := range []struct {
		name   string
		window *fakeLaneWindow
		grants func(context.Context, *chainhash.Hash, uint32) (*lane.Cap, error)
		view   func(context.Context, uint32, map[uint32]bool) *lane.ChainView
		pool   []*utxo.UnminedTransaction
		rate   int // today's expected pool size, which sets the sample rate; 0 for the pool's size
		cancel bool
		// sampleMax lowers laneRestartLaneSampleMax when set, and overflow is the count expected past it.
		sampleMax int
		overflow  uint64
		outcome   string
		records   map[string]uint64
		sample    map[string]uint64
		// unknownLanes and keptWithoutCapGrant are the lanes counted unknown and the kept records in a
		// lane with no readable grant.
		unknownLanes, keptWithoutCapGrant uint64
	}{
		{
			// No lane has a hand-out other than a seed's and none is unknown: no record can be kept, so
			// the window is not read, and nothing is capped: today's positioned transaction is not read.
			name:    "no lane has a grant",
			window:  &fakeLaneWindow{records: []utxo.LaneWindowRecord{{Hash: laneTestHash(4), LanePosition: lane.Pack(1, 30), CreatedAt: 1}}},
			grants:  capWith(nil),
			view:    view,
			pool:    []*utxo.UnminedTransaction{tx(1, lane.Pack(1, 5)), tx(2, lane.None)},
			outcome: laneRunNoGrant,
			records: map[string]uint64{},
			sample:  map[string]uint64{laneSampleTodayNotRead: 1, laneSampleTodayNoPosition: 1},
		},
		{
			// With no grant but an unknown lane, the window is read: the unknown lane's records may be
			// kept.
			name:                "no grant and an unknown lane",
			window:              &fakeLaneWindow{records: []utxo.LaneWindowRecord{{Hash: laneTestHash(4), LanePosition: lane.Pack(1, 30), CreatedAt: 1}}},
			grants:              capWith([]uint8{1}),
			view:                view,
			outcome:             laneRunDone,
			records:             map[string]uint64{laneRecKeep: 1},
			sample:              map[string]uint64{laneSampleLanesOnly: 1},
			unknownLanes:        1,
			keptWithoutCapGrant: 1,
		},
		{
			// A blockchain client that returns no cap and no error fails the run.
			name: "no cap returned",
			grants: func(context.Context, *chainhash.Hash, uint32) (*lane.Cap, error) {
				return nil, nil //nolint:nilnil // the fault under test
			},
			view:    view,
			window:  &fakeLaneWindow{},
			outcome: laneRunError,
			records: map[string]uint64{},
			sample:  map[string]uint64{},
		},
		{
			// A lane with too few grants has First lane.FirstPosition and caps nothing; so does a lane
			// with no grant while others have one, and a lane whose hand-outs could not be read, which
			// is counted.
			name: "a lane with no cap grant, an absent lane and an unknown lane cap nothing",
			window: &fakeLaneWindow{records: []utxo.LaneWindowRecord{
				{Hash: laneTestHash(2), LanePosition: lane.Pack(1, 12), CreatedAt: 1},
				{Hash: laneTestHash(3), LanePosition: lane.Pack(1, 30), CreatedAt: 1},
				{Hash: laneTestHash(4), LanePosition: lane.Pack(2, 7), CreatedAt: 1},
				{Hash: laneTestHash(6), LanePosition: lane.Pack(3, 7), CreatedAt: 1},
			}},
			grants:              capWith([]uint8{3}, lane.CapGrant{Lane: 1, First: lane.FirstPosition, Height: 900, HandedAt: time.Now()}),
			view:                view,
			outcome:             laneRunDone,
			records:             map[string]uint64{laneRecKeep: 4},
			sample:              map[string]uint64{laneSampleLanesOnly: 4},
			unknownLanes:        1,
			keptWithoutCapGrant: 4,
		},
		{
			// A handover's first grant starts right after the released lease's last taken, 15, inside
			// that lease's grant. As the cap grant it caps the released lease's record at 15 and keeps
			// the next lease's at 16.
			name: "a handover's cap grant",
			window: &fakeLaneWindow{records: []utxo.LaneWindowRecord{
				{Hash: laneTestHash(2), LanePosition: lane.Pack(1, 15), CreatedAt: 1},
				{Hash: laneTestHash(3), LanePosition: lane.Pack(1, 16), CreatedAt: 1},
			}},
			grants:  capWith(nil, lane.CapGrant{Lane: 1, First: 16, Height: 900, HandedAt: time.Now()}),
			view:    view,
			outcome: laneRunDone,
			records: map[string]uint64{laneRecKeep: 1, laneRecCapped: 1},
			sample:  map[string]uint64{laneSampleLanesOnly: 1},
		},
		{
			// utxoset returns a carried record again when its body partition drops during the read.
			name: "a waiting record the store returns twice",
			window: &fakeLaneWindow{records: []utxo.LaneWindowRecord{
				{Hash: laneTestHash(2), LanePosition: lane.Pack(1, 12), CreatedAt: 1},
				{Hash: laneTestHash(4), LanePosition: lane.Pack(2, 7), CreatedAt: 1},
				{Hash: laneTestHash(2), LanePosition: lane.Pack(1, 12), CreatedAt: 1},
				{Hash: laneTestHash(4), LanePosition: lane.Pack(2, 7), CreatedAt: 1},
			}},
			grants:              grants,
			view:                view,
			outcome:             laneRunDone,
			records:             map[string]uint64{laneRecKeep: 1, laneRecCapped: 1},
			sample:              map[string]uint64{laneSampleLanesOnly: 1},
			keptWithoutCapGrant: 1,
		},
		{
			// Without a view of the target's chain nothing could be judged, so nothing is read.
			name:    "no view",
			window:  &fakeLaneWindow{records: []utxo.LaneWindowRecord{{Hash: laneTestHash(1), LanePosition: lane.Pack(1, 30), CreatedAt: 1}}},
			grants:  grants,
			view:    noView,
			outcome: laneRunNotReady,
			records: map[string]uint64{},
			sample:  map[string]uint64{},
		},
		{
			name: "records the store marks",
			window: &fakeLaneWindow{records: []utxo.LaneWindowRecord{
				{Hash: laneTestHash(2), CreatedAt: 1},
				{Hash: laneTestHash(3), NotMaster: true},
				{Hash: laneTestHash(4), Missing: true},
			}},
			grants:  grants,
			view:    view,
			outcome: laneRunDone,
			records: map[string]uint64{laneRecNoPosition: 1, laneRecNotMaster: 1, laneRecMissing: 1},
			sample:  map[string]uint64{},
		},
		{
			// A coinbase no row takes is counted apart, inside the cap or before it, and never
			// sampled as only the window's; one a row takes is mined like any other record. One
			// today's pool kept is sampled as today's coinbase.
			name: "coinbases",
			window: &fakeLaneWindow{records: []utxo.LaneWindowRecord{
				{Hash: laneTestHash(2), LanePosition: lane.Pack(1, 30), CreatedAt: 1, Coinbase: true},
				{Hash: laneTestHash(4), LanePosition: lane.Pack(1, 12), CreatedAt: 1, Coinbase: true},
				{Hash: laneTestHash(6), LanePosition: lane.Pack(1, 20), CreatedAt: 1, Coinbase: true},
			}},
			grants:  grants,
			view:    view,
			pool:    []*utxo.UnminedTransaction{tx(2, lane.Pack(1, 30))},
			outcome: laneRunDone,
			records: map[string]uint64{laneRecCoinbase: 2, laneRecMinedRow: 1},
			sample:  map[string]uint64{laneSampleTodayCoinbase: 1},
		},
		{
			// A row spilled past the index's budget that cannot be read back leaves the record unjudged.
			name: "a spilled row that cannot be read",
			window: &fakeLaneWindow{records: []utxo.LaneWindowRecord{
				{Hash: laneTestHash(2), LanePosition: lane.Pack(1, 41), CreatedAt: 1},
				{Hash: laneTestHash(4), LanePosition: lane.Pack(1, 40), CreatedAt: 1},
			}},
			grants:  grants,
			view:    unreadView,
			outcome: laneRunDone,
			records: map[string]uint64{laneRecNotLoaded: 1, laneRecMinedRow: 1},
			sample:  map[string]uint64{},
		},
		{
			// A record whose carried parent position reads unmined and is below its lane's cap grant
			// would be locked and left out at rows; one whose parent a row took is kept.
			name: "a child of a capped parent",
			window: &fakeLaneWindow{records: []utxo.LaneWindowRecord{
				{Hash: laneTestHash(2), LanePosition: lane.Pack(1, 30), CreatedAt: 1, ParentLanePositions: []uint64{lane.Pack(1, 12)}},
				{Hash: laneTestHash(4), LanePosition: lane.Pack(1, 31), CreatedAt: 1, ParentLanePositions: []uint64{lane.Pack(1, 5), lane.Pack(1, 20)}},
			}},
			grants:  grants,
			view:    view,
			outcome: laneRunDone,
			records: map[string]uint64{laneRecCappedParent: 1, laneRecKeep: 1},
			sample:  map[string]uint64{laneSampleLanesOnly: 1},
		},
		{
			// A kept record read whole without a lane position for each of its parents is counted
			// apart: the reload at rows fails on it.
			name: "a record missing a parent's lane position",
			window: &fakeLaneWindow{records: []utxo.LaneWindowRecord{{
				Hash: laneTestHash(2), LanePosition: lane.Pack(1, 30), CreatedAt: 1,
				Tx: &utxo.UnminedTransaction{TxInpoints: &subtree.TxInpoints{ParentTxHashes: []chainhash.Hash{laneTestHash(9)}}},
			}}},
			grants:  grants,
			view:    view,
			outcome: laneRunDone,
			records: map[string]uint64{laneRecNoParentPosition: 1},
			sample:  map[string]uint64{},
		},
		{
			// Past the sample's limit a transaction only the window keeps is counted, not held.
			name: "the lanes-only sample is full",
			window: &fakeLaneWindow{records: []utxo.LaneWindowRecord{
				{Hash: laneTestHash(2), LanePosition: lane.Pack(1, 30), CreatedAt: 1},
				{Hash: laneTestHash(4), LanePosition: lane.Pack(1, 31), CreatedAt: 1},
				{Hash: laneTestHash(6), LanePosition: lane.Pack(1, 32), CreatedAt: 1},
			}},
			grants:    grants,
			view:      view,
			sampleMax: 1,
			outcome:   laneRunDone,
			records:   map[string]uint64{laneRecKeep: 3},
			sample:    map[string]uint64{laneSampleLanesOnly: 3},
			overflow:  2,
		},
		{
			name:   "the cap cannot be read",
			window: &fakeLaneWindow{},
			grants: func(context.Context, *chainhash.Hash, uint32) (*lane.Cap, error) {
				return nil, context.DeadlineExceeded
			},
			view:    view,
			outcome: laneRunError,
			records: map[string]uint64{},
			sample:  map[string]uint64{},
		},
		{
			name:    "a store that cannot read the window",
			outcome: laneRunUnsupported,
			records: map[string]uint64{},
			sample:  map[string]uint64{},
		},
		{
			name:    "cancelled during the read, as the next reload cancels it",
			window:  &fakeLaneWindow{block: true},
			grants:  grants,
			view:    view,
			cancel:  true,
			outcome: laneRunCancelled,
			records: map[string]uint64{},
			sample:  map[string]uint64{},
		},
		{
			// At one in two only even IDs (laneTestHash puts the ID in the hash's low bytes) are in
			// either side's sample: kept record 3 and today's transaction 5 are outside it.
			name: "a sample rate of two",
			window: &fakeLaneWindow{records: []utxo.LaneWindowRecord{
				{Hash: laneTestHash(2), LanePosition: lane.Pack(1, 30), CreatedAt: 1},
				{Hash: laneTestHash(3), LanePosition: lane.Pack(1, 31), CreatedAt: 1},
			}},
			grants:  grants,
			view:    view,
			pool:    []*utxo.UnminedTransaction{tx(4, lane.Pack(1, 32)), tx(5, lane.Pack(1, 33))},
			rate:    laneRestartSampleTarget + 1,
			outcome: laneRunDone,
			records: map[string]uint64{laneRecKeep: 2},
			sample:  map[string]uint64{laneSampleLanesOnly: 1, laneSampleTodayNotRead: 1},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			if tc.cancel {
				time.AfterFunc(50*time.Millisecond, cancel)
			}

			if tc.sampleMax > 0 {
				defer func(n int) { laneRestartLaneSampleMax = n }(laneRestartLaneSampleMax)

				laneRestartLaneSampleMax = tc.sampleMax
			}

			today := &laneRestartToday{target: laneTestHash(1010), targetHeight: 1010, ids: laneTestIDs(900, 1010), started: time.Now()}
			today.noteRead(uint64(len(tc.pool)))
			today.expect(max(tc.rate, len(tc.pool)))
			today.keep(tc.pool)

			deps := laneRestartDeps{logger: ulogger.TestLogger{}, retention: 144, laneCap: tc.grants, view: tc.view}

			if tc.window != nil {
				deps.window = tc.window
			}

			res := runLaneRestartDryRun(ctx, deps, today)

			require.Equal(t, tc.outcome, res.outcome)
			require.Equal(t, tc.records, res.records)
			require.Equal(t, tc.sample, res.sample)
			require.Equal(t, tc.overflow, res.laneSampleOverflow)
			require.Equal(t, tc.unknownLanes, res.unknownLanes)
			require.Equal(t, tc.keptWithoutCapGrant, res.keptWithoutCapGrant)

			if tc.outcome == laneRunNotReady || tc.outcome == laneRunError || tc.outcome == laneRunNoGrant {
				require.False(t, tc.window.called, "no window is read")
			}

			if tc.outcome == laneRunDone {
				// The read is the reload's at rows: what would be loaded comes with its parents.
				require.NotNil(t, tc.window.window.Wants)
			}

			if tc.name == "a child of a capped parent" {
				wants := func(pos uint64) bool {
					want, _ := tc.window.window.Wants(pos)

					return want
				}

				require.True(t, wants(lane.Pack(1, 30)))
				require.True(t, wants(lane.Pack(1, 12)), "capped, but read as the reload reads it")
				require.False(t, wants(lane.Pack(1, 20)), "mined by block 1003's row")
			}

			// Only a run that ends done or no_qualifying_grant sets the last-run gauges and adds to the
			// counters.
			if tc.outcome != laneRunDone && tc.outcome != laneRunNoGrant {
				initLaneRestartMetrics()

				prometheusLaneRestartLast.WithLabelValues(laneLastReadRecords).Set(12_345)
				keepBefore := testutil.ToFloat64(prometheusLaneRestartRecords.WithLabelValues(laneRecKeep))

				res.stats.Records = 1
				res.records[laneRecKeep] = 1
				publishLaneRestart(res)

				require.InDelta(t, 12_345, testutil.ToFloat64(prometheusLaneRestartLast.WithLabelValues(laneLastReadRecords)), 0)
				require.InDelta(t, keepBefore, testutil.ToFloat64(prometheusLaneRestartRecords.WithLabelValues(laneRecKeep)), 0)
			} else {
				initLaneRestartMetrics()

				prometheusLaneRestartLast.WithLabelValues(laneLastReadRecords).Set(12_345)
				publishLaneRestart(res)

				require.InDelta(t, float64(res.stats.Records), testutil.ToFloat64(prometheusLaneRestartLast.WithLabelValues(laneLastReadRecords)), 0)
			}
		})
	}
}

// Aerospike's window starts at the earliest hand-out of the cap grants, before the cap time too, and
// at the cap time when a lane is unknown or no grant has a hand-out time. The cap blocks count from
// the scan height. An unread transaction counts as capped by its position alone, not its age.
func TestLaneRestartWindowStart(t *testing.T) {
	// Blocks 902 and 904 are folded below the floor anchor before their rows came.
	idx, pendingIdx := laneTestIndex(t), laneTestIndex(t, 902, 904)
	now := time.Now()
	capAt := now.Add(-24 * time.Hour)

	tx := func(id uint32, pos uint64, created time.Time) *utxo.UnminedTransaction {
		return &utxo.UnminedTransaction{Node: &subtree.Node{Hash: laneTestHash(id)}, LanePosition: pos, CreatedAt: int(created.UnixMilli())}
	}

	for _, tc := range []struct {
		name       string
		target     uint32 // 1010 when 0
		capAt      time.Time
		scan       uint32 // the cap height when 0
		grants     []lane.CapGrant
		unknown    []uint8
		read       []utxo.LaneWindowRecord
		pool       []*utxo.UnminedTransaction
		from       time.Time
		fromHeight uint32
		// withoutRows is the cap blocks above the floor anchor, 910, less the three that have rows, and
		// any below it whose rows are still due.
		withoutRows uint64
		pending     bool   // use pendingIdx
		retention   uint32 // 144 when 0
		records     map[string]uint64
		sample      map[string]uint64
	}{
		{
			// The earliest hand-out starts the window, before the cap time too; grant heights do not move
			// it, and a scan height below the cap height, after the tip fell, is where the cap blocks count from.
			name: "the earliest hand-out and the scan height",
			scan: 860,
			grants: []lane.CapGrant{
				{Lane: 1, First: lane.FirstPosition, Height: 950, HandedAt: capAt.Add(time.Hour)},
				{Lane: 2, First: 30, Height: 990, HandedAt: capAt.Add(-time.Hour)},
				{Lane: 3, First: 40, Height: 970, HandedAt: capAt.Add(2 * time.Hour)},
			},
			from:       capAt.Add(-time.Hour),
			fromHeight: 860, withoutRows: 97,
			records: map[string]uint64{},
			sample:  map[string]uint64{},
		},
		{
			// The floors lack the positions of a block folded before its rows came, so 904 is missing
			// its rows too; 902 is below the cap blocks.
			name:       "a folded cap block whose rows are still due",
			scan:       903,
			retention:  105, // cap height 905
			grants:     []lane.CapGrant{{Lane: 1, First: lane.FirstPosition, Height: 950, HandedAt: capAt.Add(-time.Hour)}},
			from:       capAt.Add(-time.Hour),
			fromHeight: 903, withoutRows: 98, pending: true,
			records: map[string]uint64{},
			sample:  map[string]uint64{},
		},
		{
			// A lane with one grant handed out 30 days ago caps nothing, and can still be taking from it.
			name:   "a lane that caps nothing from its hand-out",
			grants: []lane.CapGrant{{Lane: 1, First: lane.FirstPosition, Height: 100, HandedAt: now.Add(-30 * 24 * time.Hour)}},
			read:   []utxo.LaneWindowRecord{{Hash: laneTestHash(2), LanePosition: lane.Pack(1, 30), CreatedAt: now.Add(-time.Hour).UnixMilli()}},
			pool: []*utxo.UnminedTransaction{
				tx(2, lane.Pack(1, 30), now.Add(-time.Hour)),
				tx(4, lane.Pack(1, 31), capAt.Add(-time.Hour)),
				tx(6, lane.Pack(1, 32), capAt.Add(time.Hour)),
				tx(10, lane.Pack(1, 34), capAt.Add(-time.Second)), // a second before the cap time: missed, not capped
				tx(16, lane.Pack(1, 36), capAt),
				tx(12, lane.None, capAt.Add(-time.Hour)),   // no position, however old
				tx(8, lane.Pack(1, 33), time.UnixMilli(0)), // no creation time: missed, not capped
			},
			from:       now.Add(-30 * 24 * time.Hour),
			fromHeight: 1010 - 144, withoutRows: 97,
			records: map[string]uint64{laneRecKeep: 1},
			sample:  map[string]uint64{laneSampleBoth: 1, laneSampleTodayNotRead: 5, laneSampleTodayNoPosition: 1},
		},
		{
			// An unread transaction is capped by its position alone, not by its age.
			name:   "unread below and above the cap grant",
			grants: []lane.CapGrant{{Lane: 1, First: 31, Height: 990, HandedAt: capAt.Add(-time.Hour)}},
			pool: []*utxo.UnminedTransaction{
				tx(4, lane.Pack(1, 30), capAt.Add(time.Hour)),
				tx(6, lane.Pack(1, 31), capAt.Add(-time.Hour)),
			},
			from:       capAt.Add(-time.Hour),
			fromHeight: 1010 - 144, withoutRows: 97,
			records: map[string]uint64{},
			sample:  map[string]uint64{laneSampleTodayCapped: 1, laneSampleTodayNotRead: 1},
		},
		{
			// A target within the retention has cap height 0, and its cap time is when genesis was
			// stored, before any transaction: age caps nothing. Every grant was handed out after it,
			// so Aerospike's window starts at the earliest hand-out.
			name:       "cap height 0",
			target:     100,
			capAt:      now.Add(-30 * 24 * time.Hour),
			grants:     []lane.CapGrant{{Lane: 1, First: lane.FirstPosition, Height: 50, HandedAt: now.Add(-2 * time.Hour)}},
			pool:       []*utxo.UnminedTransaction{tx(14, lane.Pack(1, 35), now.Add(-3*time.Hour))},
			from:       now.Add(-2 * time.Hour),
			fromHeight: 0, withoutRows: 1,
			records: map[string]uint64{},
			sample:  map[string]uint64{laneSampleTodayNotRead: 1},
		},
		{
			// A lane capped whole has no hand-out time and gives the window no start.
			name: "a zero hand-out on each side of one before the cap time",
			grants: []lane.CapGrant{
				{Lane: 1, First: 5, Height: 950},
				{Lane: 2, First: 30, Height: 990, HandedAt: capAt.Add(-time.Hour)},
				{Lane: 3, First: 5, Height: 950},
			},
			from:       capAt.Add(-time.Hour),
			fromHeight: 1010 - 144, withoutRows: 97,
			records: map[string]uint64{},
			sample:  map[string]uint64{},
		},
		{
			// The lane capped whole can take a new lease, and write, before a hand-out the cap read found
			// after passing it, so the window starts no later than the cap time.
			name: "a zero hand-out beside one after the cap time",
			grants: []lane.CapGrant{
				{Lane: 1, First: 5, Height: 950},
				{Lane: 2, First: 30, Height: 990, HandedAt: capAt.Add(time.Hour)},
			},
			from:       capAt,
			fromHeight: 1010 - 144, withoutRows: 97,
			records: map[string]uint64{},
			sample:  map[string]uint64{},
		},
		{
			name:       "every hand-out zero",
			grants:     []lane.CapGrant{{Lane: 1, First: 5, Height: 950}, {Lane: 2, First: 30, Height: 990}},
			from:       capAt,
			fromHeight: 1010 - 144, withoutRows: 97,
			records: map[string]uint64{},
			sample:  map[string]uint64{},
		},
		{
			// An unknown lane has no hand-out time, so with one the window starts at the cap time
			// even when every readable grant was handed out after it.
			name:       "an unknown lane keeps the cap time",
			grants:     []lane.CapGrant{{Lane: 1, First: lane.FirstPosition, Height: 950, HandedAt: capAt.Add(time.Hour)}},
			unknown:    []uint8{2},
			from:       capAt,
			fromHeight: 1010 - 144, withoutRows: 97,
			records: map[string]uint64{},
			sample:  map[string]uint64{},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target := tc.target
			if target == 0 {
				target = 1010
			}

			retention := tc.retention
			if retention == 0 {
				retention = 144
			}

			wantCapHeight := target - min(target, retention)

			deps := laneRestartDeps{
				logger:    ulogger.TestLogger{},
				retention: retention,
				window:    &fakeLaneWindow{records: tc.read},
				laneCap: func(_ context.Context, hash *chainhash.Hash, height uint32) (*lane.Cap, error) {
					require.Equal(t, laneTestHash(target), *hash)
					require.Equal(t, wantCapHeight, height)

					c := &lane.Cap{Height: height, Time: capAt, ScanHeight: height, Grants: tc.grants, Unknown: tc.unknown}
					if !tc.capAt.IsZero() {
						c.Time = tc.capAt
					}

					if tc.scan != 0 {
						c.ScanHeight = tc.scan
					}

					return c, nil
				},
				view: func(_ context.Context, _ uint32, ids map[uint32]bool) *lane.ChainView {
					if tc.pending {
						return pendingIdx.Snapshot().ViewOfIDs(ids)
					}

					return idx.Snapshot().ViewOfIDs(ids)
				},
			}

			today := &laneRestartToday{target: laneTestHash(target), targetHeight: target, ids: laneTestIDs(900, 1010), started: now}
			today.expect(len(tc.pool))
			today.keep(tc.pool)

			res := runLaneRestartDryRun(context.Background(), deps, today)

			require.Equal(t, laneRunDone, res.outcome)
			require.True(t, tc.from.Equal(res.window.From), "window from %s, want %s", res.window.From, tc.from)
			require.Zero(t, res.window.FromHeight, "utxoset reads every body on disk")
			require.Equal(t, uint64(target-tc.fromHeight)+1, res.capBlocks, "the cap blocks count from the scan height")
			require.Equal(t, tc.withoutRows, res.capBlocksWithoutRows, "a block the floors answer for is not missing its rows")
			require.Equal(t, tc.records, res.records)
			require.Equal(t, tc.sample, res.sample)
		})
	}
}

// With only a seed's grant the run reads nothing. After a later hand-out, Aerospike's window starts at
// it, so seeded records last updated before that hand-out are not read. utxoset's holds every record
// with a body, which these have and a real seed's do not.
func TestLaneRestartWindowSkipsASeedsLane(t *testing.T) {
	if testing.Short() {
		t.Skip("needs Postgres and Aerospike containers")
	}

	for _, tc := range []struct {
		name string
		open func(*testing.T) laneTestStore
		// seedRead is how many of the seed's 50 records the run reads.
		seedRead uint64
	}{
		{"utxoset", newLaneUtxosetStore, 50},
		{"aerospike", newLaneAerospikeStore, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			store := tc.open(t)

			bcURL, err := url.Parse("sqlitememory://")
			require.NoError(t, err)

			bc, err := blockchain_store.NewStore(ulogger.TestLogger{}, bcURL, laneShadowSettings(t))
			require.NoError(t, err)

			t.Cleanup(func() { _ = bc.Close(context.Background()) })

			// Blocks 1 to 100, stored an hour ago: cap height 60 at retention 40, cap time an hour ago.
			capAt := time.Now().Add(-time.Hour)
			target := storeLaneTestChain(t, bc, 100, capAt)

			// The seeder's grant: one lease opened at height 0, sized to the seed, released at once.
			const seeded = 50

			id, g, _, err := bc.OpenLaneLease(ctx, blockchainoptions.LaneLeaseOpen{Holder: "seeder@test", Height: 0, GrantMin: seeded, CloseAfter: time.Minute})
			require.NoError(t, err)

			_, err = bc.ReleaseLaneLease(ctx, blockchainoptions.LaneLeaseRelease{Lease: id, Lane: g.Lane, LastTaken: g.First + seeded - 1})
			require.NoError(t, err)

			for i := range uint32(seeded) {
				createLaneTestTx(t, store, laneTestTx(t, 100+i), 1+i, lane.Pack(g.Lane, g.First+uint64(i)), true)
			}

			idx := laneTestIndex(t)

			deps := laneRestartDeps{
				logger:    ulogger.TestLogger{},
				window:    store,
				retention: 40,
				laneCap:   bc.LaneCap,
				view: func(_ context.Context, _ uint32, ids map[uint32]bool) *lane.ChainView {
					return idx.Snapshot().ViewOfIDs(ids)
				},
			}
			deps.lastUpdate, _ = utxo.As[utxo.LaneLastUpdateReader](store)

			run := func() laneRestartResult {
				today := &laneRestartToday{target: *target, targetHeight: 100, ids: laneTestIDs(900, 1010), started: time.Now().Add(time.Minute)}
				today.expect(0)

				return runLaneRestartDryRun(ctx, deps, today)
			}

			res := run()
			require.Equal(t, laneRunNoGrant, res.outcome, "only the seed's grant")
			require.Zero(t, res.stats.Records)

			// The later grant is handed out well after the seed's records were last updated, as the
			// database's and the Aerospike server's clocks see it.
			time.Sleep(1100 * time.Millisecond)

			_, later, _, err := bc.OpenLaneLease(ctx, blockchainoptions.LaneLeaseOpen{Holder: "validator@test", Height: 100, GrantMin: 10, CloseAfter: time.Minute})
			require.NoError(t, err)

			time.Sleep(50 * time.Millisecond)

			for i := range uint32(3) {
				createLaneTestTx(t, store, laneTestTx(t, 200+i), 100, lane.Pack(later.Lane, later.First+uint64(i)), true)
			}

			res = run()
			require.Equal(t, laneRunDone, res.outcome)
			require.Equal(t, 3+tc.seedRead, res.stats.Records)
			require.True(t, res.window.From.After(capAt.Add(30*time.Minute)), "Aerospike's window starts at the later grant's hand-out, not the cap time: %s", res.window.From)
			require.Zero(t, res.window.FromHeight)
			require.Zero(t, res.unknownLanes)
		})
	}
}

// storeLaneTestChain stores blocks 1 to n on bc's genesis, sets when every block was stored to at,
// which makes at the cap time of any cap height up to n, and returns block n's hash.
func storeLaneTestChain(t *testing.T, bc blockchain_store.Store, n uint32, at time.Time) *chainhash.Hash {
	t.Helper()

	prev, _, err := bc.GetBestBlockHeader(context.Background())
	require.NoError(t, err)

	nbits, err := model.NewNBitFromString("207fffff")
	require.NoError(t, err)

	tip := prev.Hash()

	for i := uint32(1); i <= n; i++ {
		header := &model.BlockHeader{
			Version:        0x20000000,
			HashPrevBlock:  tip,
			HashMerkleRoot: &chainhash.Hash{},
			Timestamp:      prev.Timestamp + i*600,
			Bits:           *nbits,
			Nonce:          i,
		}

		_, _, err = bc.StoreBlock(context.Background(), &model.Block{
			Header:           header,
			CoinbaseTx:       coinbaseEncoding(t, i, 5_000_000_000),
			TransactionCount: 1,
			Subtrees:         []*chainhash.Hash{},
		}, "test")
		require.NoError(t, err)

		tip = header.Hash()
	}

	withDB, ok := bc.(interface{ GetDB() *usql.DB })
	require.True(t, ok)

	_, err = withDB.GetDB().ExecContext(context.Background(), `UPDATE blocks SET inserted_at = $1`, at.UTC().Format("2006-01-02 15:04:05"))
	require.NoError(t, err)

	return tip
}

// A chain started at genesis gives its first lease a grant at height 0, used until it is used up. After
// that lease closes, a record it took above the cap is read and kept, not capped.
func TestLaneRestartReadsAClosedGenesisGrant(t *testing.T) {
	ctx := context.Background()

	bcURL, err := url.Parse("sqlitememory://")
	require.NoError(t, err)

	bc, err := blockchain_store.NewStore(ulogger.TestLogger{}, bcURL, laneShadowSettings(t))
	require.NoError(t, err)

	t.Cleanup(func() { _ = bc.Close(context.Background()) })

	id, g, _, err := bc.OpenLaneLease(ctx, blockchainoptions.LaneLeaseOpen{Holder: "validator@test", Height: 0, GrantMin: 100, CloseAfter: time.Minute})
	require.NoError(t, err)

	_, err = bc.ReleaseLaneLease(ctx, blockchainoptions.LaneLeaseRelease{Lease: id, Lane: g.Lane, LastTaken: g.First})
	require.NoError(t, err)

	handedAt := time.Now().Add(-24 * time.Hour).UTC().Truncate(time.Second)
	_, err = bc.GetDB().ExecContext(ctx, `UPDATE lane_handout SET handed_at = $1 WHERE lane = $2`, handedAt, int(g.Lane))
	require.NoError(t, err)

	capAt := time.Now().Add(-time.Hour)
	target := storeLaneTestChain(t, bc, 100, capAt)
	taken := time.Now().Add(-30 * time.Minute)

	window := &timedLaneWindow{}
	window.add(taken, utxo.LaneWindowRecord{Hash: laneTestHash(2), LanePosition: lane.Pack(g.Lane, g.First), CreatedAt: taken.UnixMilli()})

	idx := laneTestIndex(t)
	deps := laneRestartDeps{
		logger:    ulogger.TestLogger{},
		window:    window,
		retention: 40,
		laneCap:   bc.LaneCap,
		view: func(_ context.Context, _ uint32, ids map[uint32]bool) *lane.ChainView {
			return idx.Snapshot().ViewOfIDs(ids)
		},
	}

	today := &laneRestartToday{target: *target, targetHeight: 100, ids: laneTestIDs(900, 1010), started: time.Now()}
	today.expect(0)

	res := runLaneRestartDryRun(ctx, deps, today)
	require.Equal(t, laneRunDone, res.outcome)
	require.Equal(t, map[string]uint64{laneRecKeep: 1}, res.records, "the record is read and kept, not capped")
	require.True(t, handedAt.Equal(res.window.From), "the window starts at the grant's hand-out, before the cap time: %s", res.window.From)
}

// timedLaneWindow is a window reader that keeps, as Aerospike does, every record last updated at or
// after the window's start.
type timedLaneWindow struct {
	records []utxo.LaneWindowRecord
	updated []time.Time
}

func (w *timedLaneWindow) add(updated time.Time, rec utxo.LaneWindowRecord) {
	w.records, w.updated = append(w.records, rec), append(w.updated, updated)
}

func (w *timedLaneWindow) ReadLaneWindow(_ context.Context, win utxo.LaneWindow, fn func([]utxo.LaneWindowRecord) error) (utxo.LaneWindowStats, error) {
	if len(win.Only) > 0 {
		return utxo.LaneWindowStats{}, errors.NewProcessingError("the restart dry run reads the window, never LaneWindow.Only")
	}

	var read []utxo.LaneWindowRecord

	for i, rec := range w.records {
		if !w.updated[i].Before(win.From) {
			read = append(read, rec)
		}
	}

	return utxo.LaneWindowStats{Records: uint64(len(read))}, fn(read)
}

// laneRestartViewSource is a lane index source with one block, genesis, and no rows.
type laneRestartViewSource struct{ header *model.BlockHeader }

func (s laneRestartViewSource) GetBestBlockHeader(context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	return s.header, &model.BlockHeaderMeta{}, nil
}

func (s laneRestartViewSource) GetBlockHeaders(context.Context, *chainhash.Hash, uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	return []*model.BlockHeader{s.header}, []*model.BlockHeaderMeta{{}}, nil
}

func (s laneRestartViewSource) GetBlockHeader(context.Context, *chainhash.Hash) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	return s.header, &model.BlockHeaderMeta{MinedSet: true}, nil
}

func (laneRestartViewSource) LaneMapRows(context.Context, uint32) ([]lane.MapRow, error) {
	return nil, nil
}

func (laneRestartViewSource) GetBlockByID(context.Context, uint64) (*model.Block, error) {
	return nil, errors.NewProcessingError("no block by ID in this source")
}

func (laneRestartViewSource) CheckBlockIsAncestorOfBlock(context.Context, []uint32, *chainhash.Hash) (bool, error) {
	return false, nil
}

func (laneRestartViewSource) LaneMapRowsEndingAbove(context.Context, uint8, uint64, uint32) ([]lane.BlockMapRow, error) {
	return nil, nil
}

func (laneRestartViewSource) LaneHasRowsAtOrBelow(context.Context, uint8, uint32) (bool, error) {
	return false, nil
}

func (laneRestartViewSource) LaneFloorAnchors(context.Context, uint32) ([]lane.FloorAnchor, error) {
	return nil, nil
}

func (laneRestartViewSource) LaneFloor(context.Context, uint8, uint32) (*lane.StoredFloor, error) {
	return nil, nil
}

func (laneRestartViewSource) LaneMapRowsEndingAboveFloors(context.Context, []lane.RowsAbove) ([]lane.BlockMapRow, error) {
	return nil, nil
}

func (laneRestartViewSource) NewestLaneFloors(context.Context, uint32) ([]lane.StoredFloor, error) {
	return nil, nil
}

// startLaneTestReader starts the process's lane index on a chain of genesis alone, and stops it
// when the test ends.
func startLaneTestReader(t *testing.T, ctx context.Context) {
	t.Helper()

	ts := test.CreateBaseTestSettings(t)
	ts.UtxoStore.LaneMigration = settings.LaneMigrationShadow

	genesis := ts.ChainCfgParams.GenesisBlock.Header
	header := &model.BlockHeader{
		Version:        uint32(genesis.Version), //nolint:gosec // a block version
		HashPrevBlock:  &chainhash.Hash{},
		HashMerkleRoot: &genesis.MerkleRoot,
		Timestamp:      uint32(genesis.Timestamp.Unix()), //nolint:gosec // a block time
		Bits:           model.NBit{},
		Nonce:          genesis.Nonce,
	}

	require.NotNil(t, lanereader.Start(ctx, ulogger.TestLogger{}, ts, laneRestartViewSource{header: header}))

	t.Cleanup(func() {
		lanereader.Start(context.Background(), ulogger.TestLogger{}, test.CreateBaseTestSettings(t), nil)
	})
}

// The production view waits for the process's lane index to reach the target's height and gives
// up at the deadline, so a run never judges against an index behind its target.
func TestLaneRestartReaderViewWaitsForTheTarget(t *testing.T) {
	defer func(d time.Duration) { laneRestartViewWait = d }(laneRestartViewWait)

	laneRestartViewWait = 1500 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	startLaneTestReader(t, ctx)

	start := time.Now()
	require.Nil(t, laneRestartReaderView(ctx, 1, map[uint32]bool{0: true}), "the index's tip, height 0, is below the target")
	require.GreaterOrEqual(t, time.Since(start), laneRestartViewWait)

	require.Nil(t, laneRestartReaderView(ctx, 0, map[uint32]bool{^uint32(0): true}), "the index's tip is at the target's height, but the target block is not in it")

	v := laneRestartReaderView(ctx, 0, map[uint32]bool{0: true})
	require.NotNil(t, v)
	require.True(t, v.IDSet())

	cancel()
	require.Nil(t, laneRestartReaderView(ctx, 1, map[uint32]bool{0: true}), "a cancelled run stops waiting")
}

// laneTestBlocks is an index snapshot's block table: id to height, absent ids not loaded.
type laneTestBlocks map[uint32]uint32

func (b laneTestBlocks) Block(id uint32) (lane.BlockState, uint32) {
	h, ok := b[id]
	if !ok {
		return lane.BlockNotLoaded, 0
	}

	return lane.BlockHasRows, h
}

// After a reset to a same-height or shorter branch, the index can reach the target's height on
// the old branch; only the target block itself at that height makes the index ready.
func TestLaneIndexHoldsTarget(t *testing.T) {
	ids := map[uint32]bool{1: true, 2: true, 3: true}

	require.False(t, laneIndexHoldsTarget(laneTestBlocks{1: 4, 2: 5}, 6, ids), "ancestors are loaded, the target is not")
	require.False(t, laneIndexHoldsTarget(laneTestBlocks{1: 4, 2: 5, 9: 6}, 6, ids), "a block at the target's height on another branch")
	require.True(t, laneIndexHoldsTarget(laneTestBlocks{1: 4, 2: 5, 3: 6}, 6, ids))
}

// A run from a reload reads its cap through the assembler's blockchain client and waits for the
// process's lane index, and judges with the UTXO store's window read where the store has one.
func TestLaneRestartDepsComeFromTheAssembler(t *testing.T) {
	ba, _, cleanup := setupDiskSortTest(t)
	defer cleanup()

	_, grant, err := ba.blockchainClient.OpenLaneLease(context.Background(), "test")
	require.NoError(t, err)

	deps := ba.laneRestartDeps()
	genesis := ba.settings.ChainCfgParams.GenesisHash

	got, err := deps.laneCap(context.Background(), genesis, 0)
	require.NoError(t, err)
	require.Len(t, got.Grants, 1)
	require.Equal(t, grant.Lane, got.Grants[0].Lane)
	require.Equal(t, lane.FirstPosition, got.Grants[0].First, "a lane with one grant has none two before it, so it caps nothing")
	require.Zero(t, got.Grants[0].Height)
	require.False(t, got.Time.IsZero(), "the cap time, when genesis was stored")

	_, err = deps.laneCap(context.Background(), genesis, 1)
	require.Error(t, err, "no block is stored at or above the cap height")

	coinbaseTx, err := bt.NewTxFromString("02000000010000000000000000000000000000000000000000000000000000000000000000ffffffff03510101ffffffff0100f2052a01000000232103656065e6886ca1e947de3471c9e723673ab6ba34724476417fa9fcef8bafa604ac00000000")
	require.NoError(t, err)

	for _, h := range []*model.BlockHeader{blockHeader1, blockHeader2, blockHeader3} {
		require.NoError(t, ba.blockchainClient.AddBlock(context.Background(), &model.Block{Header: h, CoinbaseTx: coinbaseTx, TransactionCount: 1, Subtrees: []*chainhash.Hash{}}, ""))
	}

	got, err = deps.laneCap(context.Background(), blockHeader3.Hash(), 1)
	require.NoError(t, err)
	require.Len(t, got.Grants, 1, "a lane with a grant is present at any height, though that grant was handed out at height 0")
	require.Equal(t, lane.FirstPosition, got.Grants[0].First)
	require.Equal(t, uint32(1), got.ScanHeight, "no block off the target's chain")

	require.Equal(t, reflect.ValueOf(laneRestartReaderView).Pointer(), reflect.ValueOf(deps.view).Pointer(), "the process's lane index")
	require.Nil(t, deps.window, "the SQL store cannot read the window")
	require.Equal(t, ba.settings.UtxoStore.UnminedTxRetention, deps.retention)
}

// blockingWindowStore is a UTXO store whose window read blocks until its run is cancelled, and says
// when a read has started.
type blockingWindowStore struct {
	utxo.Store
	started chan struct{}
}

func (s *blockingWindowStore) ReadLaneWindow(ctx context.Context, w utxo.LaneWindow, _ func([]utxo.LaneWindowRecord) error) (utxo.LaneWindowStats, error) {
	if len(w.Only) > 0 {
		return utxo.LaneWindowStats{}, errors.NewProcessingError("the restart dry run reads the window, never LaneWindow.Only")
	}

	s.started <- struct{}{}

	<-ctx.Done()

	return utxo.LaneWindowStats{}, ctx.Err()
}

// A new reload cancels a run still reading, and stopping block assembly stops one and waits for it.
func TestLaneRestartRunIsCancelledByTheNextReloadAndByStop(t *testing.T) {
	defer func(d time.Duration) { laneRestartViewWait = d }(laneRestartViewWait)

	laneRestartViewWait = 5 * time.Second

	readerCtx, stopReader := context.WithCancel(context.Background())
	defer stopReader()

	startLaneTestReader(t, readerCtx)

	setup, _, cleanup := setupDiskSortTest(t)
	defer cleanup()

	_, _, err := setup.blockchainClient.OpenLaneLease(context.Background(), "test")
	require.NoError(t, err)

	ts := *setup.settings
	ts.UtxoStore.LaneMigration = settings.LaneMigrationShadow

	store := &blockingWindowStore{started: make(chan struct{}, 1)}
	b := &BlockAssembler{logger: ulogger.TestLogger{}, settings: &ts, utxoStore: store, blockchainClient: setup.blockchainClient}
	header, _ := setup.CurrentBlock()
	b.bestBlock.Store(&BestBlockInfo{Header: header, Height: 0})

	ids := map[uint32]bool{0: true}

	runEnds := func() *laneRestartResult {
		b.laneRestart.mu.Lock()
		done := b.laneRestart.done
		b.laneRestart.mu.Unlock()

		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("the run did not end")
		}

		b.laneRestart.mu.Lock()
		defer b.laneRestart.mu.Unlock()

		return b.laneRestart.last
	}

	b.startLaneRestartDryRun(context.Background(), b.newLaneRestartToday(ids, time.Now()))
	<-store.started

	b.laneRestart.mu.Lock()
	first := b.laneRestart.done
	b.laneRestart.mu.Unlock()

	next := b.newLaneRestartToday(ids, time.Now())
	require.NotNil(t, next)

	select {
	case <-first:
	case <-time.After(10 * time.Second):
		t.Fatal("the next reload did not cancel the run")
	}

	require.Equal(t, laneRunCancelled, runEnds().outcome)

	b.startLaneRestartDryRun(context.Background(), next)
	<-store.started

	// Starting another run cancels this one, even without a reload's cancel first.
	b.laneRestart.mu.Lock()
	second := b.laneRestart.done
	b.laneRestart.mu.Unlock()

	b.startLaneRestartDryRun(context.Background(), next)

	select {
	case <-second:
	case <-time.After(10 * time.Second):
		t.Fatal("starting another run did not cancel the one going")
	}

	<-store.started

	jobs := ttlcache.New[chainhash.Hash, *subtreeprocessor.Job]()
	go jobs.Start()

	server := &BlockAssembly{logger: ulogger.TestLogger{}, blockAssembler: b, jobStore: jobs}
	b.laneRestart.mu.Lock()
	third := b.laneRestart.done
	b.laneRestart.mu.Unlock()

	require.NoError(t, server.Stop(context.Background()))

	select {
	case <-third:
	default:
		t.Fatal("Stop returned before the run ended")
	}

	require.Equal(t, laneRunCancelled, runEnds().outcome)

	// A reload that was still going when Stop came starts no run after it.
	b.startLaneRestartDryRun(context.Background(), next)

	select {
	case <-store.started:
		t.Fatal("a run started after Stop")
	case <-time.After(200 * time.Millisecond):
	}
}

// A cap block counts as covered when the index holds its rows, or has folded them into a floor
// the judged chain holds.
func TestLaneCapCoverage(t *testing.T) {
	idx := laneTestIndex(t)
	s := idx.Snapshot()

	// Blocks 900 to 905 are folded at tip 1010; 905 took positions. On the main chain the floor
	// holds, so 905 is covered.
	blocks, without, folded := laneCapCoverage(s.ViewOfIDs(laneTestIDs(900, 1010)), laneTestIDs(900, 1010), 900, 905)
	require.Equal(t, uint64(6), blocks)
	require.Equal(t, uint64(5), without)
	require.Zero(t, folded)

	// On a chain that ends below the floor's anchor the floor does not hold, so its folded rows
	// cover nothing, and no wait brings them back.
	blocks, without, folded = laneCapCoverage(s.ViewOfIDs(laneTestIDs(900, 905)), laneTestIDs(900, 905), 900, 905)
	require.Equal(t, uint64(6), blocks)
	require.Equal(t, uint64(6), without)
	require.Equal(t, uint64(6), folded)

	// Unfolded blocks with rows are covered either way.
	_, without, _ = laneCapCoverage(s.ViewOfIDs(laneTestIDs(900, 1005)), laneTestIDs(900, 1005), 1003, 1004)
	require.Zero(t, without)
}

// failingUnlockStore fails SetLocked, the last step of a reload that holds locked transactions.
type failingUnlockStore struct {
	utxo.Store
}

func (failingUnlockStore) SetLocked(context.Context, []chainhash.Hash, bool) error {
	return context.DeadlineExceeded
}

// A reload that fails after it gathered its pool starts no run.
func TestLaneRestartDryRunDoesNotStartAfterAFailedReload(t *testing.T) {
	for _, diskSort := range []bool{false, true} {
		t.Run(map[bool]string{false: "in memory", true: "disk sort"}[diskSort], func(t *testing.T) {
			ba, utxoStore, cleanup := setupDiskSortTest(t)
			defer cleanup()

			ctx := context.Background()

			for _, tx := range generateTestTransactionsForDiskSort(t, 3) {
				_, _, err := utxoStore.SpendAndCreate(ctx, tx, 1, utxo.WithCreateOnly(), utxo.WithLocked(true))
				require.NoError(t, err)
			}

			ba.utxoStore = failingUnlockStore{Store: utxoStore}
			ba.settings.BlockAssembly.UnminedTxDiskSortEnabled = diskSort
			ba.settings.BlockAssembly.OnRestartValidateParentChain = false
			ba.settings.UtxoStore.LaneMigration = settings.LaneMigrationShadow

			require.Error(t, ba.loadUnminedTransactions(ctx, false))

			ba.laneRestart.mu.Lock()
			defer ba.laneRestart.mu.Unlock()

			require.Nil(t, ba.laneRestart.cancel, "no run started")
		})
	}
}

// requireLaneRestartPublished publishes res and checks the last-run gauges, and that the records and
// sample counters each rose by res's counts.
func requireLaneRestartPublished(t *testing.T, res laneRestartResult, last map[string]float64) {
	t.Helper()

	initLaneRestartMetrics()

	before := map[string]float64{}
	for _, o := range laneRecOutcomes {
		before["r"+o] = testutil.ToFloat64(prometheusLaneRestartRecords.WithLabelValues(o))
	}

	for _, k := range laneSampleKinds {
		before["s"+k] = testutil.ToFloat64(prometheusLaneRestartSample.WithLabelValues(k))
	}

	bytesBefore := testutil.ToFloat64(prometheusLaneRestartBytes)

	publishLaneRestart(res)

	for m, v := range last {
		require.InDelta(t, v, testutil.ToFloat64(prometheusLaneRestartLast.WithLabelValues(m)), 1e-9, m)
	}

	for _, o := range laneRecOutcomes {
		require.InDelta(t, float64(res.records[o]), testutil.ToFloat64(prometheusLaneRestartRecords.WithLabelValues(o))-before["r"+o], 1e-9, o)
	}

	for _, k := range laneSampleKinds {
		require.InDelta(t, float64(res.sample[k]), testutil.ToFloat64(prometheusLaneRestartSample.WithLabelValues(k))-before["s"+k], 1e-9, k)
	}

	require.InDelta(t, float64(res.stats.Bytes), testutil.ToFloat64(prometheusLaneRestartBytes)-bytesBefore, 1e-9)
}

// Both sides sample by the same rule, so a transaction absent from one sample is absent from that
// side, and the sample stays near its target however large the pool.
func TestLaneRestartSampleRate(t *testing.T) {
	today := &laneRestartToday{}
	today.expect(10 * laneRestartSampleTarget)
	require.Equal(t, uint64(10), today.rate)

	today.expect(laneRestartSampleTarget)
	require.Equal(t, uint64(1), today.rate)

	today.expect(laneRestartSampleTarget + 1)
	require.Equal(t, uint64(2), today.rate)
}

func TestLaneRestartSortedSampleGrowsWithKeptPool(t *testing.T) {
	today := &laneRestartToday{}
	today.expect(0)
	today.kept = laneRestartSampleTarget
	today.sample[laneTestHash(1)] = &laneTodayEntry{}
	today.sample[laneTestHash(2)] = &laneTodayEntry{}

	today.keepSorted([]*utxo.UnminedTransaction{{Node: &subtree.Node{Hash: laneTestHash(4)}}})

	require.Equal(t, uint64(2), today.rate)
	require.Equal(t, uint64(laneRestartSampleTarget+1), today.kept)
	require.NotContains(t, today.sample, laneTestHash(1), "old samples must obey the final rate")
	require.Contains(t, today.sample, laneTestHash(2))
	require.Contains(t, today.sample, laneTestHash(4))

	// A disk-sorted batch can hold a million transactions, so one call may need several doublings.
	today.kept = 4 * laneRestartSampleTarget
	today.keepSorted([]*utxo.UnminedTransaction{{Node: &subtree.Node{Hash: laneTestHash(5)}}})

	require.Equal(t, uint64(8), today.rate)

	for h := range today.sample {
		require.True(t, laneSampled(h, today.rate), "every kept sample obeys the final rate")
	}
}

// At off a reload gathers nothing and starts no run; at shadow each reload path starts one with
// what it read and kept. The SQL store cannot read the window, so the run ends unsupported.
func TestLaneRestartDryRunStartsAfterAReloadOnlyAtShadow(t *testing.T) {
	initLaneRestartMetrics()

	for _, diskSort := range []bool{false, true} {
		for _, shadow := range []bool{false, true} {
			name := map[bool]string{false: "in memory", true: "disk sort"}[diskSort] + "/" + map[bool]string{false: "off", true: "shadow"}[shadow]

			t.Run(name, func(t *testing.T) {
				ba, utxoStore, cleanup := setupDiskSortTest(t)
				defer cleanup()

				ctx := context.Background()

				for _, tx := range generateTestTransactionsForDiskSort(t, 5) {
					_, _, err := utxoStore.SpendAndCreate(ctx, tx, 1, utxo.WithCreateOnly())
					require.NoError(t, err)
				}

				ba.settings.BlockAssembly.UnminedTxDiskSortEnabled = diskSort
				ba.settings.BlockAssembly.OnRestartValidateParentChain = false

				if shadow {
					ba.settings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
				}

				before := testutil.ToFloat64(prometheusLaneRestartRuns.WithLabelValues(laneRunUnsupported))

				require.NoError(t, ba.loadUnminedTransactions(ctx, false))
				ba.stopLaneRestartDryRun()

				ba.laneRestart.mu.Lock()
				last := ba.laneRestart.last
				started := ba.laneRestart.cancel != nil
				ba.laneRestart.mu.Unlock()

				if !shadow {
					require.False(t, started, "no run at off")
					require.Nil(t, last)
					require.Equal(t, before, testutil.ToFloat64(prometheusLaneRestartRuns.WithLabelValues(laneRunUnsupported)))

					return
				}

				require.NotNil(t, last)
				require.Equal(t, laneRunUnsupported, last.outcome)
				require.Equal(t, uint64(5), last.todayRead)
				require.Equal(t, uint64(5), last.todayKept)
				require.Equal(t, before+1, testutil.ToFloat64(prometheusLaneRestartRuns.WithLabelValues(laneRunUnsupported)))
			})
		}
	}
}
