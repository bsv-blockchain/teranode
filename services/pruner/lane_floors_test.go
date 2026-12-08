package pruner

import (
	"context"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	blockchainstore "github.com/bsv-blockchain/teranode/stores/blockchain"
	blockchainsql "github.com/bsv-blockchain/teranode/stores/blockchain/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// floorChain is a SQLite blockchain store holding a mined chain whose block at height h takes lane 7
// positions 10h to 10h+9, all but 10h+5 for every h divisible by 50, which stay listed with 1 to 9.
// Block 10 also takes lane 9 positions 1 to 3.
type floorChain struct {
	store  blockchainstore.Store
	client blockchain.ClientI
	blocks []chainhash.Hash // by height, genesis at 0
}

func newFloorChain(t testing.TB, height uint32) *floorChain {
	t.Helper()

	ctx := context.Background()

	u, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	tSettings := test.CreateBaseTestSettings(t)

	store, err := blockchainsql.New(ulogger.TestLogger{}, u, tSettings)
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close(ctx) })

	client, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, store, nil, nil)
	require.NoError(t, err)

	genesis, _, err := store.GetBestBlockHeader(ctx)
	require.NoError(t, err)

	coinbase, err := bt.NewTxFromString(model.CoinbaseHex)
	require.NoError(t, err)

	bits, err := model.NewNBitFromString("207fffff")
	require.NoError(t, err)

	c := &floorChain{store: store, client: client, blocks: []chainhash.Hash{*genesis.Hash()}}

	for h := uint32(1); h <= height; h++ {
		blk := &model.Block{
			Header: &model.BlockHeader{
				Version:        1,
				Timestamp:      1_729_259_727 + h,
				Nonce:          h,
				HashPrevBlock:  &c.blocks[h-1],
				HashMerkleRoot: &chainhash.Hash{},
				Bits:           *bits,
			},
			Height:           h,
			CoinbaseTx:       coinbase,
			TransactionCount: 11,
		}

		id, _, err := store.StoreBlock(ctx, blk, "")
		require.NoError(t, err)

		taken := roaring64.New()
		taken.AddRange(uint64(h)*10, uint64(h)*10+10)

		if h%50 == 0 {
			taken.Remove(uint64(h)*10 + 5)
		}

		rows, err := lane.BuildMapRows(7, taken)
		require.NoError(t, err)

		if h == 10 {
			lane9, err := lane.BuildMapRows(9, roaring64.BitmapOf(1, 2, 3))
			require.NoError(t, err)

			rows = append(rows, lane9...)
		}

		require.NoError(t, store.InsertLaneMapRows(ctx, uint32(id), rows)) //nolint:gosec // test block IDs are small
		require.NoError(t, store.SetBlockMinedSet(ctx, blk.Hash(), nil))

		c.blocks = append(c.blocks, *blk.Hash())
	}

	return c
}

// sig is the pruner's signal for the block at height.
func (c *floorChain) sig(height uint32) pruneSignal {
	return pruneSignal{blockHeight: height, blockHash: c.blocks[height]}
}

// anchors returns the heights of lane 7's stored floor anchors, newest first.
func (c *floorChain) anchors(t *testing.T) []uint32 {
	t.Helper()

	got, err := c.store.LaneFloorAnchors(context.Background(), 0)
	require.NoError(t, err)

	var heights []uint32

	for _, a := range got {
		if a.Lane == 7 {
			heights = append(heights, a.AnchorHeight)
		}
	}

	return heights
}

// floorClient counts the writer's runs, one late-rows read each, and lets a test replace that read
// and the insert.
type floorClient struct {
	blockchain.ClientI
	runs     atomic.Int32
	lateRows func(ctx context.Context) (uint64, error)
	insert   func(ctx context.Context, anchor *chainhash.Hash, lateRows uint64, floors []lane.Floor) error
}

func (f *floorClient) LaneLateRows(ctx context.Context) (uint64, error) {
	f.runs.Add(1)

	if f.lateRows != nil {
		return f.lateRows(ctx)
	}

	return f.ClientI.LaneLateRows(ctx)
}

func (f *floorClient) InsertLaneFloors(ctx context.Context, anchor *chainhash.Hash, lateRows uint64, floors []lane.Floor) error {
	if f.insert != nil {
		return f.insert(ctx, anchor, lateRows, floors)
	}

	return f.ClientI.InsertLaneFloors(ctx, anchor, lateRows, floors)
}

func newFloorServer(client blockchain.ClientI, migration settings.LaneMigration) *Server {
	initPrometheusMetrics()

	return &Server{
		logger:           ulogger.TestLogger{},
		blockchainClient: client,
		pruneNotify:      make(chan pruneSignal, 1),
		blobNotify:       make(chan pruneSignal, 1),
		settings:         &settings.Settings{UtxoStore: settings.UtxoStoreSettings{LaneMigration: migration}},
	}
}

// Floors are computed once per 144 blocks, 100 below the multiple of 144, whatever tips the cycles
// see; a restart computes its period again and stores nothing new; at off nothing is computed.
func TestLaneFloorWriterWritesOncePerPeriod(t *testing.T) {
	c := newFloorChain(t, 440)
	client := &floorClient{ClientI: c.client}
	s := newFloorServer(client, settings.LaneMigrationShadow)
	ctx := t.Context()

	for _, step := range []struct {
		tip     uint32
		runs    int32
		anchors []uint32
	}{
		{tip: 143, runs: 0},
		{tip: 144, runs: 1, anchors: []uint32{44}},
		{tip: 200, runs: 1, anchors: []uint32{44}},
		{tip: 287, runs: 1, anchors: []uint32{44}},
		{tip: 290, runs: 2, anchors: []uint32{188, 44}},
		// Cycles that skip a period, as the latest-signal channel can, anchor at the newest one.
		{tip: 440, runs: 3, anchors: []uint32{332, 188, 44}},
		{tip: 300, runs: 3, anchors: []uint32{332, 188, 44}},
	} {
		s.writeLaneFloors(ctx, c.sig(step.tip))
		require.Equal(t, step.runs, client.runs.Load(), "runs at tip %d", step.tip)
		require.Equal(t, step.anchors, c.anchors(t), "anchors at tip %d", step.tip)
	}

	floor, err := c.store.LaneFloor(ctx, 7, mustID(t, c, 332))
	require.NoError(t, err)
	require.Equal(t, uint64(3_330), floor.Position, "block 332 took up to 3,329")

	listedPositions, err := floor.Check()
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9, 505, 1_005, 1_505, 2_005, 2_505, 3_005}, listedPositions.ToArray())

	// A restart computes its period again, and the store takes the same floors as nothing new.
	restarted := newFloorServer(client, settings.LaneMigrationShadow)
	restarted.writeLaneFloors(ctx, c.sig(440))
	require.Equal(t, int32(4), client.runs.Load())
	require.True(t, restarted.laneFloorsWritten)
	require.Equal(t, []uint32{332, 188, 44}, c.anchors(t))

	// At off the writer computes nothing.
	off := newFloorServer(client, settings.LaneMigrationOff)
	off.writeLaneFloors(ctx, c.sig(440))
	require.Equal(t, int32(4), client.runs.Load())
}

func mustID(t *testing.T, c *floorChain, height uint32) uint32 {
	t.Helper()

	_, meta, err := c.store.GetBlockHeader(context.Background(), &c.blocks[height])
	require.NoError(t, err)

	return meta.ID
}

// The cycle stores its floors before its first delete. A read of a stalled service, or a floor insert
// stuck on the floor lock, times out, is counted and leaves the deletes to run; the next cycle retries.
func TestLaneFloorsAreStoredBeforeTheCycleDeletes(t *testing.T) {
	c := newFloorChain(t, 150)

	var (
		mu        sync.Mutex
		order     []string
		hang      atomic.Bool
		hangReads atomic.Bool
	)

	note := func(what string) {
		mu.Lock()
		defer mu.Unlock()

		order = append(order, what)
	}

	client := &floorClient{ClientI: c.client}
	client.lateRows = func(ctx context.Context) (uint64, error) {
		if hangReads.Load() {
			<-ctx.Done()
			note("reads timed out")

			return 0, ctx.Err()
		}

		return c.client.LaneLateRows(ctx)
	}
	client.insert = func(ctx context.Context, anchor *chainhash.Hash, lateRows uint64, floors []lane.Floor) error {
		if hang.Load() {
			<-ctx.Done()
			note("floors timed out")

			return ctx.Err()
		}

		note("floors")

		return c.client.InsertLaneFloors(ctx, anchor, lateRows, floors)
	}

	laneFloorCallTimeout = 100 * time.Millisecond

	t.Cleanup(func() { laneFloorCallTimeout = time.Minute })

	pruneSvc := &recordingPruner{calls: make(chan uint32, 4)}
	s := newFloorServer(client, settings.LaneMigrationShadow)
	s.prunerService = &notingPruner{recordingPruner: pruneSvc, note: note}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go s.prunerProcessor(ctx)

	errsBefore := getCounterValue(t, prunerErrors, "lane_floors")

	hangReads.Store(true)
	s.pruneNotify <- c.sig(145)
	waitForPrune(t, pruneSvc, 145)

	hangReads.Store(false)
	hang.Store(true)
	s.pruneNotify <- c.sig(146)
	waitForPrune(t, pruneSvc, 146)

	require.Equal(t, errsBefore+2, getCounterValue(t, prunerErrors, "lane_floors"))
	require.False(t, s.laneFloorsWritten)

	hang.Store(false)
	s.pruneNotify <- c.sig(147)
	waitForPrune(t, pruneSvc, 147)

	mu.Lock()
	defer mu.Unlock()

	require.Equal(t, []string{"reads timed out", "deletes", "floors timed out", "deletes", "floors", "deletes"}, order)
	require.Equal(t, []uint32{44}, c.anchors(t))
	require.Positive(t, testutil.ToFloat64(prunerLaneFloors.WithLabelValues(laneFloorWritten)))
}

// notingPruner notes each delete pass as it starts.
type notingPruner struct {
	*recordingPruner
	note func(string)
}

func (n *notingPruner) Prune(ctx context.Context, height uint32, hash string) (int64, error) {
	n.note("deletes")

	return n.recordingPruner.Prune(ctx, height, hash)
}

func waitForPrune(t *testing.T, pruneSvc *recordingPruner, height uint32) {
	t.Helper()

	select {
	case h := <-pruneSvc.calls:
		require.Equal(t, height, h)
	case <-time.After(10 * time.Second):
		t.Fatalf("the cycle at %d did not delete", height)
	}
}

// A write stopped part-way, after some floors of an anchor are stored, is finished by the next
// run: the stored floors are taken again as nothing new and the rest go in.
func TestLaneFloorWriterFinishesAWriteStoppedPartWay(t *testing.T) {
	c := newFloorChain(t, 150)
	ctx := t.Context()

	client := &floorClient{ClientI: c.client}
	client.insert = func(ctx context.Context, anchor *chainhash.Hash, lateRows uint64, floors []lane.Floor) error {
		require.Len(t, floors, 2)
		require.NoError(t, c.client.InsertLaneFloors(ctx, anchor, lateRows, floors[:1]))

		return errors.NewServiceError("the writer stopped after its first part")
	}

	s := newFloorServer(client, settings.LaneMigrationShadow)
	s.writeLaneFloors(ctx, c.sig(150))
	require.False(t, s.laneFloorsWritten)

	stored, err := c.store.LaneFloorAnchors(ctx, 0)
	require.NoError(t, err)
	require.Len(t, stored, 1, "one lane's floor went in before the stop")

	restarted := newFloorServer(c.client, settings.LaneMigrationShadow)
	restarted.writeLaneFloors(ctx, c.sig(150))
	require.True(t, restarted.laneFloorsWritten)

	stored, err = c.store.LaneFloorAnchors(ctx, 0)
	require.NoError(t, err)
	require.Len(t, stored, 2)

	lane9, err := c.store.LaneFloor(ctx, 9, mustID(t, c, 44))
	require.NoError(t, err)
	require.Equal(t, uint64(4), lane9.Position)
}

// A walk that meets a block whose mined step has not finished stores nothing and is counted, and a
// run whose context ends stores nothing and is not counted.
func TestLaneFloorWriterStoresNothingFromAnUnfinishedWalk(t *testing.T) {
	c := newFloorChain(t, 150)
	ctx := t.Context()

	require.NoError(t, c.store.ClearBlockMinedSet(ctx, &c.blocks[20]))

	s := newFloorServer(c.client, settings.LaneMigrationShadow)
	errsBefore := getCounterValue(t, prunerErrors, "lane_floors")

	s.writeLaneFloors(ctx, c.sig(150))
	require.False(t, s.laneFloorsWritten)
	require.Empty(t, c.anchors(t))
	require.Equal(t, errsBefore+1, getCounterValue(t, prunerErrors, "lane_floors"))

	cancelled, cancel := context.WithCancel(ctx)
	cancel()

	s.writeLaneFloors(cancelled, c.sig(150))
	require.False(t, s.laneFloorsWritten)
	require.Equal(t, errsBefore+1, getCounterValue(t, prunerErrors, "lane_floors"), "a shutdown is not a failure")
}

// Two writers at one anchor store one set of floors, and neither fails.
func TestTwoLaneFloorWritersAtOneAnchor(t *testing.T) {
	c := newFloorChain(t, 150)
	ctx := t.Context()

	writers := []*Server{newFloorServer(c.client, settings.LaneMigrationShadow), newFloorServer(c.client, settings.LaneMigrationShadow)}
	errsBefore := getCounterValue(t, prunerErrors, "lane_floors")

	var wg sync.WaitGroup

	for _, w := range writers {
		wg.Add(1)

		go func() {
			defer wg.Done()

			w.writeLaneFloors(ctx, c.sig(150))
		}()
	}

	wg.Wait()

	require.Equal(t, errsBefore, getCounterValue(t, prunerErrors, "lane_floors"))
	require.True(t, writers[0].laneFloorsWritten)
	require.True(t, writers[1].laneFloorsWritten)
	require.Equal(t, []uint32{44}, c.anchors(t))
}

// BenchmarkLaneFloorWriter times one floor run: a period computed from the floor 144 blocks below
// it, and a first run, which walks 1,000 blocks to genesis with no floor stored.
func BenchmarkLaneFloorWriter(b *testing.B) {
	b.Run("period", func(b *testing.B) {
		c := newFloorChain(b, 432)
		newFloorServer(c.client, settings.LaneMigrationShadow).writeLaneFloors(b.Context(), c.sig(290))

		b.ResetTimer()

		for range b.N {
			s := newFloorServer(c.client, settings.LaneMigrationShadow)
			s.writeLaneFloors(b.Context(), c.sig(432))

			if !s.laneFloorsWritten {
				b.Fatal("no floors written")
			}
		}
	})

	b.Run("first run, 1,000 blocks", func(b *testing.B) {
		c := newFloorChain(b, 1_100)

		b.ResetTimer()

		for range b.N {
			s := newFloorServer(c.client, settings.LaneMigrationShadow)
			s.writeLaneFloors(b.Context(), c.sig(1_100))

			if !s.laneFloorsWritten {
				b.Fatal("no floors written")
			}
		}
	})
}

// stallingClient answers no call until its context ends.
type stallingClient struct {
	blockchain.ClientI
}

func (stallingClient) GetBlockHeader(ctx context.Context, _ *chainhash.Hash) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	<-ctx.Done()
	return nil, nil, ctx.Err()
}

func (stallingClient) GetBlockHeaders(ctx context.Context, _ *chainhash.Hash, _ uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	<-ctx.Done()
	return nil, nil, ctx.Err()
}

func (stallingClient) GetBlockByID(ctx context.Context, _ uint64) (*model.Block, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func (stallingClient) CheckBlockIsAncestorOfBlock(ctx context.Context, _ []uint32, _ *chainhash.Hash) (bool, error) {
	<-ctx.Done()
	return false, ctx.Err()
}

func (stallingClient) LaneMapRows(ctx context.Context, _ uint32) ([]lane.MapRow, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func (stallingClient) LaneMapRowsEndingAbove(ctx context.Context, _ uint8, _ uint64, _ uint32) ([]lane.BlockMapRow, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func (stallingClient) LaneFloorAnchors(ctx context.Context, _ uint32) ([]lane.FloorAnchor, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func (stallingClient) LaneFloor(ctx context.Context, _ uint8, _ uint32) (*lane.StoredFloor, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func (stallingClient) LaneLateRows(ctx context.Context) (uint64, error) {
	<-ctx.Done()
	return 0, ctx.Err()
}

func (stallingClient) InsertLaneFloors(ctx context.Context, _ *chainhash.Hash, _ uint64, _ []lane.Floor) error {
	<-ctx.Done()
	return ctx.Err()
}

// Every call the floor run makes gives up after laneFloorCallTimeout, so a stalled blockchain service
// returns the cycle to its deletes whichever call it stalls.
func TestLaneFloorRunCallsGiveUpOnAStalledService(t *testing.T) {
	laneFloorCallTimeout = 50 * time.Millisecond

	t.Cleanup(func() { laneFloorCallTimeout = time.Minute })

	b := boundedFloorClient{stallingClient{}}
	hash := &chainhash.Hash{}

	for name, call := range map[string]func(ctx context.Context) error{
		"GetBlockHeader":  func(ctx context.Context) error { _, _, err := b.GetBlockHeader(ctx, hash); return err },
		"GetBlockHeaders": func(ctx context.Context) error { _, _, err := b.GetBlockHeaders(ctx, hash, 1); return err },
		"GetBlockByID":    func(ctx context.Context) error { _, err := b.GetBlockByID(ctx, 1); return err },
		"CheckBlockIsAncestorOfBlock": func(ctx context.Context) error {
			_, err := b.CheckBlockIsAncestorOfBlock(ctx, []uint32{1}, hash)
			return err
		},
		"LaneMapRows":            func(ctx context.Context) error { _, err := b.LaneMapRows(ctx, 1); return err },
		"LaneMapRowsEndingAbove": func(ctx context.Context) error { _, err := b.LaneMapRowsEndingAbove(ctx, 7, 0, 1); return err },
		"LaneFloorAnchors":       func(ctx context.Context) error { _, err := b.LaneFloorAnchors(ctx, 0); return err },
		"LaneFloor":              func(ctx context.Context) error { _, err := b.LaneFloor(ctx, 7, 1); return err },
		"LaneLateRows":           func(ctx context.Context) error { _, err := b.LaneLateRows(ctx); return err },
		"InsertLaneFloors":       func(ctx context.Context) error { return b.InsertLaneFloors(ctx, hash, 0, nil) },
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()

			start := time.Now()

			require.ErrorIs(t, call(ctx), context.DeadlineExceeded)
			require.NoError(t, ctx.Err(), "the call's own deadline ended it, not the test's")
			require.Less(t, time.Since(start), 2*time.Second, "the call waited past laneFloorCallTimeout")
		})
	}
}
