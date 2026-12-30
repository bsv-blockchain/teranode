package pruner

import (
	"context"
	"net/url"
	"slices"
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
	"github.com/bsv-blockchain/teranode/test/utils/postgres"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader/lanetest"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

// floorChain is a blockchain store holding a mined chain whose block at height h takes lane 7
// positions 10h to 10h+9, all but 10h+5 for every h divisible by 50, which stay listed with 1 to 9.
// Block 10 also takes lane 9 positions 1 to 3. Its lane depth is 100, so it keeps 200 blocks of floors.
type floorChain struct {
	store  blockchainstore.Store
	client blockchain.ClientI
	blocks []chainhash.Hash // by height, genesis at 0
}

func newFloorChain(t testing.TB, height uint32) *floorChain {
	t.Helper()

	return newFloorChainOn(t, "sqlitememory:///", height, 0)
}

// newFloorChainOn builds the chain in the store at storeURL, with extraLanes more lanes, 10 and up,
// each taking what lane 7 takes.
func newFloorChainOn(t testing.TB, storeURL string, height uint32, extraLanes uint8) *floorChain {
	t.Helper()

	ctx := context.Background()

	u, err := url.Parse(storeURL)
	require.NoError(t, err)

	tSettings := lanetest.DepthCase{Retention: lanetest.Depth}.Apply(test.CreateBaseTestSettings(t))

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

		for l := uint8(10); l < 10+extraLanes; l++ {
			more, err := lane.BuildMapRows(l, taken)
			require.NoError(t, err)

			rows = append(rows, more...)
		}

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
	probes   atomic.Int32
	lateRows func(ctx context.Context) (uint64, error)
	// failAnchors, when it returns an error, fails LaneFloorAnchors with it.
	failAnchors func(minAnchorHeight uint32) error
	// moreRows adds rows to what LaneMapRows reads for a block.
	moreRows func(blockID uint32) []lane.MapRow
	insert   func(ctx context.Context, anchor *chainhash.Hash, lateRows uint64, floors []lane.Floor) error
}

func (f *floorClient) LaneLateRows(ctx context.Context) (uint64, error) {
	f.runs.Add(1)

	if f.lateRows != nil {
		return f.lateRows(ctx)
	}

	return f.ClientI.LaneLateRows(ctx)
}

func (f *floorClient) LaneFloorAnchors(ctx context.Context, minAnchorHeight uint32) ([]lane.FloorAnchor, error) {
	if f.failAnchors != nil {
		if err := f.failAnchors(minAnchorHeight); err != nil {
			return nil, err
		}
	}

	return f.ClientI.LaneFloorAnchors(ctx, minAnchorHeight)
}

func (f *floorClient) LaneMapRows(ctx context.Context, blockID uint32) ([]lane.MapRow, error) {
	rows, err := f.ClientI.LaneMapRows(ctx, blockID)
	if err != nil || f.moreRows == nil {
		return rows, err
	}

	return append(rows, f.moreRows(blockID)...), nil
}

func (f *floorClient) LaneHasRowsAtOrBelow(ctx context.Context, laneNum uint8, maxHeight uint32) (bool, error) {
	f.probes.Add(1)

	return f.ClientI.LaneHasRowsAtOrBelow(ctx, laneNum, maxHeight)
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
		laneFloorNotify:  make(chan pruneSignal, 1),
		settings:         floorSettings(migration),
	}
}

// floorSettings are a floor writer's settings at migration, at the lane depth lanetest.Depth.
func floorSettings(migration settings.LaneMigration) *settings.Settings {
	s := lanetest.DepthCase{Retention: lanetest.Depth}.Settings()
	s.UtxoStore.LaneMigration = migration

	return s
}

// The floor writer anchors its floors the lane depth below the tip, the depth the index folds at.
func TestLaneFloorAnchorIsTheLaneDepthBelowTheTip(t *testing.T) {
	for _, c := range lanetest.DepthCases {
		t.Run(c.Name, func(t *testing.T) {
			s := &Server{settings: c.Settings()}

			anchor, ok := s.laneFloorAnchorHeight(1_000)
			require.True(t, ok)
			require.Equal(t, 1_000-c.Want, anchor)

			_, ok = s.laneFloorAnchorHeight(c.Want)
			require.False(t, ok, "no anchor until the tip is above the lane depth")
		})
	}
}

// laneFloorAt reports whether lane has a stored floor anchored at the main-chain block at height.
func (c *floorChain) laneFloorAt(t *testing.T, laneNum uint8, height uint32) bool {
	t.Helper()

	_, meta, err := c.store.GetBlockHeader(context.Background(), &c.blocks[height])
	require.NoError(t, err)

	f, err := c.store.LaneFloor(context.Background(), laneNum, meta.ID)
	require.NoError(t, err)

	return f != nil
}

// A run asks about lanes with no floor on the worker's first run and after a late insert, and so
// rebuilds lane 9 when it has rows and no floor; in steady state it asks nothing.
func TestLaneFloorWriterAsksAboutFloorlessLanesOnlyWhenOneMayExist(t *testing.T) {
	ctx := t.Context()
	c := newFloorChain(t, 300)
	client := &floorClient{ClientI: c.client}

	newFloorServer(client, settings.LaneMigrationShadow).writeLaneFloors(ctx, c.sig(250))
	require.True(t, c.laneFloorAt(t, 9, 150))

	// A restart finds lane 9, which has rows, with no floor.
	_, err := c.store.(*blockchainsql.SQL).GetDB().ExecContext(ctx, "DELETE FROM lane_floor WHERE lane = 9")
	require.NoError(t, err)

	s := newFloorServer(client, settings.LaneMigrationShadow)

	run := func(height uint32) int32 {
		client.probes.Store(0)
		s.writeLaneFloors(ctx, c.sig(height))
		require.True(t, c.laneFloorAt(t, 9, height-lanetest.Depth), "lane 9 stored at height %d", height)

		return client.probes.Load()
	}

	require.Positive(t, run(251), "the first run asks")
	require.Zero(t, run(252), "steady state asks nothing")

	// A late insert for a fork block below the era height 99 deletes every floor of lane 9 and moves
	// the count.
	fork := c.forkBlock(t, 90)
	require.NoError(t, c.store.InsertLaneMapRows(ctx, fork, takesLane(t, 9, 4)))

	floors, err := c.store.NewestLaneFloors(ctx, 300)
	require.NoError(t, err)

	for _, f := range floors {
		require.NotEqual(t, uint8(9), f.Lane)
	}

	require.Positive(t, run(253), "a moved count asks")
	require.Zero(t, run(254))

	// A run that fails, and fails again, makes the next one ask.
	client.insert = func(context.Context, *chainhash.Hash, uint64, []lane.Floor) error {
		return errors.NewServiceError("insert refused")
	}

	s.writeLaneFloors(ctx, c.sig(255))
	s.writeLaneFloors(ctx, c.sig(255))
	require.False(t, s.laneFloorsAsked)

	client.insert = nil

	require.Positive(t, run(256), "a failed run asks next time")

	// A refused lane, here lane 12 with a row too far above position 1, makes no look: its rows would
	// refuse it again.
	_, meta, err := c.store.GetBlockHeader(ctx, &c.blocks[157])
	require.NoError(t, err)

	client.moreRows = func(blockID uint32) []lane.MapRow {
		if blockID != meta.ID {
			return nil
		}

		return takesLane(t, 12, 1<<40)
	}

	require.Zero(t, run(257))

	client.moreRows = nil

	require.False(t, c.laneFloorAt(t, 12, 157), "lane 12 was refused")
	require.Zero(t, run(258), "a run after a refused lane makes no look")
}

// forkBlock stores a block without rows on the main-chain block below height and returns its ID.
func (c *floorChain) forkBlock(t *testing.T, height uint32) uint32 {
	t.Helper()

	coinbase, err := bt.NewTxFromString(model.CoinbaseHex)
	require.NoError(t, err)

	bits, err := model.NewNBitFromString("207fffff")
	require.NoError(t, err)

	blk := &model.Block{
		Header: &model.BlockHeader{
			Version:        1,
			Timestamp:      1_729_259_727 + height,
			Nonce:          1_000_000 + height,
			HashPrevBlock:  &c.blocks[height-1],
			HashMerkleRoot: &chainhash.Hash{},
			Bits:           *bits,
		},
		Height:           height,
		CoinbaseTx:       coinbase,
		TransactionCount: 2,
	}

	id, _, err := c.store.StoreBlock(context.Background(), blk, "")
	require.NoError(t, err)

	return uint32(id) //nolint:gosec // test block IDs are small
}

func takesLane(t *testing.T, laneNum uint8, positions ...uint64) []lane.MapRow {
	t.Helper()

	rows, err := lane.BuildMapRows(laneNum, roaring64.BitmapOf(positions...))
	require.NoError(t, err)

	return rows
}

// A floor is computed on every block, the lane depth below the tip, for every lane, moved or not; a
// cycle whose anchor is not above the last stored one computes nothing, a restart computes its
// block again and stores nothing new, and at off nothing is computed. Floors twice the lane depth
// below a lane's newest go.
func TestLaneFloorWriterWritesEveryBlock(t *testing.T) {
	c := newFloorChain(t, 440)
	client := &floorClient{ClientI: c.client}
	s := newFloorServer(client, settings.LaneMigrationShadow)
	ctx := t.Context()

	for _, step := range []struct {
		tip     uint32
		runs    int32
		anchors []uint32
	}{
		{tip: 100, runs: 0},
		{tip: 101, runs: 1, anchors: []uint32{1}},
		{tip: 101, runs: 1, anchors: []uint32{1}},
		{tip: 150, runs: 2, anchors: []uint32{50, 1}},
		{tip: 151, runs: 3, anchors: []uint32{51, 50, 1}},
		{tip: 120, runs: 3, anchors: []uint32{51, 50, 1}},
		// A cycle that skips blocks, as the latest-signal channel can, anchors at its own tip, and
		// the floors more than 200 below it go, but for those at the era heights 99 and 199.
		{tip: 440, runs: 4, anchors: []uint32{340, 199, 99}},
	} {
		s.writeLaneFloors(ctx, c.sig(step.tip))
		require.Equal(t, step.runs, client.runs.Load(), "runs at tip %d", step.tip)
		require.Equal(t, step.anchors, c.anchors(t), "anchors at tip %d", step.tip)
	}

	floor, err := c.store.LaneFloor(ctx, 7, mustID(t, c, 340))
	require.NoError(t, err)
	require.Equal(t, uint64(3_410), floor.Position, "block 340 took up to 3,409")

	listedPositions, err := floor.Check()
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9, 505, 1_005, 1_505, 2_005, 2_505, 3_005}, listedPositions.ToArray())

	idle, err := c.store.LaneFloor(ctx, 9, mustID(t, c, 340))
	require.NoError(t, err)
	require.NotNil(t, idle, "lane 9 took nothing since block 10 and still gets a floor at every anchor")
	require.Equal(t, uint64(4), idle.Position)

	// A restart computes its block again, and the store takes the same floors as nothing new.
	restarted := newFloorServer(client, settings.LaneMigrationShadow)
	restarted.writeLaneFloors(ctx, c.sig(440))
	require.Equal(t, int32(5), client.runs.Load())
	require.True(t, restarted.laneFloorsWritten)
	require.Equal(t, []uint32{340, 199, 99}, c.anchors(t))

	// At off the writer computes nothing.
	off := newFloorServer(client, settings.LaneMigrationOff)
	off.writeLaneFloors(ctx, c.sig(440))
	require.Equal(t, int32(5), client.runs.Load())

	// At a lane depth of 150 the writer anchors 150 below the tip.
	deeper := newFloorChain(t, 200)
	ds := newFloorServer(&floorClient{ClientI: deeper.client}, settings.LaneMigrationShadow)
	ds.settings = lanetest.DepthCase{Retention: 150}.Settings()
	ds.settings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
	ds.writeLaneFloors(ctx, deeper.sig(200))
	require.Equal(t, []uint32{50}, deeper.anchors(t))
}

func mustID(t *testing.T, c *floorChain, height uint32) uint32 {
	t.Helper()

	_, meta, err := c.store.GetBlockHeader(context.Background(), &c.blocks[height])
	require.NoError(t, err)

	return meta.ID
}

// A floor run never holds back the deletes: with the run stuck in its first read, three cycles delete.
// Once it is free, only the newest signal that waited gets a run, so two anchors are stored.
func TestLaneFloorRunNeverHoldsBackTheDeletes(t *testing.T) {
	c := newFloorChain(t, 150)

	release := make(chan struct{})
	started := make(chan struct{}, 4)

	client := &floorClient{ClientI: c.client}
	client.lateRows = func(ctx context.Context) (uint64, error) {
		started <- struct{}{}
		<-release

		return c.client.LaneLateRows(ctx)
	}

	pruneSvc := &recordingPruner{calls: make(chan uint32, 4)}
	s := newFloorServer(client, settings.LaneMigrationShadow)
	s.prunerService = pruneSvc

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go s.prunerProcessor(ctx)
	s.startLaneFloorWorker(ctx)

	s.pruneNotify <- c.sig(145)
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("no floor run started")
	}
	waitForPrune(t, pruneSvc, 145)

	s.pruneNotify <- c.sig(146)
	waitForPrune(t, pruneSvc, 146)
	s.pruneNotify <- c.sig(147)
	waitForPrune(t, pruneSvc, 147)
	require.Empty(t, c.anchors(t))

	close(release)
	require.Eventually(t, func() bool {
		got, err := c.store.LaneFloorAnchors(context.Background(), 0)
		return err == nil && len(got) > 0 && got[0].AnchorHeight == 47
	}, 10*time.Second, 10*time.Millisecond)
	require.Equal(t, []uint32{47, 45}, c.anchors(t))
	require.Equal(t, int32(2), client.runs.Load())
}

// Start starts the floor worker, so the service's first cycle stores its floors.
func TestLaneFloorWorkerStartsWithTheService(t *testing.T) {
	c := newFloorChain(t, 150)
	s := newFloorServer(c.client, settings.LaneMigrationShadow)
	s.settings.Pruner.GRPCListenAddress = "localhost:0"

	ctx, cancel := context.WithCancel(context.Background())
	s.ctx = ctx
	ready := make(chan struct{})
	done := make(chan error, 1)

	go func() { done <- s.Start(ctx, ready) }()

	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-done)
	})

	select {
	case <-ready:
	case <-time.After(10 * time.Second):
		t.Fatal("the service did not start")
	}

	s.pruneNotify <- c.sig(150)
	require.Eventually(t, func() bool {
		got, err := c.store.LaneFloorAnchors(context.Background(), 0)
		return err == nil && len(got) > 0 && got[0].AnchorHeight == 50
	}, 10*time.Second, 10*time.Millisecond)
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

	lane9, err := c.store.LaneFloor(ctx, 9, mustID(t, c, 50))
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
	require.Equal(t, []uint32{50}, c.anchors(t))
}

// BenchmarkLaneFloorWriter times one floor run with 26 lanes: a block's run from the floor one block
// below it, and a first run, which walks 1,000 blocks to genesis with no floor stored. It runs on
// SQLite in memory and on Postgres, through a local client.
func BenchmarkLaneFloorWriter(b *testing.B) {
	stores := map[string]func(b *testing.B) string{
		"sqlite": func(*testing.B) string { return "sqlitememory:///" },
		"postgres": func(b *testing.B) string {
			connStr, teardown, err := postgres.SetupTestPostgresContainer()
			if err != nil {
				b.Skipf("PostgreSQL container not available: %v", err)
			}

			b.Cleanup(func() { _ = teardown() })

			return connStr
		},
	}

	for engine, storeURL := range stores {
		b.Run(engine+"/per block, keep window full", func(b *testing.B) {
			// Floors at every anchor from 1 to 300 keep the 200-block window full, as on a live node.
			from := uint32(400)
			c := newFloorChainOn(b, storeURL(b), from+uint32(b.N), 25) //nolint:gosec // b.N is small
			s := newFloorServer(c.client, settings.LaneMigrationShadow)

			for tip := uint32(101); tip <= from; tip++ {
				s.writeLaneFloors(b.Context(), c.sig(tip))
			}

			b.ResetTimer()

			for i := range b.N {
				s.writeLaneFloors(b.Context(), c.sig(from+1+uint32(i))) //nolint:gosec // b.N is small

				if !s.laneFloorsWritten || s.laneFloorsAnchor != from+1+uint32(i)-lanetest.Depth { //nolint:gosec // b.N is small
					b.Fatal("no floors written")
				}
			}
		})

		b.Run(engine+"/first run, 1,000 blocks", func(b *testing.B) {
			c := newFloorChainOn(b, storeURL(b), 1_100, 25)

			b.ResetTimer()

			for range b.N {
				b.StopTimer()
				_, err := c.store.(*blockchainsql.SQL).GetDB().ExecContext(b.Context(), "DELETE FROM lane_floor")
				require.NoError(b, err)
				b.StartTimer()

				s := newFloorServer(c.client, settings.LaneMigrationShadow)
				s.writeLaneFloors(b.Context(), c.sig(1_100))

				if !s.laneFloorsWritten {
					b.Fatal("no floors written")
				}
			}
		})
	}
}

// eraChain is newFloorChain with its era floors' readers: lanetest's settings are regtest's, whose
// Genesis is 100 and Chronicle 200, so the era heights are 99 and 199.
const (
	genesisEra   uint32 = 99
	chronicleEra uint32 = 199
)

// rowReads records the height of every block whose lane map rows are read through client.
func (c *floorChain) rowReads(t *testing.T, client *floorClient) func() []uint32 {
	t.Helper()

	heights := map[uint32]uint32{}
	for h := range c.blocks {
		heights[mustID(t, c, uint32(h))] = uint32(h) //nolint:gosec // test heights
	}

	var (
		mu   sync.Mutex
		read []uint32
	)

	client.moreRows = func(blockID uint32) []lane.MapRow {
		mu.Lock()
		defer mu.Unlock()

		read = append(read, heights[blockID])

		return nil
	}

	return func() []uint32 {
		mu.Lock()
		defer mu.Unlock()

		out := read
		read = nil

		return out
	}
}

// eraFloor is lane's stored floor at the main-chain block at height, which must exist.
func (c *floorChain) eraFloor(t *testing.T, laneNum uint8, height uint32) *lane.StoredFloor {
	t.Helper()

	f, err := c.store.LaneFloor(context.Background(), laneNum, mustID(t, c, height))
	require.NoError(t, err)
	require.NotNil(t, f, "lane %d has no floor at %d", laneNum, height)

	return f
}

// eraLanes counts the lanes with a floor at the main-chain block at height.
func (c *floorChain) eraLanes(t *testing.T, height uint32) int {
	t.Helper()

	got, err := c.store.LaneFloorAnchors(context.Background(), height)
	require.NoError(t, err)

	id := mustID(t, c, height)
	n := 0

	for _, a := range got {
		if a.AnchorBlockID == id {
			n++
		}
	}

	return n
}

// A lane whose floor cannot be made gets none at the era height, not an empty one, and is not
// computed again until the late-rows count moves.
func TestLaneFloorWriterLeavesARefusedLaneWithoutAnEraFloor(t *testing.T) {
	c := newFloorChain(t, 50)
	ctx := t.Context()
	// Lane 13's row is too far above the start to list.
	tip := c.extend(t, c.blocks[50], 51)
	_, meta, err := c.store.GetBlockHeader(ctx, &tip)
	require.NoError(t, err)
	require.NoError(t, c.store.InsertLaneMapRows(ctx, meta.ID, takesLane(t, 13, 1<<45)))

	c.blocks = append(c.blocks, tip)

	for h := uint32(52); h <= 260; h++ {
		tip = c.extend(t, tip, h)
		c.blocks = append(c.blocks, tip)
	}

	var eraInserts int

	client := &floorClient{ClientI: c.client}
	client.insert = func(ctx context.Context, anchor *chainhash.Hash, lateRows uint64, floors []lane.Floor) error {
		if *anchor == c.blocks[genesisEra] {
			eraInserts++
		}

		return c.client.InsertLaneFloors(ctx, anchor, lateRows, floors)
	}

	s := newFloorServer(client, settings.LaneMigrationShadow)
	s.writeLaneFloors(ctx, c.sig(255))
	require.Equal(t, 1, eraInserts)
	require.Equal(t, lane.MaxLane, c.eraLanes(t, genesisEra))

	got, err := c.store.LaneFloor(ctx, 13, mustID(t, c, genesisEra))
	require.NoError(t, err)
	require.Nil(t, got)

	s.writeLaneFloors(ctx, c.sig(255))
	require.Equal(t, 1, eraInserts)

	s.writeLaneFloors(ctx, c.sig(260))
	require.Equal(t, 1, eraInserts, "a later block does not compute the era floors again")
}

// A run that jumps over an era height stores every lane's floor at exactly it and keeps it past the
// age limit; a restart walks no block for it, though lane 12 has rows below it on a fork only.
func TestLaneFloorWriterStoresTheEraFloors(t *testing.T) {
	c := newFloorChain(t, 460)
	ctx := t.Context()
	require.NoError(t, c.store.InsertLaneMapRows(ctx, c.forkBlock(t, 50), takesLane(t, 12, 1, 2)))

	var order []uint32

	client := &floorClient{ClientI: c.client}
	client.insert = func(ctx context.Context, anchor *chainhash.Hash, lateRows uint64, floors []lane.Floor) error {
		_, meta, err := c.store.GetBlockHeader(ctx, anchor)
		require.NoError(t, err)

		order = append(order, meta.Height)

		return c.client.InsertLaneFloors(ctx, anchor, lateRows, floors)
	}

	s := newFloorServer(client, settings.LaneMigrationShadow)

	s.writeLaneFloors(ctx, c.sig(150))
	s.writeLaneFloors(ctx, c.sig(260))
	require.Equal(t, []uint32{50, genesisEra, 160}, order, "the era floors go before the normal ones that would delete an older floor")

	f := c.eraFloor(t, 7, genesisEra)
	require.Equal(t, uint64(1_000), f.Position, "exactly the blocks up to the era height")

	listedPositions, err := f.Check()
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9, 505}, listedPositions.ToArray())
	require.Equal(t, uint64(4), c.eraFloor(t, 9, genesisEra).Position)

	s.writeLaneFloors(ctx, c.sig(450))
	require.Equal(t, []uint32{350, chronicleEra, 160, genesisEra}, c.anchors(t))
	require.True(t, c.eraFloor(t, 12, genesisEra).SettlesNothing(), "lane 12 has no row on this chain: an empty floor")
	require.Equal(t, lane.MaxLane+1, c.eraLanes(t, genesisEra))
	require.Equal(t, lane.MaxLane+1, c.eraLanes(t, chronicleEra))

	walked := c.rowReads(t, client)
	s.writeLaneFloors(ctx, c.sig(455))
	read := walked()
	require.NotEmpty(t, read)
	require.GreaterOrEqual(t, slices.Min(read), uint32(350), "a lane with only an empty floor sends no walk to an era height")

	// The era check a restarted worker makes, on the best block at 460.
	restarted := newFloorServer(client, settings.LaneMigrationShadow)
	reads := c.rowReads(t, client)
	restarted.checkEraFloors(ctx)
	require.Len(t, restarted.laneErasDone, 2)
	require.Empty(t, reads(), "a restart walks no block for the era floors it holds")

	// A lane left without its era floor, used or not, as by a partly stored insert, gets it again.
	_, err = c.store.(*blockchainsql.SQL).GetDB().ExecContext(ctx, "DELETE FROM lane_floor WHERE lane IN (9, 200) AND anchor_block_id = $1", int64(mustID(t, c, genesisEra)))
	require.NoError(t, err)

	newFloorServer(client, settings.LaneMigrationShadow).writeLaneFloors(ctx, c.sig(450))
	require.Equal(t, uint64(4), c.eraFloor(t, 9, genesisEra).Position)
	require.True(t, c.eraFloor(t, 200, genesisEra).SettlesNothing())

	// A late row below the era heights deletes lane 9's floors, and the next run builds them again.
	require.NoError(t, c.store.InsertLaneMapRows(ctx, c.forkBlock(t, 60), takesLane(t, 9, 4)))
	require.False(t, c.laneFloorAt(t, 9, genesisEra))

	s.writeLaneFloors(ctx, c.sig(460))
	require.Equal(t, uint64(4), c.eraFloor(t, 9, genesisEra).Position)
	require.Equal(t, uint64(4), c.eraFloor(t, 9, chronicleEra).Position)
}

// An era check that does not confirm the floors forgets it found them, so it runs again at an anchor
// the writer has already written.
func TestLaneFloorWriterChecksAnUnconfirmedEraAgain(t *testing.T) {
	for _, tc := range []struct {
		name string
		// written is the height of the signal the writer had before the era floor went.
		written uint32
		check   func(t *testing.T, c *floorChain, client *floorClient, s *Server)
	}{
		{"floors found missing", 270, func(t *testing.T, _ *floorChain, _ *floorClient, s *Server) {
			s.checkEraFloors(t.Context())
		}},
		{"a failed check", 270, func(t *testing.T, c *floorChain, client *floorClient, s *Server) {
			// Only the read of the era height's floors fails.
			client.failAnchors = func(minAnchorHeight uint32) error {
				if minAnchorHeight == genesisEra {
					return errors.NewServiceError("anchors refused")
				}

				return nil
			}
			s.checkEraFloors(t.Context())

			client.failAnchors = nil
			s.writeLaneFloors(t.Context(), c.sig(270))
		}},
		{"a signal off the main chain", 260, func(t *testing.T, c *floorChain, _ *floorClient, s *Server) {
			fork := c.blocks[89]
			for h := uint32(90); h <= 265; h++ {
				fork = c.extend(t, fork, h)
			}

			s.writeLaneFloors(t.Context(), pruneSignal{blockHeight: 265, blockHash: fork})
			s.writeLaneFloors(t.Context(), c.sig(265))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newFloorChain(t, 270)
			client := &floorClient{ClientI: c.client}
			s := newFloorServer(client, settings.LaneMigrationShadow)

			s.writeLaneFloors(t.Context(), c.sig(tc.written))
			require.True(t, c.laneFloorAt(t, 9, genesisEra))

			// A late row for lane 9 below the era height takes its floor there and moves the count.
			require.NoError(t, c.store.InsertLaneMapRows(t.Context(), c.forkBlock(t, 60), takesLane(t, 9, 4)))
			require.False(t, c.laneFloorAt(t, 9, genesisEra))

			tc.check(t, c, client, s)
			require.Equal(t, uint64(4), c.eraFloor(t, 9, genesisEra).Position)
		})
	}
}

// A node first started past the era heights writes its normal floors before the genesis-long walk
// for the era floors, and an era failure never stops the normal floors: the next signal retries.
func TestLaneFloorWriterBuildsPassedErasAfterTheNormalFloors(t *testing.T) {
	c := newFloorChain(t, 450)
	ctx := t.Context()

	var (
		inserted []uint32
		failEras = true
	)

	client := &floorClient{ClientI: c.client}
	client.insert = func(ctx context.Context, anchor *chainhash.Hash, lateRows uint64, floors []lane.Floor) error {
		_, meta, err := c.store.GetBlockHeader(ctx, anchor)
		require.NoError(t, err)

		if failEras && meta.Height < 200 {
			return errors.NewServiceError("era insert refused")
		}

		inserted = append(inserted, meta.Height)

		return c.client.InsertLaneFloors(ctx, anchor, lateRows, floors)
	}

	s := newFloorServer(client, settings.LaneMigrationShadow)
	errsBefore := getCounterValue(t, prunerErrors, "lane_floors")

	s.writeLaneFloors(ctx, c.sig(450))
	require.True(t, s.laneFloorsWritten)
	require.Equal(t, []uint32{350}, inserted)
	require.Equal(t, errsBefore+2, getCounterValue(t, prunerErrors, "lane_floors"))

	// The same anchor again: only the pending era floors are written.
	failEras, inserted = false, nil
	s.writeLaneFloors(ctx, c.sig(450))
	require.Equal(t, []uint32{genesisEra, chronicleEra}, inserted)

	inserted = nil
	s.writeLaneFloors(ctx, c.sig(450))
	require.Empty(t, inserted)

	// Age never deletes the Genesis era floor, so with no other floor below Chronicle the normal
	// floors still go first.
	_, err := c.store.(*blockchainsql.SQL).GetDB().ExecContext(ctx, "DELETE FROM lane_floor")
	require.NoError(t, err)

	s = newFloorServer(client, settings.LaneMigrationShadow)
	s.writeLaneFloors(ctx, c.sig(199))
	require.Equal(t, []uint32{genesisEra}, c.anchors(t))

	inserted = nil
	s.writeLaneFloors(ctx, c.sig(360))
	require.Equal(t, []uint32{260, chronicleEra}, inserted)
}

// The worker writes the era floors at its start, with no signal, and retries a check or write that
// failed without waiting for a new block.
func TestLaneFloorWorkerWritesEraFloorsWithoutASignal(t *testing.T) {
	// The start check itself writes them: the first retry is a minute away.
	t.Run("at the start", func(t *testing.T) {
		c := newFloorChain(t, 260)
		s := newFloorServer(c.client, settings.LaneMigrationShadow)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})

		go func() {
			defer close(done)
			s.laneFloorWorker(ctx)
		}()

		t.Cleanup(func() {
			cancel()
			<-done
		})

		require.Eventually(t, func() bool { return c.laneFloorAt(t, 7, genesisEra) }, 10*time.Second, 5*time.Millisecond)
	})

	laneEraRetryDelay = 10 * time.Millisecond

	t.Cleanup(func() { laneEraRetryDelay = time.Minute })

	for _, fail := range []string{"", "the start check", "the start write"} {
		t.Run(fail, func(t *testing.T) {
			c := newFloorChain(t, 260)
			// A floor on a fork below the era height is not one stored below it on the chain.
			require.NoError(t, c.store.InsertLaneFloors(t.Context(), c.forkBlock(t, 30), 0, []lane.Floor{{Lane: 7, Position: 5}}))

			var (
				failed atomic.Bool
				mu     sync.Mutex
				order  []uint32
			)

			client := &floorClient{ClientI: c.client}
			client.lateRows = func(ctx context.Context) (uint64, error) {
				if fail == "the start check" && failed.CompareAndSwap(false, true) {
					return 0, errors.NewServiceError("late rows refused")
				}

				return c.client.LaneLateRows(ctx)
			}
			client.insert = func(ctx context.Context, anchor *chainhash.Hash, lateRows uint64, floors []lane.Floor) error {
				_, meta, err := c.store.GetBlockHeader(ctx, anchor)
				if err != nil {
					return err
				}

				if fail == "the start write" && meta.Height == genesisEra && failed.CompareAndSwap(false, true) {
					return errors.NewServiceError("era insert refused")
				}

				mu.Lock()
				defer mu.Unlock()

				order = append(order, meta.Height)

				return c.client.InsertLaneFloors(ctx, anchor, lateRows, floors)
			}

			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan struct{})
			s := newFloorServer(client, settings.LaneMigrationShadow)

			go func() {
				defer close(done)
				s.laneFloorWorker(ctx)
			}()

			t.Cleanup(func() {
				cancel()
				<-done
			})

			// Every lane's floor at the era height.
			stored := func() bool {
				got, err := c.store.LaneFloorAnchors(context.Background(), genesisEra)
				n := 0

				for _, a := range got {
					if a.AnchorHeight == genesisEra {
						n++
					}
				}

				return err == nil && n == lane.MaxLane+1
			}
			require.Eventually(t, stored, 10*time.Second, 5*time.Millisecond)

			// No floor was stored below the era height, so the normal floors at 160 went first.
			mu.Lock()
			require.Equal(t, []uint32{160, genesisEra}, order)
			mu.Unlock()

			// With no block signal, a late row that deleted an era floor is noticed too.
			require.NoError(t, c.store.InsertLaneMapRows(context.Background(), c.forkBlock(t, 60), takesLane(t, 9, 4)))
			require.Eventually(t, stored, 10*time.Second, 5*time.Millisecond)
		})
	}
}

// A worker started below an era height writes its floor once the chain passes it, with no signal: a
// pruner that skips catchup gets none, and a block refused for want of the floor would never end it.
func TestLaneFloorWorkerWritesAnEraPassedWithoutASignal(t *testing.T) {
	laneEraRetryDelay = 10 * time.Millisecond

	t.Cleanup(func() { laneEraRetryDelay = time.Minute })

	c := newFloorChain(t, 150)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	s := newFloorServer(c.client, settings.LaneMigrationShadow)

	// The start check, below both era heights, finds nothing to do.
	s.checkEraFloors(ctx)
	require.Empty(t, s.laneErasDone)

	go func() {
		defer close(done)
		s.laneFloorWorker(ctx)
	}()

	t.Cleanup(func() {
		cancel()
		<-done
	})

	tip := c.blocks[150]
	for h := uint32(151); h <= 210; h++ {
		tip = c.extend(t, tip, h)
	}

	require.Eventually(t, func() bool { return c.laneFloorAt(t, 7, genesisEra) }, 10*time.Second, 5*time.Millisecond)
}

// With every era done and no signal, the worker still notices a new main chain below the era
// heights and writes its blocks' floors.
func TestLaneFloorWorkerWritesTheEraFloorsOfANewMainChainWithoutASignal(t *testing.T) {
	laneEraRetryDelay = 10 * time.Millisecond

	t.Cleanup(func() { laneEraRetryDelay = time.Minute })

	c := newFloorChain(t, 330)
	stored := func(height uint32) bool {
		headers, metas, err := c.store.GetBlockHeadersByHeight(context.Background(), height, height)
		if err != nil || len(headers) != 1 {
			return false
		}

		f, err := c.store.LaneFloor(context.Background(), 7, metas[0].ID)

		return err == nil && f != nil
	}

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	s := newFloorServer(c.client, settings.LaneMigrationShadow)

	go func() {
		defer close(done)
		s.laneFloorWorker(ctx)
	}()

	t.Cleanup(func() {
		cancel()
		<-done
	})

	require.Eventually(t, func() bool { return stored(genesisEra) && stored(chronicleEra) }, 10*time.Second, 5*time.Millisecond)

	tip := c.blocks[89]
	for h := uint32(90); h <= 340; h++ {
		tip = c.extend(t, tip, h)
	}

	require.Eventually(t, func() bool { return stored(genesisEra) && stored(chronicleEra) }, 10*time.Second, 5*time.Millisecond)

	headers, _, err := c.store.GetBlockHeadersByHeight(context.Background(), genesisEra, genesisEra)
	require.NoError(t, err)
	require.NotEqual(t, c.blocks[genesisEra], *headers[0].Hash(), "the new chain's era block")
}

// A fork that becomes the main chain below an era height gets its own era floor, though no late row
// moved the count.
func TestLaneFloorWriterWritesTheEraFloorOfANewMainChain(t *testing.T) {
	c := newFloorChain(t, 260)
	ctx := t.Context()
	s := newFloorServer(c.client, settings.LaneMigrationShadow)

	s.writeLaneFloors(ctx, c.sig(260))
	require.True(t, c.laneFloorAt(t, 7, genesisEra))

	count, err := c.store.LaneLateRows(ctx)
	require.NoError(t, err)

	tip := c.blocks[89]

	for h := uint32(90); h <= 250; h++ {
		tip = c.extend(t, tip, h)
	}

	// A signal on a fork that is not the main chain writes no era floor: the main chain's block at the
	// era height is not on it.
	fresh := newFloorServer(c.client, settings.LaneMigrationShadow)
	_, err = c.store.(*blockchainsql.SQL).GetDB().ExecContext(ctx, "DELETE FROM lane_floor")
	require.NoError(t, err)

	fresh.writeLaneFloors(ctx, pruneSignal{blockHeight: 250, blockHash: tip})
	require.True(t, fresh.laneFloorsWritten, "the fork's normal floors are written")
	require.False(t, c.laneFloorAt(t, 7, genesisEra))
	require.Empty(t, fresh.laneErasDone)

	for h := uint32(251); h <= 265; h++ {
		tip = c.extend(t, tip, h)
	}

	s.writeLaneFloors(ctx, pruneSignal{blockHeight: 265, blockHash: tip})

	now, err := c.store.LaneLateRows(ctx)
	require.NoError(t, err)
	require.Equal(t, count, now)

	headers, metas, err := c.store.GetBlockHeadersByHeight(ctx, genesisEra, genesisEra)
	require.NoError(t, err)
	require.NotEqual(t, c.blocks[genesisEra], *headers[0].Hash())

	f, err := c.store.LaneFloor(ctx, 7, metas[0].ID)
	require.NoError(t, err)
	require.NotNil(t, f)
	require.Equal(t, uint64(900), f.Position, "the new chain's blocks take nothing above 89")
}

// extend stores a mined block without rows on parent at height and returns its hash.
func (c *floorChain) extend(t *testing.T, parent chainhash.Hash, height uint32) chainhash.Hash {
	t.Helper()

	coinbase, err := bt.NewTxFromString(model.CoinbaseHex)
	require.NoError(t, err)

	bits, err := model.NewNBitFromString("207fffff")
	require.NoError(t, err)

	blk := &model.Block{
		Header: &model.BlockHeader{
			Version:        1,
			Timestamp:      1_729_259_727 + height,
			Nonce:          2_000_000 + height,
			HashPrevBlock:  &parent,
			HashMerkleRoot: &chainhash.Hash{},
			Bits:           *bits,
		},
		Height:           height,
		CoinbaseTx:       coinbase,
		TransactionCount: 1,
	}

	_, _, err = c.store.StoreBlock(context.Background(), blk, "")
	require.NoError(t, err)
	require.NoError(t, c.store.SetBlockMinedSet(context.Background(), blk.Hash(), nil))

	return *blk.Hash()
}

// stallingClient answers no call until its context ends.
type stallingClient struct {
	blockchain.ClientI
}

// stall waits for the context to end and returns its error with T's zero value.
func stall[T any](ctx context.Context) (T, error) {
	<-ctx.Done()

	var zero T

	return zero, ctx.Err()
}

func (stallingClient) GetBlockHeader(ctx context.Context, _ *chainhash.Hash) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	_, err := stall[struct{}](ctx)
	return nil, nil, err
}

func (stallingClient) GetBlockHeaders(ctx context.Context, _ *chainhash.Hash, _ uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	_, err := stall[struct{}](ctx)
	return nil, nil, err
}

func (stallingClient) GetBestBlockHeader(ctx context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	_, err := stall[struct{}](ctx)
	return nil, nil, err
}

func (stallingClient) GetBlockHeadersByHeight(ctx context.Context, _, _ uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	_, err := stall[struct{}](ctx)
	return nil, nil, err
}

func (stallingClient) GetBlockByID(ctx context.Context, _ uint64) (*model.Block, error) {
	return stall[*model.Block](ctx)
}

func (stallingClient) CheckBlockIsAncestorOfBlock(ctx context.Context, _ []uint32, _ *chainhash.Hash) (bool, error) {
	return stall[bool](ctx)
}

func (stallingClient) LaneMapRows(ctx context.Context, _ uint32) ([]lane.MapRow, error) {
	return stall[[]lane.MapRow](ctx)
}

func (stallingClient) LaneMapRowsEndingAboveFloors(ctx context.Context, _ []lane.RowsAbove) ([]lane.BlockMapRow, error) {
	return stall[[]lane.BlockMapRow](ctx)
}

func (stallingClient) NewestLaneFloors(ctx context.Context, _ uint32) ([]lane.StoredFloor, error) {
	return stall[[]lane.StoredFloor](ctx)
}

func (stallingClient) LaneFloorAnchors(ctx context.Context, _ uint32) ([]lane.FloorAnchor, error) {
	return stall[[]lane.FloorAnchor](ctx)
}

func (stallingClient) LaneFloor(ctx context.Context, _ uint8, _ uint32) (*lane.StoredFloor, error) {
	return stall[*lane.StoredFloor](ctx)
}

func (stallingClient) LaneHasRowsAtOrBelow(ctx context.Context, _ uint8, _ uint32) (bool, error) {
	return stall[bool](ctx)
}

func (stallingClient) LaneLateRows(ctx context.Context) (uint64, error) {
	return stall[uint64](ctx)
}

func (stallingClient) InsertLaneFloors(ctx context.Context, _ *chainhash.Hash, _ uint64, _ []lane.Floor) error {
	_, err := stall[struct{}](ctx)
	return err
}

// Every call the floor run makes gives up after laneFloorCallTimeout, so a stalled blockchain service
// frees the floor worker for the next signal whichever call it stalls.
func TestLaneFloorRunCallsGiveUpOnAStalledService(t *testing.T) {
	laneFloorCallTimeout = 50 * time.Millisecond

	t.Cleanup(func() { laneFloorCallTimeout = time.Minute })

	b := newBoundedFloorClient(stallingClient{})
	hash := &chainhash.Hash{}

	for name, call := range map[string]func(ctx context.Context) error{
		"GetBlockHeader":  func(ctx context.Context) error { _, _, err := b.GetBlockHeader(ctx, hash); return err },
		"GetBlockHeaders": func(ctx context.Context) error { _, _, err := b.GetBlockHeaders(ctx, hash, 1); return err },
		"GetBlockByID":    func(ctx context.Context) error { _, err := b.GetBlockByID(ctx, 1); return err },
		"CheckBlockIsAncestorOfBlock": func(ctx context.Context) error {
			_, err := b.CheckBlockIsAncestorOfBlock(ctx, []uint32{1}, hash)
			return err
		},
		"LaneMapRows": func(ctx context.Context) error { _, err := b.LaneMapRows(ctx, 1); return err },
		"LaneMapRowsEndingAboveFloors": func(ctx context.Context) error {
			_, err := b.LaneMapRowsEndingAboveFloors(ctx, []lane.RowsAbove{{Lane: 7}})
			return err
		},
		"NewestLaneFloors": func(ctx context.Context) error { _, err := b.NewestLaneFloors(ctx, 1); return err },
		"LaneFloorAnchors": func(ctx context.Context) error { _, err := b.LaneFloorAnchors(ctx, 0); return err },
		"LaneFloor":        func(ctx context.Context) error { _, err := b.LaneFloor(ctx, 7, 1); return err },
		"LaneLateRows":     func(ctx context.Context) error { _, err := b.LaneLateRows(ctx); return err },
		"LaneHasRowsAtOrBelow": func(ctx context.Context) error {
			_, err := b.LaneHasRowsAtOrBelow(ctx, 7, 1)
			return err
		},
		"InsertLaneFloors":   func(ctx context.Context) error { return b.InsertLaneFloors(ctx, hash, 0, nil) },
		"GetBestBlockHeader": func(ctx context.Context) error { _, _, err := b.GetBestBlockHeader(ctx); return err },
		"GetBlockHeadersByHeight": func(ctx context.Context) error {
			_, _, err := b.GetBlockHeadersByHeight(ctx, 1, 1)
			return err
		},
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
