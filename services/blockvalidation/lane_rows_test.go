package blockvalidation

import (
	"context"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	blobmemory "github.com/bsv-blockchain/teranode/stores/blob/memory"
	bloboptions "github.com/bsv-blockchain/teranode/stores/blob/options"
	blockchain_store "github.com/bsv-blockchain/teranode/stores/blockchain"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func lanePositions(positions ...uint64) *roaring64.Bitmap {
	bm := roaring64.New()
	bm.AddMany(positions)

	return bm
}

// laneMetric sums a lane metric's samples for a peer's block (block="peer") whose labels include
// the given pair, or all of them when label is "": a counter's value, or a histogram's
// observation count.
// coinbasesWithoutBlockID reads block validation's teranode_lane_coinbase_without_block_id_total.
func coinbasesWithoutBlockID(t *testing.T) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	for _, f := range families {
		if f.GetName() != "teranode_lane_coinbase_without_block_id_total" {
			continue
		}

		for _, m := range f.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "service" && l.GetValue() == laneBlockValidationService {
					return m.GetCounter().GetValue()
				}
			}
		}
	}

	return 0
}

func laneMetric(t *testing.T, metric, label, value string) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	var sum float64

	for _, f := range families {
		if f.GetName() != metric {
			continue
		}

		for _, m := range f.GetMetric() {
			match, peer := label == "", false

			for _, l := range m.GetLabel() {
				if l.GetName() == label && l.GetValue() == value {
					match = true
				}

				if l.GetName() == "block" && l.GetValue() == lane.BlockPeer {
					peer = true
				}
			}

			match = match && peer

			if match && m.GetCounter() != nil {
				sum += m.GetCounter().GetValue()
			}

			if match && m.GetHistogram() != nil {
				sum += float64(m.GetHistogram().GetSampleCount())
			}
		}
	}

	return sum
}

// laneRowsFixture is a block of two subtrees whose lane bitmaps subtree validation saved: lane 7
// taken whole from 1 to 4 across both, and lane 9 with a hole at 2. Six members besides the
// coinbase.
func laneRowsFixture(t *testing.T, mode settings.LaneMigration) (*BlockValidation, *model.Block) {
	t.Helper()

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.LaneMigration = mode

	store := blobmemory.New()

	first, second := chainhash.Hash{0x51}, chainhash.Hash{0x52}

	for hash, lanes := range map[chainhash.Hash]lane.LaneBitmaps{
		first:  {7: lanePositions(1, 2), 9: lanePositions(1)},
		second: {7: lanePositions(3, 4), 9: lanePositions(3)},
	} {
		data, err := lane.EncodeSubtreeBitmaps(lane.SubtreeBitmaps{SubtreeHash: hash, Lanes: lanes})
		require.NoError(t, err)
		require.NoError(t, store.Set(context.Background(), hash[:], fileformat.FileTypeSubtreeLaneBitmaps, data))
	}

	u := &BlockValidation{logger: ulogger.TestLogger{}, settings: tSettings, subtreeStore: store}

	block := &model.Block{Subtrees: []*chainhash.Hash{&first, &second}, TransactionCount: 7}

	return u, block
}

func TestLaneRowsAreTheBlockMembersPerLane(t *testing.T) {
	u, block := laneRowsFixture(t, settings.LaneMigrationShadow)

	mismatches := laneMetric(t, "teranode_lane_row_count_mismatches_total", "", "")
	builds := laneMetric(t, "teranode_lane_gate_seconds", "stage", lane.GateStageBuild)
	rowBytes := laneMetric(t, "teranode_lane_row_bytes", "", "")

	rows := laneRowsOrNil(u.laneRows(context.Background(), block, 0))
	require.Len(t, rows, 2)
	require.Equal(t, lane.MapRow{Lane: 7, First: 1, Last: 4, Tag: lane.RowTagRange}, rows[0])
	require.Equal(t, uint8(9), rows[1].Lane)
	require.Equal(t, uint64(2), rows[1].FirstHole)

	taken, err := rows[1].Check()
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 3}, taken.ToArray())

	require.Equal(t, mismatches, laneMetric(t, "teranode_lane_row_count_mismatches_total", "", ""), "six members for seven transactions with the coinbase is no mismatch")
	require.Equal(t, builds+1, laneMetric(t, "teranode_lane_gate_seconds", "stage", lane.GateStageBuild), "the build stage is timed")
	require.Equal(t, rowBytes+2, laneMetric(t, "teranode_lane_row_bytes", "", ""), "one size per lane the block took from")
}

func TestLaneRowsAreNotBuiltAtOff(t *testing.T) {
	u, block := laneRowsFixture(t, settings.LaneMigrationOff)

	require.Nil(t, laneRowsOrNil(u.laneRows(context.Background(), block, 0)))
	require.Nil(t, u.buildAddBlockOpts(context.Background(), block), "AddBlock gets the options it got without lanes")
}

func TestLaneRowsAreNotBuiltWithoutASubtreeStore(t *testing.T) {
	u, block := laneRowsFixture(t, settings.LaneMigrationShadow)
	u.subtreeStore = nil

	require.Nil(t, laneRowsOrNil(u.laneRows(context.Background(), block, 0)))
}

// A count mismatch is counted and the rows still go with the block; checkLaneRowCount returns it as
// an error for Step 5's gate. Only the transactions stored without a record are left out of the count.
func TestLaneRowsCountAMismatchAndStillGoWithTheBlock(t *testing.T) {
	u, block := laneRowsFixture(t, settings.LaneMigrationShadow)

	for _, tc := range []struct {
		txs       uint64
		direction string
	}{
		{txs: 9, direction: lane.MismatchFewer}, // two transactions without a position
		{txs: 5, direction: lane.MismatchMore},
		{txs: 0, direction: lane.MismatchMore}, // no count at all, not a wrap past zero
	} {
		block.TransactionCount = tc.txs
		before := laneMetric(t, "teranode_lane_row_count_mismatches_total", "direction", tc.direction)

		rows, err := u.laneRows(context.Background(), block, 0)
		require.NoError(t, err)
		require.Len(t, rows, 2)
		require.Equal(t, before+1, laneMetric(t, "teranode_lane_row_count_mismatches_total", "direction", tc.direction))
		require.Error(t, u.checkLaneRowCount(block, 6, 0, 0))
	}

	// Nine transactions, two of them listed in a file as stored without a record: the six members
	// match.
	block.TransactionCount = 9
	matched := laneMetric(t, "teranode_lane_row_count_mismatches_total", "", "")

	writeNoRecord := func(nodes ...uint64) {
		data, err := lane.EncodeSubtreeBitmaps(lane.SubtreeBitmaps{SubtreeHash: *block.Subtrees[1],
			Lanes: lane.LaneBitmaps{7: lanePositions(3, 4), 9: lanePositions(3)}, NoRecord: roaring64.BitmapOf(nodes...)})
		require.NoError(t, err)
		require.NoError(t, u.subtreeStore.Set(context.Background(), block.Subtrees[1][:], fileformat.FileTypeSubtreeLaneBitmaps, data, withOverwrite()...))
	}

	writeNoRecord(3, 5)
	require.Len(t, laneRowsOrNil(u.laneRows(context.Background(), block, 0)), 2)
	require.Equal(t, matched, laneMetric(t, "teranode_lane_row_count_mismatches_total", "", ""))
	require.NoError(t, u.checkLaneRowCount(block, 6, 2, 0))
	writeNoRecord()

	// With its block's ID the rows also list the coinbase, in the coinbase lane, and the count
	// includes it: seven transactions match six members and the coinbase.
	block.TransactionCount = 7
	matched = laneMetric(t, "teranode_lane_row_count_mismatches_total", "", "")

	require.Len(t, laneRowsOrNil(u.laneRows(context.Background(), block, 5)), 3)
	require.Equal(t, matched, laneMetric(t, "teranode_lane_row_count_mismatches_total", "", ""))
	require.NoError(t, u.checkLaneRowCount(block, 7, 0, 1))
	require.Error(t, u.checkLaneRowCount(block, 6, 0, 1), "the coinbase's row is missing")
	require.Error(t, u.checkLaneRowCount(block, 1, 0, 1), "rows of only the coinbase, as for subtrees with no positions, are a mismatch too")

	// Block ID 0 has no coinbase position: the rows leave the coinbase out, and that is counted.
	noID := coinbasesWithoutBlockID(t)

	require.Len(t, laneRowsOrNil(u.laneRows(context.Background(), block, 0)), 2)
	require.Equal(t, noID+1, coinbasesWithoutBlockID(t))

	// At strict lane input the count refuses a mismatch, and both blocks still pass: block ID 0's
	// rows and count leave its coinbase out, and block 5's list it in the coinbase lane.
	u.settings.UtxoStore.SetLaneConversionFinished(true)
	require.True(t, u.settings.UtxoStore.LaneStrict())

	rows, err := u.laneRows(context.Background(), block, 0)
	require.NoError(t, err)
	require.Len(t, rows, 2)

	rows, err = u.laneRows(context.Background(), block, 5)
	require.NoError(t, err)
	require.Equal(t, lane.MapRow{Lane: lane.CoinbaseLane, First: 5, Last: 5, Tag: lane.RowTagRange}, rows[2])

	u.settings.UtxoStore.SetLaneConversionFinished(false)

	// More transactions without a record than the block holds besides its coinbase is no wrap
	// past zero either.
	block.TransactionCount = 2
	fewer := laneMetric(t, "teranode_lane_row_count_mismatches_total", "direction", lane.MismatchFewer)

	require.NoError(t, u.checkLaneRowCount(block, 0, 5, 0))
	require.Equal(t, fewer, laneMetric(t, "teranode_lane_row_count_mismatches_total", "direction", lane.MismatchFewer))
}

// A block whose bitmaps files were all read but hold no position, as for subtrees of transactions
// cached before they had positions, has no rows to store and does not fail the mined step; it counts
// as fewer when it has transactions besides its coinbase. It is not counted as missing bitmaps.
func TestLaneRowsOfABlockWhoseBitmapsHoldNoPosition(t *testing.T) {
	u, block := laneRowsFixture(t, settings.LaneMigrationShadow)

	for _, h := range block.Subtrees {
		empty, err := lane.EncodeSubtreeBitmaps(lane.SubtreeBitmaps{SubtreeHash: *h})
		require.NoError(t, err)
		require.NoError(t, u.subtreeStore.Set(context.Background(), h[:], fileformat.FileTypeSubtreeLaneBitmaps, empty, withOverwrite()...))
	}

	block.TransactionCount = 3

	fewer := laneMetric(t, "teranode_lane_row_count_mismatches_total", "direction", lane.MismatchFewer)
	absent := laneMetric(t, "teranode_lane_missing_bitmaps_total", "reason", lane.MissingBitmapsAbsent)

	rows, err := u.laneRows(context.Background(), block, 0)
	require.NoError(t, err)
	require.Nil(t, rows, "no rows")
	require.Equal(t, fewer+1, laneMetric(t, "teranode_lane_row_count_mismatches_total", "direction", lane.MismatchFewer))
	require.Equal(t, absent, laneMetric(t, "teranode_lane_missing_bitmaps_total", "reason", lane.MissingBitmapsAbsent))
}

func TestLaneRowsSkipABlockWithMissingBitmaps(t *testing.T) {
	t.Run("absent", func(t *testing.T) {
		u, block := laneRowsFixture(t, settings.LaneMigrationShadow)

		third := chainhash.Hash{0x53}
		block.Subtrees = append(block.Subtrees, &third)

		before := laneMetric(t, "teranode_lane_missing_bitmaps_total", "reason", lane.MissingBitmapsAbsent)

		require.Nil(t, laneRowsOrNil(u.laneRows(context.Background(), block, 0)))
		require.Equal(t, before+1, laneMetric(t, "teranode_lane_missing_bitmaps_total", "reason", lane.MissingBitmapsAbsent))
	})

	t.Run("unreadable or another subtree's", func(t *testing.T) {
		u, block := laneRowsFixture(t, settings.LaneMigrationShadow)

		corrupt := *block.Subtrees[0]
		require.NoError(t, u.subtreeStore.Set(context.Background(), corrupt[:], fileformat.FileTypeSubtreeLaneBitmaps, []byte("LNSB"), withOverwrite()...))

		other, err := lane.EncodeSubtreeBitmaps(lane.SubtreeBitmaps{SubtreeHash: chainhash.Hash{0x99}, Lanes: lane.LaneBitmaps{7: lanePositions(3)}})
		require.NoError(t, err)

		wrong := *block.Subtrees[1]
		require.NoError(t, u.subtreeStore.Set(context.Background(), wrong[:], fileformat.FileTypeSubtreeLaneBitmaps, other, withOverwrite()...))

		before := laneMetric(t, "teranode_lane_missing_bitmaps_total", "reason", lane.MissingBitmapsUnreadable)

		require.Nil(t, laneRowsOrNil(u.laneRows(context.Background(), block, 0)))
		require.Equal(t, before+2, laneMetric(t, "teranode_lane_missing_bitmaps_total", "reason", lane.MissingBitmapsUnreadable))

		// The block is still stored, by the options it has without lanes.
		require.Nil(t, u.buildAddBlockOpts(context.Background(), block))
	})
}

func withOverwrite() []bloboptions.FileOption {
	return []bloboptions.FileOption{bloboptions.WithAllowOverwrite(true)}
}

// hungStore never returns from a Get, whatever its context does, until released: the file subtree
// store does not stop a read for its context once the read holds its read permit, so a hung disk
// looks like this.
type hungStore struct {
	blob.Store
	release chan struct{}
	once    sync.Once
	gets    atomic.Int32
}

func (s *hungStore) Get(_ context.Context, _ []byte, _ fileformat.FileType, _ ...bloboptions.FileOption) ([]byte, error) {
	s.gets.Add(1)
	<-s.release

	return nil, errors.NewStorageError("released")
}

// unhang lets every Get return, once.
func (s *hungStore) unhang() {
	s.once.Do(func() { close(s.release) })
}

// hungLaneRowsBlock is a shadow block of count subtrees in a store whose reads hang.
func hungLaneRowsBlock(t *testing.T, count int) (*BlockValidation, *model.Block, *hungStore) {
	t.Helper()

	u, block := laneRowsFixture(t, settings.LaneMigrationShadow)

	store := &hungStore{Store: u.subtreeStore, release: make(chan struct{})}
	t.Cleanup(store.unhang)

	u.subtreeStore = store

	block.Subtrees = nil
	for i := 0; i < count; i++ {
		h := chainhash.Hash{byte(i), 0xee}
		block.Subtrees = append(block.Subtrees, &h)
	}

	return u, block, store
}

// A hung subtree store holds up the mined step for at most the read deadline, even with more
// subtrees than reads run at once: every subtree not read by then is counted as timed out, not as an
// unreadable file, and the step fails, so the block is left not yet mined for the retry.
func TestLaneRowsGiveUpOnAHungSubtreeStore(t *testing.T) {
	const subtrees = laneBitmapReadConcurrency + 4

	u, block, store := hungLaneRowsBlock(t, subtrees)

	saved := laneBitmapReadTimeout
	laneBitmapReadTimeout = 50 * time.Millisecond

	t.Cleanup(func() { laneBitmapReadTimeout = saved })

	timedOut := laneMetric(t, "teranode_lane_missing_bitmaps_total", "reason", lane.MissingBitmapsTimedOut)
	unreadable := laneMetric(t, "teranode_lane_missing_bitmaps_total", "reason", lane.MissingBitmapsUnreadable)

	baseline := runtime.NumGoroutine()

	started := time.Now()
	rows, err := u.laneRows(context.Background(), block, 0)
	require.Error(t, err, "a read not done in time fails the mined step")
	require.Nil(t, rows)
	require.Less(t, time.Since(started), time.Second)

	require.Equal(t, timedOut+subtrees, laneMetric(t, "teranode_lane_missing_bitmaps_total", "reason", lane.MissingBitmapsTimedOut))
	require.Equal(t, unreadable, laneMetric(t, "teranode_lane_missing_bitmaps_total", "reason", lane.MissingBitmapsUnreadable))

	// The hung reads now finish, after laneRows has returned. Each reports without blocking and
	// frees its slot, and no read starts after the deadline: only the reads that held a slot then
	// ever reach the store, and every read goroutine ends.
	require.Equal(t, int32(laneBitmapReadConcurrency), store.gets.Load(), "the reads in flight at the deadline")

	// While those reads still hang, only their goroutines are left: the dispatcher has stopped.
	// A plain loop, not require.Eventually, which runs its condition in a goroutine of its own.
	hungOnly := baseline + laneBitmapReadConcurrency

	settle := time.Now().Add(5 * time.Second)
	for runtime.NumGoroutine() > hungOnly && time.Now().Before(settle) {
		time.Sleep(10 * time.Millisecond)
	}

	require.LessOrEqual(t, runtime.NumGoroutine(), hungOnly, "the dispatcher does not wait on a slot a hung read holds")

	store.unhang()

	// A plain loop, not require.Eventually, which runs its condition in a goroutine of its own.
	deadline := time.Now().Add(5 * time.Second)
	for runtime.NumGoroutine() > baseline && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}

	require.LessOrEqual(t, runtime.NumGoroutine(), baseline, "every late read reports and ends")
	require.Equal(t, int32(laneBitmapReadConcurrency), store.gets.Load(), "no read starts after the deadline")
}

// Reads stuck on a hung disk keep the file store's read permits, which every file read in the
// process shares, until the disk answers. The slots bound them across blocks, not per block: once
// one block has left laneBitmapReadConcurrency reads stuck, the next block starts no read at all,
// times out and fails the mined step, so the stuck reads never hold more permits than that. Once they
// return, blocks read again.
func TestLaneRowsLeaveAtMostTheSlotsStuckAcrossBlocks(t *testing.T) {
	const subtrees = laneBitmapReadConcurrency + 4

	u, block, store := hungLaneRowsBlock(t, subtrees)

	saved := laneBitmapReadTimeout
	laneBitmapReadTimeout = 50 * time.Millisecond

	t.Cleanup(func() { laneBitmapReadTimeout = saved })

	require.Nil(t, laneRowsOrNil(u.laneRows(context.Background(), block, 0)))
	require.Equal(t, int32(laneBitmapReadConcurrency), store.gets.Load(), "the first block leaves a full pool of reads stuck")

	timedOut := laneMetric(t, "teranode_lane_missing_bitmaps_total", "reason", lane.MissingBitmapsTimedOut)

	next := &model.Block{Subtrees: block.Subtrees, TransactionCount: block.TransactionCount}

	started := time.Now()
	require.Nil(t, laneRowsOrNil(u.laneRows(context.Background(), next, 0)))
	require.Less(t, time.Since(started), time.Second)
	require.Equal(t, int32(laneBitmapReadConcurrency), store.gets.Load(), "the next block starts no read while the stuck ones hold every slot")
	require.Equal(t, timedOut+subtrees, laneMetric(t, "teranode_lane_missing_bitmaps_total", "reason", lane.MissingBitmapsTimedOut))

	// The disk answers: the stuck reads return and free their slots, and a block reads again.
	store.unhang()

	settle := time.Now().Add(5 * time.Second)
	for len(u.laneBitmapReadSlots()) > 0 && time.Now().Before(settle) {
		time.Sleep(10 * time.Millisecond)
	}

	require.Empty(t, u.laneBitmapReadSlots(), "every slot is free once the stuck reads return")

	require.Nil(t, laneRowsOrNil(u.laneRows(context.Background(), next, 0)), "the store now answers with an error, so still no rows")
	require.Equal(t, int32(laneBitmapReadConcurrency+subtrees), store.gets.Load(), "but every subtree was read")
}

// Blocks validated at the same time share one slot pool, made by whichever comes first; under
// -race, two first calls at once must not race on making it.
func TestLaneRowsOfBlocksValidatedAtOnceShareOnePool(t *testing.T) {
	u, block := laneRowsFixture(t, settings.LaneMigrationShadow)

	var wg sync.WaitGroup

	got := make([][]lane.MapRow, 4)

	for i := range got {
		wg.Add(1)

		go func() {
			defer wg.Done()

			got[i] = laneRowsOrNil(u.laneRows(context.Background(), block, 0))
		}()
	}

	wg.Wait()

	for i := range got {
		require.Len(t, got[i], 2, "call %d", i)
	}

	// A read reports its result before it frees its slot, so the last slot can come free just after
	// laneRows returns.
	require.Eventually(t, func() bool { return len(u.laneBitmapReadSlots()) == 0 }, time.Second, time.Millisecond, "every read handed its slot back")
}

// A block of more subtrees than are read at once still gets its rows, well inside the deadline:
// each finished read frees its slot for the next.
func TestLaneRowsReadMoreSubtreesThanRunAtOnce(t *testing.T) {
	const subtrees = laneBitmapReadConcurrency + 1

	u, block := laneRowsFixture(t, settings.LaneMigrationShadow)

	block.Subtrees = nil
	for i := 0; i < subtrees; i++ {
		h := chainhash.Hash{byte(i), 0xdd}
		data, err := lane.EncodeSubtreeBitmaps(lane.SubtreeBitmaps{SubtreeHash: h, Lanes: lane.LaneBitmaps{7: lanePositions(uint64(i) + 1)}})
		require.NoError(t, err)
		require.NoError(t, u.subtreeStore.Set(context.Background(), h[:], fileformat.FileTypeSubtreeLaneBitmaps, data))

		block.Subtrees = append(block.Subtrees, &h)
	}

	block.TransactionCount = subtrees + 1

	started := time.Now()
	rows := laneRowsOrNil(u.laneRows(context.Background(), block, 0))
	require.Less(t, time.Since(started), time.Second)
	require.Equal(t, []lane.MapRow{{Lane: 7, First: 1, Last: subtrees, Tag: lane.RowTagRange}}, rows)
}

// The caller ending its context ends the reads too, before the deadline.
func TestLaneRowsStopWhenTheCallerGivesUp(t *testing.T) {
	u, block, _ := hungLaneRowsBlock(t, 2)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	started := time.Now()
	require.Nil(t, laneRowsOrNil(u.laneRows(ctx, block, 0)))
	require.Less(t, time.Since(started), time.Second, "well before the 5 s deadline")
}

func TestLaneBitmapReadTimeoutIsFiveSeconds(t *testing.T) {
	require.Equal(t, 5*time.Second, laneBitmapReadTimeout)
}

// partlyHungStore hangs the reads of the subtrees it names and serves the rest.
type partlyHungStore struct {
	blob.Store
	hung    map[chainhash.Hash]bool
	release chan struct{}
}

func (s *partlyHungStore) Get(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...bloboptions.FileOption) ([]byte, error) {
	if s.hung[chainhash.Hash(key)] {
		<-s.release
		return nil, errors.NewStorageError("released")
	}

	return s.Store.Get(ctx, key, fileType, opts...)
}

// When some reads finish and others hang, only the hung subtrees count as timed out.
func TestLaneRowsCountOnlyTheHungSubtreesAsTimedOut(t *testing.T) {
	u, block := laneRowsFixture(t, settings.LaneMigrationShadow)

	third := chainhash.Hash{0x53}
	block.Subtrees = append(block.Subtrees, &third)

	store := &partlyHungStore{Store: u.subtreeStore, hung: map[chainhash.Hash]bool{third: true}, release: make(chan struct{})}
	t.Cleanup(func() { close(store.release) })

	u.subtreeStore = store

	saved := laneBitmapReadTimeout
	laneBitmapReadTimeout = 200 * time.Millisecond

	t.Cleanup(func() { laneBitmapReadTimeout = saved })

	timedOut := laneMetric(t, "teranode_lane_missing_bitmaps_total", "reason", lane.MissingBitmapsTimedOut)

	rows, err := u.laneRows(context.Background(), block, 0)
	require.Error(t, err, "a read not done in time fails the mined step")
	require.Nil(t, rows)
	require.Equal(t, timedOut+1, laneMetric(t, "teranode_lane_missing_bitmaps_total", "reason", lane.MissingBitmapsTimedOut))
}

// stallingStore answers a Get only when its context ends, as a network store that honours its
// context does.
type stallingStore struct {
	blob.Store
}

func (s *stallingStore) Get(ctx context.Context, _ []byte, _ fileformat.FileType, _ ...bloboptions.FileOption) ([]byte, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// The reads run under the deadline's context, so a store that honours it ends them at the deadline
// and every read goroutine ends with them.
func TestLaneRowsEndTheReadsOfAStoreThatHonoursTheDeadline(t *testing.T) {
	u, block := laneRowsFixture(t, settings.LaneMigrationShadow)
	u.subtreeStore = &stallingStore{Store: u.subtreeStore}

	saved := laneBitmapReadTimeout
	laneBitmapReadTimeout = 50 * time.Millisecond

	t.Cleanup(func() { laneBitmapReadTimeout = saved })

	baseline := runtime.NumGoroutine()

	require.Nil(t, laneRowsOrNil(u.laneRows(context.Background(), block, 0)))

	// A plain loop, not require.Eventually, which runs its condition in a goroutine of its own.
	deadline := time.Now().Add(5 * time.Second)
	for runtime.NumGoroutine() > baseline && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}

	require.LessOrEqual(t, runtime.NumGoroutine(), baseline, "every read ends with the deadline")
}

// With the caller's context already ended, a free slot and the ended context are both ready on
// every pass of the dispatcher, and its select picks between them at random. No read may start.
// One pass picks the ended context half the time, so the scenario runs 30 times: a dispatcher
// that could start a read gets past this test about once in a billion runs.
func TestLaneRowsStartNoReadOnceTheCallerHasGivenUp(t *testing.T) {
	for run := 0; run < 30; run++ {
		u, block, store := hungLaneRowsBlock(t, laneBitmapReadConcurrency+4)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		baseline := runtime.NumGoroutine()

		require.Nil(t, laneRowsOrNil(u.laneRows(ctx, block, 0)))

		// laneRows returns at once; let the dispatcher and any read it started run to the end
		// before counting. A plain loop, not require.Eventually, which runs its condition in a
		// goroutine.
		store.unhang()

		deadline := time.Now().Add(5 * time.Second)
		for runtime.NumGoroutine() > baseline && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}

		require.LessOrEqual(t, runtime.NumGoroutine(), baseline, "run %d", run)
		require.Zero(t, store.gets.Load(), "run %d: no read starts after the context ended", run)

		// A slot the dispatcher took as the context ended goes back: every block shares the pool,
		// so a slot kept here would be lost to every later block.
		require.Empty(t, u.laneBitmapReadSlots(), "run %d: every slot is handed back", run)
	}
}

// bitmapStallStore is a subtree store whose lane bitmaps reads return only when their context
// ends, as a stalled disk would hold them; every other read goes through.
type bitmapStallStore struct {
	blob.Store
}

func (s *bitmapStallStore) Get(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...bloboptions.FileOption) ([]byte, error) {
	if fileType == fileformat.FileTypeSubtreeLaneBitmaps {
		<-ctx.Done()
		return nil, ctx.Err()
	}

	return s.Store.Get(ctx, key, fileType, opts...)
}

// From block validation to the blockchain store, with nothing mocked between: a block validated at
// shadow through a blockchain LocalClient over a real sqlitememory store is stored without rows and
// not yet mined, on both store paths: its rows go in at the mined step.
func TestValidateBlock_StoresTheBlocksLaneRows(t *testing.T) {
	for _, optimistic := range []bool{false, true} {
		name := "full validation"
		if optimistic {
			name = "optimistic mining"
		}

		t.Run(name, func(t *testing.T) {
			initPrometheusMetrics()

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			utxoStore, subtreeValidationClient, _, txStore, subtreeStore, cleanup := setup(t)
			defer cleanup()

			tSettings := test.CreateBaseTestSettings(t)
			tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
			tSettings.ChainCfgParams.CoinbaseMaturity = 0
			tSettings.GlobalBlockHeightRetention = 0
			tSettings.BlockValidation.OptimisticMining = optimistic
			tSettings.BlockValidation.OptimisticMiningPeerBlocks = optimistic

			subtree, err := subtreepkg.NewTreeByLeafCount(2)
			require.NoError(t, err)
			require.NoError(t, subtree.AddCoinbaseNode())

			subtreeMeta := subtreepkg.NewSubtreeMeta(subtree)

			coinbase, err := bt.NewTxFromString(model.CoinbaseHex)
			require.NoError(t, err)

			coinbase.Outputs = nil
			require.NoError(t, coinbase.AddP2PKHOutputFromAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 5000000000))

			subtreeBytes, err := subtree.Serialize()
			require.NoError(t, err)
			require.NoError(t, subtreeStore.Set(ctx, subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))

			subtreeMetaBytes, err := subtreeMeta.Serialize()
			require.NoError(t, err)
			require.NoError(t, subtreeStore.Set(ctx, subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta, subtreeMetaBytes))

			bitmaps, err := lane.EncodeSubtreeBitmaps(lane.SubtreeBitmaps{SubtreeHash: *subtree.RootHash(), Lanes: lane.LaneBitmaps{7: lanePositions(5)}})
			require.NoError(t, err)
			require.NoError(t, subtreeStore.Set(ctx, subtree.RootHash()[:], fileformat.FileTypeSubtreeLaneBitmaps, bitmaps))

			replicated := subtree.Duplicate()
			replicated.ReplaceRootNode(coinbase.TxIDChainHash(), 0, uint64(coinbase.Size())) //nolint:gosec // a test size

			nBits, err := model.NewNBitFromString("207fffff")
			require.NoError(t, err)

			genesis, err := chainhash.NewHashFromStr("0f9188f13cb7b2c71f2a335e3a4fc328bf5beb436012afca590b1a11466e2206")
			require.NoError(t, err)

			header := &model.BlockHeader{Version: 1, HashPrevBlock: genesis, HashMerkleRoot: replicated.RootHash(), Timestamp: uint32(time.Now().Unix()), Bits: *nBits} //nolint:gosec // a test timestamp
			mineHeader(t, header)

			block, err := model.NewBlock(header, coinbase, []*chainhash.Hash{subtree.RootHash()}, uint64(subtree.Length()), 123123, 1, 0) //nolint:gosec // a test count
			require.NoError(t, err)

			blockchainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
			require.NoError(t, err)

			blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, blockchainStore, nil, nil)
			require.NoError(t, err)

			bv := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, blockchainClient, subtreeStore, txStore, utxoStore, nil, subtreeValidationClient)

			require.NoError(t, bv.ValidateBlockWithOptions(ctx, block, "http://localhost:8000", &ValidateBlockOptions{DisableOptimisticMining: !optimistic}))

			_, blockMeta, err := blockchainClient.GetBlockHeader(ctx, block.Hash())
			require.NoError(t, err)

			rows, err := blockchainStore.LaneMapRows(ctx, blockMeta.ID)
			require.NoError(t, err)
			require.Empty(t, rows)
			require.False(t, blockMeta.MinedSet)
		})
	}
}

// ownLaneTotal sums every lane metric's samples under block="own": counters' values and
// histograms' observation counts.
func ownLaneTotal(t *testing.T) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	var sum float64

	for _, f := range families {
		if !strings.HasPrefix(f.GetName(), "teranode_lane_") {
			continue
		}

		for _, m := range f.GetMetric() {
			own := false

			for _, l := range m.GetLabel() {
				if l.GetName() == "block" && l.GetValue() == lane.BlockOwn {
					own = true
				}
			}

			if !own {
				continue
			}

			if m.GetCounter() != nil {
				sum += m.GetCounter().GetValue()
			}

			if m.GetHistogram() != nil {
				sum += float64(m.GetHistogram().GetSampleCount())
			}
		}
	}

	return sum
}

// A peer's block records its rows, or its missing bitmaps, under block="peer" alone: nothing goes
// under block="own", which counts the blocks this node mined.
func TestAPeersBlockRecordsNothingAsOwn(t *testing.T) {
	t.Run("rows built", func(t *testing.T) {
		u, block := laneRowsFixture(t, settings.LaneMigrationShadow)

		own := ownLaneTotal(t)
		builds := laneMetric(t, "teranode_lane_gate_seconds", "stage", lane.GateStageBuild)

		require.Len(t, laneRowsOrNil(u.laneRows(context.Background(), block, 0)), 2)
		require.Equal(t, builds+1, laneMetric(t, "teranode_lane_gate_seconds", "stage", lane.GateStageBuild))
		require.Equal(t, own, ownLaneTotal(t))
	})

	t.Run("bitmaps missing", func(t *testing.T) {
		u, block := laneRowsFixture(t, settings.LaneMigrationShadow)

		third := chainhash.Hash{0x54}
		block.Subtrees = append(block.Subtrees, &third)

		own := ownLaneTotal(t)
		absent := laneMetric(t, "teranode_lane_missing_bitmaps_total", "reason", lane.MissingBitmapsAbsent)

		require.Nil(t, laneRowsOrNil(u.laneRows(context.Background(), block, 0)))
		require.Equal(t, absent+1, laneMetric(t, "teranode_lane_missing_bitmaps_total", "reason", lane.MissingBitmapsAbsent))
		require.Equal(t, own, ownLaneTotal(t))
	})
}

// laneRowsOrNil is laneRows's rows, nil when it failed.
func laneRowsOrNil(rows []lane.MapRow, err error) []lane.MapRow {
	if err != nil {
		return nil
	}

	return rows
}
