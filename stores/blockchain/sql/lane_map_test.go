package sql

import (
	"context"
	"fmt"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/test/utils/postgres"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader/lanetest"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/usql"
	"github.com/stretchr/testify/require"
)

func holedRows(t *testing.T, laneNum uint8, positions ...uint64) []lane.MapRow {
	t.Helper()

	bm := roaring64.New()
	bm.AddMany(positions)

	rows, err := lane.BuildMapRows(laneNum, bm)
	require.NoError(t, err)

	return rows
}

func TestLaneMapRowsInsertAndRead(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	runLaneHandoutTests(t, "map rows", func(t *testing.T, s *SQL) {
		ctx := t.Context()

		// Block 1,000 takes 1 to 90,000 of lane 7 whole and a holed stretch of lane 200 (top bit set).
		full := roaring64.New()
		full.AddRange(1, 90_001)
		lane7, err := lane.BuildMapRows(7, full)
		require.NoError(t, err)

		rows := append(holedRows(t, 200, 5_000, 5_001, 5_003, 7_000), lane7...)
		require.NoError(t, s.InsertLaneMapRows(ctx, 1_000, rows))

		got, err := s.LaneMapRows(ctx, 1_000)
		require.NoError(t, err)
		require.Len(t, got, 2)
		require.Equal(t, lane7[0], got[0], "sorted by lane")
		require.Equal(t, uint8(200), got[1].Lane)
		require.Equal(t, uint64(5_002), got[1].FirstHole)
		require.Equal(t, rows[0].HoleData, got[1].HoleData)

		// A retry with the same rows writes nothing and succeeds, in the order given (lane 200 before
		// lane 7, not the stored order) and in the stored order.
		require.Equal(t, uint8(200), rows[0].Lane, "the retry is out of the stored order")
		require.NoError(t, s.InsertLaneMapRows(ctx, 1_000, rows))
		require.NoError(t, s.InsertLaneMapRows(ctx, 1_000, []lane.MapRow{rows[1], rows[0]}))

		// A retry that differs fails and changes nothing: other holes in as many rows, a row
		// fewer, or one row alone.
		require.Error(t, s.InsertLaneMapRows(ctx, 1_000, append(holedRows(t, 200, 5_000, 5_002, 7_000), lane7...)), "same row count, different holes")
		require.Error(t, s.InsertLaneMapRows(ctx, 1_000, append(append([]lane.MapRow(nil), lane7...), holedRows(t, 200, 5_000, 5_002, 7_000)...)), "same row count, different holes, out of order")
		require.Error(t, s.InsertLaneMapRows(ctx, 1_000, holedRows(t, 200, 5_000, 5_002, 7_000)))
		require.Error(t, s.InsertLaneMapRows(ctx, 1_000, lane7), "a missing row is a difference")

		again, err := s.LaneMapRows(ctx, 1_000)
		require.NoError(t, err)
		require.Equal(t, got, again)

		// Unknown block: no rows.
		none, err := s.LaneMapRows(ctx, 999)
		require.NoError(t, err)
		require.Empty(t, none)
	})
}

// On SQLite an insert waits for the lane write lock only until its caller gives up, writing
// nothing, and goes in once the lock is free.
func TestInsertLaneMapRowsGivesUpWaitingForTheSQLiteLaneLock(t *testing.T) {
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, test.CreateBaseTestSettings(t))
	require.NoError(t, err)

	rows := holedRows(t, 7, 1, 2, 3)

	// insert runs one insert under its own 5 s bound, so a wait that never ends fails the test
	// instead of hanging it, and reports how long the insert took.
	insert := func(ctx context.Context) (time.Duration, error) {
		done := make(chan error, 1)
		start := time.Now()

		go func() { done <- s.InsertLaneMapRows(ctx, 1_000, rows) }()

		select {
		case err := <-done:
			return time.Since(start), err
		case <-time.After(5 * time.Second):
			t.Fatal("the insert did not return within 5 s")

			return 0, nil
		}
	}

	laneWriteMu.Lock()

	var release sync.Once

	unlock := func() { release.Do(laneWriteMu.Unlock) }
	t.Cleanup(unlock)

	// A 50 ms deadline, then a cancel at 50 ms: each ends the wait well inside 500 ms.
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	took, err := insert(ctx)

	cancel()

	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, took, 500*time.Millisecond, "it gave up at its deadline")

	ctx, cancel = context.WithCancel(t.Context())
	time.AfterFunc(50*time.Millisecond, cancel)

	took, err = insert(ctx)

	require.ErrorIs(t, err, context.Canceled)
	require.Less(t, took, 500*time.Millisecond, "it gave up when its caller cancelled")

	none, err := s.LaneMapRows(t.Context(), 1_000)
	require.NoError(t, err)
	require.Empty(t, none)

	// A caller that has already given up takes no lock, even a free one.
	unlock()

	gone, cancelGone := context.WithCancel(t.Context())
	cancelGone()

	_, err = insert(gone)
	require.ErrorIs(t, err, context.Canceled)

	held, err := s.lockLaneProcessUntil(gone)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, held)
	require.True(t, laneWriteMu.TryLock(), "the lock was left free")
	laneWriteMu.Unlock()

	none, err = s.LaneMapRows(t.Context(), 1_000)
	require.NoError(t, err)
	require.Empty(t, none)

	laneWriteMu.Lock()

	release = sync.Once{}

	// Released while an insert waits, the lock goes to it at once.
	time.AfterFunc(50*time.Millisecond, unlock)

	took, err = insert(t.Context())
	require.NoError(t, err)
	require.Less(t, took, 500*time.Millisecond, "it took the lock soon after it came free")

	got, err := s.LaneMapRows(t.Context(), 1_000)
	require.NoError(t, err)
	require.Len(t, got, 1)
}

func TestLaneMapRowsRefuseInvalidRows(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	runLaneHandoutTests(t, "invalid rows", func(t *testing.T, s *SQL) {
		ctx := t.Context()

		bad := []lane.MapRow{{Lane: 1, First: 5, Last: 4, Tag: lane.RowTagRange}}
		require.Error(t, s.InsertLaneMapRows(ctx, 1, bad))

		overlap := []lane.MapRow{{Lane: 1, First: 1, Last: 10, Tag: lane.RowTagRange}, {Lane: 1, First: 11, Last: 20, Tag: lane.RowTagRange}}
		require.Error(t, s.InsertLaneMapRows(ctx, 1, overlap), "two rows of one lane in one chunk")

		rows, err := s.LaneMapRows(ctx, 1)
		require.NoError(t, err)
		require.Empty(t, rows)

		// A stored row that a fault corrupted is refused on read, not returned.
		_, err = s.db.ExecContext(ctx, `INSERT INTO lane_map (block_id, lane, first, last, first_hole, tag, hole_data) VALUES (2, 1, 1, 10, 3, 0, NULL)`)
		require.NoError(t, err)

		_, err = s.LaneMapRows(ctx, 2)
		require.Error(t, err)
	})
}

// The reader query for a floor: rows of a lane ending above a position, from every stored block at
// a height or below. Both bounds cut, and rows of a block not stored never come back. Whether a lane
// has any row at a height or below follows the same two rules.
func TestLaneMapRowsEndingAbove(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	runLaneHandoutTests(t, "ending above", func(t *testing.T, s *SQL) {
		ctx := t.Context()

		id1, _, err := s.StoreBlock(ctx, block1, "")
		require.NoError(t, err)
		id2, _, err := s.StoreBlock(ctx, block2, "")
		require.NoError(t, err)

		at1, at2 := uint32(id1), uint32(id2) //nolint:gosec // test block IDs

		// Block 1, height 1, takes lane 7's 1 to 1,000. Block 2, height 2, takes 70,001 to 71,000 and
		// position 600, a row that ends below 999. Block 99 is not stored.
		row1 := lane.MapRow{Lane: 7, First: 1, Last: 1_000, Tag: lane.RowTagRange}
		late := lane.MapRow{Lane: 7, First: 600, Last: 600, Tag: lane.RowTagRange}
		row2 := lane.MapRow{Lane: 7, First: 70_001, Last: 71_000, Tag: lane.RowTagRange}
		require.NoError(t, s.InsertLaneMapRows(ctx, at1, []lane.MapRow{row1}))
		require.NoError(t, s.InsertLaneMapRows(ctx, at2, []lane.MapRow{late, row2, {Lane: 8, First: 1, Last: 5_000, Tag: lane.RowTagRange}}))
		require.NoError(t, s.InsertLaneMapRows(ctx, 99, []lane.MapRow{{Lane: 7, First: 1, Last: 3_000, Tag: lane.RowTagRange}, {Lane: 9, First: 1, Last: 5, Tag: lane.RowTagRange}}))

		for _, c := range []struct {
			name      string
			above     uint64
			maxHeight uint32
			want      []lane.BlockMapRow
		}{
			{"floor 1,000 passes 999, so the row ending at 1,000 comes", 999, 2, []lane.BlockMapRow{{BlockID: at1, MapRow: row1}, {BlockID: at2, MapRow: row2}}},
			{"above 500 to height 2", 500, 2, []lane.BlockMapRow{{BlockID: at1, MapRow: row1}, {BlockID: at2, MapRow: late}, {BlockID: at2, MapRow: row2}}},
			{"above 500 to height 1", 500, 1, []lane.BlockMapRow{{BlockID: at1, MapRow: row1}}},
			{"above 1,000 to height 1", 1_000, 1, nil},
			{"to height 0, genesis", 0, 0, nil},
			{"the largest floor", lane.MaxPosition + 1, 2, nil},
		} {
			got, err := s.LaneMapRowsEndingAbove(ctx, 7, c.above, c.maxHeight)
			require.NoError(t, err, c.name)
			require.Equal(t, c.want, got, c.name)
		}

		_, err = s.LaneMapRowsEndingAbove(ctx, 7, lane.MaxPosition+2, 2)
		require.Error(t, err)

		// One read for several lanes gives each lane's rows, by lane, whatever order they are asked in.
		lane8 := lane.MapRow{Lane: 8, First: 1, Last: 5_000, Tag: lane.RowTagRange}
		both, err := s.LaneMapRowsEndingAboveFloors(ctx, []lane.RowsAbove{{Lane: 8, MaxHeight: 2}, {Lane: 7, Above: 500, MaxHeight: 2}, {Lane: 9, MaxHeight: 2}})
		require.NoError(t, err)
		require.Equal(t, []lane.BlockMapRow{{BlockID: at1, MapRow: row1}, {BlockID: at2, MapRow: late}, {BlockID: at2, MapRow: row2}, {BlockID: at2, MapRow: lane8}}, both)

		none, err := s.LaneMapRowsEndingAboveFloors(ctx, nil)
		require.NoError(t, err)
		require.Nil(t, none)

		_, err = s.LaneMapRowsEndingAboveFloors(ctx, []lane.RowsAbove{{Lane: 7, Above: lane.MaxPosition + 2}})
		require.Error(t, err, "a position past the largest floor")
		_, err = s.LaneMapRowsEndingAboveFloors(ctx, []lane.RowsAbove{{Lane: 7}, {Lane: 7, Above: 500}})
		require.Error(t, err, "a lane asked for twice")

		for _, c := range []struct {
			name      string
			lane      uint8
			maxHeight uint32
			want      bool
		}{
			{"lane 7 to height 1", 7, 1, true},
			{"lane 7 to height 0, genesis", 7, 0, false},
			{"lane 8, taken at height 2, to height 1", 8, 1, false},
			{"lane 8 to height 2", 8, 2, true},
			{"lane 9, only in a block not stored", 9, 2, false},
			{"lane 10, no rows", 10, 2, false},
		} {
			got, err := s.LaneHasRowsAtOrBelow(ctx, c.lane, c.maxHeight)
			require.NoError(t, err, c.name)
			require.Equal(t, c.want, got, c.name)
		}
	})
}

func testSegment(id uint32, first, prefixLast, last uint64) lane.ConversionSegment {
	return lane.ConversionSegment{
		ID: id, First: first, PrefixLast: prefixLast, Last: last,
		SourceTipBlockID: 900_000, SourceTipHash: chainhash.Hash{0xEE}, ManifestDigest: chainhash.Hash{byte(id)},
	}
}

// The design's example: block 700,000 holds A, B, C at 1,000,001 to 1,000,003, block 700,001 holds
// D and E at 1,000,004 and 1,000,005, and the suffix holds one unmined record at 1,000,006.
func TestLaneConversionSegmentLifecycle(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	runLaneHandoutTests(t, "conversion", func(t *testing.T, s *SQL) {
		ctx := t.Context()
		seg := testSegment(1, 1_000_001, 1_000_005, 1_000_006)

		require.NoError(t, s.InsertLaneConversionSegment(ctx, seg))
		require.NoError(t, s.InsertLaneConversionSegment(ctx, seg), "the same segment again is a no-op")

		changed := seg
		changed.Last++
		require.Error(t, s.InsertLaneConversionSegment(ctx, changed), "a segment's bounds are immutable")
		require.Error(t, s.InsertLaneConversionSegment(ctx, testSegment(2, 1_000_006, 1_000_006, 1_000_010)), "overlap")

		b0 := lane.ConversionBlock{Seq: 0, BlockID: 700_000, Height: 700_000, First: 1_000_001, Count: 3}
		b1 := lane.ConversionBlock{Seq: 1, BlockID: 700_001, Height: 700_001, First: 1_000_004, Count: 2}

		require.Error(t, s.CompleteLaneConversionSegment(ctx, 1, chainhash.Hash{1}), "no blocks yet")

		require.NoError(t, s.InsertLaneConversionBlocks(ctx, 1, []lane.ConversionBlock{b0}))

		// A resume repeats what is stored and continues.
		require.NoError(t, s.InsertLaneConversionBlocks(ctx, 1, []lane.ConversionBlock{b0, b1}))

		wrong := b1
		wrong.Count = 3
		require.Error(t, s.InsertLaneConversionBlocks(ctx, 1, []lane.ConversionBlock{wrong}), "a recorded block is immutable")
		require.Error(t, s.InsertLaneConversionBlocks(ctx, 1, []lane.ConversionBlock{{Seq: 3, BlockID: 1, Height: 700_003, First: 1_000_006}}), "a gap in the sequence")
		require.Error(t, s.InsertLaneConversionBlocks(ctx, 9, []lane.ConversionBlock{b0}), "unknown segment")

		blocks, err := s.LaneConversionBlocks(ctx, 1)
		require.NoError(t, err)
		require.Equal(t, []lane.ConversionBlock{b0, b1}, blocks)

		complete, err := s.LaneConversionComplete(ctx, 1)
		require.NoError(t, err)
		require.False(t, complete)

		require.NoError(t, s.CompleteLaneConversionSegment(ctx, 1, chainhash.Hash{1}))
		require.NoError(t, s.CompleteLaneConversionSegment(ctx, 1, chainhash.Hash{1}), "same digest again")
		require.Error(t, s.CompleteLaneConversionSegment(ctx, 1, chainhash.Hash{2}))
		require.Error(t, s.InsertLaneConversionBlocks(ctx, 1, []lane.ConversionBlock{b0}), "a complete segment is fixed")

		complete, err = s.LaneConversionComplete(ctx, 1)
		require.NoError(t, err)
		require.True(t, complete)

		_, err = s.LaneConversionComplete(ctx, 9)
		require.Error(t, err, "an unrecorded segment is an error, not false")

		segs, err := s.LaneConversionSegments(ctx)
		require.NoError(t, err)
		require.Equal(t, []lane.ConversionSegment{seg}, segs)

		// A later segment appends above; its block heights may be older than the first segment's.
		require.NoError(t, s.InsertLaneConversionSegment(ctx, testSegment(2, 1_000_007, 1_000_007, 1_000_007)))
		require.NoError(t, s.InsertLaneConversionBlocks(ctx, 2, []lane.ConversionBlock{{Seq: 0, BlockID: 650_000, Height: 650_000, First: 1_000_007, Count: 1}}))
		require.NoError(t, s.CompleteLaneConversionSegment(ctx, 2, chainhash.Hash{3}))

		// A store synced at shadow records an empty segment: no position, no block, then complete.
		// A later segment that numbers records starts at the same first position, above it.
		empty := testSegment(3, 1_000_008, 1_000_007, 1_000_007)
		require.NoError(t, s.InsertLaneConversionSegment(ctx, empty))
		require.NoError(t, s.CompleteLaneConversionSegment(ctx, 3, chainhash.Hash{4}), "an empty segment completes with no blocks")

		complete, err = s.LaneConversionComplete(ctx, 3)
		require.NoError(t, err)
		require.True(t, complete)

		require.Error(t, s.InsertLaneConversionSegment(ctx, testSegment(4, 1_000_007, 1_000_007, 1_000_007)), "below the empty segment's first position")
		require.NoError(t, s.InsertLaneConversionSegment(ctx, testSegment(4, 1_000_008, 1_000_008, 1_000_009)))
		after := lane.ConversionBlock{Seq: 0, BlockID: 66, Height: 660_000, First: 1_000_008, Count: 1}
		require.NoError(t, s.InsertLaneConversionBlocks(ctx, 4, []lane.ConversionBlock{after}))
		require.NoError(t, s.CompleteLaneConversionSegment(ctx, 4, chainhash.Hash{5}))

		blocks, err = s.LaneConversionBlocks(ctx, 4)
		require.NoError(t, err)
		require.Equal(t, []lane.ConversionBlock{after}, blocks)

		segs, err = s.LaneConversionSegments(ctx)
		require.NoError(t, err)
		require.Len(t, segs, 4)
		require.Equal(t, empty, segs[2])
	})
}

// A reopen records an empty segment above a complete newest segment, once. A segment recorded first
// at its ID, finished or not and equal to it or not, turns it into a conflict, never a no-op.
func TestReopenLaneConversion(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	runLaneHandoutTests(t, "reopen", func(t *testing.T, s *SQL) {
		ctx := t.Context()
		empty := func(id uint32) lane.ConversionSegment { return testSegment(id, 1_000_001, 1_000_000, 1_000_000) }

		require.ErrorContains(t, s.ReopenLaneConversion(ctx, empty(1)), "nothing to reopen")

		require.NoError(t, s.InsertLaneConversionSegment(ctx, empty(1)))
		require.ErrorContains(t, s.ReopenLaneConversion(ctx, empty(2)), "segment 1 is not complete")
		require.NoError(t, s.CompleteLaneConversionSegment(ctx, 1, chainhash.Hash{1}))

		require.ErrorContains(t, s.ReopenLaneConversion(ctx, testSegment(2, 1_000_001, 1_000_001, 1_000_001)), "not empty")
		require.Error(t, s.ReopenLaneConversion(ctx, empty(3)), "a reopen follows the newest segment")
		require.ErrorContains(t, s.ReopenLaneConversion(ctx, testSegment(2, 1_000_000, 999_999, 999_999)), "not above segment 1", "a reopen starts above every recorded position")

		require.NoError(t, s.ReopenLaneConversion(ctx, empty(2)))
		require.ErrorContains(t, s.ReopenLaneConversion(ctx, empty(2)), "conflict", "an equal unfinished segment may be a conversion run's, so it is not taken as this reopen's")

		complete, err := s.LaneConversionComplete(ctx, 2)
		require.NoError(t, err)
		require.False(t, complete)

		// A conversion run completes segment 2; a reopen that read segment 1 as the newest now conflicts.
		require.NoError(t, s.CompleteLaneConversionSegment(ctx, 2, chainhash.Hash{2}))
		require.ErrorContains(t, s.ReopenLaneConversion(ctx, empty(2)), "conflict")

		segs, err := s.LaneConversionSegments(ctx)
		require.NoError(t, err)
		require.Len(t, segs, 2)

		require.NoError(t, s.ReopenLaneConversion(ctx, empty(3)))
	})
}

// holdLaneSegmentLock holds the conversion segment lock as another writer would, until the returned
// func runs: laneWriteMu on SQLite, the advisory lock in a transaction of its own on Postgres.
func holdLaneSegmentLock(t *testing.T, s *SQL) func() {
	t.Helper()

	if s.engine != util.Postgres {
		laneWriteMu.Lock()

		return laneWriteMu.Unlock
	}

	tx, err := s.db.BeginTx(t.Context(), nil)
	require.NoError(t, err)

	_, err = tx.ExecContext(t.Context(), `SELECT pg_advisory_xact_lock($1, $2)`, laneSegmentLockClass, int32(0))
	require.NoError(t, err)

	return func() { require.NoError(t, tx.Rollback()) }
}

// Every segment write gives up on a held segment lock after laneSegmentLockWait, naming the holder,
// and a run started again once the holder lets go records the segment and completes it.
func TestLaneSegmentWritesGiveUpOnAHeldLock(t *testing.T) {
	orig := laneSegmentLockWait
	laneSegmentLockWait = 200 * time.Millisecond

	t.Cleanup(func() { laneSegmentLockWait = orig })

	runLaneHandoutTests(t, "segment lock", func(t *testing.T, s *SQL) {
		// Bounded, so a write that ignored laneSegmentLockWait fails here instead of hanging.
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		seg := testSegment(1, 1_000_001, 1_000_003, 1_000_003)
		block := lane.ConversionBlock{Seq: 0, BlockID: 7, Height: 700_000, First: 1_000_001, Count: 3}

		holder := "another lane write in this process"
		if s.engine == util.Postgres {
			holder = "Postgres backend pid"
		}

		release := holdLaneSegmentLock(t, s)
		require.ErrorContains(t, s.InsertLaneConversionSegment(ctx, seg), holder)

		// A caller whose own context ends while it waits gets that error, not "held by ... gave up".
		callerCtx, stopCaller := context.WithTimeout(ctx, 50*time.Millisecond)
		err := s.InsertLaneConversionSegment(callerCtx, seg)
		stopCaller()
		require.ErrorContains(t, err, "deadline exceeded")
		require.NotContains(t, err.Error(), "held by")
		release()

		require.NoError(t, s.InsertLaneConversionSegment(ctx, seg))

		release = holdLaneSegmentLock(t, s)
		require.ErrorContains(t, s.InsertLaneConversionBlocks(ctx, 1, []lane.ConversionBlock{block}), holder)
		require.ErrorContains(t, s.CompleteLaneConversionSegment(ctx, 1, chainhash.Hash{1}), holder)
		require.ErrorContains(t, s.ReopenLaneConversion(ctx, testSegment(2, 1_000_004, 1_000_003, 1_000_003)), holder)
		release()

		// The run again, as from the start: the segment is already recorded, then the blocks and completion.
		require.NoError(t, s.InsertLaneConversionSegment(ctx, seg))
		require.NoError(t, s.InsertLaneConversionBlocks(ctx, 1, []lane.ConversionBlock{block}))
		require.NoError(t, s.CompleteLaneConversionSegment(ctx, 1, chainhash.Hash{1}))

		complete, err := s.LaneConversionComplete(ctx, 1)
		require.NoError(t, err)
		require.True(t, complete)

		blocks, err := s.LaneConversionBlocks(ctx, 1)
		require.NoError(t, err)
		require.Equal(t, []lane.ConversionBlock{block}, blocks)
	})
}

// A store opened with a lock_timeout shorter than the segment lock wait, as convert-lane-history
// opens one, still waits the whole wait: it takes a lock freed after the lock_timeout, and names a
// holder that keeps it.
func TestLaneSegmentLockWaitOutlastsLockTimeout(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping postgres-backed test in -short mode")
	}

	orig := laneSegmentLockWait
	laneSegmentLockWait = 600 * time.Millisecond

	t.Cleanup(func() { laneSegmentLockWait = orig })

	connStr, teardown, err := postgres.SetupTestPostgresContainer()
	if err != nil {
		t.Skipf("PostgreSQL container not available: %v", err)
	}

	t.Cleanup(func() { _ = teardown() })

	storeURL, err := url.Parse(connStr)
	require.NoError(t, err)

	query := storeURL.Query()
	query.Set("lock_timeout", "50ms")
	storeURL.RawQuery = query.Encode()

	s, err := New(ulogger.TestLogger{}, storeURL, test.CreateBaseTestSettings(t))
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	release := holdLaneSegmentLock(t, s)
	require.ErrorContains(t, s.InsertLaneConversionSegment(ctx, testSegment(1, 1_000_001, 1_000_000, 1_000_000)), "Postgres backend pid")

	time.AfterFunc(200*time.Millisecond, release)
	require.NoError(t, s.InsertLaneConversionSegment(ctx, testSegment(1, 1_000_001, 1_000_000, 1_000_000)), "the lock freed after the lock_timeout, inside the wait, is taken")
}

// The prefix ends at 4 and the suffix runs to 10, so a block reaching 5 stays inside the segment and
// only the prefix-end check refuses it.
func TestLaneConversionBlocksMustNotPassThePrefix(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	runLaneHandoutTests(t, "prefix end", func(t *testing.T, s *SQL) {
		ctx := t.Context()
		require.NoError(t, s.InsertLaneConversionSegment(ctx, testSegment(1, 2, 4, 10)))
		require.Error(t, s.InsertLaneConversionBlocks(ctx, 1, []lane.ConversionBlock{{Seq: 0, BlockID: 1, Height: 1, First: 2, Count: 4}}))
		require.Error(t, s.InsertLaneConversionBlocks(ctx, 1, []lane.ConversionBlock{{Seq: 0, BlockID: 1, Height: 1, First: 3, Count: 1}}), "must start at the segment's first")

		// Across calls too: the second block may not run past the prefix end either.
		require.NoError(t, s.InsertLaneConversionBlocks(ctx, 1, []lane.ConversionBlock{{Seq: 0, BlockID: 1, Height: 1, First: 2, Count: 2}}))
		require.Error(t, s.InsertLaneConversionBlocks(ctx, 1, []lane.ConversionBlock{{Seq: 1, BlockID: 2, Height: 2, First: 4, Count: 2}}))
		require.NoError(t, s.InsertLaneConversionBlocks(ctx, 1, []lane.ConversionBlock{{Seq: 1, BlockID: 2, Height: 2, First: 4, Count: 1}}))
		require.NoError(t, s.CompleteLaneConversionSegment(ctx, 1, chainhash.Hash{1}))
	})
}

// A block added in a later call must continue the last stored block: the next position, a higher
// height and another block. The stored list is read only from its last block, so each of these is
// checked against that block.
func TestLaneConversionBlocksContinueAcrossCalls(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	runLaneHandoutTests(t, "continue", func(t *testing.T, s *SQL) {
		ctx := t.Context()
		require.NoError(t, s.InsertLaneConversionSegment(ctx, testSegment(1, 2, 20, 20)))

		b0 := lane.ConversionBlock{Seq: 0, BlockID: 100, Height: 100, First: 2, Count: 3}
		b1 := lane.ConversionBlock{Seq: 1, BlockID: 101, Height: 101, First: 5, Count: 0}
		require.NoError(t, s.InsertLaneConversionBlocks(ctx, 1, []lane.ConversionBlock{b0, b1}))

		for name, b := range map[string]lane.ConversionBlock{
			"height not rising": {Seq: 2, BlockID: 102, Height: 101, First: 5, Count: 1},
			"same block again":  {Seq: 2, BlockID: 101, Height: 102, First: 5, Count: 1},
			"position gap":      {Seq: 2, BlockID: 102, Height: 102, First: 6, Count: 1},
			"position overlap":  {Seq: 2, BlockID: 102, Height: 102, First: 4, Count: 1},
			"sequence gap":      {Seq: 3, BlockID: 102, Height: 102, First: 5, Count: 1},
		} {
			require.Error(t, s.InsertLaneConversionBlocks(ctx, 1, []lane.ConversionBlock{b}), name)
		}

		// Repeating an earlier block, out of order with new ones, compares it and continues.
		b2 := lane.ConversionBlock{Seq: 2, BlockID: 102, Height: 102, First: 5, Count: 2}
		require.NoError(t, s.InsertLaneConversionBlocks(ctx, 1, []lane.ConversionBlock{b0, b2}))

		changed := b0
		changed.BlockID = 99
		require.Error(t, s.InsertLaneConversionBlocks(ctx, 1, []lane.ConversionBlock{changed, b1}), "a repeated block that differs, with a matching one")

		blocks, err := s.LaneConversionBlocks(ctx, 1)
		require.NoError(t, err)
		require.Equal(t, []lane.ConversionBlock{b0, b1, b2}, blocks)

		// A resume that repeats three stored blocks out of order, the lowest neither first nor
		// last, and adds one: every repeat is compared and the new block goes in.
		b3 := lane.ConversionBlock{Seq: 3, BlockID: 103, Height: 103, First: 7, Count: 1}
		require.NoError(t, s.InsertLaneConversionBlocks(ctx, 1, []lane.ConversionBlock{b1, b0, b2, b3}))

		blocks, err = s.LaneConversionBlocks(ctx, 1)
		require.NoError(t, err)
		require.Equal(t, []lane.ConversionBlock{b0, b1, b2, b3}, blocks)

		// A block ID listed in two calls, not adjacent, is caught when the segment completes.
		require.NoError(t, s.InsertLaneConversionBlocks(ctx, 1, []lane.ConversionBlock{{Seq: 4, BlockID: 100, Height: 104, First: 8, Count: 13}}))
		require.Error(t, s.CompleteLaneConversionSegment(ctx, 1, chainhash.Hash{1}))
	})
}

// Within one call each new block chains onto the block before it in that call, on a first call
// and after stored blocks, and a call with one bad block stores none of its blocks.
func TestLaneConversionBlocksChainWithinOneCall(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	runLaneHandoutTests(t, "one call", func(t *testing.T, s *SQL) {
		ctx := t.Context()
		require.NoError(t, s.InsertLaneConversionSegment(ctx, testSegment(1, 2, 20, 20)))

		b0 := lane.ConversionBlock{Seq: 0, BlockID: 100, Height: 100, First: 2, Count: 3}
		b1 := lane.ConversionBlock{Seq: 1, BlockID: 101, Height: 101, First: 5, Count: 2}

		bad := func(seq uint32, after lane.ConversionBlock) map[string]lane.ConversionBlock {
			next := after.First + after.Count

			return map[string]lane.ConversionBlock{
				"height not rising": {Seq: seq, BlockID: after.BlockID + 50, Height: after.Height, First: next, Count: 1},
				"same block":        {Seq: seq, BlockID: after.BlockID, Height: after.Height + 1, First: next, Count: 1},
				"position gap":      {Seq: seq, BlockID: after.BlockID + 50, Height: after.Height + 1, First: next + 1, Count: 1},
			}
		}

		for name, b := range bad(1, b0) {
			require.Error(t, s.InsertLaneConversionBlocks(ctx, 1, []lane.ConversionBlock{b0, b}), "first call: %s", name)

			blocks, err := s.LaneConversionBlocks(ctx, 1)
			require.NoError(t, err)
			require.Empty(t, blocks, name)
		}

		require.NoError(t, s.InsertLaneConversionBlocks(ctx, 1, []lane.ConversionBlock{b0}))

		for name, b := range bad(2, b1) {
			require.Error(t, s.InsertLaneConversionBlocks(ctx, 1, []lane.ConversionBlock{b1, b}), "after stored blocks: %s", name)

			blocks, err := s.LaneConversionBlocks(ctx, 1)
			require.NoError(t, err)
			require.Equal(t, []lane.ConversionBlock{b0}, blocks, name)
		}
	})
}

// A stored block list that already runs past the prefix end, which only a fault could leave, is
// refused rather than continued.
func TestLaneConversionBlocksRefuseAStoredListPastThePrefix(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	runLaneHandoutTests(t, "stored past prefix", func(t *testing.T, s *SQL) {
		ctx := t.Context()
		require.NoError(t, s.InsertLaneConversionSegment(ctx, testSegment(1, 2, 4, 10)))

		_, err := s.db.ExecContext(ctx, `INSERT INTO lane_conversion_block (segment, seq, block_id, height, first, count) VALUES (1, 0, 100, 100, 2, 5)`)
		require.NoError(t, err)

		require.Error(t, s.InsertLaneConversionBlocks(ctx, 1, []lane.ConversionBlock{{Seq: 1, BlockID: 101, Height: 101, First: 7, Count: 0}}))
	})
}

// The readers refuse a stored integer outside its Go type's range before casting it, rather than
// return a truncated value that looks valid: lane 257 would read as lane 1, block -1 as block
// 4294967295. Each case stores one valid row with one value out of range, and names the error the
// range check gives, so no later check can stand in for it.
func TestLaneReadersRefuseOutOfRangeStoredValues(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	const tooWide = int64(1) << 32

	runLaneHandoutTests(t, "out of range", func(t *testing.T, s *SQL) {
		ctx := t.Context()

		mapRow := func(blockID, laneNum, first, last, firstHole, tag int64) {
			t.Helper()

			_, err := s.db.ExecContext(ctx, `DELETE FROM lane_map`)
			require.NoError(t, err)

			_, err = s.db.ExecContext(ctx, `INSERT INTO lane_map (block_id, lane, first, last, first_hole, tag, hole_data) VALUES ($1, $2, $3, $4, $5, $6, NULL)`,
				blockID, laneNum, first, last, firstHole, tag)
			require.NoError(t, err)
		}

		mapRow(5, 1, 1, 10, 0, 0)
		rows, err := s.LaneMapRows(ctx, 5)
		require.NoError(t, err)
		require.Len(t, rows, 1, "the base row is valid")

		for name, c := range map[string][6]int64{
			"lane below 0":        {5, -1, 1, 10, 0, 0},
			"lane above 255":      {5, 257, 1, 10, 0, 0},
			"tag below 0":         {5, 1, 1, 10, 0, -1},
			"tag above 255":       {5, 1, 1, 10, 0, 257},
			"negative first":      {5, 1, -1, 10, 0, 0},
			"negative last":       {5, 1, 1, -1, 0, 0},
			"negative first hole": {5, 1, 1, 10, -1, 0},
		} {
			mapRow(c[0], c[1], c[2], c[3], c[4], c[5])

			_, err := s.LaneMapRows(ctx, 5)
			require.ErrorContains(t, err, "out-of-range values", name)
		}

		// A block ID out of range cannot be asked for by block, so it is read by lane, from a stored
		// block given that ID.
		blockID1, _, err := s.StoreBlock(ctx, block1, "")
		require.NoError(t, err)

		storedID := int64(blockID1) //nolint:gosec // a test block ID

		for name, blockID := range map[string]int64{"block below 0": -1, "block above 2^32-1": tooWide} {
			_, err = s.db.ExecContext(ctx, `UPDATE blocks SET id = $1 WHERE id = $2`, blockID, storedID)
			require.NoError(t, err)

			storedID = blockID

			mapRow(blockID, 1, 1, 10, 0, 0)

			_, err := s.LaneMapRowsEndingAbove(ctx, 1, 0, 1)
			require.ErrorContains(t, err, "out-of-range values", name)
		}

		hash := make([]byte, chainhash.HashSize)

		segment := func(id, tip int64, tipHash, digest []byte) {
			t.Helper()

			_, err := s.db.ExecContext(ctx, `DELETE FROM lane_conversion_segment`)
			require.NoError(t, err)

			_, err = s.db.ExecContext(ctx, `INSERT INTO lane_conversion_segment (segment, first, prefix_last, last, source_tip_block_id, source_tip_hash, manifest_digest, created_at) VALUES ($1, 2, 4, 10, $2, $3, $4, CURRENT_TIMESTAMP)`,
				id, tip, tipHash, digest)
			require.NoError(t, err)
		}

		segment(1, 900_000, hash, hash)
		segs, err := s.LaneConversionSegments(ctx)
		require.NoError(t, err)
		require.Len(t, segs, 1, "the base segment is valid")

		for name, c := range map[string]struct {
			id, tip         int64
			tipHash, digest []byte
		}{
			"segment 0":             {0, 900_000, hash, hash},
			"segment above 2^32-1":  {tooWide, 900_000, hash, hash},
			"tip below 0":           {1, -1, hash, hash},
			"tip above 2^32-1":      {1, tooWide, hash, hash},
			"short tip hash":        {1, 900_000, hash[:31], hash},
			"short manifest digest": {1, 900_000, hash, hash[:31]},
		} {
			segment(c.id, c.tip, c.tipHash, c.digest)

			_, err := s.LaneConversionSegments(ctx)
			require.ErrorContains(t, err, "is malformed", name)
		}

		block := func(seq, blockID, height, first, count int64) {
			t.Helper()

			_, err := s.db.ExecContext(ctx, `DELETE FROM lane_conversion_block`)
			require.NoError(t, err)

			_, err = s.db.ExecContext(ctx, `INSERT INTO lane_conversion_block (segment, seq, block_id, height, first, count) VALUES (1, $1, $2, $3, $4, $5)`,
				seq, blockID, height, first, count)
			require.NoError(t, err)
		}

		block(0, 100, 100, 2, 1)
		blocks, err := s.LaneConversionBlocks(ctx, 1)
		require.NoError(t, err)
		require.Len(t, blocks, 1, "the base block is valid")

		for name, c := range map[string][5]int64{
			"seq below 0":         {-1, 100, 100, 2, 1},
			"seq above 2^32-1":    {tooWide, 100, 100, 2, 1},
			"block below 0":       {0, -1, 100, 2, 1},
			"block above 2^32-1":  {0, tooWide, 100, 2, 1},
			"height below 0":      {0, 100, -1, 2, 1},
			"height above 2^32-1": {0, 100, tooWide, 2, 1},
			"negative first":      {0, 100, 100, -1, 1},
			"negative count":      {0, 100, 100, 2, -1},
		} {
			block(c[0], c[1], c[2], c[3], c[4])

			_, err := s.LaneConversionBlocks(ctx, 1)
			require.ErrorContains(t, err, "is malformed", name)
		}
	})
}

// A segment or completion insert that the database refuses is reported, and nothing is recorded.
// A SQLite trigger stands in for the refusal, such as a role without INSERT.
func TestLaneConversionInsertsReportARefusedInsert(t *testing.T) {
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, test.CreateBaseTestSettings(t))
	require.NoError(t, err)

	ctx := t.Context()

	_, err = s.db.ExecContext(ctx, `CREATE TRIGGER refuse_segment BEFORE INSERT ON lane_conversion_segment BEGIN SELECT RAISE(ABORT, 'refused'); END`)
	require.NoError(t, err)

	require.Error(t, s.InsertLaneConversionSegment(ctx, testSegment(1, 2, 4, 4)))

	segs, err := s.LaneConversionSegments(ctx)
	require.NoError(t, err)
	require.Empty(t, segs)

	_, err = s.db.ExecContext(ctx, `DROP TRIGGER refuse_segment`)
	require.NoError(t, err)

	require.NoError(t, s.InsertLaneConversionSegment(ctx, testSegment(1, 2, 4, 4)))
	require.NoError(t, s.InsertLaneConversionBlocks(ctx, 1, []lane.ConversionBlock{{Seq: 0, BlockID: 100, Height: 100, First: 2, Count: 3}}))

	_, err = s.db.ExecContext(ctx, `CREATE TRIGGER refuse_complete BEFORE INSERT ON lane_conversion_complete BEGIN SELECT RAISE(ABORT, 'refused'); END`)
	require.NoError(t, err)

	require.Error(t, s.CompleteLaneConversionSegment(ctx, 1, chainhash.Hash{1}))

	complete, err := s.LaneConversionComplete(ctx, 1)
	require.NoError(t, err)
	require.False(t, complete)
}

// A new segment appends: an ID below a recorded one, or positions not above every recorded
// segment's, is refused even when nothing overlaps. Recording a segment again is a no-op, and an
// invalid segment is refused before anything is stored.
func TestLaneConversionSegmentsAppend(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	runLaneHandoutTests(t, "append", func(t *testing.T, s *SQL) {
		ctx := t.Context()

		require.NoError(t, s.InsertLaneConversionSegment(ctx, testSegment(5, 100, 110, 120)))
		require.NoError(t, s.InsertLaneConversionSegment(ctx, testSegment(5, 100, 110, 120)), "the same segment again")

		require.Error(t, s.InsertLaneConversionSegment(ctx, testSegment(4, 200, 210, 220)), "a lower ID above the positions")
		require.Error(t, s.InsertLaneConversionSegment(ctx, testSegment(6, 10, 20, 30)), "a higher ID below the positions")
		require.Error(t, s.InsertLaneConversionSegment(ctx, testSegment(6, 120, 125, 130)), "starting at the last position")

		require.Error(t, s.InsertLaneConversionSegment(ctx, testSegment(0, 200, 210, 220)), "segment ID 0")
		require.Error(t, s.InsertLaneConversionSegment(ctx, testSegment(7, 300, 310, 305)), "prefix past the last position")

		require.NoError(t, s.InsertLaneConversionSegment(ctx, testSegment(6, 121, 125, 130)))

		segs, err := s.LaneConversionSegments(ctx)
		require.NoError(t, err)
		require.Equal(t, []lane.ConversionSegment{testSegment(5, 100, 110, 120), testSegment(6, 121, 125, 130)}, segs)
	})
}

// Every lane index the readers need exists on both engines, by its own name.
func TestLaneMapLaneLastIndexExists(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	runLaneHandoutTests(t, "index", func(t *testing.T, s *SQL) {
		for _, idx := range []struct{ table, name, columns string }{
			{"lane_map", "lane_map_lane_last", "(lane, last)"},
			{"lane_floor", "lane_floor_anchor", "(anchor_block_id)"},
		} {
			var n int

			if s.engine == util.Postgres {
				require.NoError(t, s.db.QueryRow(`SELECT count(*) FROM pg_indexes WHERE tablename = $1 AND indexname = $2 AND indexdef LIKE '%' || $3 || '%'`, idx.table, idx.name, idx.columns).Scan(&n))
			} else {
				require.NoError(t, s.db.QueryRow(`SELECT count(*) FROM sqlite_master WHERE type = 'index' AND tbl_name = $1 AND name = $2`, idx.table, idx.name).Scan(&n))
			}

			require.Equal(t, 1, n, idx.name)
		}
	})
}

// A blockchain database from before this change has the lease tables but none of the map tables.
// Schema setup adds them and touches nothing else.
func TestLaneMapTablesAreAddedToAnOlderSchema(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	if testing.Short() {
		t.Skip("skipping postgres-backed test in -short mode")
	}

	dbURL, db := newSchemaTestDB(t)

	s, err := New(ulogger.TestLogger{}, dbURL, test.CreateBaseTestSettings(t))
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	_, err = db.Exec(`INSERT INTO lane_handout (lane, first, last, holder, height, handed_at) VALUES (3, 1, 10, 'old', 1, now())`)
	require.NoError(t, err)

	for _, table := range laneMapPostgresTables {
		if table.name == "lane_map_lane_last" || table.name == "lane_floor_anchor" {
			continue
		}

		_, err = db.Exec(`DROP TABLE ` + table.name)
		require.NoError(t, err, table.name)
	}

	require.NoError(t, createPostgresSchema(ulogger.TestLogger{}, db, true))

	for _, table := range laneMapPostgresTables {
		var exists bool
		require.NoError(t, db.QueryRow(`SELECT to_regclass($1) IS NOT NULL`, table.name).Scan(&exists))
		require.True(t, exists, table.name)
	}

	var n int
	require.NoError(t, db.QueryRow(`SELECT COUNT(*) FROM lane_handout`).Scan(&n))
	require.Equal(t, 1, n, "existing hand-outs are kept")
}

// A writer of a block's rows takes that block's lane write lock before it looks at what is
// stored, so a second writer waits for the first and then compares with its rows, instead of both
// seeing none and inserting different ones. Held here from another transaction, the lock must hold
// the insert back until it is released.
func TestLaneMapRowsWaitForTheBlockLock(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	if testing.Short() {
		t.Skip("skipping postgres-backed test in -short mode")
	}

	s, cleanup := setupLanePostgresStore(t)
	defer cleanup()

	ctx := t.Context()

	holder, err := s.db.BeginTx(ctx, nil)
	require.NoError(t, err)

	defer func() { _ = holder.Rollback() }()

	_, err = holder.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1, $2)`, laneMapLockClass, int32(77))
	require.NoError(t, err)

	// The holder writes its own row for block 77 under the lock.
	_, err = holder.ExecContext(ctx, `INSERT INTO lane_map (block_id, lane, first, last, first_hole, tag, hole_data) VALUES (77, 1, 1, 10, 0, 0, NULL)`)
	require.NoError(t, err)

	done := make(chan error, 1)

	go func() {
		done <- s.InsertLaneMapRows(ctx, 77, []lane.MapRow{{Lane: 2, First: 1, Last: 10, Tag: lane.RowTagRange}})
	}()

	select {
	case err = <-done:
		require.Failf(t, "the insert did not wait for the block lock", "returned %v", err)
	case <-time.After(500 * time.Millisecond):
	}

	// Another block's rows are not held back.
	require.NoError(t, s.InsertLaneMapRows(ctx, 78, []lane.MapRow{{Lane: 1, First: 1, Last: 10, Tag: lane.RowTagRange}}))

	// Once the holder commits, the waiting writer reads what it wrote and refuses its own,
	// different row instead of adding it beside the holder's.
	require.NoError(t, holder.Commit())
	require.Error(t, <-done)

	got, err := s.LaneMapRows(ctx, 77)
	require.NoError(t, err)
	require.Equal(t, []lane.MapRow{{Lane: 1, First: 1, Last: 10, Tag: lane.RowTagRange}}, got)
}

// The segment tables are written under one lock, taken before the writer reads them: on Postgres
// the segment advisory lock, on SQLite laneWriteMu. Held here while the holder records segment 1,
// the lock keeps a second writer from reading too early and recording segment 2 over the same
// positions; once the holder is done the writer sees segment 1 and refuses.
func TestLaneConversionSegmentWaitsForTheSegmentLock(t *testing.T) {
	runLaneHandoutTests(t, "segment lock", func(t *testing.T, s *SQL) {
		ctx := t.Context()

		const insertSegment1 = `INSERT INTO lane_conversion_segment (segment, first, prefix_last, last, source_tip_block_id, source_tip_hash, manifest_digest, created_at)
			VALUES (1, 100, 110, 120, 900000, $1, $2, CURRENT_TIMESTAMP)`

		seg1 := testSegment(1, 100, 110, 120)

		var (
			release func() error
			insert  func() error
		)

		if s.engine == util.Postgres {
			holder, err := s.db.BeginTx(ctx, nil)
			require.NoError(t, err)

			defer func() { _ = holder.Rollback() }()

			_, err = holder.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1, $2)`, laneSegmentLockClass, int32(0))
			require.NoError(t, err)

			insert = func() error {
				_, err := holder.ExecContext(ctx, insertSegment1, seg1.SourceTipHash[:], seg1.ManifestDigest[:])
				return err
			}
			release = holder.Commit
		} else {
			laneWriteMu.Lock()

			var unlockOnce sync.Once
			unlock := func() { unlockOnce.Do(laneWriteMu.Unlock) }
			t.Cleanup(unlock) // a failed step below must not leave the package-wide mutex held

			insert = func() error {
				_, err := s.db.ExecContext(ctx, insertSegment1, seg1.SourceTipHash[:], seg1.ManifestDigest[:])
				return err
			}
			release = func() error {
				unlock()
				return nil
			}
		}

		done := make(chan error, 1)

		go func() {
			done <- s.InsertLaneConversionSegment(ctx, testSegment(2, 115, 118, 125))
		}()

		select {
		case err := <-done:
			require.Failf(t, "the segment insert did not wait for the segment lock", "returned %v", err)
		case <-time.After(500 * time.Millisecond):
		}

		require.NoError(t, insert())
		require.NoError(t, release())
		require.Error(t, <-done, "segment 2 overlaps segment 1, which the holder recorded")

		segs, err := s.LaneConversionSegments(ctx)
		require.NoError(t, err)
		require.Equal(t, []lane.ConversionSegment{seg1}, segs)
	})
}

// A floor write takes its anchor's floor lock before it reads what is stored: on Postgres the
// floor advisory lock, on SQLite laneWriteMu. Held here while the holder stores lane 1's floor, the
// lock keeps a second writer from reading too early and storing a different floor beside it.
func TestLaneFloorsWaitForTheFloorLock(t *testing.T) {
	runLaneHandoutTests(t, "floor lock", func(t *testing.T, s *SQL) {
		ctx := t.Context()

		anchorID, _, err := s.StoreBlock(ctx, block1, "")
		require.NoError(t, err)

		const insertHeldFloor = `INSERT INTO lane_floor (lane, anchor_block_id, floor, listed, written_at) VALUES (1, $1, 10, NULL, CURRENT_TIMESTAMP)`

		var (
			release func() error
			insert  func() error
		)

		if s.engine == util.Postgres {
			holder, err := s.db.BeginTx(ctx, nil)
			require.NoError(t, err)

			defer func() { _ = holder.Rollback() }()

			_, err = holder.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1, $2)`, laneFloorLockClass, int32(laneFloorsKey))
			require.NoError(t, err)

			insert = func() error {
				_, err := holder.ExecContext(ctx, insertHeldFloor, int64(anchorID))
				return err
			}
			release = holder.Commit
		} else {
			laneWriteMu.Lock()

			var unlockOnce sync.Once
			unlock := func() { unlockOnce.Do(laneWriteMu.Unlock) }
			t.Cleanup(unlock) // a failed step below must not leave the package-wide mutex held

			insert = func() error {
				_, err := s.db.ExecContext(ctx, insertHeldFloor, int64(anchorID))
				return err
			}
			release = func() error {
				unlock()
				return nil
			}
		}

		done := make(chan error, 1)

		go func() {
			done <- s.InsertLaneFloors(ctx, uint32(anchorID), 0, []lane.Floor{{Lane: 1, Position: 20}}) //nolint:gosec // a test block ID
		}()

		select {
		case err := <-done:
			require.Failf(t, "the floor insert did not wait for the floor lock", "returned %v", err)
		case <-time.After(500 * time.Millisecond):
		}

		require.NoError(t, insert())
		require.NoError(t, release())
		require.Error(t, <-done, "lane 1 already has the holder's floor at the anchor")

		got, err := s.LaneFloor(ctx, 1, uint32(anchorID)) //nolint:gosec // a test block ID
		require.NoError(t, err)
		require.NotNil(t, got)
		require.Equal(t, uint64(10), got.Position)
	})
}

// On Postgres hole_data is stored out of line with no compression attempt, on a new database and
// on one whose lane_map an earlier build created with the default storage.
func TestLaneMapHoleDataIsStoredExternal(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	if testing.Short() {
		t.Skip("skipping postgres-backed test in -short mode")
	}

	dbURL, db := newSchemaTestDB(t)

	s, err := New(ulogger.TestLogger{}, dbURL, test.CreateBaseTestSettings(t))
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	storage := func() string {
		var st string
		require.NoError(t, db.QueryRow(`SELECT attstorage::text FROM pg_attribute WHERE attrelid = 'lane_map'::regclass AND attname = 'hole_data'`).Scan(&st))

		return st
	}

	require.Equal(t, "e", storage(), "a new lane_map")

	_, err = db.Exec(`ALTER TABLE lane_map ALTER COLUMN hole_data SET STORAGE EXTENDED`)
	require.NoError(t, err)
	require.Equal(t, "x", storage())

	require.NoError(t, createPostgresSchema(ulogger.TestLogger{}, db, true))
	require.Equal(t, "e", storage(), "an earlier build's lane_map")
}

// The storage setting is a performance setting and never stops startup. A session holding
// lane_map makes startup wait at most laneMapStorageLockTimeout, then start with the default
// storage; a role that does not own lane_map starts too.
func TestLaneMapHoleDataStorageNeverBlocksStartup(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	if testing.Short() {
		t.Skip("skipping postgres-backed test in -short mode")
	}

	dbURL, db := newSchemaTestDB(t)

	s, err := New(ulogger.TestLogger{}, dbURL, test.CreateBaseTestSettings(t))
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	storage := func() string {
		var st string
		require.NoError(t, db.QueryRow(`SELECT attstorage::text FROM pg_attribute WHERE attrelid = 'lane_map'::regclass AND attname = 'hole_data'`).Scan(&st))

		return st
	}

	_, err = db.Exec(`ALTER TABLE lane_map ALTER COLUMN hole_data SET STORAGE EXTENDED`)
	require.NoError(t, err)

	holder, err := db.Begin()
	require.NoError(t, err)

	_, err = holder.Exec(`LOCK TABLE lane_map IN ACCESS EXCLUSIVE MODE`)
	require.NoError(t, err)

	// The wait is the 2s the godoc and the PR state. The storage step alone is timed, so the
	// bound is tight: a raised timeout fails here even where startup as a whole stays quick.
	require.Equal(t, 2*time.Second, laneMapStorageLockTimeout)

	started := time.Now()
	setLaneMapHoleDataStorage(ulogger.TestLogger{}, db)
	waited := time.Since(started)
	require.GreaterOrEqual(t, waited, laneMapStorageLockTimeout-100*time.Millisecond, "it waits for the lock, up to the timeout")
	require.Less(t, waited, laneMapStorageLockTimeout+time.Second, "then gives up, not waiting for the holder")

	started = time.Now()
	require.NoError(t, createPostgresSchema(ulogger.TestLogger{}, db, true), "a held lane_map lock does not fail startup")
	require.Less(t, time.Since(started), laneMapStorageLockTimeout+10*time.Second, "startup waits about the lock timeout, not for the holder")
	require.NoError(t, holder.Rollback())
	require.Equal(t, "x", storage(), "the default storage stays while the lock was held")

	// A role that does not own lane_map, on a schema its owner created with the default storage.
	role := testRoleName("lane_storage_node", dbURL)
	for _, stmt := range []string{
		"CREATE ROLE " + role + " LOGIN PASSWORD '" + role + "'",
		`REVOKE CREATE ON SCHEMA public FROM PUBLIC`,
		"GRANT USAGE ON SCHEMA public TO " + role,
		"GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO " + role,
	} {
		_, err = db.Exec(stmt)
		require.NoError(t, err, stmt)
	}

	nodeURL := *dbURL
	nodeURL.User = url.UserPassword(role, role)

	nodeDB, err := usql.Open("postgres", nodeURL.String())
	require.NoError(t, err)
	t.Cleanup(func() { _ = nodeDB.Close() })

	require.NoError(t, createPostgresSchema(ulogger.TestLogger{}, nodeDB, true), "a non-owner starts with the default storage")
	require.Equal(t, "x", storage())

	// The owner's next start applies it.
	require.NoError(t, createPostgresSchema(ulogger.TestLogger{}, db, true))
	require.Equal(t, "e", storage())

	// Once the storage is set, a start runs no DDL on lane_map: the catalog check returns first, so
	// a session holding lane_map costs it nothing. The ALTER would take its lock before looking at
	// the current value, and wait out the whole timeout here.
	held, err := db.Begin()
	require.NoError(t, err)

	_, err = held.Exec(`LOCK TABLE lane_map IN ACCESS EXCLUSIVE MODE`)
	require.NoError(t, err)

	started = time.Now()
	setLaneMapHoleDataStorage(ulogger.TestLogger{}, db)
	require.Less(t, time.Since(started), 500*time.Millisecond, "a current schema does not wait for the lane_map lock")
	require.NoError(t, held.Rollback())
	require.Equal(t, "e", storage())
}

// The literal lock_timeout statement names the same wait as laneMapStorageLockTimeout.
func TestLaneMapStorageLockTimeoutSQLMatchesTheConstant(t *testing.T) {
	require.Equal(t, fmt.Sprintf("SET LOCAL lock_timeout = '%dms'", laneMapStorageLockTimeout.Milliseconds()), laneMapStorageLockTimeoutSQL)
}

// blockLaneRows is a block's rows: lane 7 taken whole from 1 to 90,000 and lane 200 with holes.
func blockLaneRows(t *testing.T) []lane.MapRow {
	t.Helper()

	full := roaring64.New()
	full.AddRange(1, 90_001)

	lane7, err := lane.BuildMapRows(7, full)
	require.NoError(t, err)

	return append(lane7, holedRows(t, 200, 5_000, 5_001, 5_003, 7_000)...)
}

func requireRowsOf(t *testing.T, s *SQL, blockID uint64, want []lane.MapRow) {
	t.Helper()

	got, err := s.LaneMapRows(context.Background(), uint32(blockID)) //nolint:gosec // a test block ID
	require.NoError(t, err)
	require.Len(t, got, len(want))

	for i := range want {
		same, err := lane.SameRow(want[i], got[i])
		require.NoError(t, err)
		require.True(t, same, "row %d", i)
	}
}

// DeleteBlock, which the rewind tool uses, removes the block and leaves its lane map rows.
func TestDeleteBlockLeavesItsLaneMapRows(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	runLaneHandoutTests(t, "delete", func(t *testing.T, s *SQL) {
		ctx := t.Context()
		rows := blockLaneRows(t)

		id1, _, err := s.StoreBlock(ctx, block1, "")
		require.NoError(t, err)
		require.NoError(t, s.InsertLaneMapRows(ctx, uint32(id1), rows)) //nolint:gosec // a test block ID

		require.NoError(t, s.DeleteBlock(ctx, block1.Hash()))

		stored, err := s.GetBlockExists(ctx, block1.Hash())
		require.NoError(t, err)
		require.False(t, stored)

		requireRowsOf(t, s, id1, rows)
	})
}

// listedOf is a floor's Listed bytes for positions.
func listedOf(t *testing.T, positions ...uint64) []byte {
	t.Helper()

	listed, err := lane.EncodeListed(roaring64.BitmapOf(positions...))
	require.NoError(t, err)

	return listed
}

// A late row insert deletes its lanes' floors at or above the block and bumps the count, so floors
// computed before it are refused; a failed delete or an unreadable count leaves no rows, delete or count.
func TestLaneMapRowsBelowAFloorDeleteTheFloorsAboveThem(t *testing.T) {
	// Not parallel: a case holds laneWriteMu, which every SQLite store in the package shares, for 500 ms.

	for _, tc := range []struct {
		name         string
		failDelete   bool
		corruptCount bool
		// waitsForLock holds the floor lock while the late insert runs.
		waitsForLock bool
	}{
		{name: "late rows"},
		{name: "late rows wait for the floor lock", waitsForLock: true},
		{name: "late rows, delete fails", failDelete: true},
		{name: "late rows, count corrupt", corruptCount: true},
	} {
		runLaneHandoutTests(t, tc.name, func(t *testing.T, s *SQL) {
			ctx := t.Context()

			chain, id := floorTestChain(t, s)
			s.lateRowDepth, s.laneFloorKeep = 100, 200

			// Lane 7 has floors at heights 2, 3 and 50, lane 9 one at 50.
			for _, h := range []int{2, 3, 50} {
				require.NoError(t, s.InsertLaneFloors(ctx, id(h), 0, []lane.Floor{{Lane: 7, Position: 100}}))
			}

			require.NoError(t, s.InsertLaneFloors(ctx, id(50), 0, []lane.Floor{{Lane: 9, Position: 100}}))

			if tc.failDelete {
				refuseLaneFloorDeletes(t, s)
			}

			// Block 3 is 100 below block 103, the late-row depth, so its lane 7 rows are late.
			rows := holedRows(t, 7, 5, 9)

			if tc.corruptCount {
				require.NoError(t, s.SetState(ctx, laneLateRowsKey, []byte{1, 2, 3}))
				require.Error(t, s.InsertLaneMapRows(ctx, id(3), rows), "a late insert that cannot read the count fails")
				requireRowsOf(t, s, uint64(id(3)), nil)
				require.Equal(t, 3, countRows(t, s, `SELECT count(*) FROM lane_floor WHERE lane = 7`))

				_, err := s.LaneLateRows(ctx)
				require.Error(t, err)
				require.Error(t, s.InsertLaneFloors(ctx, id(60), 0, []lane.Floor{{Lane: 7, Position: 200}}), "no floor goes in against a count it cannot read")

				return
			}

			// A late insert of no rows changes nothing.
			require.NoError(t, s.InsertLaneMapRows(ctx, id(2), nil))

			var err error

			if tc.waitsForLock {
				release := holdFloorLock(t, s)
				done := make(chan error, 1)

				go func() { done <- s.InsertLaneMapRows(ctx, id(3), rows) }()

				select {
				case err = <-done:
					require.Failf(t, "the late insert did not wait for the floor lock", "returned %v", err)
				case <-time.After(500 * time.Millisecond):
				}

				release()

				err = <-done
			} else {
				err = s.InsertLaneMapRows(ctx, id(3), rows)
			}

			late, countErr := s.LaneLateRows(ctx)
			require.NoError(t, countErr)

			lane7 := countRows(t, s, `SELECT count(*) FROM lane_floor WHERE lane = 7`)

			if tc.failDelete {
				require.ErrorIs(t, err, errors.ErrStorageError, "a lock conflict outside RetryTx still comes back as a storage error")
				require.Error(t, s.InsertLaneMapRows(ctx, id(3), rows), "the retry fails while the delete still fails")
				requireRowsOf(t, s, uint64(id(3)), nil)
				require.Equal(t, 3, lane7, "a failed delete leaves every floor")
				require.Zero(t, late, "a failed delete leaves the count")

				return
			}

			require.NoError(t, err)
			requireRowsOf(t, s, uint64(id(3)), rows)
			require.Equal(t, 1, lane7, "lane 7's floors at heights 3 and 50 go")
			require.Equal(t, 1, countRows(t, s, `SELECT count(*) FROM lane_floor WHERE lane = 9`), "lane 9's floor stays: the rows take nothing in lane 9")
			require.Equal(t, uint64(1), late)

			kept, err := s.LaneFloor(ctx, 7, id(2))
			require.NoError(t, err)
			require.NotNil(t, kept, "the floor below the block stays")

			// Floors computed before the late insert are refused; computed after, they go in.
			require.Error(t, s.InsertLaneFloors(ctx, id(60), 0, []lane.Floor{{Lane: 7, Position: 200}}))
			require.Zero(t, countRows(t, s, `SELECT count(*) FROM lane_floor WHERE anchor_block_id = $1`, int64(id(60))))
			require.NoError(t, s.InsertLaneFloors(ctx, id(60), 1, []lane.Floor{{Lane: 7, Position: 200}}))

			// A fork block at height 69 is not under the floor anchored on main block 70: it is not late.
			fork := makeMTPTestBlock(t, 69, chain[68].Hash(), 1_700_000_069)
			forkID, _, err := s.StoreBlock(ctx, fork, "")
			require.NoError(t, err)
			require.NoError(t, s.InsertLaneFloors(ctx, id(70), 1, []lane.Floor{{Lane: 7, Position: 210}}))
			require.NoError(t, s.InsertLaneMapRows(ctx, uint32(forkID), holedRows(t, 7, 900))) //nolint:gosec // a test block ID
			require.Equal(t, 3, countRows(t, s, `SELECT count(*) FROM lane_floor WHERE lane = 7`))

			late, err = s.LaneLateRows(ctx)
			require.NoError(t, err)
			require.Equal(t, uint64(1), late)

			// Block 4 is 99 below the top, one short of the late-row depth, but the floors at 60 and 70
			// are anchored above it on its chain, as a floor stored at a lower retention or before a
			// rewind is: its rows are late, those floors go and the count moves.
			require.NoError(t, s.InsertLaneMapRows(ctx, id(4), holedRows(t, 7, 300)))
			require.Equal(t, 1, countRows(t, s, `SELECT count(*) FROM lane_floor WHERE lane = 7`))

			late, err = s.LaneLateRows(ctx)
			require.NoError(t, err)
			require.Equal(t, uint64(2), late)

			// Block 61 is 42 below the top with no floor at or above it: not late, nothing counts.
			require.NoError(t, s.InsertLaneMapRows(ctx, id(61), holedRows(t, 7, 400)))

			late, err = s.LaneLateRows(ctx)
			require.NoError(t, err)
			require.Equal(t, uint64(2), late)

			// A floor anchored on block 72 itself makes block 72's rows late.
			require.NoError(t, s.InsertLaneFloors(ctx, id(72), 2, []lane.Floor{{Lane: 7, Position: 700}}))
			require.NoError(t, s.InsertLaneMapRows(ctx, id(72), holedRows(t, 7, 800)))
			require.Equal(t, 1, countRows(t, s, `SELECT count(*) FROM lane_floor WHERE lane = 7`))

			late, err = s.LaneLateRows(ctx)
			require.NoError(t, err)
			require.Equal(t, uint64(3), late)

			// At a late-row depth of 50, block 62, 41 below the top, is not late; block 53, exactly 50
			// below, is, with no floor above it.
			s.lateRowDepth = 50
			require.NoError(t, s.InsertLaneMapRows(ctx, id(62), holedRows(t, 7, 500)))
			require.NoError(t, s.InsertLaneMapRows(ctx, id(53), holedRows(t, 7, 600)))

			late, err = s.LaneLateRows(ctx)
			require.NoError(t, err)
			require.Equal(t, uint64(4), late)
		})
	}
}

// AddLaneMapPositions unions positions into one lane of a block's rows, leaving its other lanes, and
// a late addition deletes the lane's floors above it as a late insert does.
func TestAddLaneMapPositions(t *testing.T) {
	runLaneHandoutTests(t, "add positions", func(t *testing.T, s *SQL) {
		ctx := t.Context()

		_, id := floorTestChain(t, s)
		block := id(3)

		lane3 := holedRows(t, 3, 1, 2, 3, 4, 5)
		require.NoError(t, s.InsertLaneMapRows(ctx, block, append(holedRows(t, 8, 1, 2, 3, 6, 7, 8, 9, 10), lane3...)))
		// The rows above went in late, so floors computed now carry the late-rows count 1.
		require.NoError(t, s.InsertLaneFloors(ctx, id(50), 1, []lane.Floor{{Lane: 8, Position: 100}, {Lane: 9, Position: 100}}))

		before, after, err := s.AddLaneMapPositions(ctx, block, 8, roaring64.BitmapOf(4, 5, 20))
		require.NoError(t, err)
		require.Equal(t, [2]uint64{8, 11}, [2]uint64{before, after})
		requireRowsOf(t, s, uint64(block), append(holedRows(t, 3, 1, 2, 3, 4, 5), holedRows(t, 8, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 20)...))
		require.Zero(t, countRows(t, s, `SELECT count(*) FROM lane_floor WHERE lane = 8`), "block 3 is late, so lane 8's floor above it goes")
		require.Equal(t, 1, countRows(t, s, `SELECT count(*) FROM lane_floor WHERE lane = 9`), "a lane the addition takes nothing in keeps its floor")

		// Positions the rows already list write nothing, so a floor of that lane computed since stays.
		require.NoError(t, s.InsertLaneFloors(ctx, id(51), 2, []lane.Floor{{Lane: 8, Position: 100}}))
		before, after, err = s.AddLaneMapPositions(ctx, block, 8, roaring64.BitmapOf(4, 20))
		require.NoError(t, err)
		require.Equal(t, [2]uint64{11, 11}, [2]uint64{before, after})
		require.Equal(t, 1, countRows(t, s, `SELECT count(*) FROM lane_floor WHERE lane = 8`), "an addition that writes nothing keeps the lane's floor")

		// No positions, a value no row can list, and a cancelled context are refused, writing nothing.
		_, _, err = s.AddLaneMapPositions(ctx, block, 8, roaring64.New())
		require.ErrorContains(t, err, "no positions to add")
		_, _, err = s.AddLaneMapPositions(ctx, block, 8, roaring64.BitmapOf(0))
		require.Error(t, err)

		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		_, _, err = s.AddLaneMapPositions(cancelled, block, 8, roaring64.BitmapOf(30))
		require.Error(t, err)
		requireRowsOf(t, s, uint64(block), append(holedRows(t, 3, 1, 2, 3, 4, 5), holedRows(t, 8, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 20)...))

		// A lane, or a block, with no rows yet.
		before, after, err = s.AddLaneMapPositions(ctx, block, lane.BackfillLane, roaring64.BitmapOf(2, 3, 4))
		require.NoError(t, err)
		require.Equal(t, [2]uint64{0, 3}, [2]uint64{before, after})

		_, after, err = s.AddLaneMapPositions(ctx, id(80), lane.CoinbaseLane, roaring64.BitmapOf(uint64(id(80))))
		require.NoError(t, err)
		require.Equal(t, uint64(1), after)
		requireRowsOf(t, s, uint64(id(80)), holedRows(t, lane.CoinbaseLane, uint64(id(80))))
	})
}

// floorTestChain stores a chain of 103 blocks and returns it, with the block ID at each height.
func floorTestChain(t *testing.T, s *SQL) ([]*model.Block, func(height int) uint32) {
	t.Helper()

	ctx := t.Context()
	chain := mtpTestChain(t, ctx, s, 103)
	// A side block at height 1, stored first, makes every main-chain block's ID differ from its height.
	requireStored(t, ctx, s, makeMTPTestBlock(t, 1, chain[1].Header.HashPrevBlock, 1_500_000_001))
	requireStored(t, ctx, s, chain[1:]...)

	return chain, func(height int) uint32 {
		_, meta, err := s.GetBlockHeader(ctx, chain[height].Hash())
		require.NoError(t, err)

		return meta.ID
	}
}

// A role without DELETE on lane_floor gets an error naming that grant from both floor deletes: the
// floor insert's delete of old floors and a late map-row insert's delete.
func TestLaneFloorDeletesNameTheGrantTheRoleLacks(t *testing.T) {
	owner, s := storeWithoutDelete(t, "floor_no_delete")
	ctx := t.Context()
	_, id := floorTestChain(t, s)

	require.ErrorContains(t, s.InsertLaneFloors(ctx, id(50), 0, []lane.Floor{{Lane: 7, Position: 100}}), "needs DELETE on lane_floor")

	require.NoError(t, owner.InsertLaneFloors(ctx, id(50), 0, []lane.Floor{{Lane: 7, Position: 100}}))
	require.ErrorContains(t, s.InsertLaneMapRows(ctx, id(3), holedRows(t, 7, 5, 9)), "needs DELETE on lane_floor")
}

// holdFloorLock takes the floor lock as a floor write does, on Postgres the floor advisory lock and on
// SQLite laneWriteMu, and returns its release.
func holdFloorLock(t *testing.T, s *SQL) func() {
	t.Helper()

	if s.engine != util.Postgres {
		laneWriteMu.Lock()

		var once sync.Once
		release := func() { once.Do(laneWriteMu.Unlock) }
		t.Cleanup(release)

		return release
	}

	holder, err := s.db.BeginTx(t.Context(), nil)
	require.NoError(t, err)

	t.Cleanup(func() { _ = holder.Rollback() })

	_, err = holder.ExecContext(t.Context(), `SELECT pg_advisory_xact_lock($1, $2)`, laneFloorLockClass, int32(laneFloorsKey))
	require.NoError(t, err)

	return func() { require.NoError(t, holder.Commit()) }
}

// A floor insert deletes its lanes' floors more than laneFloorKeep blocks below it and leaves other
// lanes' alone, so a lane whose floor could not be made keeps its last one. Keep is twice the lane
// depth, and the store's late-row depth is settings.LaneLateRowDepth.
func TestLaneFloorInsertDeletesOldFloors(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	for _, c := range lanetest.DepthCases {
		require.Equal(t, 2*c.Want, laneFloorKeepBlocks(c.Settings()), c.Name)

		s, err := New(ulogger.TestLogger{}, storeURL, c.Apply(test.CreateBaseTestSettings(t)))
		require.NoError(t, err, c.Name)
		require.Equal(t, [2]uint32{c.Late, 2 * c.Want}, [2]uint32{s.lateRowDepth, s.laneFloorKeep}, c.Name)
		require.NoError(t, s.Close(t.Context()))
	}

	runLaneHandoutTests(t, "old floors", func(t *testing.T, s *SQL) {
		ctx := t.Context()

		chain, id := floorTestChain(t, s)

		anchors := func(laneNum uint8) []uint32 {
			got, err := s.LaneFloorAnchors(ctx, 0)
			require.NoError(t, err)

			var heights []uint32

			for _, a := range got {
				if a.Lane == laneNum {
					heights = append(heights, a.AnchorHeight)
				}
			}

			return heights
		}

		// Positions differ from anchor heights, so a delete that compared them would fail.
		s.laneFloorKeep = 50

		for _, h := range []int{10, 49, 50} {
			require.NoError(t, s.InsertLaneFloors(ctx, id(h), 0, []lane.Floor{{Lane: 7, Position: uint64(h)*1_000 + 7}}))
		}

		require.NoError(t, s.InsertLaneFloors(ctx, id(10), 0, []lane.Floor{{Lane: 9, Position: 5}}))
		require.Equal(t, []uint32{50, 49, 10}, anchors(7), "nothing is 50 below a floor yet")

		// No floor in the 50 blocks below 103, so each lane's newest is read on its own.
		newest, err := s.NewestLaneFloors(ctx, 103)
		require.NoError(t, err)
		require.Len(t, newest, 2)
		require.Equal(t, [2]uint32{50, 10}, [2]uint32{newest[0].AnchorHeight, newest[1].AnchorHeight}, "lanes 7 and 9")

		// Lane 7's floor at 100 keeps its floors at 50 and above; lane 9 had no new floor.
		require.NoError(t, s.InsertLaneFloors(ctx, id(100), 0, []lane.Floor{{Lane: 7, Position: 100_007}}))
		require.Equal(t, []uint32{100, 50}, anchors(7))
		require.Equal(t, []uint32{10}, anchors(9))

		// Both lanes' floors at 103: lane 9's floor at 10 goes too.
		id103 := id(103)
		require.NoError(t, s.InsertLaneFloors(ctx, id103, 0, []lane.Floor{{Lane: 7, Position: 103_007}, {Lane: 9, Position: 9}}))
		require.Equal(t, []uint32{103, 100}, anchors(7))
		require.Equal(t, []uint32{103}, anchors(9))

		// A floor whose anchor block the rewind tool deleted is deleted with the next floor.
		require.NoError(t, s.DeleteBlock(ctx, chain[103].Hash()))
		require.Equal(t, 2, countRows(t, s, `SELECT count(*) FROM lane_floor WHERE anchor_block_id = $1`, int64(id103)))
		require.NoError(t, s.InsertLaneFloors(ctx, id(102), 0, []lane.Floor{{Lane: 7, Position: 102_007}}))
		require.Equal(t, 0, countRows(t, s, `SELECT count(*) FROM lane_floor WHERE anchor_block_id = $1 AND lane = 7`, int64(id103)))
		require.Equal(t, []uint32{102, 100}, anchors(7))
	})
}

// The floors at the last block before Genesis and before Chronicle are kept however old they are.
// A late row under one, or its anchor block gone, still deletes it.
func TestLaneFloorsAtEraHeightsAreKept(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	runLaneHandoutTests(t, "era floors", func(t *testing.T, s *SQL) {
		ctx := t.Context()

		chain, id := floorTestChain(t, s)

		params := *s.chainParams
		params.GenesisActivationHeight, params.ChronicleActivationHeight = 11, 13
		s.chainParams = &params
		s.lateRowDepth, s.laneFloorKeep = 100, 50

		anchors := func() []uint32 {
			got, err := s.LaneFloorAnchors(ctx, 0)
			require.NoError(t, err)

			heights := make([]uint32, 0, len(got))

			for _, a := range got {
				heights = append(heights, a.AnchorHeight)
			}

			return heights
		}

		insert := func(height int) {
			t.Helper()
			require.NoError(t, s.InsertLaneFloors(ctx, id(height), 0, []lane.Floor{{Lane: 7, Position: 100}}))
		}

		for _, h := range []int{9, 10, 11, 12, 100} {
			insert(h)
		}

		require.Equal(t, []uint32{100, 12, 10}, anchors(), "9 and 11 go with age, the era floors at 10 and 12 stay")

		// With the Chronicle era at 103 instead, the floor at 12 goes with age. Height 103's block goes,
		// and its floor with it, era height or not.
		params.ChronicleActivationHeight = 104
		insert(103)
		require.NoError(t, s.DeleteBlock(ctx, chain[103].Hash()))
		insert(102)
		require.Equal(t, []uint32{102, 100, 10}, anchors())
		require.Equal(t, 3, countRows(t, s, `SELECT count(*) FROM lane_floor`), "no row is left for the deleted block")

		// A late row under the era floor makes it wrong, so it goes.
		require.NoError(t, s.InsertLaneMapRows(ctx, id(2), holedRows(t, 7, 5, 9)))
		require.Empty(t, anchors())
	})
}

// refuseLaneFloorDeletes makes every delete from lane_floor fail, as a kill between a row insert
// and its floor delete would stop it.
func refuseLaneFloorDeletes(t *testing.T, s *SQL) {
	t.Helper()

	if s.engine == util.Postgres {
		_, err := s.db.Exec(`CREATE FUNCTION refuse_lane_floor_delete() RETURNS trigger AS 'BEGIN RAISE EXCEPTION ''killed before the floor delete'' USING ERRCODE = ''deadlock_detected''; END' LANGUAGE plpgsql`)
		require.NoError(t, err)

		_, err = s.db.Exec(`CREATE TRIGGER refuse_lane_floor_delete BEFORE DELETE ON lane_floor FOR EACH ROW EXECUTE FUNCTION refuse_lane_floor_delete()`)
		require.NoError(t, err)

		return
	}

	_, err := s.db.Exec(`CREATE TRIGGER refuse_lane_floor_delete BEFORE DELETE ON lane_floor BEGIN SELECT RAISE(ABORT, 'killed before the floor delete'); END`)
	require.NoError(t, err)
}

// A lock conflict inside the floor insert's transaction is retried, since it reaches RetryTx as the
// driver's own error with its code. Postgres only: there a trigger can raise one.
func TestLaneFloorInsertRetriesALockConflict(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	runLaneHandoutTests(t, "conflict", func(t *testing.T, s *SQL) {
		if s.engine != util.Postgres {
			t.Skip("a SQLite trigger cannot raise a lock conflict")
		}

		ctx := t.Context()
		_, id := floorTestChain(t, s)

		// Retries are off on Postgres unless postgres_retryEnabled is set.
		s.db.SetRetryConfig(usql.RetryConfig{MaxAttempts: 3, BaseDelay: time.Millisecond, Enabled: true})

		for _, q := range []string{
			`CREATE SEQUENCE lane_floor_conflicts`,
			`CREATE FUNCTION conflict_once() RETURNS trigger AS 'BEGIN IF nextval(''lane_floor_conflicts'') = 1 THEN RAISE EXCEPTION ''injected conflict'' USING ERRCODE = ''deadlock_detected''; END IF; RETURN NULL; END' LANGUAGE plpgsql`,
			`CREATE TRIGGER conflict_once BEFORE INSERT ON lane_floor FOR EACH STATEMENT EXECUTE FUNCTION conflict_once()`,
		} {
			_, err := s.db.ExecContext(ctx, q)
			require.NoError(t, err, q)
		}

		require.NoError(t, s.InsertLaneFloors(ctx, id(50), 0, []lane.Floor{{Lane: 7, Position: 100}}))
		require.Equal(t, 2, countRows(t, s, `SELECT last_value FROM lane_floor_conflicts`), "one conflict, then the insert")
		require.Equal(t, 1, countRows(t, s, `SELECT count(*) FROM lane_floor WHERE lane = 7`))
	})
}

// Floors are insert-only by lane and anchor. They are listed without their lists, by lane and newest
// anchor first, and each reads alone with its list. A retry that says the same thing writes nothing,
// one that differs writes nothing at all, and a retry may add a lane.
func TestLaneFloorsInsertAndRead(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	runLaneHandoutTests(t, "floors", func(t *testing.T, s *SQL) {
		ctx := t.Context()

		id1, _, err := s.StoreBlock(ctx, block1, "")
		require.NoError(t, err)
		id2, _, err := s.StoreBlock(ctx, block2, "")
		require.NoError(t, err)

		anchor1, anchor2 := uint32(id1), uint32(id2) //nolint:gosec // test block IDs

		// Lane 7's floor at block 1 is 200,000,000 with 1,200 and 88,001 listed; lane 200, top bit
		// set, has nothing listed.
		lane7 := lane.Floor{Lane: 7, Position: 200_000_000, Listed: listedOf(t, 1_200, 88_001)}
		lane200 := lane.Floor{Lane: 200, Position: 5_000}
		require.NoError(t, s.InsertLaneFloors(ctx, anchor1, 0, []lane.Floor{lane7, lane200}))

		// Retries: the same floors write nothing, a differing one fails and adds no other lane.
		require.NoError(t, s.InsertLaneFloors(ctx, anchor1, 0, []lane.Floor{lane200, lane7}))
		require.Error(t, s.InsertLaneFloors(ctx, anchor1, 0, []lane.Floor{{Lane: 9, Position: 10}, {Lane: 7, Position: 200_000_000, Listed: listedOf(t, 1_200)}}))
		require.Equal(t, 0, countRows(t, s, `SELECT count(*) FROM lane_floor WHERE anchor_block_id = $1 AND lane = 9`, int64(anchor1)), "a failed floor batch leaves lane 9 unwritten")
		require.Error(t, s.InsertLaneFloors(ctx, anchor1, 0, []lane.Floor{{Lane: 200, Position: 5_001}}))

		// A later call adds a lane at the same anchor, and block 2 anchors a newer lane 7 floor.
		require.NoError(t, s.InsertLaneFloors(ctx, anchor1, 0, []lane.Floor{lane7, {Lane: 9, Position: 10}}))
		newer := lane.Floor{Lane: 7, Position: 210_000_000, Listed: listedOf(t, 1_200)}
		require.NoError(t, s.InsertLaneFloors(ctx, anchor2, 0, []lane.Floor{newer}))
		require.NoError(t, s.InsertLaneFloors(ctx, anchor2, 0, nil), "no floor writes nothing")

		anchors, err := s.LaneFloorAnchors(ctx, 0)
		require.NoError(t, err)
		require.Equal(t, []lane.FloorAnchor{
			{Lane: 7, AnchorBlockID: anchor2, AnchorHeight: 2, AnchorHash: *block2.Hash()},
			{Lane: 7, AnchorBlockID: anchor1, AnchorHeight: 1, AnchorHash: *block1.Hash()},
			{Lane: 9, AnchorBlockID: anchor1, AnchorHeight: 1, AnchorHash: *block1.Hash()},
			{Lane: 200, AnchorBlockID: anchor1, AnchorHeight: 1, AnchorHash: *block1.Hash()},
		}, anchors)

		for _, want := range []lane.StoredFloor{
			{Floor: newer, AnchorBlockID: anchor2, AnchorHeight: 2, AnchorHash: *block2.Hash()},
			{Floor: lane7, AnchorBlockID: anchor1, AnchorHeight: 1, AnchorHash: *block1.Hash()},
			{Floor: lane200, AnchorBlockID: anchor1, AnchorHeight: 1, AnchorHash: *block1.Hash()},
		} {
			got, err := s.LaneFloor(ctx, want.Lane, want.AnchorBlockID)
			require.NoError(t, err)
			require.Equal(t, &want, got)
		}

		none, err := s.LaneFloor(ctx, 200, anchor2)
		require.NoError(t, err)
		require.Nil(t, none, "lane 200 has no floor at block 2")

		anchors, err = s.LaneFloorAnchors(ctx, 2)
		require.NoError(t, err)
		require.Equal(t, []lane.FloorAnchor{{Lane: 7, AnchorBlockID: anchor2, AnchorHeight: 2, AnchorHash: *block2.Hash()}}, anchors, "only anchors at the height or above")

		// Each lane's newest floor below a height. Lane 11's only floor is at block 2, and the fork
		// block at height 2, stored after block 2, holds a lane 7 floor that wins the tie by its ID.
		at1 := func(f lane.Floor) lane.StoredFloor {
			return lane.StoredFloor{Floor: f, AnchorBlockID: anchor1, AnchorHeight: 1, AnchorHash: *block1.Hash()}
		}
		lane11 := lane.Floor{Lane: 11, Position: 3}

		// Lane 11's floor, written while the read runs, is in none of its reads.
		written, started := make(chan error, 1), make(chan struct{})
		s.newestFloorsReadHook = func() {
			go func() {
				close(started)
				written <- s.InsertLaneFloors(ctx, anchor2, 0, []lane.Floor{lane11})
			}()
			<-started

			if s.engine == util.Postgres { // it commits while the read's snapshot stays as it was
				require.NoError(t, <-written)
				written <- nil

				return
			}

			select { // on SQLite it waits for the read's lock
			case err := <-written:
				require.Failf(t, "the floor insert did not wait for the read", "err %v", err)
			case <-time.After(500 * time.Millisecond):
			}
		}
		newest, err := s.NewestLaneFloors(ctx, 3)
		s.newestFloorsReadHook = nil
		require.NoError(t, err)
		require.NoError(t, <-written)
		require.Equal(t, []lane.StoredFloor{
			{Floor: newer, AnchorBlockID: anchor2, AnchorHeight: 2, AnchorHash: *block2.Hash()},
			at1(lane.Floor{Lane: 9, Position: 10}), at1(lane200),
		}, newest)

		idAlt, _, err := s.StoreBlock(ctx, blockAlternative2, "")
		require.NoError(t, err)
		forkFloor := lane.Floor{Lane: 7, Position: 220_000_000}
		require.NoError(t, s.InsertLaneFloors(ctx, uint32(idAlt), 0, []lane.Floor{forkFloor})) //nolint:gosec // a test block ID

		newest, err = s.NewestLaneFloors(ctx, 3)
		require.NoError(t, err)
		require.Equal(t, []lane.StoredFloor{
			{Floor: forkFloor, AnchorBlockID: uint32(idAlt), AnchorHeight: 2, AnchorHash: *blockAlternative2.Hash()}, //nolint:gosec // a test block ID
			at1(lane.Floor{Lane: 9, Position: 10}),
			{Floor: lane11, AnchorBlockID: anchor2, AnchorHeight: 2, AnchorHash: *block2.Hash()},
			at1(lane200),
		}, newest)

		newest, err = s.NewestLaneFloors(ctx, 2)
		require.NoError(t, err)
		require.Equal(t, []lane.StoredFloor{at1(lane7), at1(lane.Floor{Lane: 9, Position: 10}), at1(lane200)}, newest, "lane 11's floor at height 2 is not below 2")

		newest, err = s.NewestLaneFloors(ctx, 1)
		require.NoError(t, err)
		require.Empty(t, newest)

		// An empty floor is no floor. Lanes 30 and 31 have one above their floor at block 1, 31's on
		// block 2's sibling with the higher ID; lanes 0 and 32 have only empty floors. Lanes 33 and 34
		// list nothing at position 2, so they are floors.
		require.NoError(t, s.InsertLaneFloors(ctx, anchor1, 0, []lane.Floor{{Lane: 30, Position: 5}, {Lane: 31, Position: 6}, {Lane: 33, Position: 2}}))
		require.NoError(t, s.InsertLaneFloors(ctx, anchor2, 0, []lane.Floor{lane.EmptyFloor(0), lane.EmptyFloor(30), lane.EmptyFloor(32), {Lane: 34, Position: 2}}))
		require.NoError(t, s.InsertLaneFloors(ctx, uint32(idAlt), 0, []lane.Floor{lane.EmptyFloor(31)})) //nolint:gosec // a test block ID

		newest, err = s.NewestLaneFloors(ctx, 3)
		require.NoError(t, err)
		require.Equal(t, []lane.StoredFloor{
			{Floor: forkFloor, AnchorBlockID: uint32(idAlt), AnchorHeight: 2, AnchorHash: *blockAlternative2.Hash()}, //nolint:gosec // a test block ID
			at1(lane.Floor{Lane: 9, Position: 10}),
			{Floor: lane11, AnchorBlockID: anchor2, AnchorHeight: 2, AnchorHash: *block2.Hash()},
			at1(lane.Floor{Lane: 30, Position: 5}),
			at1(lane.Floor{Lane: 31, Position: 6}),
			at1(lane.Floor{Lane: 33, Position: 2}),
			{Floor: lane.Floor{Lane: 34, Position: 2}, AnchorBlockID: anchor2, AnchorHeight: 2, AnchorHash: *block2.Hash()},
			at1(lane200),
		}, newest)

		// Lanes with only empty floors are not listed, so they are not read one by one.
		lanes, err := storedFloorLanes(ctx, s.db)
		require.NoError(t, err)
		require.Equal(t, []uint8{7, 9, 11, 30, 31, 33, 34, 200}, lanes)

		require.NoError(t, s.DeleteBlock(ctx, blockAlternative2.Hash()))

		// A floor whose anchor block the rewind tool deleted is neither listed nor read.
		require.NoError(t, s.DeleteBlock(ctx, block2.Hash()))

		anchors, err = s.LaneFloorAnchors(ctx, 2)
		require.NoError(t, err)
		require.Empty(t, anchors)

		none, err = s.LaneFloor(ctx, 7, anchor2)
		require.NoError(t, err)
		require.Nil(t, none)

		newest, err = s.NewestLaneFloors(ctx, 3)
		require.NoError(t, err)
		require.Equal(t, at1(lane7), newest[0], "lane 7's newest floor is block 1's again")
	})
}

// A floor that does not check is refused before any write, so its valid neighbours stay unwritten.
func TestLaneFloorsRefuseInvalidFloors(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	runLaneHandoutTests(t, "invalid floors", func(t *testing.T, s *SQL) {
		ctx := t.Context()

		id1, _, err := s.StoreBlock(ctx, block1, "")
		require.NoError(t, err)

		anchor := uint32(id1) //nolint:gosec // a test block ID
		valid := lane.Floor{Lane: 1, Position: 100}

		for name, bad := range map[string]lane.Floor{
			"floor 0":                {Lane: 2, Position: 0},
			"floor past the lane":    {Lane: 2, Position: lane.MaxPosition + 2},
			"listed at the floor":    {Lane: 2, Position: 100, Listed: listedOf(t, 100)},
			"listed not parsing":     {Lane: 2, Position: 100, Listed: []byte{1, 2, 3}},
			"a second floor of lane": {Lane: 1, Position: 200},
		} {
			require.Error(t, s.InsertLaneFloors(ctx, anchor, 0, []lane.Floor{valid, bad}), name)
		}

		anchors, err := s.LaneFloorAnchors(ctx, 0)
		require.NoError(t, err)
		require.Empty(t, anchors)

		require.NoError(t, s.InsertLaneFloors(ctx, anchor, 0, []lane.Floor{{Lane: 255, Position: lane.MaxPosition + 1}}), "the widest floor fits")
	})
}

// A stored floor that does not check fails the read that meets it, rather than reaching a reader:
// the listing for a lane out of range, the one-floor read for a floor.
func TestLaneFloorsRefuseABadStoredFloor(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	runLaneHandoutTests(t, "bad stored floor", func(t *testing.T, s *SQL) {
		ctx := t.Context()

		id1, _, err := s.StoreBlock(ctx, block1, "")
		require.NoError(t, err)

		for name, c := range map[string]struct {
			laneNum, floor int64
			listed         []byte
			listing        bool
			anchorHash     []byte
		}{
			"lane above 255":              {257, 10, nil, true, nil},
			"floor 0":                     {1, 0, nil, false, nil},
			"floor below 0":               {1, -5, nil, false, nil},
			"listed at the floor":         {1, 10, listedOf(t, 10), false, nil},
			"short anchor hash, listing":  {1, 10, nil, true, block1.Hash()[:31]},
			"short anchor hash, one read": {1, 10, nil, false, block1.Hash()[:31]},
		} {
			_, err = s.db.ExecContext(ctx, `DELETE FROM lane_floor`)
			require.NoError(t, err)

			anchorHash := block1.Hash()[:]
			if c.anchorHash != nil {
				anchorHash = c.anchorHash
			}

			_, err = s.db.ExecContext(ctx, `UPDATE blocks SET hash = $1 WHERE id = $2`, anchorHash, int64(id1)) //nolint:gosec // a test block ID
			require.NoError(t, err)

			_, err = s.db.ExecContext(ctx, `INSERT INTO lane_floor (lane, anchor_block_id, floor, listed, written_at) VALUES ($1, $2, $3, $4, CURRENT_TIMESTAMP)`,
				c.laneNum, int64(id1), c.floor, c.listed) //nolint:gosec // a test block ID
			require.NoError(t, err)

			if c.listing {
				_, err = s.LaneFloorAnchors(ctx, 0)
			} else {
				_, err = s.LaneFloor(ctx, uint8(c.laneNum), uint32(id1)) //nolint:gosec // test lane and block ID
			}

			require.Error(t, err, name)
		}
	})
}

// BenchmarkInsertLaneMapRows times one block's row insert near the tip, the mined step's hot path:
// 20 lanes of 1,000 positions each, on a chain 200 blocks long.
func BenchmarkInsertLaneMapRows(b *testing.B) {
	for _, engine := range []string{"sqlite", "postgres"} {
		b.Run(engine, func(b *testing.B) {
			ctx := context.Background()

			storeURL := "sqlitememory:///"

			if engine == "postgres" {
				connStr, teardown, err := postgres.SetupTestPostgresContainer()
				if err != nil {
					b.Skipf("PostgreSQL container not available: %v", err)
				}

				b.Cleanup(func() { _ = teardown() })

				storeURL = connStr
			}

			u, err := url.Parse(storeURL)
			require.NoError(b, err)

			s, err := New(ulogger.TestLogger{}, u, test.CreateBaseTestSettings(b))
			require.NoError(b, err)

			genesis, _, err := s.GetBestBlockHeader(ctx)
			require.NoError(b, err)

			prev := genesis.Hash()
			height := uint32(0)

			next := func() uint32 {
				height++

				blk := &model.Block{
					Header: &model.BlockHeader{
						Version:        1,
						Timestamp:      1_600_000_000 + height,
						Nonce:          height,
						HashPrevBlock:  prev,
						HashMerkleRoot: &chainhash.Hash{},
						Bits:           block1.Header.Bits,
					},
					Height:           height,
					CoinbaseTx:       block1.CoinbaseTx,
					TransactionCount: 1,
				}

				id, _, err := s.StoreBlock(ctx, blk, "")
				require.NoError(b, err)

				prev = blk.Hash()

				return uint32(id) //nolint:gosec // test block IDs are small
			}

			for range 200 {
				next()
			}

			var rows []lane.MapRow

			for l := uint8(1); l <= 20; l++ {
				bm := roaring64.New()
				bm.AddRange(1, 1_001)

				r, err := lane.BuildMapRows(l, bm)
				require.NoError(b, err)

				rows = append(rows, r...)
			}

			b.ResetTimer()

			for range b.N {
				b.StopTimer()
				id := next()
				b.StartTimer()

				if err := s.InsertLaneMapRows(ctx, id, rows); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
