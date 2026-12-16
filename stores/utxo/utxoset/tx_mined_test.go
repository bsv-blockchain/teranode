package utxoset

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

type preDropScanTracer struct {
	ctx               context.Context
	closed, cancelled bool
}

func (tr *preDropScanTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if data.SQL == fmt.Sprintf(preDropCheckSQL, "tx_mined_w0") {
		tr.ctx = ctx
	}
	return ctx
}

func (tr *preDropScanTracer) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryEndData) {
	if tr.ctx != nil && ctx == tr.ctx {
		tr.closed = true
		tr.cancelled = ctx.Err() != nil
	}
}

func TestPreDropCheckCancelsScanBeforeClosingRows(t *testing.T) {
	tracer := &preDropScanTracer{}
	poolTracer = tracer
	t.Cleanup(func() { poolTracer = nil })
	s, ctx := newTestStore(t)
	id := idBytes(0x33)
	plantIdent(t, s, ctx, id, nil)
	plantMined(t, s, ctx, id, 5, 100, 0)

	found, err := s.preDropCheck(ctx, "tx_mined_w0")
	require.NoError(t, err)
	require.True(t, found)
	require.True(t, tracer.closed, "the scan must close")
	require.True(t, tracer.cancelled, "the scan must be cancelled before rows are closed")
}

func TestOverlappingPrunerDoesNotCountAPeersPartitionDrop(t *testing.T) {
	s, ctx := newTestStore(t)
	require.NoError(t, s.ensureTxMinedPartition(ctx, 100))

	tip := stampThrough(t, s, ctx, 0, nil)
	before := testutil.ToFloat64(partitionsDropped.WithLabelValues("tx_mined"))

	s.dropHook = func(window string) {
		// Someone else removed the table first and left its completion record and the floor behind.
		_, err := s.pool.Exec(ctx, fmt.Sprintf(`DROP TABLE %s`, window))
		require.NoError(t, err)
		s.dropHook = nil
	}

	require.Zero(t, dropStamped(t, s, ctx, tip))
	require.Equal(t, before, testutil.ToFloat64(partitionsDropped.WithLabelValues("tx_mined")))

	var records int
	require.NoError(t, s.pool.QueryRow(ctx, `SELECT count(*) FROM tx_mined_stamped WHERE window_start = 0`).Scan(&records))
	require.Zero(t, records, "the completion record goes with the table")

	floors, err := s.Floors(ctx)
	require.NoError(t, err)
	require.Equal(t, uint32(TxMinedPartitionBlocks), floors.DroppedFloor)
}

// TestUTXORowsCarryTheirParentsBlockFacts pins the two columns the read path relies on once
// a transaction's tx_mined partition has been dropped: the height and block of the
// transaction that made the UTXO. Both fixed width, placed before the variable-length
// script so alignment costs nothing.
func TestUTXORowsCarryTheirParentsBlockFacts(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	var names []string
	rows, err := s.pool.Query(ctx, `
		SELECT column_name FROM information_schema.columns
		 WHERE table_name = 'utxo' ORDER BY ordinal_position`)
	require.NoError(t, err)

	for rows.Next() {
		var n string
		require.NoError(t, rows.Scan(&n))
		names = append(names, n)
	}
	rows.Close()

	require.Contains(t, names, "mined_height")
	require.Contains(t, names, "block_id")

	idx := func(n string) int {
		for i, x := range names {
			if x == n {
				return i
			}
		}
		return -1
	}
	require.Less(t, idx("block_id"), idx("script"), "fixed-width columns go before the script so the row needs no padding for them")
}

// TestMembershipTableIsKeyedByTransactionIdFirst pins the key order. PostgreSQL needs the
// partition key inside a partitioned table's primary key but not at its head, and a
// height-leading key cannot be probed by transaction id without a skip scan over every
// height in the partition.
func TestMembershipTableIsKeyedByTransactionIdFirst(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	require.NoError(t, s.ensureTxMinedPartition(ctx, 700_000))

	var def string
	require.NoError(t, s.pool.QueryRow(ctx, `
		SELECT indexdef FROM pg_indexes
		 WHERE tablename = 'tx_mined' AND indexname = 'tx_mined_pkey'`).Scan(&def))
	require.Contains(t, def, "(txid, mined_height, block_id)")

	var n int
	require.NoError(t, s.pool.QueryRow(ctx,
		`SELECT count(*) FROM pg_inherits WHERE inhparent = 'tx_mined'::regclass`).Scan(&n))
	require.Equal(t, 1, n, "one 288-block partition for height 700,000")
}

// TestDroppedMembershipWindowsCannotComeBack pins the floor: once a partition is dropped, a
// create for a height inside it fails instead of recreating the partition, because a block
// re-offered after its partition retired would otherwise claim every transaction in it afresh.
func TestDroppedMembershipWindowsCannotComeBack(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	require.NoError(t, s.ensureTxMinedPartition(ctx, 100))
	require.NoError(t, s.ensureTxMinedPartition(ctx, 1_000))

	require.Equal(t, 1, retireWindows(t, s, ctx, 0, nil))

	floor, err := s.txMinedFloor(ctx)
	require.NoError(t, err)
	require.Equal(t, uint32(1), floor, "partition 0 (heights 0-287) was dropped, so the floor is partition 1")

	err = s.ensureTxMinedPartition(ctx, 100)
	require.Error(t, err, "recreating a dropped partition would let a stale block double its UTXOs")

	require.NoError(t, s.ensureTxMinedPartition(ctx, 1_000), "a live partition is still fine")
}

// TestDropWritesOnlyTheDroppedFloor: the drop's transaction advances the dropped floor alone.
// The other two floors are already at or above the partition's upper bound, because the drop's
// first condition is the completion record the stamp wrote when it advanced them.
func TestDropWritesOnlyTheDroppedFloor(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	require.NoError(t, s.ensureTxMinedPartition(ctx, 100))
	require.NoError(t, s.ensureTxMinedPartition(ctx, 400))
	require.NoError(t, s.ensureTxMinedPartition(ctx, 5_000))

	require.Equal(t, 2, retireWindows(t, s, ctx, 1, nil), "partitions 0 and 1 go, partition 17 stays")

	var floor, fence, complete int32
	require.NoError(t, s.pool.QueryRow(ctx,
		`SELECT floor, stamp_fence, stamp_complete_floor FROM tx_mined_floor WHERE id = 0`).
		Scan(&floor, &fence, &complete))

	require.Equal(t, int32(2), floor, "a partition number: the highest dropped plus one")
	require.Equal(t, int32(2*TxMinedPartitionBlocks), complete, "a height: the stamped partitions' upper bound")
	require.Equal(t, int32(2*TxMinedPartitionBlocks), fence)
}

// TestFloorRowRefusesAFloorAboveTheFence pins the constraint itself, so that a later build which
// raised floor alone would be refused by postgres rather than silently leaving the three values
// out of order.
func TestFloorRowRefusesAFloorAboveTheFence(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	_, err := s.pool.Exec(ctx, `UPDATE tx_mined_floor SET floor = 3 WHERE id = 0`)
	requireCheckViolation(t, err, "288 x floor above stamp_complete_floor must be refused")
}

// TestDroppingAWindowClearsTheEnsureCache pins the interaction between the two halves of
// partition management, which is invisible until they disagree.
//
// ensureTxMinedPartition remembers the last partition it created and returns early when the next
// create lands in the same one. That memory can outlive the partition itself: a fork stamp at an
// old height caches it, the pruner then drops it, and a later stamp at that height hits the
// cache, skips the floor read, and the INSERT fails with "no partition of relation" instead of
// the loud, explained refusal the floor exists to give.
func TestDroppingAWindowClearsTheEnsureCache(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	require.NoError(t, s.ensureTxMinedPartition(ctx, 100))

	require.Equal(t, 1, retireWindows(t, s, ctx, 0, nil))

	require.Error(t, s.ensureTxMinedPartition(ctx, 100),
		"the cached partition is gone, so the floor has to be re-read and the create refused")
}

// TestADeepForkBlockInADroppedPartitionSettles is icellan's review point. A valid fork block
// deeper than the dropped floor is still recorded by block validation, and its mined status must
// settle: update-tx-mined treats an error as critical and retries for ever. The partition refusal
// came before the fence's skip and returned that error. A block on the longest chain in a dropped
// partition keeps the refusal, because that state means a refusal above was bypassed.
func TestADeepForkBlockInADroppedPartitionSettles(t *testing.T) {
	s, ctx := newTestStore(t)

	require.NoError(t, s.ensureTxMinedPartition(ctx, 100))
	require.NoError(t, s.ensureTxMinedPartition(ctx, 1_000))

	tx := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, tx, 1_000)
	require.NoError(t, err)

	require.Equal(t, 1, retireWindows(t, s, ctx, 0, nil))

	skips := testutil.ToFloat64(fenceNoops.WithLabelValues("dropped_skip"))

	fork := utxo.MinedBlockInfo{BlockID: 9, BlockHeight: 100, OnLongestChain: false}
	got, err := s.SetMinedMulti(ctx, hashes(tx), fork)
	require.NoError(t, err, "a fork block in a dropped partition must settle, or update-tx-mined retries it for ever")
	require.Contains(t, got[*tx.TxIDChainHash()], uint32(9), "the quiet outcome reports the block, so the caller's coverage check passes")
	require.Equal(t, skips+1, testutil.ToFloat64(fenceNoops.WithLabelValues("dropped_skip")))

	main := utxo.MinedBlockInfo{BlockID: 10, BlockHeight: 100, OnLongestChain: true}
	_, err = s.SetMinedMulti(ctx, hashes(tx), main)
	require.Error(t, err, "a block on the longest chain in a dropped partition is still refused")
}

// BenchmarkPreDropCheck times the last check before a tx_mined partition drops, which reads every
// identity row, against identity tables of 1M and 5M rows, at retention 8 (partitions 8 blocks
// wide) and 288 (288 wide), each partition holding 2,000 transactions a block.
//
//	go test -run '^$' -bench BenchmarkPreDropCheck -benchtime 1x -timeout 60m ./stores/utxo/utxoset/
func BenchmarkPreDropCheck(b *testing.B) {
	for _, idents := range []int{1_000_000, 5_000_000} {
		for _, retention := range []uint32{8, 288} {
			b.Run(fmt.Sprintf("idents_%d/retention_%d", idents, retention), func(b *testing.B) {
				benchPreDropCheck(b, idents, retention)
			})
		}
	}
}

func benchPreDropCheck(b *testing.B, idents int, retention uint32) {
	const (
		perBlock = 2_000
		height   = 100_000
	)

	s, ctx := carryBenchStore(b, retention)
	width := s.widths.TxMined
	window := height / width
	name := fmt.Sprintf("tx_mined_w%d", window)

	require.NoError(b, s.ensureTxMinedPartition(ctx, height))

	_, err := s.pool.Exec(ctx, `
INSERT INTO tx_mined (txid, mined_height, block_id, subtree_idx, created_height, flags)
SELECT decode(md5('c' || i) || md5('d' || i), 'hex'), $1 + (i % $3), 7, 0, $1, 0
  FROM generate_series(1, $2::int) i`, int32(window*width), perBlock*int(width), int32(width)) //nolint:gosec // test heights
	require.NoError(b, err)

	_, err = s.pool.Exec(ctx, "VACUUM ANALYZE "+name)
	require.NoError(b, err)

	seedMinedIdents(b, s, ctx, idents)

	b.ResetTimer()

	took := carryBenchMedian(b, 3, func() {
		refused, err := s.preDropCheck(ctx, name)
		require.NoError(b, err)
		require.False(b, refused)
	})

	b.StopTimer()

	dbTx, err := scanByDesign(ctx, s.pool)
	require.NoError(b, err)

	rows, err := dbTx.Query(ctx, "EXPLAIN (ANALYZE, BUFFERS) "+fmt.Sprintf(preDropCheckSQL, name))
	require.NoError(b, err)

	var plan []string

	for rows.Next() {
		var line string
		require.NoError(b, rows.Scan(&line))
		plan = append(plan, line)
	}

	rows.Close()
	rollbackScanTx(dbTx)
	b.Logf("plan:\n%s", strings.Join(plan, "\n"))

	amortised := took / time.Duration(width)

	b.ReportMetric(took.Seconds(), "check_s")
	b.ReportMetric(float64(amortised.Microseconds())/1000, "per_block_ms")
	b.Logf("%d identity rows, partition %d blocks wide (%d rows): check %s, per block %s",
		idents, width, perBlock*int(width), took, amortised)
}
