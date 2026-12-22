package utxoset

import (
	"context"
	"testing"
	"time"

	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

func TestStandalonePartitionDropReportsOnlyRemoval(t *testing.T) {
	s, ctx := newTestStore(t)

	for _, name := range []string{"tx_body_w999999", "spend_journal_999999"} {
		t.Run(name, func(t *testing.T) {
			_, err := s.pool.Exec(ctx, "CREATE TABLE "+name+" (id integer)")
			require.NoError(t, err)

			type result struct {
				removed bool
				err     error
			}
			start := make(chan struct{})
			results := make(chan result, 2)
			for i := 0; i < 2; i++ {
				go func() {
					<-start
					removed, err := s.dropStandalonePartition(ctx, name, "")
					results <- result{removed, err}
				}()
			}
			close(start)

			removedCount := 0
			for i := 0; i < 2; i++ {
				got := <-results
				require.NoError(t, got.err)
				if got.removed {
					removedCount++
				}
			}
			require.Equal(t, 1, removedCount)

			removed, err := s.dropStandalonePartition(ctx, name, "")
			require.NoError(t, err)
			require.False(t, removed)
		})
	}

	for _, tc := range []struct {
		name string
		lock string
	}{
		{"advisory lock", `SELECT pg_advisory_xact_lock($1, $2)`},
		{"floor row", `UPDATE tx_mined_floor SET floor = floor WHERE id = 0`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const name = "tx_mined_w999999"
			_, err := s.pool.Exec(ctx, "CREATE TABLE "+name+" (id integer)")
			require.NoError(t, err)
			holder, err := s.pool.Begin(ctx)
			require.NoError(t, err)
			defer func() { _ = holder.Rollback(ctx) }()
			if tc.name == "advisory lock" {
				_, err = holder.Exec(ctx, tc.lock, int32(floorLockKey1), int32(floorLockKey2))
			} else {
				_, err = holder.Exec(ctx, tc.lock)
			}
			require.NoError(t, err)
			bounded, cancel := context.WithTimeout(ctx, 8*time.Second)
			defer cancel()
			started := time.Now()
			_, err = s.dropStandalonePartition(bounded, name, `UPDATE tx_mined_floor SET floor = floor WHERE id = 0`)
			require.Error(t, err)
			require.NoError(t, bounded.Err(), "a blocked drop must not hold up the other reclaim steps")
			require.Less(t, time.Since(started), 4*time.Second, "the blocked drop must release the pass promptly")
			require.True(t, tableExists(t, s, ctx, name), "the failed transaction must roll back its drop")
			require.NoError(t, holder.Commit(ctx))
			removed, err := s.dropStandalonePartition(ctx, name, `UPDATE tx_mined_floor SET floor = floor WHERE id = 0`)
			require.NoError(t, err)
			require.True(t, removed)
			removed, err = s.dropStandalonePartition(ctx, name, `UPDATE tx_mined_floor SET floor = floor WHERE id = 0`)
			require.NoError(t, err)
			require.False(t, removed)
		})
	}
}

// TestPrunerServiceContract covers what the pruner service must satisfy for the daemon to
// boot at all, separately from what it reclaims.
//
// services/pruner/server.go type-asserts the UTXO store to pruner.PrunerServiceProvider
// and refuses to start without it, which crash-loops the daemon. Switching the service off
// in settings is not an option: a feature disabled on a node to dodge a gap is not a fix.
//
// What it reclaims is the spend journal, and that is covered by
// TestSpendJournalReclaimIsDrivenByThePruner. There is no DAH sweep to run: the DELETE that
// spends an output frees its space and its index entry in the same statement, so the
// per-row reclaim that dominated the previous store does not exist here.
func TestPrunerServiceContract(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	svc, err := s.GetPrunerService()
	require.NoError(t, err, "the pruner service refuses to start without this")
	require.NotNil(t, svc, "a nil service panics the caller, which only checks err")

	svc.Start(ctx) // must not block: the service calls Prune per block, there is no loop here

	svc.AddObserver(nil) // must not panic

	// Below retention there is nothing aged out yet, and asking must not be an error.
	n, err := svc.Prune(ctx, 100, "deadbeef")
	require.NoError(t, err)
	require.Zero(t, n)

	// Nor at a height with no journal at all. Reclaim has to tolerate being called on a
	// store that has never spent anything, because the pruner service starts with the node.
	n, err = svc.Prune(ctx, DefaultSpendJournalRetentionBlocks*3, "deadbeef")
	require.NoError(t, err)
	require.Zero(t, n, "no transaction records are deleted yet, and journal rows do not belong in that counter")
}

// TestPrunerDropsAContainmentWindowOnlyOnceStamped: the prune pass drops a tx_mined partition
// on the stamp's rule and never on the journal cutoff. A partition with no completion record is
// not due however old it is; a stamped one drops once the tip is the undo lifetime, 576 blocks
// at the default retention, past its stamped_at.
func TestPrunerDropsAContainmentWindowOnlyOnceStamped(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	old := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, old, 100, utxo.WithMinedBlockInfo(
		utxo.MinedBlockInfo{BlockID: 1, BlockHeight: 100, OnLongestChain: true}))
	require.NoError(t, err)

	young := mkTx(t, 1, 5_001)
	_, err = s.Create(ctx, young, 900, utxo.WithMinedBlockInfo(
		utxo.MinedBlockInfo{BlockID: 2, BlockHeight: 900, OnLongestChain: true}))
	require.NoError(t, err)

	svc, err := s.GetPrunerService()
	require.NoError(t, err)

	// Far past any age rule, and nothing drops: no partition has been stamped.
	require.NoError(t, s.SetBlockHeight(100_000))
	_, err = svc.Prune(ctx, 100_000, "deadbeef")
	require.NoError(t, err)
	require.Equal(t, 1, minedRows(t, s, ctx, old), "unstamped, so not due")
	require.Equal(t, 1, minedRows(t, s, ctx, young))

	// Partition 0 stamped at tip 575: stamped_at 863, due at 1,439. Partition 3 is not deep enough.
	// The chain answer names both blocks, or the stamp would delete their rows as fork losers.
	stampThrough(t, s, ctx, 0, map[uint32]uint32{100: 1, 900: 2})

	require.NoError(t, s.SetBlockHeight(1_438))
	_, err = svc.Prune(ctx, 1_438, "deadbeef")
	require.NoError(t, err)
	require.Equal(t, 1, minedRows(t, s, ctx, old), "one block short")

	// Other tests share the counter and only raise it, so the drop shows as at least one.
	droppedBefore := testutil.ToFloat64(partitionsDropped.WithLabelValues("tx_mined"))

	require.NoError(t, s.SetBlockHeight(1_439))
	_, err = svc.Prune(ctx, 1_439, "deadbeef")
	require.NoError(t, err)
	require.Equal(t, 0, minedRows(t, s, ctx, old), "partition 0 dropped at stamped_at + 576")
	require.GreaterOrEqual(t, testutil.ToFloat64(partitionsDropped.WithLabelValues("tx_mined"))-droppedBefore, float64(1))
	require.Equal(t, 1, minedRows(t, s, ctx, young), "partition 3 has no completion record")

	floor, err := s.txMinedFloor(ctx)
	require.NoError(t, err)
	require.Equal(t, uint32(1), floor)
}

// TestPrunerRebuildsUTXOIndexBelowJournalRetention pins a review finding: the UTXO-index
// rebuild step must not sit inside the "height > journalRetention" gate that guards the
// partition and spend-journal drops. That gate exists because there is nothing aged out to
// drop below it; it has no bearing on the UTXO index, which can already be churned on a
// chain three blocks deep. Every dev/test net and every from-scratch sync spends most of
// its life below the journal retention, so a rebuild gated on it would
// never run there.
//
// s.utxoIndexDecider is the injection point: New sets it to the real utxoIndexNeedsRebuild,
// and this test swaps in a stub that just counts calls, so the assertion is "the pruner
// consulted the decider exactly once" rather than depending on a real index actually being
// bloated. Whether the decider says yes and a REINDEX CONCURRENTLY then runs is already
// covered by TestRebuildUTXOIndexRunsConcurrentlyAndOnce; returning false here keeps this
// test to the one thing it is pinning, and fast.
func TestPrunerRebuildsUTXOIndexBelowJournalRetention(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	calls := 0
	s.utxoIndexDecider = func(_, _ int64) bool {
		calls++
		return false
	}

	svc, err := s.GetPrunerService()
	require.NoError(t, err)

	_, err = svc.Prune(ctx, 100, "deadbeef")
	require.NoError(t, err)
	require.Equal(t, 1, calls,
		"the UTXO-index rebuild must run on every pruner session, not only past journal retention")
}

// TestPrunePassReportsWhatItReclaimed pins the prune pass's metrics against one real pass: what it
// dropped and carried, that every step is timed, and where each table's reclaim stands. It reads
// process-wide metrics, so it stays sequential.
func TestPrunePassReportsWhatItReclaimed(t *testing.T) {
	s, ctx := newTestStore(t)

	parent := mkTx(t, 2, 5_000)
	_, err := s.Create(ctx, parent, carryTestHeight, utxo.WithMinedBlockInfo(
		utxo.MinedBlockInfo{BlockID: 1, BlockHeight: carryTestHeight, OnLongestChain: true}))
	require.NoError(t, err)

	// A spender still waiting, so its body is carried past its partition and its spend forward
	// past its journal partition.
	spendOneOutput(t, s, ctx, parent, 0, carryTestHeight+10)

	// The first height at which the journal partition holding that spend retires. The body
	// partition, 48 blocks wide, is due earlier still.
	leaf := uint32(carryTestHeight+10) / SpendJournalPartitionBlocks
	height := (leaf+1)*SpendJournalPartitionBlocks + s.journalRetention

	// A body and a spend inside both horizons, so a partition of each outlives the pass, as one at
	// the tip always does on a live node.
	recent := mkTx(t, 1, 6_000)
	_, err = s.Create(ctx, recent, height-10)
	require.NoError(t, err)
	spendOneOutput(t, s, ctx, recent, 0, height-5)

	bodyBefore := partitionNames(t, s, ctx, "^tx_body_w[0-9]+$")
	journalBefore := partitionNames(t, s, ctx, "^spend_journal_[0-9]+$")
	droppedBefore := map[string]float64{
		"tx_body":       testutil.ToFloat64(partitionsDropped.WithLabelValues("tx_body")),
		"spend_journal": testutil.ToFloat64(partitionsDropped.WithLabelValues("spend_journal")),
	}
	carriedBefore := testutil.ToFloat64(bodiesCarried.WithLabelValues("unmined"))
	spendsBefore := testutil.ToFloat64(spendsCarriedForward)

	// Another table whose name ends in digits past bigint's range must not break the catalog read.
	_, err = s.pool.Exec(ctx, "CREATE TABLE unrelated_123456789012345678901 (id integer)")
	require.NoError(t, err)

	horizonErrorsBefore := testutil.ToFloat64(pruneStepErrors.WithLabelValues("horizon"))

	steps := []string{"bodies", "undo", "containment", "reindex", "horizon"}
	timedBefore := map[string]uint64{}

	for _, step := range steps {
		timedBefore[step] = histogramCount(t, pruneStepSeconds.WithLabelValues(step))
	}

	pruneAt(t, s, ctx, height, height)

	require.Equal(t, horizonErrorsBefore, testutil.ToFloat64(pruneStepErrors.WithLabelValues("horizon")))
	require.Equal(t, float64(len(gone(bodyBefore, partitionNames(t, s, ctx, "^tx_body_w[0-9]+$")))),
		testutil.ToFloat64(partitionsDropped.WithLabelValues("tx_body"))-droppedBefore["tx_body"])
	require.Equal(t, float64(len(gone(journalBefore, partitionNames(t, s, ctx, "^spend_journal_[0-9]+$")))),
		testutil.ToFloat64(partitionsDropped.WithLabelValues("spend_journal"))-droppedBefore["spend_journal"])
	require.Positive(t, testutil.ToFloat64(partitionsDropped.WithLabelValues("spend_journal"))-droppedBefore["spend_journal"])

	require.Equal(t, float64(1), testutil.ToFloat64(bodiesCarried.WithLabelValues("unmined"))-carriedBefore,
		"the waiting spender's body, and not the recent one still inside the horizon")
	require.Equal(t, float64(1), testutil.ToFloat64(spendsCarriedForward)-spendsBefore, "the waiting spender's one spend")

	for _, step := range steps {
		require.Equal(t, timedBefore[step]+1, histogramCount(t, pruneStepSeconds.WithLabelValues(step)), "step %s is timed once per pass", step)
	}

	for _, c := range []struct {
		table, pattern string
		width          uint32
	}{
		{"tx_body", "^tx_body_w[0-9]+$", TxBodyPartitionBlocks},
		{"spend_journal", "^spend_journal_[0-9]+$", SpendJournalPartitionBlocks},
		{"conflict_children", "^conflict_children_[0-9]+$", SpendJournalPartitionBlocks},
		{"tx_mined", "^tx_mined_w[0-9]+$", TxMinedPartitionBlocks},
	} {
		require.Equal(t, float64(oldestPartition(t, s, ctx, c.pattern)*c.width),
			testutil.ToFloat64(retainedFromHeight.WithLabelValues(c.table)), "%s: the oldest partition left", c.table)
		require.Zero(t, testutil.ToFloat64(reclaimOverdue.WithLabelValues(c.table)), "%s: the pass kept up", c.table)
	}
}

// The horizon gauges come from one catalog read at the end of every pass, whatever failed before it,
// so a failing step shows as a backlog. A failed read is counted and leaves them as they were.
// Sequential: it reads process-wide metrics.
func TestPrunePassReportsTheHorizonsWhateverFails(t *testing.T) {
	s, ctx := newTestStore(t)

	tx := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, tx, carryTestHeight)
	require.NoError(t, err)

	// A stamped tx_mined partition 0, long past due at the pass height.
	mined := mkTx(t, 1, 5_001)
	_, err = s.Create(ctx, mined, 100, utxo.WithMinedBlockInfo(
		utxo.MinedBlockInfo{BlockID: 1, BlockHeight: 100, OnLongestChain: true}))
	require.NoError(t, err)
	stampThrough(t, s, ctx, 0, map[uint32]uint32{100: 1})

	var stampedAt int32
	require.NoError(t, s.pool.QueryRow(ctx, `SELECT stamped_at FROM tx_mined_stamped WHERE window_start = 0`).Scan(&stampedAt))

	// Ten blocks past the height at which the body partition holding tx is due to drop.
	window := uint32(carryTestHeight / TxBodyPartitionBlocks)
	height := (window+1)*TxBodyPartitionBlocks + s.bodyRetention + 9

	oldest := oldestPartition(t, s, ctx, "^tx_body_w[0-9]+$") * TxBodyPartitionBlocks
	wantOverdue := overdueBlocks(height-s.bodyRetention, oldest+TxBodyPartitionBlocks)
	require.GreaterOrEqual(t, wantOverdue, uint32(10))

	errorsOf := func(step string) float64 { return testutil.ToFloat64(pruneStepErrors.WithLabelValues(step)) }
	bodiesBefore, containmentBefore, horizonBefore := errorsOf("bodies"), errorsOf("containment"), errorsOf("horizon")
	bodiesTimedBefore := histogramCount(t, pruneStepSeconds.WithLabelValues("bodies"))

	retainedFromHeight.WithLabelValues("tx_body").Set(1)
	reclaimOverdue.WithLabelValues("tx_body").Set(0)
	reclaimOverdue.WithLabelValues("tx_mined").Set(0)

	// This store holds no conflict_children partition, so that table reports nothing overdue and
	// no first height.
	require.Empty(t, partitionNames(t, s, ctx, "^conflict_children_[0-9]+$"))
	retainedFromHeight.WithLabelValues("conflict_children").Set(7)
	reclaimOverdue.WithLabelValues("conflict_children").Set(5)

	svc, err := s.GetPrunerService()
	require.NoError(t, err)

	// A cancelled pass: every step fails at its first statement, the body carry and the tx_mined
	// listing included.
	cancelled, cancel := context.WithCancel(ctx)
	cancel()

	_, err = svc.Prune(cancelled, height, "deadbeef")
	require.Error(t, err)
	require.Equal(t, bodiesBefore+1, errorsOf("bodies"))
	require.Equal(t, bodiesTimedBefore+1, histogramCount(t, pruneStepSeconds.WithLabelValues("bodies")), "a failed step is still timed")
	require.Equal(t, containmentBefore+1, errorsOf("containment"))
	require.Equal(t, horizonBefore, errorsOf("horizon"), "the catalog read ran on its own context")
	require.True(t, bodyWindowExists(t, s, ctx, carryTestHeight), "nothing was dropped")
	require.Equal(t, float64(oldest), testutil.ToFloat64(retainedFromHeight.WithLabelValues("tx_body")))
	require.Equal(t, float64(wantOverdue), testutil.ToFloat64(reclaimOverdue.WithLabelValues("tx_body")),
		"the backlog shows while the steps keep failing")
	require.Equal(t, float64(overdueBlocks(height, uint32(stampedAt)+s.undoMaxLife())), //nolint:gosec // a height
		testutil.ToFloat64(reclaimOverdue.WithLabelValues("tx_mined")))
	require.Zero(t, testutil.ToFloat64(reclaimOverdue.WithLabelValues("conflict_children")))
	require.False(t, retainedFromHeight.DeleteLabelValues("conflict_children"), "no partition, no first height")

	// A pass whose catalog read fails too: counted under its own step, the gauges left as they were.
	s.pool.Close()

	retainedFromHeight.WithLabelValues("tx_body").Set(1)
	reclaimOverdue.WithLabelValues("tx_body").Set(2)

	_, err = svc.Prune(ctx, height+1, "deadbeef")
	require.Error(t, err)
	require.Equal(t, horizonBefore+1, errorsOf("horizon"))
	require.Equal(t, float64(1), testutil.ToFloat64(retainedFromHeight.WithLabelValues("tx_body")))
	require.Equal(t, float64(2), testutil.ToFloat64(reclaimOverdue.WithLabelValues("tx_body")))
}

// partitionNames lists the tables whose name matches pattern.
func partitionNames(t *testing.T, s *Store, ctx context.Context, pattern string) map[string]bool {
	t.Helper()

	rows, err := s.pool.Query(ctx, `SELECT relname FROM pg_class WHERE relkind IN ('r', 'p') AND relname ~ $1`, pattern)
	require.NoError(t, err)

	defer rows.Close()

	out := map[string]bool{}

	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name))
		out[name] = true
	}

	require.NoError(t, rows.Err())

	return out
}

// gone lists the names in before that are not in after.
func gone(before, after map[string]bool) []string {
	var out []string

	for name := range before {
		if !after[name] {
			out = append(out, name)
		}
	}

	return out
}

// oldestPartition is the lowest partition number among the tables matching pattern, whose names
// end in that number.
func oldestPartition(t *testing.T, s *Store, ctx context.Context, pattern string) uint32 {
	t.Helper()

	var oldest int32
	require.NoError(t, s.pool.QueryRow(ctx,
		`SELECT min(substring(relname from '[0-9]+$')::int) FROM pg_class WHERE relkind IN ('r', 'p') AND relname ~ $1`,
		pattern).Scan(&oldest))

	return uint32(oldest) //nolint:gosec // a partition number is never negative
}

// At lanes no stamp refreshes the statistics, so the pass does: on its first run, then once per 288
// blocks, again on the next pass after a skip. Below lanes it never does.
func TestPrunePassRefreshesStatisticsAtLanes(t *testing.T) {
	s, ctx := newTestStore(t)

	svc, err := s.GetPrunerService()
	require.NoError(t, err)

	timed := func() uint64 { return histogramCount(t, pruneStepSeconds.WithLabelValues("statistics")) }
	prune := func(height uint32) {
		_, err := svc.Prune(ctx, height, "test")
		require.NoError(t, err)
	}
	analyzed := func() int64 {
		_, err := s.pool.Exec(ctx, `SELECT pg_stat_clear_snapshot()`)
		require.NoError(t, err)

		var n int64
		require.NoError(t, s.pool.QueryRow(ctx, `
			SELECT coalesce(sum(st.analyze_count), 0)::bigint
			  FROM pg_stat_all_tables st JOIN pg_inherits i ON i.inhrelid = st.relid
			 WHERE i.inhparent = 'utxo'::regclass`).Scan(&n))

		return n
	}

	start, before := timed(), analyzed()
	prune(1_000)
	require.Equal(t, start, timed(), "below lanes the stamp refreshes them")

	moveToLanes(s)
	prune(1_000)
	require.Equal(t, start+1, timed(), "the first pass at lanes")
	require.Eventually(t, func() bool { return analyzed() > before }, 15*time.Second, 200*time.Millisecond)

	prune(1_151)
	require.Equal(t, start+1, timed(), "once per 288 blocks")
	prune(1_152)
	require.Equal(t, start+2, timed())

	s.indexMaintenance.Lock()
	prune(1_440)
	s.indexMaintenance.Unlock()
	require.Equal(t, start+3, timed())

	prune(1_441)
	require.Equal(t, start+4, timed(), "a skipped refresh is tried on the next pass")
	prune(1_442)
	require.Equal(t, start+4, timed())

	// An ANALYZE that fails is a failed step, tried again on the next pass. The lock holds it on utxo
	// until its backend is cancelled.
	blocker, err := s.pool.Begin(ctx)
	require.NoError(t, err)

	defer func() { _ = blocker.Rollback(ctx) }()

	_, err = blocker.Exec(ctx, `LOCK TABLE utxo IN SHARE UPDATE EXCLUSIVE MODE`)
	require.NoError(t, err)

	failed := testutil.ToFloat64(pruneStepErrors.WithLabelValues("statistics"))
	done := make(chan error, 1)

	go func() {
		_, err := svc.Prune(ctx, 1_728, "test")
		done <- err
	}()

	require.Eventually(t, func() bool {
		var cancelled int
		require.NoError(t, s.pool.QueryRow(ctx, `SELECT count(*) FROM (SELECT pg_cancel_backend(pid) FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock' AND query LIKE 'ANALYZE%') AS c`).Scan(&cancelled))

		return cancelled > 0
	}, 15*time.Second, 10*time.Millisecond, "the analyze waits for the lock")

	require.ErrorContains(t, <-done, "statistics refresh")
	require.Equal(t, failed+1, testutil.ToFloat64(pruneStepErrors.WithLabelValues("statistics")))
	require.Equal(t, start+5, timed())

	require.NoError(t, blocker.Rollback(ctx))
	prune(1_729)
	require.Equal(t, start+6, timed(), "a failed refresh is tried on the next pass")

	// The cadence is 288 blocks whatever the width of the tx_mined partitions.
	narrow, narrowCtx := newTestStoreWith(t, func(ts *settings.Settings) {
		withCheckpoints(ts, nil)
		ts.GlobalBlockHeightRetention = 8
		ts.UtxoStore.AllowRetentionBelowReorgDepth = true
	})
	require.Equal(t, uint32(8), narrow.widths.TxMined)
	moveToLanes(narrow)

	narrowSvc, err := narrow.GetPrunerService()
	require.NoError(t, err)

	for _, c := range []struct {
		height    uint32
		refreshes uint64
	}{{1_000, 7}, {1_008, 7}, {1_152, 8}} {
		_, err = narrowSvc.Prune(narrowCtx, c.height, "test")
		require.NoError(t, err)
		require.Equal(t, start+c.refreshes, timed(), "at height %d", c.height)
	}
}

// At lanes a partition with no completion record is overdue from the height it would have dropped.
// The pass is cancelled, so the drop cannot run and the backlog shows. Sequential: reads metrics.
func TestPrunePassReportsAnOverdueUnstampedPartitionAtLanes(t *testing.T) {
	s, ctx := newTestStore(t)
	plantMined(t, s, ctx, idBytes(0x33), 5, 100, 0)

	svc, err := s.GetPrunerService()
	require.NoError(t, err)

	cancelled, cancel := context.WithCancel(ctx)
	cancel()

	_, err = svc.Prune(cancelled, 1_448, "test")
	require.Error(t, err)
	require.Zero(t, testutil.ToFloat64(reclaimOverdue.WithLabelValues("tx_mined")), "below lanes it waits for its stamp")

	moveToLanes(s)
	_, err = svc.Prune(cancelled, 1_448, "test")
	require.Error(t, err)
	require.Equal(t, float64(10), testutil.ToFloat64(reclaimOverdue.WithLabelValues("tx_mined")))
}

// histogramCount is how many observations one histogram series holds.
func histogramCount(t *testing.T, o prometheus.Observer) uint64 {
	t.Helper()

	m := &dto.Metric{}
	require.NoError(t, o.(prometheus.Metric).Write(m))

	return m.GetHistogram().GetSampleCount()
}

// A table's oldest partition is overdue from the height its drop rule makes it due, by one block at
// that height and one more for every block after; before it, zero. The rules are the drop
// functions', and the tables retain-indefinitely keeps are never overdue.
func TestReclaimStanding(t *testing.T) {
	s := &Store{bodyRetention: 288, journalRetention: 288, widths: ReferenceWidths}
	keeping := &Store{bodyRetention: 288, journalRetention: 288, widths: ReferenceWidths, retainIndefinitely: true}
	lanes := &Store{bodyRetention: 288, journalRetention: 288, widths: ReferenceWidths, stampDepth: 288,
		settings: &settings.Settings{UtxoStore: settings.UtxoStoreSettings{LaneMigration: settings.LaneMigrationLanes}}}
	stamped := tableHorizon{oldest: 3, stamped: true, stampedAt: 1_200} // due at 1,200 + 576

	for _, c := range []struct {
		name          string
		store         *Store
		table         string
		h             tableHorizon
		height        uint32
		from, overdue uint32
	}{
		{"body below its retention", s, "tx_body", tableHorizon{oldest: 0}, 100, 0, 0},
		{"body not yet due", s, "tx_body", tableHorizon{oldest: 2}, 431, 96, 0},
		{"body due this block", s, "tx_body", tableHorizon{oldest: 2}, 432, 96, 1},
		{"body 56 blocks late", s, "tx_body", tableHorizon{oldest: 2}, 488, 96, 57},
		{"journal not yet due", s, "spend_journal", tableHorizon{oldest: 3474}, 1_001_087, 1_000_512, 0},
		{"journal due this block", s, "spend_journal", tableHorizon{oldest: 3474}, 1_001_088, 1_000_512, 1},
		{"conflict leaves follow the journal", s, "conflict_children", tableHorizon{oldest: 3474}, 1_001_097, 1_000_512, 10},
		{"journal kept on request", keeping, "spend_journal", tableHorizon{oldest: 3474}, 2_000_000, 1_000_512, 0},
		{"containment unstamped", s, "tx_mined", tableHorizon{oldest: 3}, 5_000, 864, 0},
		{"containment stamped, not yet due", s, "tx_mined", stamped, 1_775, 864, 0},
		{"containment due this block", s, "tx_mined", stamped, 1_776, 864, 1},
		{"containment ten blocks late", s, "tx_mined", stamped, 1_785, 864, 10},
		{"containment kept on request", keeping, "tx_mined", stamped, 5_000, 864, 0},
		// At lanes partition 3 is due as if stamped at 1,151 + 288 + 288 = 1,727.
		{"unstamped at lanes, not yet due", lanes, "tx_mined", tableHorizon{oldest: 3}, 2_302, 864, 0},
		{"unstamped at lanes, due this block", lanes, "tx_mined", tableHorizon{oldest: 3}, 2_303, 864, 1},
		{"unstamped at lanes, ten blocks late", lanes, "tx_mined", tableHorizon{oldest: 3}, 2_312, 864, 10},
		{"stamped at lanes goes by its record", lanes, "tx_mined", stamped, 1_776, 864, 1},
	} {
		from, overdue := c.store.reclaimStanding(c.table, c.h, c.height)
		require.Equal(t, c.from, from, c.name)
		require.Equal(t, c.overdue, overdue, c.name)
	}
}

// The prune step series as the package's init left them, before any test has run a pass. This
// file's init runs after metrics.go's, which sorts first.
var stepErrorSeriesAtStart, stepSecondsSeriesAtStart, stampSkipSeriesAtStart int

func init() {
	stampSkipSeriesAtStart = testutil.CollectAndCount(stampDrainsSkipped)
	stepErrorSeriesAtStart = testutil.CollectAndCount(pruneStepErrors)
	stepSecondsSeriesAtStart = testutil.CollectAndCount(pruneStepSeconds)
}

// Each labelled reclaim counter exports every label value at zero before its first event, so the
// dashboard's increase() sees that event once a scrape has seen the zero; a series born at one hides it.
func TestReclaimCountersExportEveryLabelFromTheStart(t *testing.T) {
	require.GreaterOrEqual(t, testutil.CollectAndCount(partitionsDropped), 4)
	require.GreaterOrEqual(t, testutil.CollectAndCount(bodiesCarried), 2)
	require.Equal(t, 7, stepErrorSeriesAtStart, "the range-ahead step, the four reclaim steps, the statistics refresh and the horizon read")
	require.Equal(t, 7, stepSecondsSeriesAtStart, "the range-ahead step, the four reclaim steps, the statistics refresh and the horizon read")
	require.GreaterOrEqual(t, testutil.CollectAndCount(stampNoWinner), 2)
	require.GreaterOrEqual(t, testutil.CollectAndCount(noIdentityReached), 2)
	require.Equal(t, 1, stampSkipSeriesAtStart, "the held-lock skip")
}
