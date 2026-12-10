package utxoset

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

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

	steps := []string{"bodies", "undo", "containment", "reindex"}
	timedBefore := map[string]uint64{}

	for _, step := range steps {
		timedBefore[step] = histogramCount(t, pruneStepSeconds.WithLabelValues(step))
	}

	pruneAt(t, s, ctx, height, height)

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
		{"tx_mined", "^tx_mined_w[0-9]+$", TxMinedPartitionBlocks},
	} {
		require.Equal(t, float64(oldestPartition(t, s, ctx, c.pattern)*c.width),
			testutil.ToFloat64(retainedFromHeight.WithLabelValues(c.table)), "%s: the oldest partition left", c.table)
		require.Zero(t, testutil.ToFloat64(reclaimOverdue.WithLabelValues(c.table)), "%s: the pass kept up", c.table)
	}
}

// partitionNames lists the tables whose name matches pattern.
func partitionNames(t *testing.T, s *Store, ctx context.Context, pattern string) map[string]bool {
	t.Helper()

	rows, err := s.pool.Query(ctx, `SELECT relname FROM pg_class WHERE relkind = 'r' AND relname ~ $1`, pattern)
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
		`SELECT min(substring(relname from '[0-9]+$')::int) FROM pg_class WHERE relkind = 'r' AND relname ~ $1`,
		pattern).Scan(&oldest))

	return uint32(oldest) //nolint:gosec // a partition number is never negative
}

// histogramCount is how many observations one histogram series holds.
func histogramCount(t *testing.T, o prometheus.Observer) uint64 {
	t.Helper()

	m := &dto.Metric{}
	require.NoError(t, o.(prometheus.Metric).Write(m))

	return m.GetHistogram().GetSampleCount()
}

// A partition is overdue from its due height on, by one block at that height and one more for
// every block after; before it, zero. The table's horizon gauge is the partition's first height.
func TestObserveRetention(t *testing.T) {
	const table = "test_table"

	for _, c := range []struct {
		name                     string
		oldest, width, reclaimAt uint32
		wantFrom, wantOverdue    float64
	}{
		{"not yet due", 2, 48, 143, 96, 0},
		{"due this block and still there", 2, 48, 144, 96, 1},
		{"left behind for 56 more blocks", 2, 48, 200, 96, 57},
		{"journal partition, retention already taken off", 3474, 288, 1_000_224, 1_000_512, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			observeRetention(table, c.oldest, c.width, c.reclaimAt)

			require.Equal(t, c.wantFrom, testutil.ToFloat64(retainedFromHeight.WithLabelValues(table)))
			require.Equal(t, c.wantOverdue, testutil.ToFloat64(reclaimOverdue.WithLabelValues(table)))
		})
	}
}

// The journal parents' horizons come from the pass's own listing less what it dropped, each parent
// on its own, so a pass that stopped partway reports the leaf it stopped at, and one that dropped
// every listed leaf of a parent reports the cutoff.
func TestOldestJournalLeafLeftAfterADropPass(t *testing.T) {
	leaves := []leafState{
		{parent: "spend_journal", name: "spend_journal_4", leaf: 4},
		{parent: "conflict_children", name: "conflict_children_4", leaf: 4},
		{parent: "spend_journal", name: "spend_journal_5", leaf: 5},
		{parent: "conflict_children", name: "conflict_children_6", leaf: 6},
	}

	for _, c := range []struct {
		name   string
		parent string
		gone   []string
		want   uint32
	}{
		{"nothing dropped", "spend_journal", nil, 4},
		{"stopped after the oldest", "spend_journal", []string{"spend_journal_4"}, 5},
		{"the other parent's drop does not count", "conflict_children", []string{"spend_journal_4"}, 4},
		{"conflict leaves are judged on their own", "conflict_children", []string{"conflict_children_4"}, 6},
		{"every listed leaf dropped", "spend_journal", []string{"spend_journal_4", "spend_journal_5"}, 7},
	} {
		gone := map[string]bool{}
		for _, name := range c.gone {
			gone[name] = true
		}

		require.Equal(t, c.want, oldestJournalLeafLeft(leaves, c.parent, gone, 7), c.name)
	}
}

// Each labelled reclaim counter exports every label value at zero before its first event, so the
// dashboard's increase() sees that event once a scrape has seen the zero; a series born at one hides it.
func TestReclaimCountersExportEveryLabelFromTheStart(t *testing.T) {
	require.GreaterOrEqual(t, testutil.CollectAndCount(partitionsDropped), 4)
	require.GreaterOrEqual(t, testutil.CollectAndCount(bodiesCarried), 2)
	require.GreaterOrEqual(t, testutil.CollectAndCount(pruneStepErrors), 4)
	require.GreaterOrEqual(t, testutil.CollectAndCount(pruneStepSeconds), 4)
	require.GreaterOrEqual(t, testutil.CollectAndCount(stampNoWinner), 2)
	require.GreaterOrEqual(t, testutil.CollectAndCount(noIdentityReached), 2)
}
