package subtreeprocessor

import (
	"context"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/stretchr/testify/require"
)

// Issue 2269, plan PR 7b: the fast path's final drain runs after the reorg has answered, through the
// deferred-drain mechanism of a single block (deferredBlockDrain). The reorg publishes its template after
// the marks; the queue that built up meanwhile is drained afterwards, and the winners' set the reorg kept
// (keepMinedSet) filters later batches while a transaction the winners mined may still be queued.

// settableClock is a clock a test moves while the processor reads it.
type settableClock struct{ nanos atomic.Int64 }

func (c *settableClock) set(t time.Time) { c.nanos.Store(t.UnixNano()) }
func (c *settableClock) Now() time.Time  { return time.Unix(0, c.nanos.Load()) }

// drainCutoffClock advances after the phase timer and drain have sampled their start time.
type drainCutoffClock struct {
	base  time.Time
	reads int
}

func (c *drainCutoffClock) Now() time.Time {
	c.reads++
	if c.reads <= 2 {
		return c.base
	}

	return c.base.Add(16 * time.Second)
}

type cleanupClockLogger struct {
	*phaseLogger
	clock *settableClock
	base  time.Time
}

func (l *cleanupClockLogger) Errorf(string, ...interface{}) {
	l.clock.set(l.base.Add(16 * time.Second))
}

// queueScenarioTxs puts the scenario's transactions in the processor's queue as one batch.
func queueScenarioTxs(t testing.TB, sc *reorgScenario, ids []scenarioID) {
	t.Helper()

	nodes := make([]subtreepkg.Node, len(ids))
	inpoints := make([]*subtreepkg.TxInpoints, len(ids))

	for i, id := range ids {
		tx := sc.tx(t, id)
		nodes[i], inpoints[i] = tx.node, &tx.inpoints
	}

	sc.stp.AddBatch(nodes, inpoints)
}

// queueIntake queues n transactions no block holds, as startIntake does, and returns their ids.
func queueIntake(t testing.TB, sc *reorgScenario, from, n int) []scenarioID {
	t.Helper()

	ids := make([]scenarioID, n)
	nodes := make([]subtreepkg.Node, n)
	inpoints := make([]*subtreepkg.TxInpoints, n)

	for i := range n {
		ids[i] = kindIntake | scenarioID(from+i)
		p := voutZeroInpoints(sc.confirmedParent(ids[i]))
		nodes[i] = subtreepkg.Node{Hash: sc.hash(ids[i]), Fee: 200, SizeInBytes: 250}
		inpoints[i] = &p
	}

	sc.stp.AddBatch(nodes, inpoints)

	return ids
}

// firstBlockWinnerOnly returns n winner-only transactions of the first forward block.
func firstBlockWinnerOnly(t testing.TB, sc *reorgScenario, n int) []scenarioID {
	t.Helper()

	var ids []scenarioID

	for _, id := range sc.winnerIDs[:len(sc.winnerIDs)/2] {
		if id.kind() == kindWinnerOnly && len(ids) < n {
			ids = append(ids, id)
		}
	}

	require.Len(t, ids, n)

	return ids
}

// onFirstFastBeat runs fn once, at the first progress beat of the fast path, which is after the reorg's
// own head drain: what arrives then is what the final drain exists for.
func onFirstFastBeat(sc *reorgScenario, fn func()) {
	fired := false

	sc.stp.SetProgressHook(func() {
		if !fired && sc.stp.reorgPendingD1 != nil {
			fired = true

			fn()
		}
	})
}

// indexOfLine is the position of the first logged line that starts with prefix, or -1.
func (l *phaseLogger) indexOfLine(prefix string) int {
	l.mu.Lock()
	defer l.mu.Unlock()

	return slices.IndexFunc(l.lines, func(line string) bool { return len(line) >= len(prefix) && line[:len(prefix)] == prefix })
}

func newDeferredDrainScenario(t *testing.T) (*reorgScenario, *phaseLogger) {
	t.Helper()

	return newDeferredDrainScenarioWith(t, smallScenarioConfig())
}

func newDeferredDrainScenarioWith(t *testing.T, cfg reorgScenarioConfig) (*reorgScenario, *phaseLogger) {
	t.Helper()

	sc := newReorgScenario(t, cfg)
	sc.stp.settings.BlockAssembly.ReorgFastPath = true

	logger := &phaseLogger{}
	sc.stp.logger = logger

	return sc, logger
}

// The reorg answers after the marks with the queue untouched, and the drain runs after it.
func TestReorgScenario_FastPathPublishesTheTemplateBeforeTheDrain(t *testing.T) {
	t.Parallel()

	sc, logger := newDeferredDrainScenario(t)

	var arrivals, winners []scenarioID

	onFirstFastBeat(sc, func() {
		arrivals = queueIntake(t, sc, 0, 30)
		winners = firstBlockWinnerOnly(t, sc, 5)
		queueScenarioTxs(t, sc, winners)
	})

	require.NoError(t, sc.runWithoutDrain(t))
	require.Len(t, arrivals, 30)

	require.EqualValues(t, 35, sc.stp.QueueLength(), "the queue is not drained before the reorg answers")
	require.Equal(t, sc.expectedOrderAfter(), txHashes(assemblyNodes(sc.stp)), "the template holds the reorg's result only")
	require.NotContains(t, logger.phases("reorgBlocks"), "fast_drain")
	require.Empty(t, logger.phases("reorgDrain"), "the drain has not started")
	require.NotNil(t, sc.stp.pendingReorgDrain)

	sc.stp.runDeferredReorgDrain(context.Background())

	require.Zero(t, sc.stp.QueueLength())
	require.Nil(t, sc.stp.pendingReorgDrain)

	want := slices.Concat(sc.expectedOrderAfter(), sc.hashes(arrivals))
	require.Equal(t, want, txHashes(assemblyNodes(sc.stp)), "the drain adds what no winner mined and drops what a winner mined")

	for _, id := range winners {
		require.False(t, sc.stp.currentTxMap.Exists(sc.hash(id)), "a transaction of the first block is dropped by the drain")
	}

	requireAssemblyValid(t, sc.stp, sc.onChainAfter)

	marks, drain := logger.indexOfLine("[reorgBlocks] phase marks took"), logger.indexOfLine("[reorgDrain] phase fast_drain took")
	require.NotEqual(t, -1, marks)
	require.Greater(t, drain, marks, "the drain is logged after the marks")
	require.Greater(t, drain, logger.indexOfLine("[reorgBlocks] phases total="), "and after the reorg's own summary")
}

// The set of transactions to mark off the longest chain is read before the drain, and what the drain
// adds changes neither marks nor the set.
func TestReorgScenario_FastPathMarksAreSettledBeforeTheDrain(t *testing.T) {
	t.Parallel()

	sc, _ := newDeferredDrainScenario(t)

	onFirstFastBeat(sc, func() {
		queueIntake(t, sc, 0, 30)
		// a transaction of the lost block that arrives again: the map holds it, so the drain drops it
		queueScenarioTxs(t, sc, []scenarioID{sc.lostIDs[0]})
	})

	require.NoError(t, sc.runWithoutDrain(t))
	require.EqualValues(t, 31, sc.stp.QueueLength(), "the drain has not run when the marks are done")

	falseBefore, trueBefore := sortedHashes(sc.utxo.marked(false)), sortedHashes(sc.utxo.marked(true))
	require.Equal(t, sortedHashes(sc.expectedMarkFalse()), falseBefore)

	sc.stp.runDeferredReorgDrain(context.Background())

	require.Equal(t, falseBefore, sortedHashes(sc.utxo.marked(false)), "the drain marks nothing")
	require.Equal(t, trueBefore, sortedHashes(sc.utxo.marked(true)), "the drain marks nothing")
}

// A failure of the drain after the reorg answered is not a failed reorg: the committed state stays, a
// reset is requested, and the reset releases the filter.
func TestReorgScenario_FastPathDrainFailureAfterTheCommitRequestsAReset(t *testing.T) {
	t.Parallel()

	sc, logger := newDeferredDrainScenario(t)

	onFirstFastBeat(sc, func() { queueIntake(t, sc, 0, 30) })

	require.NoError(t, sc.runWithoutDrain(t))

	committed := txHashes(assemblyNodes(sc.stp))
	committedTip := *sc.stp.GetCurrentBlockHeader().Hash()
	require.Equal(t, sc.expectedOrderAfter(), committed)

	base := time.Now()
	clk := &settableClock{}
	clk.set(base)
	sc.stp.clock = clk
	sc.stp.logger = &cleanupClockLogger{phaseLogger: logger, clock: clk, base: base}

	// a cancelled context (shutdown) makes the parallel build of the drain fail
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	sc.stp.runDeferredReorgDrain(ctx)

	require.True(t, sc.stp.TakeDrainResetRequested(), "a failed drain requests a reset")
	require.Equal(t, []string{"after_last_phase"}, logger.phases("reorgDrain"), "the failed drain is recorded as the phase that failed, not as fast_drain")
	require.Contains(t, logger.summary("reorgDrain"), " total=0s ", "post-error cleanup is excluded from the failure duration")
	require.Contains(t, logger.summary("reorgDrain"), " after_last_phase=0s", "the failed phase ends before cleanup")
	require.False(t, sc.stp.failedForkReorgNeedsReset.Load(), "the reorg itself succeeded")
	require.Equal(t, committedTip, *sc.stp.GetCurrentBlockHeader().Hash())
	require.Equal(t, committed, txHashes(assemblyNodes(sc.stp))[:len(committed)], "what the reorg committed is untouched")
	require.Equal(t, sortedHashes(sc.expectedMarkFalse()), sortedHashes(sc.utxo.marked(false)))

	require.Equal(t, 1, sc.stp.keptMinedSetCount(), "until the reset, a batch dequeued meanwhile is still filtered by the winners' set")

	require.NoError(t, sc.stp.reset(sc.forward[len(sc.forward)-1].Header, nil, nil, false, func() error { return nil }))
	require.Zero(t, sc.stp.keptMinedSetCount(), "the reset discards the queue, and with it the kept set")
}

// A batch queued before the winners' set was kept stays protected when a long drain leaves it behind.
func TestReorgScenario_FastPathKeepsWindowHeldWinnersAfterALongDrain(t *testing.T) {
	t.Parallel()

	sc, _ := newDeferredDrainScenario(t)
	sc.stp.settings.BlockAssembly.DoubleSpendWindow = 5 * time.Second
	sc.stp.settings.BlockAssembly.MinedTxSetRetention = 10 * time.Second

	base := time.Now()
	clk := &settableClock{}
	clk.set(base)
	sc.stp.clock, sc.stp.queue.clock = clk, clk

	mined := firstBlockWinnerOnly(t, sc, 1)
	var fresh []scenarioID
	onFirstFastBeat(sc, func() {
		queueScenarioTxs(t, sc, mined)
		fresh = queueIntake(t, sc, 0, 1)
	})

	require.NoError(t, sc.runWithoutDrain(t))
	require.EqualValues(t, 2, sc.stp.QueueLength())

	sc.stp.clock = &drainCutoffClock{base: base}
	sc.stp.runDeferredReorgDrain(context.Background())
	require.EqualValues(t, 2, sc.stp.QueueLength(), "the fixed window cutoff leaves both batches queued")

	validFromMillis := sc.stp.clock.Now().Add(-sc.stp.settings.BlockAssembly.DoubleSpendWindow).UnixMilli()
	batch, found := sc.stp.queue.dequeueBatch(validFromMillis)
	require.True(t, found, "the ordinary dequeue can now take the held batch")
	require.Equal(t, sc.hash(mined[0]), batch.nodes[0].Hash)

	sc.stp.pruneMinedSets()
	sc.stp.filterRecentlyMined([]*TxBatch{batch}, nil)
	require.Empty(t, batch.nodes, "the winner must be filtered before its protection expires")

	sc.stp.pruneMinedSets()
	require.Equal(t, 1, sc.stp.keptMinedSetCount(), "the set stays until the last held batch is checked")

	batch, found = sc.stp.queue.dequeueBatch(validFromMillis)
	require.True(t, found)
	sc.stp.filterRecentlyMined([]*TxBatch{batch}, nil)
	require.Equal(t, []chainhash.Hash{sc.hash(fresh[0])}, txHashes(batch.nodes))

	sc.stp.pruneMinedSets()
	require.Zero(t, sc.stp.keptMinedSetCount(), "the set expires once the held batches are checked")
}

// A reorg that fails leaves no drain behind.
func TestReorgScenario_FastPathFailedReorgLeavesNoDeferredDrain(t *testing.T) {
	t.Parallel()

	sc, r, _ := newAwaitedStoreScenario(t, 5*time.Second, failAwaited)
	_ = r

	onFirstFastBeat(sc, func() { queueIntake(t, sc, 0, 10) })

	var rec fastPathRun

	require.Error(t, recordingFastPath(&rec)(t, sc))
	require.True(t, rec.applied, "declined: %v", rec.reasons)

	require.Nil(t, sc.stp.pendingReorgDrain)
}

// Design section 5 item 10: a transaction a winner mined can miss the drain, here because the
// double-spend window holds its batch back, and reach an ordinary dequeue later. It is classified against
// the winners' set the reorg kept, which is still within its retention.
func TestReorgScenario_FastPathFiltersALateBatchAgainstTheKeptSet(t *testing.T) {
	t.Parallel()

	sc, _ := newDeferredDrainScenario(t)
	sc.stp.settings.BlockAssembly.DoubleSpendWindow = 5 * time.Second
	sc.stp.settings.BlockAssembly.MinedTxSetRetention = 10 * time.Second

	base := time.Now()
	clk := &settableClock{}
	clk.set(base)
	sc.stp.clock, sc.stp.queue.clock = clk, clk

	mined := firstBlockWinnerOnly(t, sc, 3)
	queueScenarioTxs(t, sc, mined)
	fresh := queueIntake(t, sc, 0, 3)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	sc.stp.Start(ctx)

	require.NoError(t, sc.stp.Reorg([]*model.Block{sc.lost}, sc.forward))

	require.Eventually(t, func() bool { return !sc.stp.DrainingAfterBlock() }, 5*time.Second, time.Millisecond)
	require.EqualValues(t, 6, sc.stp.QueueLength(), "the window holds both batches past the drain")

	clk.set(base.Add(6 * time.Second)) // past the window, inside the retention

	require.Eventually(t, func() bool { return sc.stp.QueueLength() == 0 }, 5*time.Second, time.Millisecond)

	hashes := sc.stp.GetTransactionHashes(ctx)

	for _, id := range mined {
		require.NotContains(t, hashes, sc.hash(id), "a transaction a winner mined never reaches a template")
		require.False(t, sc.stp.GetCurrentTxMap().Exists(sc.hash(id)))
	}

	for _, id := range fresh {
		require.Contains(t, hashes, sc.hash(id))
	}

}

// Through the dispatcher: the reorg answers while the drain is still held, block assembly is told the
// processor is busy with it, a mining candidate asked for meanwhile is answered at once from the state
// before the drain, and the drain then runs to the end.
func TestReorgScenario_FastPathDispatcherAnswersBeforeTheDrainRuns(t *testing.T) {
	newTip := func(sc *reorgScenario) chainhash.Hash { return *sc.forward[len(sc.forward)-1].Header.Hash() }

	tests := []struct {
		name        string
		subtreeSize int
		check       func(t *testing.T, sc *reorgScenario, incomplete, precomputed *PrecomputedMiningData)
	}{
		{
			name:        "completed subtrees",
			subtreeSize: 64,
			check: func(t *testing.T, sc *reorgScenario, incomplete, precomputed *PrecomputedMiningData) {
				require.Nil(t, incomplete, "with completed subtrees there is no incomplete snapshot: candidates use the precomputed data")
				require.NotNil(t, precomputed, "a caller gets mining data while the drain runs")
				require.NotEmpty(t, precomputed.Subtrees)
				require.Equal(t, newTip(sc), *precomputed.PreviousHeader.Hash(), "the mining data builds on the new tip")
			},
		},
		{
			name:        "only an open subtree",
			subtreeSize: 4096,
			check: func(t *testing.T, sc *reorgScenario, incomplete, _ *PrecomputedMiningData) {
				require.NotNil(t, incomplete, "the open subtree copied before the drain is served")
				require.True(t, incomplete.IsFromIncomplete)
				require.Len(t, incomplete.Subtrees, 1)
				require.Greater(t, incomplete.Subtrees[0].Length(), 1, "the copy holds what the reorg left in block assembly")
				require.Equal(t, newTip(sc), *incomplete.PreviousHeader.Hash(), "the copy builds on the new tip")
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := smallScenarioConfig()
			cfg.subtreeSize = tt.subtreeSize

			sent := make(chan NewSubtreeRequest, 1024)
			cfg.storeConsumer = func(req NewSubtreeRequest) {
				select {
				case sent <- req:
				default:
				}

				answerStored(req)
			}

			sc, _ := newDeferredDrainScenarioWith(t, cfg)

			held, release := make(chan struct{}), make(chan struct{})

			drainStartHook = func() {
				close(held)
				<-release
			}

			t.Cleanup(func() { drainStartHook = nil })

			var arrivals []scenarioID

			onFirstFastBeat(sc, func() { arrivals = queueIntake(t, sc, 0, 30) })

			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)

			sc.stp.Start(ctx)

			reorgDone := make(chan error, 1)
			go func() { reorgDone <- sc.stp.Reorg([]*model.Block{sc.lost}, sc.forward) }()

			select {
			case <-held:
			case <-time.After(10 * time.Second):
				t.Fatal("the drain never started")
			}

			select {
			case err := <-reorgDone:
				require.NoError(t, err, "the reorg answers while the drain is held")
			case <-time.After(5 * time.Second):
				t.Fatal("the reorg was held back by its drain")
			}

			require.True(t, sc.stp.DrainingAfterBlock(), "block assembly is told the drain is running")
			require.EqualValues(t, 30, sc.stp.QueueLength(), "the queue is still full")

			start := time.Now()
			incomplete := sc.stp.GetIncompleteSubtreeMiningData(ctx)
			require.Less(t, time.Since(start), time.Second, "a mining candidate asked for meanwhile is not held behind the drain")

			tt.check(t, sc, incomplete, sc.stp.GetPrecomputedMiningData())

			close(release)

			require.Eventually(t, func() bool { return !sc.stp.DrainingAfterBlock() && sc.stp.QueueLength() == 0 }, 5*time.Second, time.Millisecond)

			hashes := sc.stp.GetTransactionHashes(ctx)

			for _, id := range arrivals {
				require.Contains(t, hashes, sc.hash(id))
			}

			if incomplete == nil {
				return
			}

			// the store of the copy served above has not ended, so emptying its map supersedes it
			for {
				select {
				case req := <-sent:
					if req.Subtree != incomplete.Subtrees[0] {
						continue
					}

					req.ParentTxMap.Clear()
					require.True(t, req.Superseded(), "the copy's request does not claim the tx map it carries")

					return
				default:
					t.Fatal("the served copy was not sent to the store")
				}
			}
		})
	}
}
