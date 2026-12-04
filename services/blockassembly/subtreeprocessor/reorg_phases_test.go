package subtreeprocessor

import (
	"context"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

// Issue 2269, plan PR 0: every phase of a fork reorg and of a reset gets a wall time, as a log line
// and a histogram observation, so the scaling run shows where a long reorg spends its time.

// phaseLogger records Infof and Debugf lines; everything else is dropped as by TestLogger.
type phaseLogger struct {
	ulogger.TestLogger

	mu    sync.Mutex
	lines []string
}

func (l *phaseLogger) Infof(format string, args ...interface{}) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.lines = append(l.lines, fmt.Sprintf(format, args...))
}

func (l *phaseLogger) Debugf(format string, args ...interface{}) {
	l.Infof(format, args...)
}

var phaseLine = regexp.MustCompile(`^\[(\w+)\] phase (\w+) took `)

// phases returns the phases op logged, in order.
func (l *phaseLogger) phases(op string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()

	var out []string

	for _, line := range l.lines {
		if m := phaseLine.FindStringSubmatch(line); m != nil && m[1] == op {
			out = append(out, m[2])
		}
	}

	return out
}

// summary returns op's summary line.
func (l *phaseLogger) summary(op string) string {
	l.mu.Lock()
	defer l.mu.Unlock()

	for _, line := range l.lines {
		if strings.HasPrefix(line, "["+op+"] phases ") {
			return line
		}
	}

	return ""
}

// steppingClock advances by step on every Now.
type steppingClock struct {
	mu   sync.Mutex
	now  time.Time
	step time.Duration
}

type timedConflictRecoveryStore struct {
	utxo.Store
	clock  *steppingClock
	active atomic.Bool
	calls  atomic.Int32
}

func (s *timedConflictRecoveryStore) LoadConflictRecovery(ctx context.Context, id chainhash.Hash) (*utxo.ConflictRecovery, error) {
	if s.active.Load() {
		s.clock.mu.Lock()
		s.clock.now = s.clock.now.Add(time.Second)
		s.clock.mu.Unlock()
		s.calls.Add(1)
	}

	return s.Store.LoadConflictRecovery(ctx, id)
}

func (c *steppingClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.now = c.now.Add(c.step)

	return c.now
}

func phaseSampleCount(t *testing.T, op, phase string) uint64 {
	t.Helper()

	initPrometheusMetrics()

	m := &dto.Metric{}
	require.NoError(t, prometheusSubtreeProcessorReorgPhase.WithLabelValues(op, phase).(prometheus.Histogram).Write(m))

	return m.GetHistogram().GetSampleCount()
}

// Most forward phases take under 10 ms, so the buckets resolve a millisecond and below, and still
// reach the minutes a phase takes at scale.
func TestReorgPhaseHistogram_ResolvesMillisecondsAndMinutes(t *testing.T) {
	initPrometheusMetrics()

	prometheusSubtreeProcessorReorgPhase.WithLabelValues("unittest", "buckets").Observe(0.0005)

	m := &dto.Metric{}
	require.NoError(t, prometheusSubtreeProcessorReorgPhase.WithLabelValues("unittest", "buckets").(prometheus.Histogram).Write(m))

	buckets := m.GetHistogram().GetBucket()
	require.LessOrEqual(t, buckets[0].GetUpperBound(), 0.001)
	require.GreaterOrEqual(t, buckets[len(buckets)-1].GetUpperBound(), 600.0)
}

func TestPhaseTimer_LogsAndObservesEachPhase(t *testing.T) {
	logger := &phaseLogger{}
	before := phaseSampleCount(t, "unittest", "alpha")

	p := newPhaseTimer("unittest", logger, &steppingClock{step: time.Second})
	p.count("pending", 42)
	p.done("alpha")
	p.done("beta")
	p.finish(false)

	require.Equal(t, []string{"alpha", "beta"}, logger.phases("unittest"), "a success records no tail phase")
	require.Contains(t, logger.lines, "[unittest] phase alpha took 1s")
	require.Equal(t, "[unittest] phases total=2s pending=42 alpha=1s beta=1s", logger.summary("unittest"))
	require.Equal(t, before+1, phaseSampleCount(t, "unittest", "alpha"))
}

func TestPhaseTimer_FailureRecordsTheTimeAfterTheLastPhase(t *testing.T) {
	logger := &phaseLogger{}

	p := newPhaseTimer("unittest", logger, &steppingClock{step: time.Second})
	p.done("alpha")
	p.finish(true)

	require.Equal(t, []string{"alpha", "after_last_phase"}, logger.phases("unittest"),
		"on a failure the time after the last phase is the phase that failed")
	require.Equal(t, "[unittest] phases total=2s alpha=1s after_last_phase=1s", logger.summary("unittest"))
}

func TestPhaseTimer_NilIsANoOp(t *testing.T) {
	var p *phaseTimer

	require.NotPanics(t, func() {
		p.count("x", 1)
		p.done("x")
		p.finish(true)
	})
}

// forwardStepPhases is a forward step over a block of other miners' transactions with a remainder
// at or above the parallel threshold.
var forwardStepPhases = []string{
	"forward_set_build", "forward_conflicts", "forward_reset_state",
	"remainder_flag_copy", "remainder_map_insert", "remainder_build",
	"forward_drain", "forward_commit", "forward_mark_sets", "forward_snapshot",
}

func TestReorgBlocks_LogsEachPhaseOnceInOrder(t *testing.T) {
	cfg := smallScenarioConfig()
	cfg.pending = 30_000 // the remainder of each step is above the parallel threshold
	sc := newReorgScenario(t, cfg)
	sc.stp.settings.BlockAssembly.ParallelSetIfNotExistsThreshold = 10_000

	logger := &phaseLogger{}
	sc.stp.logger = logger

	require.NoError(t, sc.run(t))

	want := []string{"wait_pending_blocks", "upfront_reads", "head_drain", "move_back", "move_back_finish"}
	for range sc.forward {
		want = append(want, forwardStepPhases...)
	}

	want = append(want, "mark_sets", "marks", "store_wait", "processed_at", "finalize")

	require.Equal(t, want, logger.phases("reorgBlocks"))
}

// With a disk tx map the reorg releases the retired maps and their log directories before it
// returns. That is the last phase, so it is in the total; a failed reorg records its failing phase
// before it.
func TestReorgBlocks_DiskMapCleanupIsAPhase(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprintf("failed %t", fail), func(t *testing.T) {
			cfg := smallScenarioConfig()
			cfg.diskTxMap = true
			sc := newReorgScenario(t, cfg)

			logger := &phaseLogger{}
			sc.stp.logger = logger
			sc.stp.clock = &steppingClock{now: time.Now(), step: time.Second}

			if fail {
				sc.stp.subtreeStore = openFailingStore{Memory: sc.blobStore, key: *sc.forward[0].Subtrees[0]}
				require.Error(t, sc.run(t))
			} else {
				require.NoError(t, sc.run(t))
			}

			phases := logger.phases("reorgBlocks")
			require.Equal(t, "disk_map_cleanup", phases[len(phases)-1])

			if fail {
				require.Equal(t, "after_last_phase", phases[len(phases)-2])
			}

			// The stepping clock makes every phase whole seconds, and the total is their sum, so the
			// cleanup is in it.
			summary := logger.summary("reorgBlocks")
			require.Contains(t, summary, " disk_map_cleanup=1s")

			sum := 0

			for _, m := range regexp.MustCompile(` ([a-z_0-9]+)=(\d+)s`).FindAllStringSubmatch(summary, -1) {
				if m[1] == "total" {
					continue
				}

				n, err := strconv.Atoi(m[2])
				require.NoError(t, err)

				sum += n
			}

			require.Contains(t, summary, fmt.Sprintf("total=%ds ", sum))
		})
	}
}

// A storage error that lands on the disk tx map of a failed forward step after the step's own checks
// (a late write failing) is in the error the reorg returns, though the cleanup of the retired maps
// drains them.
func TestReorgBlocks_FailedStepKeepsItsDiskTxMapError(t *testing.T) {
	cfg := smallScenarioConfig()
	cfg.diskTxMap = true
	sc := newReorgScenario(t, cfg)

	store := &stepRestoreStore{Store: sc.stp.utxoStore}
	store.failCoinbaseOf.Store(sc.forward[0].CoinbaseTx.TxIDChainHash())
	sc.stp.utxoStore = store

	cause := errors.NewStorageError("log write failed")

	// The failed step has returned by the time its failing phase is recorded.
	sc.stp.logger = &arrivalLogger{onPhase: func(phase string) {
		if phase == "after_last_phase" {
			sc.stp.diskTxMap.recordErr(cause)
		}
	}}

	err := sc.run(t)
	require.ErrorContains(t, err, "error processing coinbase utxos")
	require.ErrorContains(t, err, "log write failed")
}

// A forward step has no remainder or drain phase for a block without subtrees or one that takes the
// own-block branch, so each is a phase of its own and its time is not part of the next phase.
func TestReorgBlocks_StepsWithoutADrainLogTheirOwnPhase(t *testing.T) {
	t.Run("block without subtrees", func(t *testing.T) {
		sc := newReorgScenario(t, smallScenarioConfig())
		sc.forward[1].Subtrees = nil

		logger := &phaseLogger{}
		sc.stp.logger = logger

		require.NoError(t, sc.run(t))

		phases := logger.phases("reorgBlocks")
		require.Equal(t, 1, countOf(phases, "forward_empty_block"))
		require.Equal(t, 1, countOf(phases, "forward_drain"), "the other step has a block to drain against")
	})

	t.Run("own block", func(t *testing.T) {
		stp := newTestProcessorNoStart(t)
		logger := &phaseLogger{}
		stp.phases = newPhaseTimer("reorgBlocks", logger, stp.clock)

		current, err := subtreepkg.NewTreeByLeafCount(8)
		require.NoError(t, err)

		mined := NewSortedHashSet(0)
		require.NoError(t, mined.Freeze(1))

		require.NoError(t, stp.processRemainderTransactionsAndDequeue(t.Context(), &RemainderTransactionParams{
			Block:            &model.Block{Header: blockHeader, CoinbaseTx: coinbaseTx},
			CurrentSubtree:   current,
			TransactionMap:   mined,
			CurrentTxMap:     NewSplitTxInpointsMap(16),
			SkipNotification: true,
		}))

		stp.phases.finish(false)
		require.Equal(t, []string{"forward_own_block"}, logger.phases("reorgBlocks"))
	})
}

// A small remainder takes the sequential branch, and the summary carries the starting sizes and the marks.
func TestReorgBlocks_SmallRemainderLogsTheSequentialPhase(t *testing.T) {
	sc := newReorgScenario(t, smallScenarioConfig())
	sc.stp.settings.BlockAssembly.ParallelSetIfNotExistsThreshold = 10_000

	logger := &phaseLogger{}
	sc.stp.logger = logger

	require.NoError(t, sc.run(t))

	phases := logger.phases("reorgBlocks")
	require.Contains(t, phases, "remainder_add_nodes")
	require.NotContains(t, phases, "remainder_map_insert")

	summary := logger.summary("reorgBlocks")
	require.NotEmpty(t, summary)

	for _, want := range []string{
		" pending=2000 ",
		" tx_map=2000 ",
		" queue=0 ",
		fmt.Sprintf(" mark_true=%d ", len(sc.winnerNotLost())),
		fmt.Sprintf(" mark_false=%d ", len(sc.rawD1())),
	} {
		require.Contains(t, summary, want)
	}
}

func TestReset_LogsEachPhaseOnceInOrder(t *testing.T) {
	sc := newReorgScenario(t, smallScenarioConfig())

	logger := &phaseLogger{}
	sc.stp.logger = logger
	clock := &steppingClock{now: time.Now()}
	sc.stp.clock = clock
	store := &timedConflictRecoveryStore{Store: sc.stp.utxoStore, clock: clock}
	sc.stp.utxoStore = store
	before := phaseSampleCount(t, "reset", "conflict_intents")

	require.NoError(t, sc.stp.reset(sc.genesis, []*model.Block{sc.lost}, sc.forward, false, func() error {
		store.active.Store(true)
		return nil
	}))

	require.Equal(t, []string{
		"upfront_reads", "mark_assembly", "clear_and_retire", "move_back", "move_forward", "post_process", "queue_discard", "conflict_intents",
	}, logger.phases("reset"))

	// Each timed call took one second, however many the cleanup makes: the phase and the total carry
	// all of them.
	calls := store.calls.Load()
	require.Positive(t, calls)
	require.Contains(t, logger.summary("reset"), fmt.Sprintf("total=%ds ", calls))
	require.Contains(t, logger.summary("reset"), fmt.Sprintf(" conflict_intents=%ds", calls))
	require.Equal(t, before+1, phaseSampleCount(t, "reset", "conflict_intents"))
}

func TestMoveForwardBlock_OutsideAReorgLogsNoPhases(t *testing.T) {
	sc := newReorgScenario(t, smallScenarioConfig())

	logger := &phaseLogger{}
	sc.stp.logger = logger

	// Move back to genesis first so the first forward block is a plain move forward.
	require.NoError(t, sc.stp.reorgBlocks(t.Context(), []*model.Block{sc.lost}, []*model.Block{}))

	logger.mu.Lock()
	logger.lines = nil
	logger.mu.Unlock()

	_, _, err := sc.stp.moveForwardBlock(t.Context(), sc.forward[0], true, map[chainhash.Hash]struct{}{}, false, false)
	require.NoError(t, err)

	require.Empty(t, slices.Concat(logger.phases("reorgBlocks"), logger.phases("reset"), logger.phases("moveForwardBlock")))
}

// A catch-up (nothing to move back) is not a fork reorg: it must not be recorded as one.
func TestReorgBlocks_CatchUpLogsNoPhases(t *testing.T) {
	sc := newReorgScenario(t, smallScenarioConfig())

	// Back to genesis, then catch up onto the winners.
	require.NoError(t, sc.stp.reorgBlocks(t.Context(), []*model.Block{sc.lost}, []*model.Block{}))

	logger := &phaseLogger{}
	sc.stp.logger = logger

	require.NoError(t, sc.stp.reorgBlocks(t.Context(), []*model.Block{}, sc.forward))
	require.Equal(t, sc.forward[len(sc.forward)-1].Header.Hash(), sc.stp.GetCurrentBlockHeader().Hash())

	require.Empty(t, logger.phases("reorgBlocks"))
	require.Empty(t, logger.summary("reorgBlocks"))
}

// A fork reorg that fails part way records the phase it failed in as the time after its last
// completed phase, and still logs its summary. The late row fails after every forward step.
func TestReorgBlocks_FailedReorgRecordsTheFailingPhase(t *testing.T) {
	tests := []struct {
		name      string
		inject    func(sc *reorgScenario)
		completed []string // phases that must have completed, in order, before the failing one
		absent    string   // the phase that failed, which must not be recorded as completed
	}{
		{
			name: "early: the subtrees of the winning blocks cannot be opened",
			// The second forward block has a subtree that cannot be opened. The subtrees of every
			// winning block are opened before anything moves, so the reads fail.
			inject: func(sc *reorgScenario) {
				sc.stp.subtreeStore = openFailingStore{Memory: sc.blobStore, key: *sc.forward[1].Subtrees[0]}
			},
			completed: []string{"wait_pending_blocks"},
			absent:    "upfront_reads",
		},
		{
			name: "late: the longest-chain marks fail after every forward step",
			inject: func(sc *reorgScenario) {
				sc.stp.utxoStore = markFailingStore{Store: sc.stp.utxoStore}
			},
			completed: []string{"move_back_finish", "forward_snapshot", "mark_sets"},
			absent:    "marks",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sc := newReorgScenario(t, smallScenarioConfig())
			tt.inject(sc)

			logger := &phaseLogger{}
			sc.stp.logger = logger

			require.Error(t, sc.run(t))

			phases := logger.phases("reorgBlocks")
			require.Equal(t, "after_last_phase", phases[len(phases)-1], "the failure is the last phase recorded")
			require.Equal(t, 1, countOf(phases, "after_last_phase"))
			require.NotContains(t, phases, tt.absent)

			completed := phases[:len(phases)-1]
			require.Subset(t, completed, tt.completed)
			require.Equal(t, tt.completed[len(tt.completed)-1], completed[len(completed)-1], "the failing phase follows the last completed one")

			summary := logger.summary("reorgBlocks")
			require.NotEmpty(t, summary)
			require.Contains(t, summary, " after_last_phase=")

			for _, phase := range tt.completed {
				require.Contains(t, summary, " "+phase+"=")
			}
		})
	}
}

// markFailingStore fails every longest-chain mark.
type markFailingStore struct {
	utxo.Store
}

func (markFailingStore) MarkTransactionsOnLongestChain(context.Context, []chainhash.Hash, bool) error {
	return errors.NewStorageError("mark failed")
}

func countOf(s []string, v string) int {
	n := 0

	for _, x := range s {
		if x == v {
			n++
		}
	}

	return n
}

// A reset that fails records the phase it failed in, as a failed fork reorg does.
func TestReset_FailedResetRecordsTheFailingPhase(t *testing.T) {
	sc := newReorgScenario(t, smallScenarioConfig())

	sc.stp.subtreeStore = openFailingStore{Memory: sc.blobStore, key: *sc.forward[0].Subtrees[0]}

	logger := &phaseLogger{}
	sc.stp.logger = logger

	require.Error(t, sc.stp.reset(sc.genesis, []*model.Block{sc.lost}, sc.forward, false, func() error { return nil }))

	// The moveForward subtree check is part of the reads, which never complete.
	require.Equal(t, []string{"after_last_phase"}, logger.phases("reset"))
	require.Contains(t, logger.summary("reset"), " pending=2000 ")
}

// The summary's counts are what a slow reorg is read against, so each one is pinned.
func TestReorgBlocks_SummaryCarriesTheQueueAndRemainderCounts(t *testing.T) {
	sc := newReorgScenario(t, smallScenarioConfig())

	// Nothing dequeues while the processor is not started, so the queue holds what intake sent.
	stop := sc.startIntake(100_000)
	require.Eventually(t, func() bool { return sc.stp.QueueLength() > 0 }, 10*time.Second, 5*time.Millisecond)

	sent := stop()

	logger := &phaseLogger{}
	sc.stp.logger = logger

	require.NoError(t, sc.run(t))

	summary := logger.summary("reorgBlocks")
	require.Contains(t, summary, fmt.Sprintf(" queue=%d ", sent))
	// The head drain took the queue, so a forward step drains only what arrived since.
	require.Equal(t, len(sc.forward), strings.Count(summary, " drain_queue="), "one drain count per forward step")
	require.Equal(t, len(sc.forward), strings.Count(summary, " remainder="), "one remainder count per forward step")
	require.Regexp(t, ` remainder=[1-9]\d* `, summary)
}

// arrivalLogger runs onPhase on the debug line of each phase, on the goroutine that ended it.
type arrivalLogger struct {
	phaseLogger
	onPhase func(phase string)
}

func (l *arrivalLogger) Debugf(format string, args ...interface{}) {
	l.phaseLogger.Debugf(format, args...)

	if m := phaseLine.FindStringSubmatch(fmt.Sprintf(format, args...)); m != nil {
		l.onPhase(m[2])
	}
}

// A panic part way through a fork reorg records the phase it was in as after_last_phase, logs the
// summary, and still propagates.
func TestReorgBlocks_PanicRecordsTheFailingPhase(t *testing.T) {
	sc := newReorgScenario(t, smallScenarioConfig())

	logger := &arrivalLogger{onPhase: func(phase string) {
		if phase == "forward_reset_state" {
			panic("boom")
		}
	}}
	sc.stp.logger = logger

	require.PanicsWithValue(t, "boom", func() { _ = sc.run(t) })

	phases := logger.phases("reorgBlocks")
	require.Equal(t, "after_last_phase", phases[len(phases)-1])
	require.Equal(t, 1, countOf(phases, "after_last_phase"))
	require.Contains(t, phases, "move_back_finish")
	require.NotContains(t, phases, "forward_commit")
	require.Contains(t, logger.summary("reorgBlocks"), " after_last_phase=")
}

// drain_queue is how many transactions a forward step finds in the queue: the ones that arrived
// since the head drain. They arrive while the first step runs, so it reports them and the second
// reports none.
func TestReorgBlocks_DrainQueueCountIsWhatArrivedSinceTheLastDrain(t *testing.T) {
	sc := newReorgScenario(t, smallScenarioConfig())

	const arrivals = 7

	sent := false
	logger := &arrivalLogger{onPhase: func(phase string) {
		if phase != "forward_reset_state" || sent {
			return
		}

		sent = true
		nodes := make([]subtreepkg.Node, arrivals)
		inpoints := make([]*subtreepkg.TxInpoints, arrivals)

		for i := range arrivals {
			id := kindIntake | scenarioID(i)
			p := voutZeroInpoints(sc.confirmedParent(id))
			nodes[i] = subtreepkg.Node{Hash: sc.hash(id), Fee: 200, SizeInBytes: 250}
			inpoints[i] = &p
		}

		sc.stp.AddBatch(nodes, inpoints)
	}}
	sc.stp.logger = logger

	require.NoError(t, sc.run(t))
	require.True(t, sent)

	drained := drainQueueRe.FindAllStringSubmatch(logger.summary("reorgBlocks"), -1)
	require.Len(t, drained, len(sc.forward))
	require.Equal(t, strconv.Itoa(arrivals), drained[0][1])

	for _, d := range drained[1:] {
		require.Equal(t, "0", d[1])
	}
}

var drainQueueRe = regexp.MustCompile(` drain_queue=(\d+)`)

// BenchmarkReorgPath times a fork reorg of one block back and two forward through reorgBlocks, the
// production call site, on the scenario shape of issue 2269: the lost block about twice the pending
// set and almost entirely in the winners, the winners taking the oldest pending transactions. It is
// the baseline every reorg change of that issue is measured against.
//
// The name matches the subtreeprocessor-unit filter of the benchmark-compare workflow, which runs
// with -short: under -short only the 256K pending set runs, so the job stays inside its budget. The
// larger sets run without -short. The 125M and larger sizes are the reorgscale suite.
//
// Subtree storage is excluded: the scenario's listener acknowledges each subtree without storing it,
// so store_wait is a channel round trip, not production's writes. Those have their own histogram,
// teranode_blockassembly_subtree_store_step_seconds, from storeSubtreeData.
//
// Each iteration builds a fresh scenario outside the timer, because a reorg consumes its input.
func BenchmarkReorgPath(b *testing.B) {
	sizes := []int{256 << 10}
	if !testing.Short() {
		sizes = append(sizes, 1<<20)
	}

	for _, pending := range sizes {
		for _, hits := range []float64{0.3, 0.9} {
			for _, disk := range []bool{false, true} {
				cfg := reorgPathBenchConfig(pending, hits, disk)
				name := fmt.Sprintf("pending=%dK/hits=%.0f%%/map=%s", pending>>10, hits*100, map[bool]string{false: "memory", true: "disk"}[disk])

				b.Run(name, func(b *testing.B) {
					benchmarkReorgPath(b, cfg, slowReorgPath)
				})
			}
		}
	}
}

func reorgPathBenchConfig(pending int, hits float64, disk bool) reorgScenarioConfig {
	return reorgScenarioConfig{
		seed:             uint64(pending) ^ uint64(hits*100),
		pending:          pending,
		lost:             2 * pending,
		lostInWinners:    0.995,
		pendingInWinners: hits,
		hitsAtFront:      true,
		winnerOnly:       pending / 1000,
		forwardBlocks:    2,
		subtreeSize:      1 << 14,
		diskTxMap:        disk,
		// sqlite marks of synthetic hashes would be most of the time and log mid-line, which
		// breaks benchstat's parsing; the marks are measured on their own against Aerospike.
		skipStoreMarks: true,
	}
}

func benchmarkReorgPath(b *testing.B, cfg reorgScenarioConfig, path reorgPath) {
	b.Helper()
	b.ReportAllocs()

	var total time.Duration

	phases := make(map[string]float64)

	for i := 0; i < b.N; i++ {
		b.StopTimer()
		sc := newReorgScenario(b, cfg)
		before := reorgPhaseSeconds("reorgBlocks")
		b.StartTimer()

		start := time.Now()
		err := path(b, sc)
		total += time.Since(start)

		b.StopTimer()

		// b.Cleanup runs once per round, so without this every iteration's processor, tx map and
		// listener would stay alive during the next timed reorg.
		sc.release()

		if err != nil {
			b.Fatal(err)
		}

		for phase, seconds := range reorgPhaseSeconds("reorgBlocks") {
			phases[phase] += seconds - before[phase]
		}
	}

	b.ReportMetric(float64(total.Nanoseconds())/float64(b.N)/float64(cfg.pending), "ns/pending_tx")

	for _, phase := range slices.Sorted(maps.Keys(phases)) {
		b.ReportMetric(phases[phase]*1000/float64(b.N), phase+"_ms")
	}
}

// reorgPhaseSeconds is the total time reorg_phase_seconds has recorded for each phase of op.
func reorgPhaseSeconds(op string) map[string]float64 {
	initPrometheusMetrics()

	ch := make(chan prometheus.Metric, 64)

	go func() {
		prometheusSubtreeProcessorReorgPhase.Collect(ch)
		close(ch)
	}()

	out := make(map[string]float64)

	for metric := range ch {
		m := &dto.Metric{}
		if err := metric.Write(m); err != nil {
			continue
		}

		var labelOp, phase string

		for _, l := range m.GetLabel() {
			switch l.GetName() {
			case "op":
				labelOp = l.GetValue()
			case "phase":
				phase = l.GetValue()
			}
		}

		if labelOp == op {
			out[phase] = m.GetHistogram().GetSampleSum()
		}
	}

	return out
}
