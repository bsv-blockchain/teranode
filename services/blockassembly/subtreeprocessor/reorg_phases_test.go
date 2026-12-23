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
	t.Parallel()

	cfg := smallScenarioConfig()
	cfg.pending = 30_000 // the remainder of each step is above the parallel threshold
	sc := newReorgScenario(t, cfg)
	sc.stp.settings.BlockAssembly.ParallelSetIfNotExistsThreshold = 10_000

	logger := &phaseLogger{}
	sc.stp.logger = logger

	require.NoError(t, sc.run(t))

	// the wait for pending blocks runs beside the reads and ends before the first change
	want := make([]string, 0, 5+len(sc.forward)*len(forwardStepPhases)+6)
	want = append(want, "upfront_reads", "head_drain", "wait_pending_blocks", "move_back", "move_back_finish")

	for range sc.forward {
		want = append(want, forwardStepPhases...)
	}

	want = append(want, "mark_sets", "store_wait", "marks", "announce", "processed_at", "finalize")

	require.Equal(t, want, logger.phases("reorgBlocks"))

	// On the fast path the wait ends after the plan and before the apply, and is recorded once: the
	// slow path's join after the fast path returns at once.
	fast := newReorgScenario(t, cfg)
	fast.stp.settings.BlockAssembly.ParallelSetIfNotExistsThreshold = 10_000
	fastLogger := &phaseLogger{}
	fast.stp.logger = fastLogger

	require.NoError(t, fastReorgPath(t, fast))

	phases := fastLogger.phases("reorgBlocks")
	require.Equal(t, 1, countOf(phases, "wait_pending_blocks"), "phases: %v", phases)
	require.Less(t, slices.Index(phases, "fast_gates"), slices.Index(phases, "wait_pending_blocks"), "phases: %v", phases)
	require.Less(t, slices.Index(phases, "wait_pending_blocks"), slices.Index(phases, "fast_remove_coinbase"), "phases: %v", phases)

	// A declined fast path ends its own phase, so the slow path's wait counts only the time blocked on it.
	declineCfg := cfg
	declineCfg.coinbaseChildren = 3
	declined := newReorgScenario(t, declineCfg)
	declined.stp.settings.BlockAssembly.ParallelSetIfNotExistsThreshold = 10_000
	declinedLogger := &phaseLogger{}
	declined.stp.logger = declinedLogger

	require.NoError(t, fastReorgPath(t, declined))

	phases = declinedLogger.phases("reorgBlocks")
	require.Equal(t, 1, countOf(phases, "wait_pending_blocks"), "phases: %v", phases)
	require.Equal(t, slices.Index(phases, "fast_declined")+1, slices.Index(phases, "wait_pending_blocks"), "phases: %v", phases)
}

// With a disk tx map the reorg releases the retired maps and their log directories before it
// returns. That is the last phase, so it is in the total; a failed reorg records its failing phase
// before it.
func TestReorgBlocks_DiskMapCleanupIsAPhase(t *testing.T) {
	t.Parallel()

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
	t.Parallel()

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
	t.Parallel()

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
	t.Parallel()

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

// A forward step reports its counts in a fixed order: remainder, hits, last_hit_position, then
// drain_queue, and d2 once the step's block is committed. The reorg's own counts come first and
// mark_true and mark_false after the last step.
func TestReorgBlocks_SummaryCountsHaveAStableOrder(t *testing.T) {
	t.Parallel()

	sc := newReorgScenario(t, smallScenarioConfig())

	logger := &phaseLogger{}
	sc.stp.logger = logger

	require.NoError(t, sc.run(t))

	var names []string
	for _, c := range summaryCounts(logger.summary("reorgBlocks")) {
		names = append(names, c.name)
	}

	want := []string{"pending", "tx_map", "queue"}
	for range sc.forward {
		want = append(want, "remainder", "hits", "last_hit_position", "drain_queue", "d2")
	}

	want = append(want, "mark_true", "mark_false")

	require.Equal(t, want, names)
}

// A forward step without a remainder pass still needs a count group before d2.
func TestMoveForwardBlock_SkippedRemainderStepReportsCountGroup(t *testing.T) {
	for _, tc := range []struct {
		name string
		own  bool
	}{
		{name: "own subtree", own: true},
		{name: "empty block"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stp, block := newMoveForwardCommitBoundaryProcessor(t)

			if tc.own {
				for i := 0; i < 40; i++ {
					n := subtreepkg.Node{Hash: chainhash.HashH([]byte{byte(i), 7}), Fee: 1, SizeInBytes: 100}
					require.NoError(t, stp.AddDirectly(&n, &subtreepkg.TxInpoints{}, true))
				}

				require.NotEmpty(t, stp.chainedSubtrees)
				block.Subtrees = []*chainhash.Hash{stp.chainedSubtrees[0].RootHash()}
			} else {
				block.Subtrees = nil
			}

			logger := &phaseLogger{}
			stp.logger = logger
			stp.phases = newPhaseTimer("reorgBlocks", logger, stp.clock)
			_, _, err := stp.moveForwardBlock(t.Context(), block, true, map[chainhash.Hash]struct{}{}, false, true)
			require.NoError(t, err)
			stp.phases.count("d2", 0)
			stp.phases.finish(false)

			require.Equal(t, []countValue{
				{"remainder", -1}, {"hits", -1}, {"last_hit_position", -1}, {"d2", 0},
			}, summaryCounts(logger.summary("reorgBlocks")))
		})
	}
}

// hits counts the nodes a step's block mined that block assembly held, the lost block's moved-back
// nodes included. No step counts a transaction twice, so the steps sum to the pending hits plus
// the lost transactions the winners also mined.
func TestReorgBlocks_HitsSumToWhatTheWinnersMined(t *testing.T) {
	t.Parallel()

	cfg := smallScenarioConfig()
	cfg.hitsAtFront = true
	sc := newReorgScenario(t, cfg)

	logger := &phaseLogger{}
	sc.stp.logger = logger

	require.NoError(t, sc.run(t))

	hits := countsNamed(logger.summary("reorgBlocks"), "hits")
	require.Len(t, hits, len(sc.forward))

	lostInWinners := len(sc.lostOrder()) - len(sc.rawD1())
	require.NotZero(t, lostInWinners)
	require.Equal(t, len(sc.hits())+lostInWinners, sum(hits))
}

// last_hit_position is the largest index, in the remainder pass's input (the chained subtrees minus
// the ones the block shares, then the current subtree), of a node the block mined. Hits at the
// front of the pending set put it well before the end; scattered hits put it near the end.
func TestReorgBlocks_LastHitPositionTracksWhereTheHitsAre(t *testing.T) {
	t.Parallel()

	// positions returns each step's last hit position and the nodes it held (kept plus flagged).
	positions := func(front bool) (last, held []int) {
		cfg := smallScenarioConfig()
		cfg.hitsAtFront = front
		sc := newReorgScenario(t, cfg)

		logger := &phaseLogger{}
		sc.stp.logger = logger

		require.NoError(t, sc.run(t))

		summary := logger.summary("reorgBlocks")

		held = countsNamed(summary, "remainder")
		for i, h := range countsNamed(summary, "hits") {
			held[i] += h
		}

		return countsNamed(summary, "last_hit_position"), held
	}

	frontLast, frontHeld := positions(true)
	scatteredLast, scatteredHeld := positions(false)

	for i := range scatteredLast {
		require.Greater(t, scatteredLast[i], scatteredHeld[i]*9/10, "step %d, scattered hits", i)
	}

	for i := range frontLast {
		require.GreaterOrEqual(t, frontLast[i], 0, "step %d, hits at the front", i)
		require.Less(t, frontLast[i], frontHeld[i]*3/4, "step %d, hits at the front", i)
	}
}

// The remainder pass reports the exact index of the last node the block mined, counted across the
// subtrees in order and across the lookup chunks of a large subtree.
func TestProcessRemainderTxHashes_ReportsTheExactLastHitPosition(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		sizes    []int
		hits     [][2]int // subtree, index in the subtree
		wantLast int
	}{
		{"no hit", []int{64, 64}, nil, -1},
		{"first subtree", []int{64, 64}, [][2]int{{0, 5}}, 5},
		{"later subtree adds the nodes before it", []int{64, 64}, [][2]int{{0, 5}, {1, 10}}, 64 + 10},
		{"later lookup chunk of a large subtree", []int{64, 32768}, [][2]int{{1, 3}, {1, 20_000}}, 64 + 20_000},
		{"last hit is not the last subtree", []int{64, 64, 64}, [][2]int{{0, 1}, {1, 60}}, 64 + 60},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stp := newRemainderFanOutProcessor(t)
			logger := &phaseLogger{}
			stp.phases = newPhaseTimer("reorgBlocks", logger, stp.clock)

			chained := make([]*subtreepkg.Subtree, len(tt.sizes))
			mined := NewSortedHashSet(len(tt.hits))
			source := NewSplitTxInpointsMap(16)

			for s, size := range tt.sizes {
				st, err := subtreepkg.NewTreeByLeafCount(size)
				require.NoError(t, err)

				for i := 0; i < size; i++ {
					h := chainhash.HashH([]byte(fmt.Sprintf("last-hit-%d-%d", s, i)))
					require.NoError(t, st.AddNode(h, 1, 1))
					source.Set(h, &subtreepkg.TxInpoints{ParentTxHashes: []chainhash.Hash{{1}}})

					for _, hit := range tt.hits {
						if hit == [2]int{s, i} {
							require.NoError(t, mined.Put(h))
						}
					}
				}

				chained[s] = st
			}

			require.NoError(t, mined.Freeze(1))
			require.NoError(t, stp.processRemainderTxHashes(t.Context(), chained, mined, nil, nil, source, true))

			stp.phases.finish(false)

			summary := logger.summary("reorgBlocks")
			require.Equal(t, []int{tt.wantLast}, countsNamed(summary, "last_hit_position"))
			require.Equal(t, []int{len(tt.hits)}, countsNamed(summary, "hits"))
		})
	}
}

// A step that flags nothing reports -1.
func TestReorgBlocks_LastHitPositionIsMinusOneWithoutHits(t *testing.T) {
	t.Parallel()

	cfg := smallScenarioConfig()
	cfg.pendingInWinners = 0
	cfg.lostInWinners = 0
	sc := newReorgScenario(t, cfg)

	logger := &phaseLogger{}
	sc.stp.logger = logger

	require.NoError(t, sc.run(t))

	summary := logger.summary("reorgBlocks")
	require.Equal(t, []int{0, 0}, countsNamed(summary, "hits"))
	require.Equal(t, []int{-1, -1}, countsNamed(summary, "last_hit_position"))
}

// d2 is what a forward step adds to the longest-chain marks: its block's transactions the lost
// block did not have. The steps sum to D2.
func TestReorgBlocks_D2PerStepSumsToWinnerNotLost(t *testing.T) {
	t.Parallel()

	sc := newReorgScenario(t, smallScenarioConfig())

	logger := &phaseLogger{}
	sc.stp.logger = logger

	require.NoError(t, sc.run(t))

	d2 := countsNamed(logger.summary("reorgBlocks"), "d2")
	require.Len(t, d2, len(sc.forward))
	require.Equal(t, len(sc.winnerNotLost()), sum(d2))
	require.NotZero(t, d2[0])
	require.NotZero(t, d2[1])
}

func sum(values []int) int {
	total := 0
	for _, v := range values {
		total += v
	}

	return total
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
	t.Parallel()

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
	t.Parallel()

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
	t.Parallel()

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
			completed: nil, // the wait for pending blocks runs beside the reads, and ends only before a change
			absent:    "upfront_reads",
		},
		{
			name: "late: the longest-chain marks fail after every forward step",
			inject: func(sc *reorgScenario) {
				sc.stp.utxoStore = markFailingStore{Store: sc.stp.utxoStore}
			},
			completed: []string{"move_back_finish", "forward_snapshot", "mark_sets", "store_wait"}, // the stores come before the marks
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
			if len(tt.completed) == 0 {
				require.Empty(t, completed, "the failure is the first phase")
			} else {
				require.Subset(t, completed, tt.completed)
				require.Equal(t, tt.completed[len(tt.completed)-1], completed[len(completed)-1], "the failing phase follows the last completed one")
			}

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

// Issue 2269, plan PR 0b: the time from block assembly seeing the new tip to the processor starting
// the fork reorg is reported, queue wait included, when the request carries when the tip was seen.

var summaryCount = regexp.MustCompile(`^(\w+)=(-?\d+)$`)

type countValue struct {
	name  string
	value int
}

// summaryCounts returns the counts of a summary line, in the order they were recorded. A phase
// time ends in a unit, so it never matches.
func summaryCounts(summary string) []countValue {
	var out []countValue

	for _, field := range strings.Fields(summary) {
		if m := summaryCount.FindStringSubmatch(field); m != nil {
			v, _ := strconv.Atoi(m[2])
			out = append(out, countValue{m[1], v})
		}
	}

	return out
}

// countsNamed returns every value recorded under name, in order.
func countsNamed(summary, name string) []int {
	var out []int

	for _, c := range summaryCounts(summary) {
		if c.name == name {
			out = append(out, c.value)
		}
	}

	return out
}

func tipToStartSamples(t *testing.T) (count uint64, sum float64) {
	t.Helper()

	initPrometheusMetrics()

	m := &dto.Metric{}
	require.NoError(t, prometheusSubtreeProcessorReorgTipToStart.(prometheus.Histogram).Write(m))

	return m.GetHistogram().GetSampleCount(), m.GetHistogram().GetSampleSum()
}

func TestReorgBlocks_ReportsTipToStartWhenTheRequestCarriesIt(t *testing.T) {
	sc := newReorgScenario(t, smallScenarioConfig())

	logger := &phaseLogger{}
	sc.stp.logger = logger
	sc.stp.Start(t.Context())
	before, sumBefore := tipToStartSamples(t)

	require.NoError(t, sc.stp.Reorg([]*model.Block{sc.lost}, sc.forward, WithTipSeenAt(time.Now().Add(-5*time.Second))))

	got := countsNamed(logger.summary("reorgBlocks"), "tip_to_start_ms")
	require.Len(t, got, 1)
	require.GreaterOrEqual(t, got[0], 5000)
	require.Less(t, got[0], 15000)
	require.Equal(t, "tip_to_start_ms", summaryCounts(logger.summary("reorgBlocks"))[0].name, "the first count of the summary")

	after, sumAfter := tipToStartSamples(t)
	require.Equal(t, before+1, after)

	observed := sumAfter - sumBefore
	require.GreaterOrEqual(t, observed, 5.0, "the histogram observed the injected wait, in seconds")
	require.Less(t, observed, 15.0)
}

// The processor is busy with an earlier request while the reorg waits: that wait is part of the time.
func TestReorgBlocks_TipToStartIncludesTheProcessorQueueWait(t *testing.T) {
	t.Parallel()

	sc := newReorgScenario(t, smallScenarioConfig())

	logger := &phaseLogger{}
	sc.stp.logger = logger
	sc.stp.Start(t.Context())

	// The loop answers this request on an unbuffered channel nobody reads, so it stays busy
	// until the test reads it.
	busy := make(chan []chainhash.Hash)
	sc.stp.getTransactionHashesChan <- busy

	seen := time.Now()
	done := make(chan error, 1)

	go func() { done <- sc.stp.Reorg([]*model.Block{sc.lost}, sc.forward, WithTipSeenAt(seen)) }()

	time.Sleep(400 * time.Millisecond)
	<-busy
	require.NoError(t, <-done)

	got := countsNamed(logger.summary("reorgBlocks"), "tip_to_start_ms")
	require.Len(t, got, 1)
	require.GreaterOrEqual(t, got[0], 400)
}

func TestReorgBlocks_ReportsNoTipToStartWithoutATipTime(t *testing.T) {
	sc := newReorgScenario(t, smallScenarioConfig())

	logger := &phaseLogger{}
	sc.stp.logger = logger
	before, _ := tipToStartSamples(t)

	require.NoError(t, sc.run(t))

	require.NotEmpty(t, logger.summary("reorgBlocks"))
	require.Empty(t, countsNamed(logger.summary("reorgBlocks"), "tip_to_start_ms"))
	after, _ := tipToStartSamples(t)
	require.Equal(t, before, after)
}

// A request's tip time belongs to that request only: the processor drops it when the request is
// done, so the next one cannot report it.
func TestReorgBlocks_TipToStartIsDroppedWhenTheRequestIsDone(t *testing.T) {
	t.Parallel()

	sc := newReorgScenario(t, smallScenarioConfig())
	sc.stp.Start(t.Context())

	require.NoError(t, sc.stp.Reorg([]*model.Block{sc.lost}, sc.forward, WithTipSeenAt(time.Now())))

	require.True(t, sc.stp.reorgTipSeenAt.IsZero())
}

// A reset that fails records the phase it failed in, as a failed fork reorg does.
func TestReset_FailedResetRecordsTheFailingPhase(t *testing.T) {
	t.Parallel()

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
	t.Parallel()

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
	t.Parallel()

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
	t.Parallel()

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

				// The fast path (blockassembly_reorgFastPath) declines when the winners mine more of the
				// pending set than is left, so the 90% cases measure a decline plus the slow path; the
				// fast_applied metric says which of the two ran.
				b.Run(name+"/fast=on", func(b *testing.B) {
					benchmarkReorgPath(b, cfg, fastReorgPath)
				})
			}
		}
	}
}

// BenchmarkReorgPathUnderIntake is BenchmarkReorgPath's fast=on case while transactions arrive at 0.3,
// 0.75 and 1.3M tx/s, the rates of the design's drain estimate. critical_path_ms is every phase of the
// reorgBlocks op; drain_off_path_ms is the queue drain that runs after the reorg has answered (the
// reorgDrain op), which is zero while the drain is still part of the reorg. ns/pending_tx covers both,
// and the intake generator's own shutdown.
func BenchmarkReorgPathUnderIntake(b *testing.B) {
	if testing.Short() {
		b.Skip("three intake rates; the benchmark-compare job runs with -short")
	}

	cfg := reorgPathBenchConfig(256<<10, 0.3, false)

	for _, tps := range []int{300_000, 750_000, 1_300_000} {
		b.Run(fmt.Sprintf("intake=%dK/fast=on", tps/1000), func(b *testing.B) {
			benchmarkReorgPath(b, cfg, func(t testing.TB, sc *reorgScenario) error {
				stop := sc.startIntake(tps)
				defer stop()

				return fastReorgPath(t, sc)
			})
		})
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
	offPath := 0.0
	appliedBefore := readFastPathCounts().applied

	for i := 0; i < b.N; i++ {
		b.StopTimer()
		sc := newReorgScenario(b, cfg)
		before := reorgPhaseSeconds("reorgBlocks")
		drainBefore := reorgPhaseSeconds("reorgDrain")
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

		for phase, seconds := range reorgPhaseSeconds("reorgDrain") {
			offPath += seconds - drainBefore[phase]
		}
	}

	b.ReportMetric(float64(total.Nanoseconds())/float64(b.N)/float64(cfg.pending), "ns/pending_tx")

	// the fraction of iterations the fast path applied: 0 on the slow path and when it declined
	b.ReportMetric((readFastPathCounts().applied-appliedBefore)/float64(b.N), "fast_applied")

	for _, phase := range slices.Sorted(maps.Keys(phases)) {
		b.ReportMetric(phases[phase]*1000/float64(b.N), phase+"_ms")
	}

	critical := 0.0
	for _, seconds := range phases {
		critical += seconds
	}

	b.ReportMetric(critical*1000/float64(b.N), "critical_path_ms")
	b.ReportMetric(offPath*1000/float64(b.N), "drain_off_path_ms")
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
