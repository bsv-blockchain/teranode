package subtreeprocessor

import (
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/stretchr/testify/require"
)

// These tests pin the scenario builder that the issue 2269 reorg tests and benchmarks share, and
// through it the order today's slow path produces for a fork reorg of one block back and two
// forward (design section 1): the transactions only the lost block had, in its order, then the
// pending transactions the winning blocks do not contain, in their order.

func smallScenarioConfig() reorgScenarioConfig {
	return reorgScenarioConfig{
		seed:              1,
		pending:           2000,
		lost:              1000,
		lostInWinners:     0.9,
		pendingInWinners:  0.3,
		winnerOnly:        50,
		forwardBlocks:     2,
		lostAlsoPending:   5,
		pendingChains:     40,
		pendingSpendsLost: 20,
		subtreeSize:       64,
	}
}

func TestReorgScenario_SetsMatchTheConfig(t *testing.T) {
	sc := newReorgScenario(t, smallScenarioConfig())

	require.Len(t, sc.pendingOrder(), 2000)
	require.Len(t, sc.lostOrder(), 1000)
	require.Len(t, sc.forward, 2)
	require.Len(t, sc.rawD1(), 100, "10% of the lost block is not in the winners")
	require.Len(t, sc.hits(), 600, "30% of the pending set is in the winners")

	inPending := 0
	for _, h := range sc.rawD1() {
		if sc.inPending(h) {
			inPending++
		}
	}

	require.Equal(t, 5, inPending, "lostAlsoPending transactions are in the lost block and pending, not in the winners")
}

func TestReorgScenario_StartsValid(t *testing.T) {
	sc := newReorgScenario(t, smallScenarioConfig())

	requireAssemblyValid(t, sc.stp, sc.onChainBefore)
	require.Equal(t, sc.lost.Header.Hash(), sc.stp.GetCurrentBlockHeader().Hash())
	require.Equal(t, sc.pendingOrder(), txHashes(assemblyNodes(sc.stp)))
}

func TestReorgScenario_SlowPathKeepsTheOrder(t *testing.T) {
	for _, disk := range []bool{false, true} {
		t.Run(map[bool]string{false: "in-memory map", true: "disk map"}[disk], func(t *testing.T) {
			cfg := smallScenarioConfig()
			cfg.diskTxMap = disk
			sc := newReorgScenario(t, cfg)

			require.NoError(t, sc.run(t))

			require.Equal(t, sc.forward[len(sc.forward)-1].Header.Hash(), sc.stp.GetCurrentBlockHeader().Hash())
			requireAssemblyValid(t, sc.stp, sc.onChainAfter)
			require.Equal(t, sc.expectedOrderAfter(), txHashes(assemblyNodes(sc.stp)),
				"effective D1 in the lost block's order, then the pending set minus the winners in its order")
		})
	}
}

func TestReorgScenario_SlowPathMarks(t *testing.T) {
	sc := newReorgScenario(t, smallScenarioConfig())

	require.NoError(t, sc.run(t))

	require.ElementsMatch(t, sc.rawD1(), sc.utxo.marked(false), "raw D1 is marked not on the longest chain")
	require.ElementsMatch(t, sc.winnerNotLost(), sc.utxo.marked(true), "D2, the winners minus the lost block, is marked on the longest chain")
}

func TestReorgScenario_IsDeterministic(t *testing.T) {
	a := newReorgScenario(t, smallScenarioConfig())
	b := newReorgScenario(t, smallScenarioConfig())

	require.Equal(t, a.pendingOrder(), b.pendingOrder())
	require.Equal(t, a.lostOrder(), b.lostOrder())
	require.Equal(t, a.lost.Header.Hash(), b.lost.Header.Hash())
}

func txHashes(nodes []subtreepkg.Node) []chainhash.Hash {
	out := make([]chainhash.Hash, 0, len(nodes))

	for _, n := range nodes {
		if n.Hash.Equal(subtreepkg.CoinbasePlaceholderHashValue) {
			continue
		}

		out = append(out, n.Hash)
	}

	return out
}

func TestReorgScenario_IntakeFeedsTheQueueAtItsRate(t *testing.T) {
	sc := newReorgScenario(t, smallScenarioConfig())

	const tps = 100_000

	start := time.Now()
	stop := sc.startIntake(tps)

	require.Eventually(t, func() bool { return sc.stp.QueueLength() > 0 }, 10*time.Second, 5*time.Millisecond)

	sent := stop()
	elapsed := time.Since(start)

	require.Positive(t, sent, "intake sends while it runs")
	// One batch of slack: the ticker sends a batch per 1000/tps seconds and drops ticks when late.
	require.LessOrEqual(t, sent, int(tps*elapsed.Seconds())+1000, "and not faster than its rate")
	require.Equal(t, int64(sent), sc.stp.QueueLength(), "nothing dequeues while the processor is not started")
}

func TestReorgScenario_SkipStoreMarksCountsThem(t *testing.T) {
	cfg := smallScenarioConfig()
	cfg.skipStoreMarks = true
	sc := newReorgScenario(t, cfg)

	require.NoError(t, sc.run(t))

	require.Equal(t, len(sc.rawD1()), sc.utxo.markCount(false))
	require.Equal(t, len(sc.winnerNotLost()), sc.utxo.markCount(true))
	require.Empty(t, sc.utxo.marked(true), "counted, not recorded")
}

// inAssemblyParentEdges counts the transactions in assembly with a parent that is also in assembly.
func inAssemblyParentEdges(stp *SubtreeProcessor) int {
	nodes := txHashes(assemblyNodes(stp))
	inAssembly := make(map[chainhash.Hash]struct{}, len(nodes))

	for _, h := range nodes {
		inAssembly[h] = struct{}{}
	}

	edges := 0

	for _, h := range nodes {
		p, ok := stp.GetCurrentTxMap().Get(h)
		if !ok {
			continue
		}

		for _, parent := range p.ParentTxHashes {
			if _, ok := inAssembly[parent]; ok {
				edges++
			}
		}
	}

	return edges
}

// The order oracle can only catch an ordering bug if some transactions in assembly have parents in
// assembly: pending chains, and pending children of lost-block transactions (D1 must come first).
func TestReorgScenario_HasParentEdgesInsideTheAssembly(t *testing.T) {
	sc := newReorgScenario(t, smallScenarioConfig())
	require.Positive(t, inAssemblyParentEdges(sc.stp), "before the reorg")

	require.NoError(t, sc.run(t))
	require.Greater(t, inAssemblyParentEdges(sc.stp), 20, "after the reorg the D1 parents are in assembly too")
}

// The winning blocks are what the network accepted, so a chain child is never before its parent,
// in the same block or in an earlier one. The blocks are consecutive slices of the winners.
func TestReorgScenario_WinningBlocksPutEachChainChildAfterItsParent(t *testing.T) {
	cfg := smallScenarioConfig()
	cfg.hitsAtFront = true
	cfg.forwardBlocks = 4

	for seed := uint64(1); seed <= 20; seed++ {
		cfg.seed = seed
		sc := newReorgScenario(t, cfg)
		wantWinners := int(math.Round(float64(cfg.lost)*cfg.lostInWinners)) +
			int(math.Round(float64(cfg.pending)*cfg.pendingInWinners)) + cfg.winnerOnly
		require.Equal(t, wantWinners, len(sc.winnerIDs), "seed %d: parent ordering preserves every winner", seed)

		position := make(map[scenarioID]int, len(sc.winnerIDs))
		for i, id := range sc.winnerIDs {
			position[id] = i
		}

		chained := 0

		for i, id := range sc.winnerIDs {
			extra, ok := sc.extraParent[id]
			if !ok {
				continue
			}

			parentPos, inWinners := position[extra.parent]
			if !inWinners {
				continue
			}

			chained++

			require.Less(t, parentPos, i, "seed %d: a chain child comes after its parent", seed)
		}

		require.Positive(t, chained, "seed %d: the winners hold chains", seed)
	}
}

func TestReorgScenario_OracleCatchesAParentMovedAfterItsChild(t *testing.T) {
	sc := newReorgScenario(t, smallScenarioConfig())
	require.NoError(t, sc.run(t))

	nodes := assemblyNodes(sc.stp)
	txMap := sc.stp.GetCurrentTxMap()
	position := make(map[chainhash.Hash]int, len(nodes))

	for i, n := range nodes {
		position[n.Hash] = i
	}

	for i, n := range nodes {
		p, ok := txMap.Get(n.Hash)
		if !ok {
			continue
		}

		for _, parent := range p.ParentTxHashes {
			at, inAssembly := position[parent]
			if !inAssembly {
				continue
			}

			moved := slices.Clone(nodes)
			parentNode := moved[at]
			moved = slices.Delete(moved, at, at+1)
			moved = slices.Insert(moved, i, parentNode) // the child is now at i-1, the parent at i

			require.ErrorContains(t, checkAssemblyOrder(moved, txMap.Get, sc.onChainAfter), "before its parent")

			return
		}
	}

	t.Fatal("no transaction in assembly has a parent in assembly")
}

// Issue 2269, plan PR 2b: a fork reorg stores the subtrees it built before it writes any
// longest-chain mark, and announces them only after the marks. With blockassembly_reorgStoreDeadline
// set, a store that fails or does not finish in time fails the reorg before the marks; a reset
// follows (failedForkReorgNeedsReset). With the deadline at 0 the reorg waits as it always did and a
// write that failed and went to the retry path does not fail it.

// storeRecorder answers store requests and records, for each request, whether it asked to
// announce and how many longest-chain marks had been written when it arrived.
type storeRecorder struct {
	mu        sync.Mutex
	sc        atomic.Pointer[reorgScenario]
	awaited   []int // marks written when each request with a Result arrived
	announced []int // marks written when each request that announces arrived
	answer    func(req NewSubtreeRequest)
}

func (r *storeRecorder) consume(req NewSubtreeRequest) {
	marks := 0
	if sc := r.sc.Load(); sc != nil {
		marks = sc.utxo.markCount(true) + sc.utxo.markCount(false)
	}

	r.mu.Lock()
	if req.Result != nil {
		r.awaited = append(r.awaited, marks)
	}

	if !req.SkipNotification {
		r.announced = append(r.announced, marks)
	}
	r.mu.Unlock()

	r.answer(req)
}

func newAwaitedStoreScenario(t *testing.T, deadline time.Duration, answer func(req NewSubtreeRequest)) (*reorgScenario, *storeRecorder, *phaseLogger) {
	t.Helper()

	r := &storeRecorder{answer: answer}
	cfg := smallScenarioConfig()
	cfg.reorgStoreDeadline = deadline
	cfg.storeConsumer = r.consume

	sc := newReorgScenario(t, cfg)
	r.sc.Store(sc)

	logger := &phaseLogger{}
	sc.stp.logger = logger

	return sc, r, logger
}

// failAwaited answers a store the reorg waits for as failed, and every other one as stored.
func failAwaited(req NewSubtreeRequest) {
	if req.Result != nil {
		req.Result <- StoreResult{Err: errors.NewStorageError("injected store failure")}

		if req.ErrChan != nil {
			req.ErrChan <- nil
		}

		return
	}

	answerStored(req)
}

func TestReorgScenario_AwaitedStore_StoresBeforeTheMarksAndAnnouncesAfter(t *testing.T) {
	sc, r, _ := newAwaitedStoreScenario(t, 5*time.Second, answerStored)

	require.NoError(t, sc.run(t))

	r.mu.Lock()
	defer r.mu.Unlock()

	require.NotEmpty(t, r.awaited, "the reorg waits for the stores of the subtrees it built")

	for _, marks := range r.awaited {
		require.Zero(t, marks, "every awaited store is sent before the first longest-chain mark")
	}

	r.mu.Unlock()

	// nothing waits for the announcing send, so the listener may take it after the reorg returns
	require.Eventually(t, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()

		return len(r.announced) > 0
	}, 5*time.Second, 10*time.Millisecond, "the reorg announces its subtrees")

	r.mu.Lock()

	for _, marks := range r.announced {
		require.Positive(t, marks, "nothing is announced before the marks")
	}
}

func TestReorgScenario_AwaitedStore_FailedStoreFailsTheReorgBeforeTheMarks(t *testing.T) {
	sc, r, logger := newAwaitedStoreScenario(t, 5*time.Second, failAwaited)

	require.Error(t, sc.run(t))

	require.Zero(t, sc.utxo.markCount(true)+sc.utxo.markCount(false), "no longest-chain mark is written")
	require.True(t, sc.stp.failedForkReorgNeedsReset.Load(), "only a reset may follow")
	require.NotContains(t, logger.phases("reorgBlocks"), "processed_at", "no forward block is marked processed")

	r.mu.Lock()
	defer r.mu.Unlock()

	require.Empty(t, r.announced, "nothing is announced")
}

func TestReorgScenario_AwaitedStore_StoreThatDoesNotFinishInTimeFailsTheReorg(t *testing.T) {
	never := func(req NewSubtreeRequest) {
		if req.Result != nil {
			// the write never settles: answer ErrChan only, as a store whose write hangs does not
			if req.ErrChan != nil {
				req.ErrChan <- nil
			}

			return
		}

		answerStored(req)
	}

	sc, _, _ := newAwaitedStoreScenario(t, 200*time.Millisecond, never)

	err := sc.run(t)
	require.ErrorContains(t, err, "did not finish")
	require.Zero(t, sc.utxo.markCount(true)+sc.utxo.markCount(false))
}

// At deadline 0 no request carries a Result, so a write that failed and went to the retry path is
// invisible to the reorg, as on main: the wait is on ErrChan, which such a write answers with nil.
func TestReorgScenario_AwaitedStore_NoDeadlineWaitsOnErrChanAsBefore(t *testing.T) {
	// every write fails its first try: a request that asks for its result gets a failed one, and
	// ErrChan is answered with nil, as the store does for a write handed to the retry path
	failedFirstWrite := func(req NewSubtreeRequest) {
		if req.Result != nil {
			req.Result <- StoreResult{Err: errors.NewStorageError("injected store failure")}
		}

		if req.ErrChan != nil {
			req.ErrChan <- nil
		}
	}

	sc, r, _ := newAwaitedStoreScenario(t, 0, failedFirstWrite)

	require.NoError(t, sc.run(t))
	require.Positive(t, sc.utxo.markCount(true)+sc.utxo.markCount(false))

	r.mu.Lock()
	defer r.mu.Unlock()

	require.Empty(t, r.awaited, "with the deadline at 0 the reorg waits on ErrChan as before")

	for _, marks := range r.announced {
		require.Positive(t, marks, "nothing is announced before the marks")
	}
}

// In mmap mode a fork reorg whose wait for the stores times out leaves requests in flight, and the
// reset that follows must not unmap a subtree one of them still reads before its Done.
func TestReorgScenario_AwaitedStore_ATimedOutWaitKeepsInFlightSubtreesMappedThroughTheReset(t *testing.T) {
	var (
		mu       sync.Mutex
		inFlight []NewSubtreeRequest
	)

	// the awaited stores never answer, as writes that hang; the others finish as a worker would
	hold := func(req NewSubtreeRequest) {
		if req.Result != nil {
			mu.Lock()
			inFlight = append(inFlight, req)
			mu.Unlock()

			return
		}

		answerStored(req)
		req.Done()
	}

	cfg := smallScenarioConfig()
	cfg.reorgStoreDeadline = 100 * time.Millisecond
	cfg.mmapDir = t.TempDir()
	cfg.storeConsumer = hold

	sc := newReorgScenario(t, cfg)

	require.ErrorContains(t, sc.run(t), "did not finish")
	require.True(t, sc.stp.failedForkReorgNeedsReset.Load())

	mu.Lock()
	requests := slices.Clone(inFlight)
	mu.Unlock()

	var reading []*subtreepkg.Subtree

	for _, req := range requests {
		if req.Subtree.IsMmapBacked() {
			reading = append(reading, req.Subtree)
		}
	}

	require.NotEmpty(t, reading, "the timed-out wait must leave mmap-backed requests in flight")

	require.NoError(t, sc.stp.reset(&model.BlockHeader{Version: 1, HashPrevBlock: &chainhash.Hash{}, HashMerkleRoot: &chainhash.Hash{}}, nil, nil, false, func() error { return nil }))

	// a subtree that was unmapped is on no list any more; compared by pointer, as one must not be printed
	for _, st := range reading {
		require.True(t, slices.Contains(sc.stp.retiredSubtrees, st), "a subtree an in-flight request reads was closed by the reset")
	}

	for _, req := range requests {
		req.Done()
	}

	require.Empty(t, sc.stp.storagePins.Pinned(), "a pin outlived its request")

	sc.stp.closeRetiredSubtrees()

	for _, st := range reading {
		require.False(t, slices.Contains(sc.stp.retiredSubtrees, st), "a subtree stayed mapped after its request was done")
	}
}
