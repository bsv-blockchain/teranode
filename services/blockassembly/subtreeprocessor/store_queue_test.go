package subtreeprocessor

import (
	"context"
	"encoding/binary"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

type takenStore struct {
	seq          uint64
	root         chainhash.Hash
	announceOnly bool
	snapshot     bool
	announces    bool // the request would announce its subtree
	marks        int  // longest-chain marks written when it was taken
}

type queueWorkers struct {
	mu    sync.Mutex
	taken []takenStore
}

func startQueueWorkers(t testing.TB, q *StoreQueue, set *StoredSet, n int, hold <-chan struct{}, marks ...func() int) *queueWorkers {
	t.Helper()

	w := &queueWorkers{}
	ctx, cancel := context.WithCancel(context.Background())

	var wg sync.WaitGroup

	for range n {
		wg.Add(1)

		go func() {
			defer wg.Done()

			for {
				req, seq, ok := q.Take(ctx)
				if !ok {
					return
				}

				root := *req.Subtree.RootHash()

				written := 0
				if len(marks) > 0 {
					written = marks[0]()
				}

				w.mu.Lock()
				w.taken = append(w.taken, takenStore{seq: seq, root: root, announceOnly: req.AnnounceOnly, snapshot: req.Class == StoreClassSnapshot,
					announces: req.AnnounceOnly || !req.SkipNotification, marks: written})
				w.mu.Unlock()

				if hold != nil {
					select {
					case <-hold:
					case <-ctx.Done():
						return
					}
				}

				answerFromQueue(req, set, StoreResult{SubtreeStored: true, MetaNotApplicable: true})
			}
		}()
	}

	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})

	return w
}

func answerFromQueue(req NewSubtreeRequest, set *StoredSet, res StoreResult) {
	if req.AnnounceOnly {
		req.Settled()

		return
	}

	if set != nil {
		set.Finish(*req.Subtree.RootHash(), res, false)
	}

	if req.Result != nil {
		select {
		case req.Result <- res:
		default:
		}
	}

	if req.ErrChan != nil {
		select {
		case req.ErrChan <- nil:
		default:
		}
	}

	req.Answered(nil)

	if settled := req.SettledFunc(); settled != nil {
		settled(res)
	}
}

func (w *queueWorkers) bySeq() []takenStore {
	w.mu.Lock()
	defer w.mu.Unlock()

	out := append([]takenStore(nil), w.taken...)
	sort.Slice(out, func(i, j int) bool { return out[i].seq < out[j].seq })

	return out
}

func (w *queueWorkers) stores(root chainhash.Hash) int {
	n := 0

	for _, tk := range w.bySeq() {
		if tk.root == root && !tk.announceOnly {
			n++
		}
	}

	return n
}

func chainRoots(stp *SubtreeProcessor) map[chainhash.Hash]struct{} {
	roots := make(map[chainhash.Hash]struct{}, len(stp.chainedSubtrees))
	for _, st := range stp.chainedSubtrees {
		roots[*st.RootHash()] = struct{}{}
	}

	return roots
}

func TestReorgScenario_StoreQueue_EachChainedSubtreeIsStoredOnce(t *testing.T) {
	t.Parallel()

	q := NewStoreQueue(1 << 40)
	set := NewStoredSet()
	cfg := smallScenarioConfig()
	cfg.storeQueue, cfg.storedSet = q, set
	sc := newReorgScenario(t, cfg)

	workers := startQueueWorkers(t, q, set, 4, nil)

	require.NoError(t, sc.run(t))

	roots := chainRoots(sc.stp)
	require.NotEmpty(t, roots)

	for root := range roots {
		require.Equal(t, 1, workers.stores(root), "a subtree is enqueued once for the reorg, whatever the forward steps and the announce do")
	}

	// the workers take the announcements after the reorg returned
	require.Eventually(t, func() bool {
		announces := 0

		for _, tk := range workers.bySeq() {
			if tk.announceOnly {
				announces++
			}
		}

		return announces == len(roots)
	}, 10*time.Second, 5*time.Millisecond, "the announce after the marks stores nothing")
}

func TestReorgScenario_StoreQueue_AFailedAwaitedStoreFailsTheReorg(t *testing.T) {
	t.Parallel()

	q := NewStoreQueue(1 << 40)
	cfg := smallScenarioConfig()
	cfg.storeQueue, cfg.storedSet = q, NewStoredSet()
	cfg.reorgStoreDeadline = 30 * time.Second
	sc := newReorgScenario(t, cfg)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		for {
			req, _, ok := q.Take(ctx)
			if !ok {
				return
			}

			answerFromQueue(req, nil, StoreResult{Err: context.DeadlineExceeded})
		}
	}()

	require.Error(t, sc.run(t), "the store failed")
	require.Zero(t, sc.utxo.markCount(true)+sc.utxo.markCount(false), "before any longest-chain mark")
}

func TestStoreQueue_ASnapshotIsServedAheadOfABacklog(t *testing.T) {
	q := NewStoreQueue(1 << 40)

	for i := range 1100 {
		q.Push(chainRequest(t, byte(i)))
	}

	snap := chainRequest(t, 250)
	snap.Class = StoreClassSnapshot
	q.Push(snap)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	got, _, ok := q.Take(ctx)
	require.True(t, ok)
	require.Same(t, snap.Subtree, got.Subtree)
}

func TestStoreQueue_CharacterizationWithoutAQueueTheSendBlocksOnAFullChannel(t *testing.T) {
	stp := &SubtreeProcessor{newSubtreeChan: make(chan NewSubtreeRequest, 1)}

	require.NoError(t, stp.sendNewSubtree(context.Background(), NewSubtreeRequest{}))

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	require.ErrorIs(t, stp.sendNewSubtree(ctx, NewSubtreeRequest{}), context.DeadlineExceeded, "the full channel holds the sender until its context ends")
}

func TestReorgScenario_StoreQueue_StoresAheadOfTheBacklog(t *testing.T) {
	t.Parallel()

	q := NewStoreQueue(1 << 40)
	set := NewStoredSet()
	cfg := smallScenarioConfig()
	cfg.pending, cfg.lost, cfg.subtreeSize = 5000, 500, 4
	cfg.storeQueue, cfg.storedSet = q, set
	sc := newReorgScenario(t, cfg)

	backlog := q.Len()
	require.Greater(t, backlog, 1100, "the pending set built a backlog nothing has taken")

	logger := &phaseLogger{}
	sc.stp.logger = logger

	done := make(chan error, 1)

	go func() { done <- sc.run(t) }()

	// after the marks are partitioned the reorg has sent every subtree and goes on to wait for them
	require.Eventually(t, func() bool { return slices.Contains(logger.phases("reorgBlocks"), "mark_sets") }, 60*time.Second, 5*time.Millisecond)

	workers := startQueueWorkers(t, q, set, 4, nil)

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(60 * time.Second):
		t.Fatal("the reorg never finished")
	}

	roots := chainRoots(sc.stp)

	var firstK []takenStore

	for _, tk := range workers.bySeq() {
		if !tk.announceOnly {
			firstK = append(firstK, tk)
		}

		if len(firstK) == len(roots) {
			break
		}
	}

	require.Len(t, firstK, len(roots))

	for _, tk := range firstK {
		_, inChain := roots[tk.root]
		require.True(t, inChain, "the first %d stores are the reorg's, not the backlog's", len(roots))
	}
}

func TestStoreQueue_ProcessorServesRemoveAndTheNextBlockWhileTheQueueIsFull(t *testing.T) {
	t.Parallel()

	q := NewStoreQueue(1) // every request but the first waits, and nothing takes one
	stp, _ := newStoredPrefixProcessor(t, 8, NewStoredSet(), func(stp *SubtreeProcessor) { stp.storeQueue = q })

	added := make(chan struct{})

	go func() {
		defer close(added)

		addStoredPrefixTxs(t, stp, 8*1100)
	}()

	select {
	case <-added:
	case <-time.After(60 * time.Second):
		t.Fatal("the processor blocked on a full store queue")
	}

	require.Greater(t, len(stp.chainedSubtrees), 1013, "more requests than newSubtreeChan and its listener can hold")

	mockClient := &blockchain.Mock{}
	mockClient.On("SetBlockProcessedAt", mock.Anything, mock.Anything, mock.Anything).Return(nil)
	mockClient.On("GetBlockIsMined", mock.Anything, mock.Anything).Return(true, nil)
	stp.blockchainClient = mockClient

	stp.Start(t.Context())
	t.Cleanup(func() { stp.Stop(context.Background()) })

	removed := chainhash.HashH([]byte{5, 0, 's', 'p'}) // a transaction of the first subtree
	_, held := stp.currentTxMap.Get(removed)
	require.True(t, held)
	require.NoError(t, stp.Remove(context.Background(), removed))

	require.Eventually(t, func() bool { _, held := stp.currentTxMap.Get(removed); return !held }, 30*time.Second, 10*time.Millisecond,
		"the processor served Remove while the store queue was full")

	next := make(chan error, 1)

	go func() { next <- stp.MoveForwardBlock(emptyNextBlock(t, stp)) }()

	select {
	case err := <-next:
		require.NoError(t, err)
	case <-time.After(60 * time.Second):
		t.Fatal("the processor did not serve the next block while the store queue was full")
	}
}

func testQueueSubtree(t testing.TB, seed byte) *subtreepkg.Subtree {
	t.Helper()

	st, err := subtreepkg.NewTreeByLeafCount(8)
	require.NoError(t, err)

	for i := range 4 {
		require.NoError(t, st.AddNode(chainhash.HashH([]byte{seed, byte(i)}), 1, 100))
	}

	return st
}

func chainRequest(t testing.TB, seed byte) NewSubtreeRequest {
	t.Helper()

	return NewSubtreeRequest{Subtree: testQueueSubtree(t, seed), ErrChan: make(chan error, 1)}
}

func TestStoreQueue_SequenceIsAssignedAtPickupSoARemovedRequestLeavesNoGap(t *testing.T) {
	one := chainRequest(t, 1).Subtree
	_ = one
	q := NewStoreQueue(StoreRequestBytes(chainRequest(t, 1))) // room for one request
	a, b, c, d := chainRequest(t, 1), chainRequest(t, 2), chainRequest(t, 3), chainRequest(t, 4)

	q.Push(a)
	q.Push(b)
	q.Push(c)
	q.Stale(b.Subtree, c.Subtree) // their generation left the chain
	q.Push(d)                     // at the limit with stale requests: they are dropped

	for _, dropped := range []NewSubtreeRequest{b, c} {
		select {
		case <-dropped.ErrChan:
		case <-time.After(time.Second):
			t.Fatal("a dropped request must be answered")
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	first, seq0, ok := q.Take(ctx)
	require.True(t, ok)
	require.Same(t, a.Subtree, first.Subtree)
	require.Zero(t, seq0)

	first.Settled() // makes room for d

	second, seq1, ok := q.Take(ctx)
	require.True(t, ok)
	require.Same(t, d.Subtree, second.Subtree)
	require.Equal(t, uint64(1), seq1, "the dropped requests took no sequence number")
}

func TestStoreQueue_ASnapshotIsNeverDroppedAndIsTakenFirst(t *testing.T) {
	q := NewStoreQueue(StoreRequestBytes(chainRequest(t, 1)))
	a, b := chainRequest(t, 1), chainRequest(t, 2)
	snap := chainRequest(t, 9)
	snap.Class = StoreClassSnapshot
	snap.Result = make(chan StoreResult, 1)

	q.Push(a)
	q.Push(b)
	q.Push(snap)
	q.Stale(a.Subtree, b.Subtree, snap.Subtree)
	q.Push(chainRequest(t, 3)) // at the limit: every stale chain request goes

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	got, _, ok := q.Take(ctx)
	require.True(t, ok)
	require.Same(t, snap.Subtree, got.Subtree, "the snapshot is served ahead of the chain")

	select {
	case r := <-snap.Result:
		t.Fatalf("a snapshot is not settled by the queue: %+v", r)
	default:
	}
}

func TestStoreQueue_HeldBytesNeverPassTheLimitUnlessOneRequestIsLarger(t *testing.T) {
	per := StoreRequestBytes(chainRequest(t, 1))
	q := NewStoreQueue(3 * per)

	for i := range 20 {
		q.Push(chainRequest(t, byte(i)))
		require.LessOrEqual(t, q.Held(), 3*per)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	req, _, ok := q.Take(ctx)
	require.True(t, ok)
	require.LessOrEqual(t, q.Held(), 3*per, "a taken request stays charged until it settles")

	req.Settled()
	require.LessOrEqual(t, q.Held(), 3*per)
}

func TestStoreQueue_ASnapshotWhoseWriteFailedIsNotServedAsStored(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		res    *StoreResult // nil: the result is not posted yet, as while a failed write is retried
		stored bool
	}{
		"stored":        {&StoreResult{SubtreeStored: true, MetaNotApplicable: true}, true},
		"failed":        {&StoreResult{Err: context.DeadlineExceeded}, false},
		"retrying":      {nil, false},
		"file not read": {&StoreResult{}, false},
	} {
		t.Run(name, func(t *testing.T) {
			q := NewStoreQueue(1 << 40)
			stp, _ := newStoredPrefixProcessor(t, 8, NewStoredSet(), func(stp *SubtreeProcessor) { stp.storeQueue = q })

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			serve := func() {
				req, _, ok := q.Take(ctx)
				if !ok {
					return
				}

				if tc.res != nil {
					req.Result <- *tc.res
				}

				req.ErrChan <- nil
				req.Answered(nil)
				req.Settled()
			}

			go serve()

			st := testQueueSubtree(t, 7)
			require.Equal(t, tc.stored, stp.storeIncompleteSnapshot(ctx, st, nil))

			snapshot := &afterBlockSnapshot{data: &PrecomputedMiningData{Subtrees: []*subtreepkg.Subtree{st}}}

			go serve()

			// a result that is not posted yet is waited for until the caller's deadline
			waitCtx, waitCancel := context.WithTimeout(ctx, 300*time.Millisecond)
			defer waitCancel()

			require.Equal(t, tc.stored, snapshot.storeOnce(waitCtx, stp))
			require.Equal(t, tc.stored, snapshot.stored)

			// a write that failed or is retrying gives no candidate, and is no cancellation: the
			// processor stops on a cancellation
			addStoredPrefixTxs(t, stp, 3)

			go serve()

			data, cancelled := stp.incompleteSubtreeMiningData(ctx)
			require.False(t, cancelled)
			require.Equal(t, tc.stored, data != nil)

			endedCtx, end := context.WithCancel(ctx)
			end()

			_, cancelled = stp.incompleteSubtreeMiningData(endedCtx)
			require.True(t, cancelled, "a context that ended is a cancellation")
		})
	}
}

func TestStoreQueue_ARestoredChainIsWantedAgain(t *testing.T) {
	q := NewStoreQueue(StoreRequestBytes(chainRequest(t, 1))) // room for one request
	stp, _ := newStoredPrefixProcessor(t, 8, NewStoredSet(), func(stp *SubtreeProcessor) { stp.storeQueue = q })
	addStoredPrefixTxs(t, stp, 8*5)

	chained := append([]*subtreepkg.Subtree(nil), stp.chainedSubtrees...)
	current := stp.currentSubtree.Load()
	require.GreaterOrEqual(t, len(chained), 4)

	stp.retireChainedSubtrees()
	require.Less(t, q.Len(), len(chained), "retiring the chain at the limit dropped its waiting requests")

	stp.restoreSubtrees(chained, current)

	for i, st := range chained {
		require.NotNil(t, q.entry(st), "restored subtree %d has a request again", i)
		require.False(t, q.entry(st).stale, "and it is wanted")
	}
}

func TestStoreQueue_ARequestThatAbortedStillReportsItsError(t *testing.T) {
	q := NewStoreQueue(1 << 30)
	req := chainRequest(t, 1)
	q.Push(req)

	it := q.entry(req.Subtree)
	require.NotNil(t, it)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	taken, _, ok := q.Take(ctx)
	require.True(t, ok)

	taken.Settled()
	require.Nil(t, q.entry(req.Subtree), "settled: no longer in the queue")

	taken.Answered(context.DeadlineExceeded)

	<-it.first
	require.ErrorIs(t, it.firstErr, context.DeadlineExceeded)
}

func TestStoreQueue_AFailedAfterBlockSnapshotIsNotSentAgainByEveryCaller(t *testing.T) {
	q := NewStoreQueue(1 << 30)
	stp, _ := newStoredPrefixProcessor(t, 8, NewStoredSet(), func(stp *SubtreeProcessor) { stp.storeQueue = q })
	snapshot := &afterBlockSnapshot{data: &PrecomputedMiningData{Subtrees: []*subtreepkg.Subtree{testQueueSubtree(t, 7)}}}

	var first NewSubtreeRequest

	for range 5 {
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		require.False(t, snapshot.storeOnce(ctx, stp))
		cancel()

		if first.Subtree == nil {
			takeCtx, takeCancel := context.WithTimeout(context.Background(), 5*time.Second)
			var ok bool
			first, _, ok = q.Take(takeCtx)
			takeCancel()
			require.True(t, ok)

			first.ErrChan <- nil // the first attempt ended; the write failed and is being retried
			first.Answered(nil)
		}
	}

	require.Zero(t, q.Len(), "one request, however many callers")

	first.Result <- StoreResult{Err: context.DeadlineExceeded} // the retries ran out
	first.Settled()

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	require.False(t, snapshot.storeOnce(ctx, stp), "the request failed")
	require.Zero(t, q.Len())

	ctx2, cancel2 := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel2()

	require.False(t, snapshot.storeOnce(ctx2, stp))
	require.Equal(t, 1, q.Len(), "the next caller sends it again")
}

func TestReorgScenario_StoreQueue_NothingIsAnnouncedBeforeTheMarks(t *testing.T) {
	t.Parallel()

	q := NewStoreQueue(1 << 40)
	set := NewStoredSet()
	cfg := smallScenarioConfig()
	cfg.storeQueue, cfg.storedSet = q, set
	sc := newReorgScenario(t, cfg)

	workers := startQueueWorkers(t, q, set, 4, nil, func() int { return sc.utxo.markCount(true) + sc.utxo.markCount(false) })

	require.NoError(t, sc.run(t))

	require.Eventually(t, func() bool {
		for _, tk := range workers.bySeq() {
			if tk.announceOnly {
				return true
			}
		}

		return false
	}, 10*time.Second, 5*time.Millisecond)

	for _, tk := range workers.bySeq() {
		if tk.announces {
			require.Positive(t, tk.marks, "an announcement was taken before the marks")
		}
	}
}

func TestStoreQueue_ACatchUpThatFailedLeavesItsRestoredChainWanted(t *testing.T) {
	q := NewStoreQueue(StoreRequestBytes(chainRequest(t, 1))) // room for one request
	f := newCatchUpQueueFixture(t, false, WithStoreQueue(q), WithStoredSet(NewStoredSet()))

	small, err := f.stp.newSubtree(8)
	require.NoError(t, err)
	f.stp.currentSubtree.Store(small)
	addStoredPrefixTxs(t, f.stp, 8*5)

	chained := append([]*subtreepkg.Subtree(nil), f.stp.chainedSubtrees...)
	require.GreaterOrEqual(t, len(chained), 4)

	require.Error(t, f.stp.reorgBlocks(t.Context(), []*model.Block{}, []*model.Block{f.block1, f.block2}), "block2's subtree is missing")

	for i, st := range chained {
		it := q.entry(st)
		require.NotNil(t, it, "restored subtree %d has a request", i)
		require.False(t, it.stale, "and it is wanted")
	}
}

func TestStoreQueue_ADroppedRequestsDeletedTxsAreCleanedUp(t *testing.T) {
	q := NewStoreQueue(StoreRequestBytes(chainRequest(t, 1))) // room for one request
	stp, _ := newStoredPrefixProcessor(t, 8, NewStoredSet(), func(stp *SubtreeProcessor) { stp.storeQueue = q })
	addStoredPrefixTxs(t, stp, 8*5)
	require.GreaterOrEqual(t, len(stp.chainedSubtrees), 4)

	hash := stp.chainedSubtrees[3].Nodes[1].Hash
	stp.deletedTxs.Set(hash, subtreepkg.TxInpoints{})

	before := q.Len()
	stp.retireChainedSubtrees() // at the limit: the waiting requests of the retired chain are dropped
	require.Less(t, q.Len(), before)

	stp.closeRetiredSubtrees()

	_, held := stp.deletedTxs.Get(hash)
	require.False(t, held, "the dropped request's deletedTxs entry is gone")
}

func TestStoreQueue_AZeroByteRequestDoesNotWaitBehindOneThatDoesNotFit(t *testing.T) {
	q := NewStoreQueue(StoreRequestBytes(chainRequest(t, 1)))
	a, b := chainRequest(t, 1), chainRequest(t, 2)
	q.Push(a)
	q.Push(b) // does not fit: waits
	announce := NewSubtreeRequest{Subtree: b.Subtree, AnnounceOnly: true}
	q.Push(announce)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	first, _, ok := q.Take(ctx)
	require.True(t, ok)
	require.Same(t, a.Subtree, first.Subtree)

	second, _, ok := q.Take(ctx)
	require.True(t, ok)
	require.True(t, second.AnnounceOnly, "the announcement holds nothing, so it did not wait for room")
}

func TestStoreQueue_EnforceBlockMaxSizeDoesNotWaitForTheStores(t *testing.T) {
	q := NewStoreQueue(1 << 40) // nothing takes a request
	stp, _ := newBlockMaxSizeProcessor(t, 64, model.BlockHeaderSize+blockMaxSizeTestBudget, WithStoreQueue(q))
	addBlockMaxSizeTestTxs(t, stp, sizes(200, blockMaxSizeTestTxSize)...)
	require.Greater(t, stp.chainedSubtrees[0].SizeInBytes, uint64(blockMaxSizeTestBudget), "precondition: first subtree must be oversized")

	done := make(chan error, 1)

	go func() { done <- stp.enforceBlockMaxSize(t.Context()) }()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(20 * time.Second):
		t.Fatal("enforceBlockMaxSize waited for a store nothing performs")
	}
}

func TestStoreQueue_ASubtreeStillBeingStoredIsNotSentAgain(t *testing.T) {
	q := NewStoreQueue(1 << 40)
	stp, _ := newStoredPrefixProcessor(t, 8, NewStoredSet(), func(stp *SubtreeProcessor) { stp.storeQueue = q })
	addStoredPrefixTxs(t, stp, 8*5)
	require.GreaterOrEqual(t, len(stp.chainedSubtrees), 4)

	before := q.Len()

	require.NoError(t, stp.announceChainedSubtrees(context.Background(), "test"))
	require.Equal(t, before, q.Len(), "the announce did not send a second store")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	first, _, ok := q.Take(ctx)
	require.True(t, ok)
	require.True(t, first.SettledFunc()(StoreResult{SubtreeStored: true, MetaNotApplicable: true}), "and it announces once it is stored, though the forward step sent it silently")

	stp.sendChainedSubtreeAgain(1, chainRoot(stp, 1), time.Now())
	require.Equal(t, before-1, q.Len(), "the watch did not send a queued subtree again")

	stp.sendChainedSubtreeAgain(0, chainRoot(stp, 0), time.Now())
	require.Equal(t, before, q.Len(), "a worker has had the first for as long as the watch waited: it is sent again")
	requireQueuedClaimTheTxMap(t, ctx, q)
}

func TestStoreQueue_AReorgWaitingForADroppedRequestSendsItAgain(t *testing.T) {
	for name, deadline := range map[string]time.Duration{"no deadline": 0, "deadline": 5 * time.Second} {
		t.Run(name, func(t *testing.T) {
			q := NewStoreQueue(StoreRequestBytes(chainRequest(t, 1)))
			set := NewStoredSet()
			stp, _ := newStoredPrefixProcessor(t, 8, set, func(stp *SubtreeProcessor) { stp.storeQueue = q })
			addStoredPrefixTxs(t, stp, 8*5)
			require.GreaterOrEqual(t, len(stp.chainedSubtrees), 4)

			done := make(chan error, 1)

			go func() {
				done <- stp.awaitQueuedStores(context.Background(), "test", len(stp.chainedSubtrees), deadline)
			}()

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			time.Sleep(200 * time.Millisecond) // the reorg is waiting for the first request

			// the first request stores; the second is admitted when it settles, and is then dropped
			first, _, ok := q.Take(ctx)
			require.True(t, ok)
			answerFromQueue(first, set, StoreResult{SubtreeStored: true, MetaNotApplicable: true})

			require.Eventually(t, func() bool { return q.Len() > 0 && q.Held() > 0 }, 5*time.Second, 5*time.Millisecond)
			q.Stale(stp.chainedSubtrees[1])

			// every request taken from here on is stored, the dropped one's replacement included
			go func() {
				for {
					req, _, ok := q.Take(ctx)
					if !ok {
						return
					}

					answerFromQueue(req, set, StoreResult{SubtreeStored: true, MetaNotApplicable: true})
				}
			}()

			select {
			case err := <-done:
				require.NoError(t, err, "the reorg waited for the new request, and did not fail on the drop")
			case <-time.After(10 * time.Second):
				t.Fatal("the reorg kept waiting for a dropped request")
			}
		})
	}
}

func TestStoreQueue_ARetiredSubtreesQueuedRequestGoesBeforeItIsUnmapped(t *testing.T) {
	q := NewStoreQueue(1 << 40)
	stp, _ := newStoredPrefixProcessor(t, 8, NewStoredSet(), func(stp *SubtreeProcessor) {
		stp.storeQueue = q
		stp.mmapDir = t.TempDir()
	})
	addStoredPrefixTxs(t, stp, 8*5)
	require.GreaterOrEqual(t, len(stp.chainedSubtrees), 4)

	x := stp.chainedSubtrees[3]
	require.True(t, x.IsMmapBacked(), "precondition: mmap mode")

	hash := x.Nodes[1].Hash
	stp.deletedTxs.Set(hash, subtreepkg.TxInpoints{})

	stp.retireChainedSubtrees() // no pressure: its request stays queued
	stp.precomputedMiningData.Store(nil)
	require.NotNil(t, q.entry(x))

	stp.closeRetiredSubtrees()

	require.Nil(t, q.entry(x), "no request of a closed subtree is left to drop later")

	_, held := stp.deletedTxs.Get(hash)
	require.False(t, held, "its callback ran while it was mapped")

	require.Empty(t, q.takeCleanups(), "and no callback is left that would read it after")
}

// requireQueuedClaimTheTxMap takes the queued requests and asserts each claims the tx map it carries.
func requireQueuedClaimTheTxMap(t *testing.T, ctx context.Context, q *StoreQueue) {
	t.Helper()

	require.NotZero(t, q.Len())

	for q.Len() > 0 {
		req, _, ok := q.Take(ctx)
		require.True(t, ok)
		require.NotNil(t, req.parents, "a request was queued without a claim on the tx map it carries")
	}
}

func newMmapQueueProcessor(t *testing.T, limit uint64) (*SubtreeProcessor, *StoreQueue) {
	t.Helper()

	q := NewStoreQueue(limit)
	stp, _ := newStoredPrefixProcessor(t, 8, NewStoredSet(), func(stp *SubtreeProcessor) {
		stp.storeQueue = q
		stp.mmapDir = t.TempDir()
	})
	addStoredPrefixTxs(t, stp, 8*5)
	require.GreaterOrEqual(t, len(stp.chainedSubtrees), 4)

	return stp, q
}

func TestStoreQueue_ARemovedRequestReleasesItsPinAndATakenOneKeepsItsSubtreeMapped(t *testing.T) {
	stp, q := newMmapQueueProcessor(t, 3000) // room for two of the processor's requests, 1408 bytes each

	// the first subtree of the processor was built before the mmap directory was set, and the queue
	// holds two requests
	takeCtx, stopTaking := context.WithTimeout(t.Context(), 5*time.Second)
	defer stopTaking()

	var taken NewSubtreeRequest

	for taken.Subtree == nil || !taken.Subtree.IsMmapBacked() {
		var ok bool

		taken, _, ok = q.Take(takeCtx)
		require.True(t, ok, "no mmap-backed request was ready to take")
	}

	stp.precomputedMiningData.Store(nil)
	stp.retireChainedSubtrees() // at the limit: the waiting requests are dropped
	stp.closeRetiredSubtrees()

	require.Equal(t, []*subtreepkg.Subtree{taken.Subtree}, stp.storagePins.Pinned(), "only the request a worker has still pins")
	require.Equal(t, []*subtreepkg.Subtree{taken.Subtree}, stp.retiredSubtrees, "its subtree stays mapped, the others are closed")

	taken.Done()
	stp.closeRetiredSubtrees()

	require.Empty(t, stp.storagePins.Pinned())
	require.Empty(t, stp.retiredSubtrees)
}

func TestStoreQueue_ADroppedRequestDoesNotReleaseTheSiblingAWorkerTook(t *testing.T) {
	stp, q := newMmapQueueProcessor(t, 1<<40)

	takeCtx, stopTaking := context.WithTimeout(t.Context(), 5*time.Second)
	defer stopTaking()

	var taken NewSubtreeRequest

	for taken.Subtree == nil || !taken.Subtree.IsMmapBacked() {
		var ok bool

		taken, _, ok = q.Take(takeCtx)
		require.True(t, ok, "no mmap-backed request was ready to take")
	}

	st := taken.Subtree
	pins := func() int {
		stp.storagePins.mu.Lock()
		defer stp.storagePins.mu.Unlock()

		return stp.storagePins.n[st]
	}

	q.Push(NewSubtreeRequest{Subtree: st, SkipNotification: true, ErrChan: make(chan error, 1), Release: stp.pinForStorage(st)})
	require.Equal(t, 2, pins())

	q.removeQueued(st) // drops the sibling, not the one a worker has
	stp.runDroppedCleanups()
	require.Equal(t, 1, pins(), "the drop released the pin of the request a worker took")

	stp.precomputedMiningData.Store(nil)
	stp.retireChainedSubtrees()
	stp.closeRetiredSubtrees()
	require.True(t, slices.Contains(stp.retiredSubtrees, st), "the subtree a worker reads was closed")

	taken.Done()
	stp.closeRetiredSubtrees()
	require.False(t, slices.Contains(stp.retiredSubtrees, st), "the subtree stayed mapped after its last request was done")
}

func TestStoreQueue_ReorgAndRestoreSendsPinTheirSubtrees(t *testing.T) {
	paths := map[string]func(stp *SubtreeProcessor, ctx context.Context){
		"awaitQueuedStores": func(stp *SubtreeProcessor, ctx context.Context) {
			require.Error(t, stp.awaitQueuedStores(ctx, "test", len(stp.chainedSubtrees), 0))
		},
		"announceChainedSubtrees": func(stp *SubtreeProcessor, ctx context.Context) {
			require.NoError(t, stp.announceChainedSubtrees(ctx, "test"))
		},
		"wantRestored": func(stp *SubtreeProcessor, _ context.Context) {
			stp.wantRestored(stp.chainedSubtrees)
		},
	}

	for name, send := range paths {
		t.Run(name, func(t *testing.T) {
			stp, q := newMmapQueueProcessor(t, 1<<40)

			// settle what the build sent, so the path has to send again
			takeCtx, stopTaking := context.WithTimeout(t.Context(), 5*time.Second)
			defer stopTaking()

			for q.Len() > 0 {
				req, _, ok := q.Take(takeCtx)
				require.True(t, ok)

				req.Done()
				req.Settled()
			}

			require.Empty(t, stp.storagePins.Pinned())

			ctx, cancel := context.WithCancel(t.Context())
			cancel()

			send(stp, ctx)

			var mapped []*subtreepkg.Subtree

			for _, st := range stp.chainedSubtrees {
				if st.IsMmapBacked() {
					mapped = append(mapped, st)
				}
			}

			require.NotEmpty(t, mapped)
			require.True(t, samePointers(mapped, stp.storagePins.Pinned()), "a request was sent without a pin on its subtree")
			requireQueuedClaimTheTxMap(t, takeCtx, q)
		})
	}
}

func TestStoreQueue_ARequestCancelledAtDequeueReleasesItsPin(t *testing.T) {
	stp, q := newMmapQueueProcessor(t, 1<<40)

	stp.precomputedMiningData.Store(nil)
	stp.retireChainedSubtrees() // every request of the chain is stale now

	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()

	_, _, ok := q.Take(ctx) // cancels them all, finds nothing to take
	require.False(t, ok)
	require.Zero(t, q.Len())
	require.NotEmpty(t, stp.storagePins.Pinned(), "the pins wait for the callbacks of the cancelled requests")

	stp.closeRetiredSubtrees()

	require.Empty(t, stp.storagePins.Pinned(), "a cancelled request left its subtree pinned")
	require.Empty(t, stp.retiredSubtrees)
}

func TestStoreQueue_AFailedMoveForwardLeavesItsRestoredChainWanted(t *testing.T) {
	stp, block := newMoveForwardCommitBoundaryProcessor(t)
	q := NewStoreQueue(StoreRequestBytes(chainRequest(t, 1))) // room for one request
	stp.storeQueue = q

	for i := 0; i < 400; i++ {
		n := subtreepkg.Node{Hash: chainhash.HashH([]byte{byte(i), byte(i >> 8), 9}), Fee: 1, SizeInBytes: 100}
		require.NoError(t, stp.AddDirectly(&n, &subtreepkg.TxInpoints{}, true))
	}

	chained := append([]*subtreepkg.Subtree(nil), stp.chainedSubtrees...)
	require.GreaterOrEqual(t, len(chained), 2)

	stp.diskTxMap.recordErr(errors.NewStorageError("badger write failed"))
	stp.Start(context.Background())

	require.Error(t, stp.MoveForwardBlock(block), "the pending map error fails the block")

	for i, st := range chained {
		it := q.entry(st)
		require.NotNil(t, it, "restored subtree %d has a request", i)
		require.False(t, it.stale, "and it is wanted")
	}
}

func TestStoreQueue_AReorgWaitingForARequestDroppedTwiceFailsWithADeadline(t *testing.T) {
	q := NewStoreQueue(StoreRequestBytes(chainRequest(t, 1)))
	set := NewStoredSet()
	stp, _ := newStoredPrefixProcessor(t, 8, set, func(stp *SubtreeProcessor) { stp.storeQueue = q })
	addStoredPrefixTxs(t, stp, 8*5)
	require.GreaterOrEqual(t, len(stp.chainedSubtrees), 4)

	done := make(chan error, 1)

	go func() {
		done <- stp.awaitQueuedStores(context.Background(), "test", len(stp.chainedSubtrees), 10*time.Second)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	time.Sleep(200 * time.Millisecond)

	first, _, ok := q.Take(ctx)
	require.True(t, ok)
	answerFromQueue(first, set, StoreResult{SubtreeStored: true, MetaNotApplicable: true})

	require.Eventually(t, func() bool { return q.Len() > 0 && q.Held() > 0 }, 5*time.Second, 5*time.Millisecond)

	second := stp.chainedSubtrees[1]
	q.Stale(second) // dropped the first time
	require.Eventually(t, func() bool { return q.entry(second) != nil }, 5*time.Second, 5*time.Millisecond, "the reorg sent it again")
	q.Stale(second) // and the second time

	select {
	case err := <-done:
		require.ErrorContains(t, err, "dropped twice")
	case <-time.After(10 * time.Second):
		t.Fatal("the reorg kept waiting for a request dropped twice")
	}
}

func TestStoreQueue_TheOlderOfTwoRequestsForASubtreeAnnouncesOnce(t *testing.T) {
	q := NewStoreQueue(1 << 40)
	older := chainRequest(t, 1)
	newer := NewSubtreeRequest{Subtree: older.Subtree, ErrChan: make(chan error, 1)}
	q.Push(older)
	q.Push(newer)

	require.True(t, q.AnnounceOnSuccess(older.Subtree))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	first, _, ok := q.Take(ctx)
	require.True(t, ok)
	second, _, ok := q.Take(ctx)
	require.True(t, ok)

	require.True(t, first.SettledFunc()(StoreResult{SubtreeStored: true, MetaNotApplicable: true}), "the older request stored it: it announces")
	require.False(t, second.SettledFunc()(StoreResult{SubtreeStored: true, MetaNotApplicable: true}), "the newer one stays silent")
}

func TestStoreQueue_AFailedStoreThatSettledBeforeTheReorgLookedFailsItWithADeadline(t *testing.T) {
	q := NewStoreQueue(1 << 40)
	stp, _ := newStoredPrefixProcessor(t, 8, NewStoredSet(), func(stp *SubtreeProcessor) { stp.storeQueue = q })

	st := testQueueSubtree(t, 1)
	it := stp.sendForAwait(st, func(req NewSubtreeRequest) *storeItem {
		it := q.Push(req)
		taken, _, ok := q.Take(t.Context())
		require.True(t, ok)

		failed := StoreResult{Err: errors.NewStorageError("write failed")}
		taken.Result <- failed
		taken.SettledFunc()(failed)

		return it
	})

	require.Nil(t, q.entry(st), "the lookup misses a request that settled")
	require.NotNil(t, it, "sendForAwait must retain the request after it settles")

	timer := time.NewTimer(time.Minute)
	defer timer.Stop()

	_, err := stp.awaitOne(t.Context(), "test", 0, it, time.Minute, timer.C, time.Now().Add(time.Minute))
	require.ErrorContains(t, err, "was not stored")
}

func TestStoreQueue_AReorgAndTheWatcherBothSeeTheResultOfOneRequest(t *testing.T) {
	q := NewStoreQueue(1 << 40)
	stp, _ := newStoredPrefixProcessor(t, 8, NewStoredSet(), func(stp *SubtreeProcessor) { stp.storeQueue = q })

	req := chainRequest(t, 1)
	req.Result = make(chan StoreResult, 1)
	it := q.Push(req)

	taken, _, ok := q.Take(t.Context())
	require.True(t, ok)

	failed := StoreResult{Err: errors.NewStorageError("write failed")}
	taken.Result <- failed

	require.Equal(t, failed, <-req.Result, "the watcher drains it after the post, before the settle")

	taken.SettledFunc()(failed)

	timer := time.NewTimer(time.Minute)
	defer timer.Stop()

	_, err := stp.awaitOne(t.Context(), "test", 0, it, time.Minute, timer.C, time.Now().Add(time.Minute))
	require.ErrorContains(t, err, "was not stored", "the reorg still learns the outcome")

	req2 := chainRequest(t, 2)
	req2.Result = make(chan StoreResult, 1)
	it2 := q.Push(req2)

	taken2, _, ok := q.Take(t.Context())
	require.True(t, ok)

	stored := StoreResult{SubtreeStored: true, MetaNotApplicable: true}
	taken2.Result <- stored
	taken2.SettledFunc()(stored)

	_, err = stp.awaitOne(t.Context(), "test", 0, it2, time.Minute, timer.C, time.Now().Add(time.Minute))
	require.NoError(t, err)
	require.Equal(t, stored, <-req2.Result, "the reorg left the value for the watcher")
}

// Issue 2269, plan PR 4c: a worker that takes a chain request whose subtree has left the chain
// cancels it instead of storing it. The queue only exists with blockassembly_storedPrefixTemplate on.

func takeCtx(t testing.TB, d time.Duration) context.Context {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)

	return ctx
}

func TestReorgScenario_StoreQueue_ARemoveCancelsTheRequestsOfTheSubtreesItRetired(t *testing.T) {
	q := NewStoreQueue(1 << 40)
	set := NewStoredSet()
	stp, _ := newStoredPrefixProcessor(t, 8, set, func(stp *SubtreeProcessor) { stp.storeQueue = q })
	addStoredPrefixTxs(t, stp, 8*5)
	require.GreaterOrEqual(t, len(stp.chainedSubtrees), 4)

	before := append([]*subtreepkg.Subtree(nil), stp.chainedSubtrees...)
	oldItems := make(map[*subtreepkg.Subtree]*storeItem, len(before))

	for _, st := range before {
		oldItems[st] = q.entry(st)
		require.NotNil(t, oldItems[st], "the backlog holds a request per chained subtree")
	}

	require.NoError(t, stp.removeTxFromSubtrees(context.Background(), before[1].Nodes[1].Hash))

	var retired []*subtreepkg.Subtree

	for _, st := range before {
		if !slices.Contains(stp.chainedSubtrees, st) {
			retired = append(retired, st)
		}
	}

	require.NotEmpty(t, retired, "the Remove rebuilt the chain from subtree 1")
	require.NotContains(t, retired, before[0], "subtree 0 is untouched")

	w := startQueueWorkers(t, q, set, 2, nil)

	require.Eventually(t, func() bool {
		for _, st := range stp.chainedSubtrees {
			if !set.Has(*st.RootHash()) {
				return false
			}
		}

		return q.Len() == 0 && q.Held() == 0
	}, 10*time.Second, 5*time.Millisecond, "every subtree of the chain is stored and nothing is held")

	for _, st := range retired {
		require.Zero(t, w.stores(*st.RootHash()), "a retired subtree is not stored")

		select {
		case r := <-oldItems[st].result:
			require.True(t, r.Cancelled, "its request reports cancelled")
		case <-time.After(5 * time.Second):
			t.Fatal("a cancelled request must report its result")
		}
	}

	for _, st := range stp.chainedSubtrees {
		require.Equal(t, 1, w.stores(*st.RootHash()), "a subtree of the chain is stored once")
	}
}

func TestStoreQueue_ACandidateWhoseSubtreeLeftTheChainStillHasItsFiles(t *testing.T) {
	q := NewStoreQueue(1 << 40)
	set := NewStoredSet()
	stp, _ := newStoredPrefixProcessor(t, 8, set, func(stp *SubtreeProcessor) { stp.storeQueue = q })
	addStoredPrefixTxs(t, stp, 8*5)
	require.GreaterOrEqual(t, len(stp.chainedSubtrees), 4)

	for range 2 { // the first two subtrees are stored, the rest wait
		req, _, ok := q.Take(takeCtx(t, 5*time.Second))
		require.True(t, ok)
		answerFromQueue(req, set, StoreResult{SubtreeStored: true, MetaNotApplicable: true})
	}

	stp.updatePrecomputedMiningData()

	candidate := stp.GetPrecomputedMiningData()
	require.NotNil(t, candidate)
	require.Len(t, candidate.Subtrees, 2, "the template is cut at the stored prefix")

	before := append([]*subtreepkg.Subtree(nil), stp.chainedSubtrees...)
	require.NoError(t, stp.removeTxFromSubtrees(context.Background(), before[1].Nodes[1].Hash))
	stp.updatePrecomputedMiningData()

	requireTemplateStored(t, stp, set)

	w := startQueueWorkers(t, q, set, 2, nil)

	require.Eventually(t, func() bool { return q.Len() == 0 && q.Held() == 0 }, 10*time.Second, 5*time.Millisecond)

	for _, st := range candidate.Subtrees {
		require.True(t, set.Has(*st.RootHash()), "a subtree of the candidate stays stored")
		require.Zero(t, w.stores(*st.RootHash()), "and the backlog did not store it again: it was stored before the workers started")
	}

	for _, st := range before[2:] {
		if !slices.Contains(stp.chainedSubtrees, st) {
			require.NotContains(t, candidate.Subtrees, st, "a subtree that left the chain unstored belongs to no template")
		}
	}
}

func TestStoreQueue_ACancelledRequestsCleanupRunsBeforeItsSubtreeIsUnmapped(t *testing.T) {
	q := NewStoreQueue(1 << 40)
	stp, _ := newStoredPrefixProcessor(t, 8, NewStoredSet(), func(stp *SubtreeProcessor) {
		stp.storeQueue = q
		stp.mmapDir = t.TempDir()
	})
	addStoredPrefixTxs(t, stp, 8*5)
	require.GreaterOrEqual(t, len(stp.chainedSubtrees), 4)

	x := stp.chainedSubtrees[3]
	require.True(t, x.IsMmapBacked(), "precondition: mmap mode")

	hash := x.Nodes[1].Hash
	stp.deletedTxs.Set(hash, subtreepkg.TxInpoints{})

	stp.retireChainedSubtrees() // no pressure: its request stays queued, stale
	stp.precomputedMiningData.Store(nil)

	_, _, ok := q.Take(takeCtx(t, 200*time.Millisecond)) // a worker comes: every request is stale
	require.False(t, ok)
	require.Zero(t, q.Len(), "the requests of the retired chain were cancelled")
	require.Nil(t, q.entry(x))

	stp.closeRetiredSubtrees()

	_, held := stp.deletedTxs.Get(hash)
	require.False(t, held, "its callback ran while the subtree was mapped")
	require.Empty(t, q.takeCleanups(), "and none is left that would read it after")
}

func TestReorgScenario_StoreQueue_ACancelledRequestIsAnsweredCleanedUpAndLeavesNoGap(t *testing.T) {
	per := StoreRequestBytes(chainRequest(t, 1))
	q := NewStoreQueue(10 * per)

	cleaned := 0
	a, b, c, d := chainRequest(t, 1), chainRequest(t, 2), chainRequest(t, 3), chainRequest(t, 4)
	b.Result = make(chan StoreResult, 1)
	b.OnStorageComplete = func() { cleaned++ }

	q.Push(a)
	q.Push(b)
	q.Push(c)
	q.Stale(b.Subtree) // its subtree left the chain; the queue is not at its limit, so nothing is dropped here
	require.Equal(t, 3*per, q.Held())

	first, seq0, ok := q.Take(takeCtx(t, 5*time.Second))
	require.True(t, ok)
	require.Same(t, a.Subtree, first.Subtree)
	require.Zero(t, seq0)

	second, seq1, ok := q.Take(takeCtx(t, 5*time.Second))
	require.True(t, ok)
	require.Same(t, c.Subtree, second.Subtree, "the wanted request is taken before the stale one")
	require.Equal(t, uint64(1), seq1)

	// only the stale request is left: a worker that takes it cancels it, and has nothing to store
	_, _, ok = q.Take(takeCtx(t, 100*time.Millisecond))
	require.False(t, ok, "the stale request is not handed to a worker")

	select {
	case err := <-b.ErrChan:
		require.NoError(t, err, "ErrChan is answered, as a retry that is still going would")
	default:
		t.Fatal("a cancelled request answers ErrChan")
	}

	select {
	case r := <-b.Result:
		require.True(t, r.Cancelled)
		require.False(t, r.OK())
	default:
		t.Fatal("a cancelled request reports cancelled")
	}

	require.Equal(t, 2*per, q.Held(), "its bytes are released while the other two are still held")

	require.Zero(t, cleaned, "the cleanup does not run on the worker that cancels: the processor runs it")

	for _, cleanup := range q.takeCleanups() {
		cleanup()
	}

	require.Equal(t, 1, cleaned, "its deletedTxs cleanup is handed to the processor")

	q.Push(d)

	third, seq2, ok := q.Take(takeCtx(t, 5*time.Second))
	require.True(t, ok)
	require.Same(t, d.Subtree, third.Subtree)
	require.Equal(t, uint64(2), seq2, "the cancelled request left no gap in the sequence")
}

func indexedChainRequest(t testing.TB, i int) NewSubtreeRequest {
	t.Helper()

	st, err := subtreepkg.NewTreeByLeafCount(2)
	require.NoError(t, err)

	var seed [8]byte
	binary.BigEndian.PutUint64(seed[:], uint64(i)) //nolint:gosec // not negative
	require.NoError(t, st.AddNode(chainhash.HashH(seed[:]), 1, 100))

	return NewSubtreeRequest{Subtree: st, ErrChan: make(chan error, 1)}
}

func TestStoreQueue_ATakeOverAStaleBacklogCancelsItInOnePass(t *testing.T) {
	const total = 300

	probe := indexedChainRequest(t, 0)
	q := NewStoreQueue(1 << 40) // not at the limit, so marking them stale drops nothing

	items := make([]*storeItem, total)
	subtrees := make([]*subtreepkg.Subtree, total)
	cleaned := 0

	for i := range total {
		req := indexedChainRequest(t, i)
		req.OnStorageComplete = func() { cleaned++ }
		items[i] = q.Push(req)
		subtrees[i] = req.Subtree
	}

	require.Equal(t, total*StoreRequestBytes(probe), q.Held())

	q.Stale(subtrees...)
	q.dropPasses = 0

	_, _, ok := q.Take(takeCtx(t, 200*time.Millisecond))
	require.False(t, ok, "every request is stale, so there is nothing to hand out")
	require.LessOrEqual(t, q.dropPasses, 2, "the backlog is dropped in a constant number of passes")
	require.Zero(t, q.Held())
	require.Zero(t, q.Len())

	for i, it := range items {
		select {
		case <-it.finished:
		default:
			t.Fatalf("request %d is not finished", i)
		}

		require.True(t, it.final.Cancelled, "request %d", i)
		require.True(t, q.wasDropped(it))
		require.True(t, q.announceWasLost(subtrees[i]), "request %d would have announced", i)
	}

	for _, cleanup := range q.takeCleanups() {
		cleanup()
	}

	require.Equal(t, total, cleaned, "every dropped request's cleanup is handed to the processor")

	q.Push(indexedChainRequest(t, total))

	_, seq, ok := q.Take(takeCtx(t, 5*time.Second))
	require.True(t, ok)
	require.Zero(t, seq, "the cancelled requests used no sequence number")
}

func BenchmarkStoreQueueTakeStaleBacklog(b *testing.B) {
	for _, n := range []int{1000, 5000, 20000} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			reqs := make([]NewSubtreeRequest, n)
			subtrees := make([]*subtreepkg.Subtree, n)

			for i := range n {
				reqs[i] = indexedChainRequest(b, i)
				subtrees[i] = reqs[i].Subtree
			}

			// Take cancels the stale requests before it looks at ctx, so a cancelled ctx ends it right after
			ctx, cancel := context.WithCancel(context.Background())
			cancel()

			b.ResetTimer()

			for range b.N {
				b.StopTimer()

				q := NewStoreQueue(1 << 40)
				for _, req := range reqs {
					q.Push(req)
				}

				q.Stale(subtrees...)
				b.StartTimer()

				q.Take(ctx)
				require.Zero(b, q.Len())
			}
		})
	}
}

func TestStoreQueue_ASnapshotIsNeverCancelled(t *testing.T) {
	q := NewStoreQueue(1 << 40)

	st := chainRequest(t, 1)
	snap := NewSubtreeRequest{Subtree: st.Subtree, Class: StoreClassSnapshot, ErrChan: make(chan error, 1), Result: make(chan StoreResult, 1)}

	q.Push(snap)
	q.Push(st)
	q.Stale(st.Subtree) // the subtree left the chain: its chain request is stale, its snapshot is not a chain request

	got, _, ok := q.Take(takeCtx(t, 5*time.Second))
	require.True(t, ok)
	require.Equal(t, StoreClassSnapshot, got.Class, "the snapshot is handed to a worker")

	select {
	case r := <-snap.Result:
		t.Fatalf("a snapshot is not settled by the queue: %+v", r)
	default:
	}

	_, _, ok = q.Take(takeCtx(t, 100*time.Millisecond))
	require.False(t, ok, "only the chain request was cancelled")
}

func TestReorgScenario_StoreQueue_ARequestWantedAgainBeforeItIsTakenIsStored(t *testing.T) {
	q := NewStoreQueue(1 << 40)
	a, b := chainRequest(t, 1), chainRequest(t, 2)
	q.Push(a)
	q.Push(b)
	q.Stale(a.Subtree)

	first, _, ok := q.Take(takeCtx(t, 5*time.Second))
	require.True(t, ok)
	require.Same(t, b.Subtree, first.Subtree, "the wanted request is taken before the stale one")

	select {
	case <-a.ErrChan:
		t.Fatal("the stale request is cancelled when a worker comes to it, not before")
	default:
		require.NotNil(t, q.entry(a.Subtree))
	}

	q.Wanted(a.Subtree) // the block movement failed and put the chain back

	second, _, ok := q.Take(takeCtx(t, 5*time.Second))
	require.True(t, ok)
	require.Same(t, a.Subtree, second.Subtree, "wanted again: stored, not cancelled")
}

func TestStoreQueue_WithoutAQueueARemoveStillStoresTheRetiredSubtrees(t *testing.T) {
	stp, sent := newStoredPrefixProcessor(t, 8, nil)
	addStoredPrefixTxs(t, stp, 8*5)
	require.GreaterOrEqual(t, len(stp.chainedSubtrees), 4)

	before := append([]*subtreepkg.Subtree(nil), stp.chainedSubtrees...)
	require.NoError(t, stp.removeTxFromSubtrees(context.Background(), before[1].Nodes[1].Hash))

	require.Eventually(t, func() bool {
		for _, st := range append(append([]*subtreepkg.Subtree(nil), before[:len(before)-1]...), stp.chainedSubtrees...) {
			if !sent.has(*st.RootHash()) {
				return false
			}
		}

		return true
	}, 5*time.Second, 5*time.Millisecond, "the retired subtrees and their replacements were all sent")
}

func drainAnnouncements(t testing.TB, q *StoreQueue) int {
	t.Helper()

	n := 0

	for {
		req, _, ok := q.Take(takeCtx(t, 200*time.Millisecond))
		if !ok {
			return n
		}

		n += announcementsOnSettle(req, !req.AnnounceOnly)
	}
}

func announcementsOnSettle(req NewSubtreeRequest, stored bool) int {
	n := 0
	if req.AnnounceOnly || !req.SkipNotification {
		n++
	}

	if stored && req.SettledFunc()(StoreResult{SubtreeStored: true, MetaNotApplicable: true}) {
		n++
	}

	return n
}

func TestReorgScenario_StoreQueue_ARollbackAnnouncesEachRestoredSubtreeOnce(t *testing.T) {
	t.Parallel()

	stored := StoreResult{SubtreeStored: true, MetaNotApplicable: true}

	cases := []struct {
		name  string
		setup func(t *testing.T, stp *SubtreeProcessor, q *StoreQueue, set *StoredSet, st *subtreepkg.Subtree) (announced int, held []NewSubtreeRequest)
	}{
		{"an announcing request", func(t *testing.T, stp *SubtreeProcessor, q *StoreQueue, _ *StoredSet, st *subtreepkg.Subtree) (int, []NewSubtreeRequest) {
			q.Push(NewSubtreeRequest{Subtree: st, ErrChan: make(chan error, 1)})
			stp.retireSubtrees(st)

			return 0, nil
		}},
		{"a silent request a reorg told to announce", func(t *testing.T, stp *SubtreeProcessor, q *StoreQueue, _ *StoredSet, st *subtreepkg.Subtree) (int, []NewSubtreeRequest) {
			q.Push(NewSubtreeRequest{Subtree: st, SkipNotification: true, ErrChan: make(chan error, 1)})
			require.True(t, q.AnnounceOnSuccess(st))
			stp.retireSubtrees(st)

			return 0, nil
		}},
		{"an announcing request cancelled beside a silent one a worker holds", func(t *testing.T, stp *SubtreeProcessor, q *StoreQueue, _ *StoredSet, st *subtreepkg.Subtree) (int, []NewSubtreeRequest) {
			q.Push(NewSubtreeRequest{Subtree: st, SkipNotification: true, ErrChan: make(chan error, 1)})
			taken, _, ok := q.Take(takeCtx(t, time.Second))
			require.True(t, ok)
			q.Push(NewSubtreeRequest{Subtree: st, ErrChan: make(chan error, 1)})
			stp.retireSubtrees(st)

			return 0, []NewSubtreeRequest{taken}
		}},
		{"an announcing request cancelled beside a silent one that stored", func(t *testing.T, stp *SubtreeProcessor, q *StoreQueue, set *StoredSet, st *subtreepkg.Subtree) (int, []NewSubtreeRequest) {
			q.Push(NewSubtreeRequest{Subtree: st, SkipNotification: true, ErrChan: make(chan error, 1)})
			taken, _, ok := q.Take(takeCtx(t, time.Second))
			require.True(t, ok)
			q.Push(NewSubtreeRequest{Subtree: st, ErrChan: make(chan error, 1)})
			stp.retireSubtrees(st)

			_, _, ok = q.Take(takeCtx(t, 200*time.Millisecond)) // cancels the announcing one
			require.False(t, ok)
			answerFromQueue(taken, set, stored)

			return 0, nil
		}},
		{"a sibling holds the announcement", func(t *testing.T, stp *SubtreeProcessor, q *StoreQueue, _ *StoredSet, st *subtreepkg.Subtree) (int, []NewSubtreeRequest) {
			q.Push(NewSubtreeRequest{Subtree: st, SkipNotification: true, ErrChan: make(chan error, 1)})
			taken, _, ok := q.Take(takeCtx(t, time.Second))
			require.True(t, ok)
			q.Push(NewSubtreeRequest{Subtree: st, SkipNotification: true, ErrChan: make(chan error, 1)})
			require.True(t, q.AnnounceOnSuccess(st))
			stp.retireSubtrees(st)

			return 0, []NewSubtreeRequest{taken}
		}},
		{"the sibling announced before the rollback", func(t *testing.T, stp *SubtreeProcessor, q *StoreQueue, set *StoredSet, st *subtreepkg.Subtree) (int, []NewSubtreeRequest) {
			q.Push(NewSubtreeRequest{Subtree: st, SkipNotification: true, ErrChan: make(chan error, 1)})
			taken, _, ok := q.Take(takeCtx(t, time.Second))
			require.True(t, ok)
			q.Push(NewSubtreeRequest{Subtree: st, SkipNotification: true, ErrChan: make(chan error, 1)})
			require.True(t, q.AnnounceOnSuccess(st))
			stp.retireSubtrees(st)

			_, _, ok = q.Take(takeCtx(t, 200*time.Millisecond)) // cancels the sibling
			require.False(t, ok)
			set.Finish(*st.RootHash(), stored, false)

			return announcementsOnSettle(taken, true), nil
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			q := NewStoreQueue(1 << 40)
			set := NewStoredSet()
			stp, _ := newStoredPrefixProcessor(t, 8, set, func(stp *SubtreeProcessor) { stp.storeQueue = q })
			st := testQueueSubtree(t, 1)

			announced, held := tc.setup(t, stp, q, set, st)

			_, _, ok := q.Take(takeCtx(t, 200*time.Millisecond)) // an idle worker cancels the stale requests
			require.False(t, ok)

			stp.wantRestored([]*subtreepkg.Subtree{st})

			for _, req := range held {
				announced += announcementsOnSettle(req, true)
			}

			announced += drainAnnouncements(t, q)

			require.Equal(t, 1, announced, "the restored subtree is announced exactly once")
		})
	}
}

func TestStoreQueue_TheLostAnnouncementsAreForgottenWhenTheMovementEnds(t *testing.T) {
	for _, tc := range []struct {
		name         string
		pinned       bool
		wantRemember bool
	}{
		{"a movement that ends", false, false},
		{"inside a catch-up", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := NewStoreQueue(1 << 40)
			stp, _ := newStoredPrefixProcessor(t, 8, NewStoredSet(), func(stp *SubtreeProcessor) { stp.storeQueue = q })
			st := testQueueSubtree(t, 1)

			q.mu.Lock()
			q.noteAnnounceLost(*st.RootHash())
			q.mu.Unlock()

			stp.catchUpRollbackPinned = tc.pinned
			stp.closeRetiredSubtrees()

			require.Equal(t, tc.wantRemember, q.announceWasLost(st))
		})
	}
}

func TestStoreQueue_ALostAnnouncementSurvivesAnyNumberOfOthers(t *testing.T) {
	q := NewStoreQueue(1 << 40)
	st := testQueueSubtree(t, 1)

	q.mu.Lock()
	q.noteAnnounceLost(*st.RootHash())

	for i := range 70000 {
		var h chainhash.Hash
		binary.LittleEndian.PutUint64(h[:], uint64(i))
		q.noteAnnounceLost(h)
	}
	q.mu.Unlock()

	require.True(t, q.announceWasLost(st))
}

func TestStoreQueue_AFailedRequestRecordsTheAnnouncementItWouldHaveMade(t *testing.T) {
	stored := StoreResult{SubtreeStored: true, MetaNotApplicable: true}
	failed := StoreResult{Err: context.DeadlineExceeded}

	for name, tc := range map[string]struct {
		silent, ann, sibling, siblingStored, early bool
		lost                                       bool
		retained                                   bool // the root keeps the duty for its next request
	}{
		"announcing request":                  {lost: true},
		"silent request":                      {silent: true},
		"silent request told to announce":     {silent: true, ann: true, retained: true},
		"a sibling still holds the duty":      {silent: true, ann: true, sibling: true},
		"sibling already announced":           {silent: true, ann: true, sibling: true, siblingStored: true},
		"recorded before the failure is seen": {silent: true, ann: true, early: true, retained: true},
	} {
		t.Run(name, func(t *testing.T) {
			q := NewStoreQueue(1 << 40)
			req := chainRequest(t, 1)
			req.SkipNotification = tc.silent
			q.Push(req)

			var sibling NewSubtreeRequest

			if tc.sibling {
				sibling = NewSubtreeRequest{Subtree: req.Subtree, SkipNotification: true, ErrChan: make(chan error, 1)}
				q.Push(sibling)
			}

			if tc.ann {
				require.True(t, q.AnnounceOnSuccess(req.Subtree))
			}

			first, _, ok := q.Take(takeCtx(t, 5*time.Second))
			require.True(t, ok)

			if tc.siblingStored {
				second, _, ok := q.Take(takeCtx(t, 5*time.Second))
				require.True(t, ok)
				require.True(t, second.SettledFunc()(stored))
			}

			if tc.early {
				first.Failing()
				require.False(t, q.announceWasLost(req.Subtree), "the root keeps the duty, nothing is recorded lost")

				q.mu.Lock()
				held := q.announces[*req.Subtree.RootHash()] != nil
				q.mu.Unlock()
				require.True(t, held, "held by the root while the request is still registered")

				return
			}

			require.False(t, first.SettledFunc()(failed))
			require.Equal(t, tc.lost, q.announceWasLost(req.Subtree))

			if tc.retained {
				q.Push(NewSubtreeRequest{Subtree: req.Subtree, SkipNotification: true, ErrChan: make(chan error, 1)})

				next, _, ok := q.Take(takeCtx(t, 5*time.Second))
				require.True(t, ok)
				require.True(t, next.SettledFunc()(stored), "the next request for the root announces")
			}
		})
	}
}

func TestStoreQueue_ASiblingThatAnnouncesClearsTheLostAnnouncement(t *testing.T) {
	q := NewStoreQueue(1 << 40)
	failing := chainRequest(t, 1)
	failing.SkipNotification = true
	sibling := NewSubtreeRequest{Subtree: failing.Subtree, SkipNotification: true, ErrChan: make(chan error, 1)}
	q.Push(failing)
	q.Push(sibling)
	require.True(t, q.AnnounceOnSuccess(failing.Subtree))

	first, _, ok := q.Take(takeCtx(t, 5*time.Second))
	require.True(t, ok)
	second, _, ok := q.Take(takeCtx(t, 5*time.Second))
	require.True(t, ok)

	q.mu.Lock()
	q.noteAnnounceFailed(*failing.Subtree.RootHash())
	q.mu.Unlock()

	require.False(t, first.SettledFunc()(StoreResult{Err: context.DeadlineExceeded}))
	require.True(t, second.SettledFunc()(StoreResult{SubtreeStored: true, MetaNotApplicable: true}), "the sibling announces")
	require.False(t, q.announceWasLost(failing.Subtree), "so the watch's re-send stays silent")
}

func TestStoreQueue_AFailedAnnouncementOutlivesAMovementAndLeavesWithItsSubtree(t *testing.T) {
	q := NewStoreQueue(1 << 40)
	kept, left := testQueueSubtree(t, 1), testQueueSubtree(t, 2)

	q.mu.Lock()
	q.noteAnnounceFailed(*kept.RootHash())
	q.noteAnnounceFailed(*left.RootHash())
	q.mu.Unlock()

	q.forgetAnnounceLost()
	q.retainAnnounceFailed(map[chainhash.Hash]struct{}{*kept.RootHash(): {}})

	require.True(t, q.announceWasLost(kept))
	require.False(t, q.announceWasLost(left))
}

func TestReorgScenario_StoreQueue_WithTheFastPathStoresOnceAndAnnouncesAfterTheMarks(t *testing.T) {
	t.Parallel()

	for _, fast := range []bool{false, true} {
		t.Run(map[bool]string{false: "slow", true: "fast"}[fast], func(t *testing.T) {
			q := NewStoreQueue(1 << 40)
			set := NewStoredSet()
			cfg := smallScenarioConfig()
			cfg.storeQueue, cfg.storedSet = q, set
			sc := newReorgScenario(t, cfg)

			workers := startQueueWorkers(t, q, set, 4, nil, func() int { return sc.utxo.markCount(true) + sc.utxo.markCount(false) })

			var rec fastPathRun

			path := reorgPath(slowReorgPath)
			if fast {
				path = recordingFastPath(&rec)
			}

			require.NoError(t, path(t, sc))

			if fast {
				require.True(t, rec.applied, "the fast path applied: %v", rec.reasons)
			}

			roots := chainRoots(sc.stp)
			require.NotEmpty(t, roots)

			for root := range roots {
				require.Equal(t, 1, workers.stores(root), "a subtree is stored once")
			}

			require.Eventually(t, func() bool {
				announces := 0

				for _, tk := range workers.bySeq() {
					if tk.announceOnly {
						announces++
					}
				}

				return announces == len(roots)
			}, 10*time.Second, 5*time.Millisecond, "every subtree is announced after the reorg")

			for _, tk := range workers.bySeq() {
				if tk.announces {
					require.Positive(t, tk.marks, "an announcement was taken before the marks")
				}
			}

			data := sc.stp.GetPrecomputedMiningData()
			require.NotNil(t, data)
			require.Len(t, data.Subtrees, len(sc.stp.chainedSubtrees), "everything is stored, so the template is the whole chain")
		})
	}
}

func TestStoreQueue_AFailedStoreRecoveredByTheWatchAnnouncesOnce(t *testing.T) {
	q := NewStoreQueue(1 << 20)
	set := NewStoredSet()
	st := testQueueSubtree(t, 78)
	stp, _ := newStoredPrefixProcessor(t, 8, set, func(stp *SubtreeProcessor) { stp.storeQueue = q })
	stp.chainedSubtrees = []*subtreepkg.Subtree{st}

	q.Push(NewSubtreeRequest{Subtree: st, SkipNotification: true, ErrChan: make(chan error, 1)})
	require.NoError(t, stp.announceChainedSubtrees(context.Background(), "test"))

	first, _, ok := q.Take(t.Context())
	require.True(t, ok)
	require.True(t, first.SkipNotification)
	answerFromQueue(first, set, StoreResult{Err: errors.NewStorageError("retries exhausted")})
	require.True(t, set.HasFailed(*st.RootHash()))

	stp.maintainStoredPrefix(time.Now())
	recovered, _, ok := q.Take(t.Context())
	require.True(t, ok)
	require.True(t, recovered.SkipNotification)
	require.True(t, recovered.SettledFunc()(StoreResult{SubtreeStored: true, MetaNotApplicable: true}),
		"the recovered store still owes the post-mark announcement")
	require.False(t, recovered.SettledFunc()(StoreResult{SubtreeStored: true, MetaNotApplicable: true}),
		"the announcement is claimed only once")

	q.Push(NewSubtreeRequest{Subtree: st, SkipNotification: true})
	again, _, ok := q.Take(t.Context())
	require.True(t, ok)
	require.False(t, again.SettledFunc()(StoreResult{SubtreeStored: true, MetaNotApplicable: true}),
		"a later store has no outstanding announcement duty")
}

func TestStoreQueue_AZeroDeadlineFailsOnFirstAttemptError(t *testing.T) {
	q := NewStoreQueue(1 << 20)
	stp, _ := newStoredPrefixProcessor(t, 8, NewStoredSet(), func(stp *SubtreeProcessor) { stp.storeQueue = q })
	st := testQueueSubtree(t, 79)
	stp.chainedSubtrees = []*subtreepkg.Subtree{st}
	q.Push(NewSubtreeRequest{Subtree: st, ErrChan: make(chan error, 1)})

	req, _, ok := q.Take(t.Context())
	require.True(t, ok)
	req.Answered(errors.NewStorageError("retention update failed"))

	err := stp.awaitQueuedStores(t.Context(), "test", len(stp.chainedSubtrees), 0)
	require.ErrorContains(t, err, "retention update failed")
}

// At the limit a Push scans the backlog for stale requests only when some were marked, so an outage
// backlog does not cost a scan per Push, and a mark costs one scan, not one per later Push.
func TestStoreQueue_AtTheLimitAPushScansForStaleRequestsOnlyWhenSomeWereMarked(t *testing.T) {
	q := NewStoreQueue(StoreRequestBytes(chainRequest(t, 1))) // room for one request

	reqs := make([]NewSubtreeRequest, 50)
	for i := range reqs {
		reqs[i] = chainRequest(t, byte(i+1))
		q.Push(reqs[i])
	}

	require.False(t, q.mayHaveStale(), "nothing was marked stale")
	require.Equal(t, 0, q.scans(), "nothing was marked stale: no scan")

	q.Stale(reqs[2].Subtree) // at the limit: dropped at once
	require.Equal(t, 49, q.Len())
	require.False(t, q.mayHaveStale(), "the scan dropped every stale request")
	require.Equal(t, 1, q.scans())

	// marking one request and restoring it leaves nothing stale
	q.Stale(reqs[10].Subtree)
	q.Wanted(reqs[10].Subtree)
	require.Equal(t, 2, q.scans(), "the mark cost one scan")

	for i := range 20 {
		q.Push(chainRequest(t, byte(100+i)))
	}

	require.False(t, q.mayHaveStale())
	require.Equal(t, 2, q.scans(), "the scans cleared the marks: later pushes do not scan")
}

func BenchmarkStoreQueue_RemoveQueuedOverABacklog(b *testing.B) {
	for _, n := range []int{1000, 4000, 16000} {
		b.Run(fmt.Sprintf("backlog=%d", n), func(b *testing.B) {
			reqs := make([]NewSubtreeRequest, n)
			for i := range reqs {
				reqs[i] = chainRequest(b, byte(i))
			}

			for b.Loop() {
				b.StopTimer()

				q := NewStoreQueue(StoreRequestBytes(reqs[0])) // room for one request
				for _, req := range reqs {
					q.Push(req)
				}

				b.StartTimer()

				for _, req := range reqs {
					q.removeQueued(req.Subtree)
				}
			}
		})
	}
}

// The finished channel and the timer can both be ready after the deadline, and select may pick
// finished: a store that succeeded late must still fail the wait.
func TestStoreQueue_AwaitOneRejectsASuccessAfterTheDeadline(t *testing.T) {
	q := NewStoreQueue(1 << 40)
	stp, _ := newStoredPrefixProcessor(t, 8, NewStoredSet(), func(stp *SubtreeProcessor) { stp.storeQueue = q })

	for range 20 {
		it := q.Push(chainRequest(t, 1))
		taken, _, ok := q.Take(t.Context())
		require.True(t, ok)
		taken.SettledFunc()(StoreResult{SubtreeStored: true, MetaNotApplicable: true})

		expired := make(chan time.Time, 1)
		past := time.Now().Add(-time.Second)
		expired <- past

		_, err := stp.awaitOne(t.Context(), "test", 0, it, time.Second, expired, past)
		require.ErrorContains(t, err, "did not finish storing within")
	}

	t.Run("completed before deadline but read afterward", func(t *testing.T) {
		it := q.Push(chainRequest(t, 1))
		taken, _, ok := q.Take(t.Context())
		require.True(t, ok)
		taken.SettledFunc()(StoreResult{SubtreeStored: true, MetaNotApplicable: true})
		deadline := time.Now().Add(50 * time.Millisecond)
		time.Sleep(time.Until(deadline) + 10*time.Millisecond)
		expired := make(chan time.Time, 1)
		expired <- deadline

		_, err := stp.awaitOne(t.Context(), "test", 0, it, 50*time.Millisecond, expired, deadline)
		require.NoError(t, err)
	})

	// awaitQueuedStores passes one timer to every wait: a wait that read it with a finished request
	// must not leave a later hung store unbounded
	t.Run("a hung store after the timer was read", func(t *testing.T) {
		deadline := time.Now().Add(20 * time.Millisecond)
		time.Sleep(time.Until(deadline) + 5*time.Millisecond)

		for range 20 {
			done := q.Push(chainRequest(t, 1))
			taken, _, ok := q.Take(t.Context())
			require.True(t, ok)
			taken.SettledFunc()(StoreResult{SubtreeStored: true, MetaNotApplicable: true, CompletedAt: deadline.Add(-time.Millisecond)})

			hung := q.Push(chainRequest(t, 2))

			expired := make(chan time.Time, 1)
			expired <- deadline

			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			_, err := stp.awaitOne(ctx, "test", 0, done, 20*time.Millisecond, expired, deadline)
			require.NoError(t, err)

			_, err = stp.awaitOne(ctx, "test", 1, hung, 20*time.Millisecond, expired, deadline)
			cancel()

			require.ErrorContains(t, err, "subtree 1 did not finish storing within")

			taken, _, ok = q.Take(t.Context())
			require.True(t, ok)
			taken.SettledFunc()(StoreResult{Cancelled: true})
		}
	})
}
