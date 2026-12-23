package subtreeprocessor

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
)

// StoreClass is the kind of a store request. A chain request stores a subtree of the chain and may
// be dropped once its subtree has left it; a snapshot request stores a copy of the open subtree for
// a caller that waits for it, and is never dropped and never waits for room.
type StoreClass uint8

const (
	StoreClassChain StoreClass = iota
	StoreClassSnapshot
)

// Estimated bytes a request holds per leaf of its subtree until its store settles: the serialized
// subtree (32 byte hash, fee and size), and the meta, which is built for a request with a
// ParentTxMap (up to about 120 bytes per leaf).
const (
	subtreeBytesPerLeaf = 48
	metaBytesPerLeaf    = 128
)

// StoreRequestBytes is what a request is charged: its subtree's serialization and, when it has a
// ParentTxMap, its meta. A request that only announces holds nothing.
func StoreRequestBytes(req NewSubtreeRequest) uint64 {
	if req.AnnounceOnly || req.Subtree == nil {
		return 0
	}

	leaves := uint64(req.Subtree.Length()) //nolint:gosec // not negative
	bytes := leaves * subtreeBytesPerLeaf

	if req.ParentTxMap != nil {
		bytes += leaves * metaBytesPerLeaf
	}

	return bytes
}

// StoreQueue is the store-side queue behind blockassembly_storedPrefixTemplate (issue 2269). The
// subtree processor hands it every store request and never waits: Push only appends. The workers
// Take from it.
//
// It enforces a byte limit. A request is charged from the moment it is admitted until its store is
// settled (Settled), so the bytes of a request that is queued, being written, waiting for a retry
// or abandoned by a write that does not return are all counted. A request that does not fit waits,
// not admitted, in this queue and not in the processor. At the limit, chain requests whose subtree
// has left the chain (Stale) are dropped, queued and waiting alike; a snapshot is never dropped.
// A request larger than the limit is admitted when nothing is held.
//
// Workers take snapshots first, then the chain requests that are still wanted in the order they
// were sent, then the stale ones, which a worker cancels instead of storing (Take). A request a
// worker already took before it went stale still stores. A sequence number is given when a request
// is taken, so a request removed before that leaves no gap for the in-order notification sender.
//
// Known limits. A request a worker took keeps its charge until its store settles, so writes that hang
// or are abandoned can hold the whole limit (about 23 full million-leaf subtrees at the 4096 MB
// default); the stored-prefix watcher's replacement for such a request then waits, uncharged, with
// nothing stale left to drop, and does not recover. The default path blocks on its full channel in the
// same outage. A dropped request's OnStorageComplete deletes its subtree's hashes from DeletedTxs
// while another request for the same subtree, which a worker took, may still build its meta from
// them: that store can fail for a subtree that left the chain, unless wantRestored brings it back.
type StoreQueue struct {
	mu    sync.Mutex
	wake  chan struct{} // closed, and replaced, when a worker may find something to take
	limit uint64
	held  uint64
	seq   uint64

	snapshots []*storeItem
	ready     []*storeItem // admitted and charged, not yet taken
	waiting   []*storeItem // not admitted: no room
	byTree    map[*subtreepkg.Subtree][]*storeItem
	announces map[chainhash.Hash]*announceState // post-mark duties survive failed requests until a store succeeds

	// staleHint is set when a request was marked stale and cleared when a scan dropped every stale
	// request that was not taken, so a Push at the limit with none marked skips the scan. It can be
	// set with nothing stale left (Wanted, or the marked request was taken): one scan clears it.
	staleHint bool

	// staleScans counts the scans of the backlog for stale requests; tests use it to see that a
	// Push at the limit with none marked does not scan.
	staleScans int

	// cleanups are the OnStorageComplete callbacks of dropped requests, each followed by the
	// release of the request's pin, for the processor to run: they read the nodes of a subtree that
	// has left the chain and may be unmapped any moment.
	cleanups []func()

	// announceLost holds the roots of dropped requests that would have announced their subtree, until
	// a restored chain asks for them (announceWasLost) or the block movement ends (forgetAnnounceLost):
	// the request a rollback sends again must announce too.
	announceLost map[chainhash.Hash]struct{}

	// announceFailed holds the roots of requests that would have announced their subtree and failed
	// for good, until the stored-prefix watch sends the subtree again (announceWasLost) or it leaves
	// the chain (retainAnnounceFailed). A movement's end does not clear it.
	announceFailed map[chainhash.Hash]struct{}

	dropPasses int // dropLocked calls, for tests that pin how often the lists are scanned
}

// announceState is shared by the outstanding requests of one subtree that a reorg asked to announce:
// the first to settle stored claims the announcement, the others stay silent.
type announceState struct{ claimed bool }

// storeItem is a request in the queue, until its store is settled or it is dropped.
type storeItem struct {
	req     NewSubtreeRequest
	bytes   uint64
	stale   bool
	charged bool
	done    bool
	dropped bool
	taken   bool           // a worker has it
	ann     *announceState // set by AnnounceOnSuccess, shared by the requests of one subtree; under the queue's lock

	// first is closed once ErrChan was answered, with the error in firstErr; finished is closed once
	// the request settled or was dropped, with its outcome in final. A reorg that finds its subtree
	// already sent waits on these instead of sending it again. They are read by any number of waiters,
	// unlike result, the request's own Result, which holds one value for one reader (the stored-prefix
	// watcher drains it).
	first    chan struct{}
	firstErr error
	finished chan struct{}
	final    StoreResult
	result   chan StoreResult
}

// NewStoreQueue returns a queue that admits chain requests up to maxBytes of estimated store size.
// It does not bound the backlog: a request that does not fit waits in the queue uncharged, a snapshot
// is admitted past the limit, and one request larger than the limit is admitted when nothing is held.
func NewStoreQueue(maxBytes uint64) *StoreQueue {
	return &StoreQueue{
		limit: maxBytes, wake: make(chan struct{}),
		byTree: make(map[*subtreepkg.Subtree][]*storeItem), announces: make(map[chainhash.Hash]*announceState),
	}
}

// Push hands a request to the queue and returns its item, for a caller that waits for this request
// and not for whichever one is the subtree's newest. It never blocks.
func (q *StoreQueue) Push(req NewSubtreeRequest) *storeItem {
	it := &storeItem{bytes: StoreRequestBytes(req), first: make(chan struct{}), finished: make(chan struct{})}

	if req.Result == nil && !req.AnnounceOnly {
		req.Result = make(chan StoreResult, 1)
	}

	it.result = req.Result
	req.answered = func(err error) { q.answered(it, err) }
	req.settled = func(res StoreResult) bool { return q.settled(it, res) }
	req.failing = func() { q.failing(it) }
	it.req = req

	q.mu.Lock()

	if req.Class == StoreClassSnapshot {
		it.charged = true
		q.held += it.bytes
		q.snapshots = append(q.snapshots, it)
	} else {
		if !req.AnnounceOnly {
			q.byTree[req.Subtree] = append(q.byTree[req.Subtree], it)
			it.ann = q.announces[*req.Subtree.RootHash()]
		}

		if it.bytes == 0 {
			// holds nothing, so it never waits for room
			it.charged = true
			q.ready = append(q.ready, it)
		} else {
			q.waiting = append(q.waiting, it)
		}
	}

	dropped := q.admitLocked()
	q.signalLocked()
	q.mu.Unlock()

	finishDropped(dropped)

	return it
}

// Take returns the next request and its sequence number, waiting until there is one. It reports
// false when ctx ends first. A chain request whose subtree has left the chain is cancelled when it
// comes up instead of being returned: it is dropped as at the byte limit, and as it never had a
// sequence number it leaves no gap for the in-order sender.
func (q *StoreQueue) Take(ctx context.Context) (NewSubtreeRequest, uint64, bool) {
	for {
		q.mu.Lock()

		it, cancelled := q.pickLocked()
		if it != nil {
			seq := q.seq
			q.seq++
			q.mu.Unlock()

			return it.req, seq, true
		}

		wake := q.wake

		if len(cancelled) > 0 {
			q.signalLocked() // room was made: another worker may find a request to take
		}

		q.mu.Unlock()

		if len(cancelled) > 0 {
			finishDropped(cancelled)

			continue
		}

		select {
		case <-wake:
		case <-ctx.Done():
			return NewSubtreeRequest{}, 0, false
		}
	}
}

// Stale marks the requests for subtrees that have left the chain: they are taken last, and a worker
// that comes to one cancels it. They are also dropped when room is needed.
func (q *StoreQueue) Stale(subtrees ...*subtreepkg.Subtree) {
	q.mu.Lock()

	for _, st := range subtrees {
		for _, it := range q.byTree[st] {
			it.stale = true
			q.staleHint = true
		}
	}

	dropped := q.admitLocked()
	q.signalLocked()
	q.mu.Unlock()

	finishDropped(dropped)
}

// Wanted undoes Stale for subtrees that are back in the chain, after a block movement failed and
// restored the chain it started from.
func (q *StoreQueue) Wanted(subtrees ...*subtreepkg.Subtree) {
	q.mu.Lock()
	defer q.mu.Unlock()

	for _, st := range subtrees {
		for _, it := range q.byTree[st] {
			it.stale = false
		}
	}
}

// Held is the bytes charged to requests that are queued, in flight or waiting for a retry.
func (q *StoreQueue) Held() uint64 {
	q.mu.Lock()
	defer q.mu.Unlock()

	return q.held
}

// Len is the number of requests not yet taken, admitted or not.
func (q *StoreQueue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()

	return len(q.snapshots) + len(q.ready) + len(q.waiting)
}

// takeCleanups returns, once, the cleanups of the requests dropped since the last call.
func (q *StoreQueue) takeCleanups() []func() {
	q.mu.Lock()
	defer q.mu.Unlock()

	c := q.cleanups
	q.cleanups = nil

	return c
}

// noteAnnounceLost records that a request that would have announced root was dropped. q.mu is held.
func (q *StoreQueue) noteAnnounceLost(root chainhash.Hash) {
	if q.announceLost == nil {
		q.announceLost = make(map[chainhash.Hash]struct{})
	}

	q.announceLost[root] = struct{}{}
}

// forgetAnnounceLost drops the records of dropped requests. The processor calls it when a block
// movement ends: a rollback of that movement has run by then, and no later one restores these
// subtrees. The records of requests that failed for good stay (announceFailed): the stored-prefix
// watch resends those on its own schedule, whenever a movement ends.
func (q *StoreQueue) forgetAnnounceLost() {
	q.mu.Lock()
	defer q.mu.Unlock()

	q.announceLost = nil
}

// failing records the announcement a request that failed for good would have made, before the
// failure is published, so that a watch that sees it finds the loss.
func (q *StoreQueue) failing(it *storeItem) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if !it.done && q.announceDutyLostLocked(it) {
		q.noteAnnounceFailed(*it.req.Subtree.RootHash())
	}
}

// noteAnnounceFailed records that a request that would have announced root failed for good. q.mu is held.
func (q *StoreQueue) noteAnnounceFailed(root chainhash.Hash) {
	if q.announceFailed == nil {
		q.announceFailed = make(map[chainhash.Hash]struct{})
	}

	q.announceFailed[root] = struct{}{}
}

// retainAnnounceFailed forgets the failed announcements of subtrees not in keep, the roots of the
// chain: a subtree that left it is not sent again, so nothing would ever consume its record.
func (q *StoreQueue) retainAnnounceFailed(keep map[chainhash.Hash]struct{}) {
	q.mu.Lock()
	defer q.mu.Unlock()

	for root := range q.announceFailed {
		if _, ok := keep[root]; !ok {
			delete(q.announceFailed, root)
		}
	}
}

// announceWasLost reports, once, whether a request that would have announced st was dropped.
func (q *StoreQueue) announceWasLost(st *subtreepkg.Subtree) bool {
	q.mu.Lock()
	defer q.mu.Unlock()

	root := *st.RootHash()
	_, lost := q.announceLost[root]
	_, failed := q.announceFailed[root]
	delete(q.announceLost, root)
	delete(q.announceFailed, root)
	lost = lost || failed

	return lost
}

// wasDropped reports whether the queue dropped the request.
func (q *StoreQueue) wasDropped(it *storeItem) bool {
	q.mu.Lock()
	defer q.mu.Unlock()

	return it.dropped
}

// entry is the newest request of st whose store is not settled, or nil.
func (q *StoreQueue) entry(st *subtreepkg.Subtree) *storeItem {
	q.mu.Lock()
	defer q.mu.Unlock()

	items := q.byTree[st]
	if len(items) == 0 {
		return nil
	}

	return items[len(items)-1]
}

// pickLocked removes and returns the request a worker takes next. A stale chain request is not
// returned: it is dropped (a callback for the processor, see takeCleanups) and returned in cancelled,
// which the caller finishes after unlocking. The callback is not run here, so the subtree is still
// mapped: the processor runs it before it unmaps the subtree.
func (q *StoreQueue) pickLocked() (it *storeItem, cancelled []*storeItem) {
	if len(q.snapshots) > 0 {
		it := q.snapshots[0]
		q.snapshots = removeAt(q.snapshots, 0)
		it.taken = true

		return it, nil
	}

	if len(q.ready) == 0 {
		return nil, nil
	}

	i := q.firstWantedLocked(q.ready)
	it = q.ready[i]

	if it.stale {
		// No request of ready is wanted: drop them all in this pass, not one pass for each. Only the
		// admitted (charged) ones: a stale request that waits is dropped when room is needed.
		cancelled = q.dropLocked(func(other *storeItem) bool { return other.stale && other.charged })

		return nil, append(cancelled, q.admitLocked()...)
	}

	q.ready = removeAt(q.ready, i)
	it.taken = true

	return it, nil
}

// admitLocked moves waiting requests to ready while they fit, wanted ones first. When the next one
// does not fit it drops the stale requests; with none to drop it leaves it waiting. It returns the
// dropped requests, which the caller finishes after unlocking.
func (q *StoreQueue) admitLocked() (dropped []*storeItem) {
	for len(q.waiting) > 0 {
		i := q.firstWantedLocked(q.waiting)
		it := q.waiting[i]
		if q.held == 0 || q.held+it.bytes <= q.limit {
			q.waiting = removeAt(q.waiting, i)
			it.charged = true
			q.held += it.bytes
			q.ready = append(q.ready, it)

			continue
		}

		stale := q.dropStaleLocked()
		if len(stale) == 0 {
			break
		}

		dropped = append(dropped, stale...)
	}

	return dropped
}

// firstWantedLocked is the index of the first request of list that is not stale, or 0 when all are.
// Without a stale mark it is the front, and the backlog is not scanned.
func (q *StoreQueue) firstWantedLocked(list []*storeItem) int {
	if !q.staleHint {
		return 0
	}

	return max(slices.IndexFunc(list, func(it *storeItem) bool { return !it.stale }), 0)
}

// scans is the number of backlog scans for stale requests so far.
func (q *StoreQueue) scans() int {
	q.mu.Lock()
	defer q.mu.Unlock()

	return q.staleScans
}

// mayHaveStale reports whether a request may be stale: false means none is, and nothing is scanned.
func (q *StoreQueue) mayHaveStale() bool {
	q.mu.Lock()
	defer q.mu.Unlock()

	return q.staleHint
}

// dropStaleLocked removes every stale chain request that has not been taken.
func (q *StoreQueue) dropStaleLocked() []*storeItem {
	if !q.staleHint {
		return nil
	}

	q.staleHint = false
	q.staleScans++

	return q.dropLocked(func(it *storeItem) bool { return it.stale })
}

// dropLocked removes the requests that match and have not been taken, and queues their
// OnStorageComplete callbacks for the processor (see takeCleanups).
func (q *StoreQueue) dropLocked(match func(*storeItem) bool) (dropped []*storeItem) {
	q.dropPasses++

	for _, it := range q.ready {
		if match(it) {
			q.held -= it.bytes
		}
	}

	for _, list := range []*[]*storeItem{&q.ready, &q.waiting} {
		for _, it := range *list {
			if match(it) {
				dropped = append(dropped, it)
			}
		}

		*list = slices.DeleteFunc(*list, match)
	}

	for _, it := range dropped {
		it.done = true
		it.dropped = true
		it.charged = false // after the match calls: a pass may match on it
		it.final = StoreResult{Cancelled: true, Err: errors.NewStorageError("store request dropped: its subtree left the chain")}
		q.unregisterLocked(it)

		if q.announceDutyLostLocked(it) {
			q.noteAnnounceLost(*it.req.Subtree.RootHash())
		}

		close(it.first)
		close(it.finished)

		// the pin goes after the callback, which reads the subtree's nodes
		req := it.req
		q.cleanups = append(q.cleanups, func() {
			if req.OnStorageComplete != nil {
				req.OnStorageComplete()
			}

			req.Done()
		})
	}

	return dropped
}

// announceDutyLostLocked reports whether dropping it (already unregistered) leaves its subtree's
// announcement undone: it announced on its own, or carried the duty a fork reorg gave it
// (AnnounceOnSuccess) and no outstanding request shares that duty. q.mu is held.
func (q *StoreQueue) announceDutyLostLocked(it *storeItem) bool {
	if it.req.AnnounceOnly {
		return false
	}

	if !it.req.SkipNotification {
		return true
	}

	if it.ann == nil || it.ann.claimed {
		return false
	}

	// a duty the root still holds (announces) passes to the next request for the root, which
	// announces when it stores: nothing is lost, and recording it here would announce twice
	if q.announces[*it.req.Subtree.RootHash()] == it.ann {
		return false
	}

	for _, other := range q.byTree[it.req.Subtree] {
		if other != it && other.ann == it.ann {
			return false
		}
	}

	return true
}

// removeQueued drops the requests of st that no worker has taken, and queues their callbacks. The
// processor calls it before it unmaps st: a request that outlived its subtree's mapping would hold a
// callback that reads unmapped nodes.
func (q *StoreQueue) removeQueued(st *subtreepkg.Subtree) {
	q.mu.Lock()

	var dropped []*storeItem

	if len(q.byTree[st]) > 0 {
		dropped = q.dropLocked(func(it *storeItem) bool { return !it.req.AnnounceOnly && it.req.Subtree == st && !it.taken })
		dropped = append(dropped, q.admitLocked()...)
	}

	q.signalLocked()
	q.mu.Unlock()

	finishDropped(dropped)
}

// queued reports whether st has a request that no worker has taken.
func (q *StoreQueue) queued(st *subtreepkg.Subtree) bool {
	q.mu.Lock()
	defer q.mu.Unlock()

	for _, it := range q.byTree[st] {
		if !it.taken {
			return true
		}
	}

	return false
}

// AnnounceOnSuccess makes the outstanding request for st announce its subtree when it is stored,
// whatever its SkipNotification says, and reports whether there was one. A fork reorg's forward steps
// send silently and the reorg announces after its marks, which a subtree still being written, or
// retried, would otherwise miss. When it reports false the request has settled, and the caller
// announces a stored subtree itself. Only the requests outstanding at this call are tagged. The duty
// stays with the root (announces) if they all fail, so the next request for the root, such as the
// stored-prefix watch's re-send, announces it when it stores.
func (q *StoreQueue) AnnounceOnSuccess(st *subtreepkg.Subtree) bool {
	q.mu.Lock()
	defer q.mu.Unlock()

	items := q.byTree[st]
	if len(items) == 0 {
		return false
	}

	root := *st.RootHash()
	ann := q.announces[root]
	if ann == nil {
		ann = &announceState{}
		q.announces[root] = ann
	}
	for _, it := range items {
		it.ann = ann
	}

	return true
}

// retainAnnouncements forgets duties for roots that have left the chain. The stored-prefix watch
// calls it with the same roots it keeps in the stored set.
func (q *StoreQueue) retainAnnouncements(keep map[chainhash.Hash]struct{}) {
	q.mu.Lock()
	defer q.mu.Unlock()

	for root := range q.announces {
		if _, ok := keep[root]; !ok {
			delete(q.announces, root)
		}
	}
}

func (q *StoreQueue) unregisterLocked(it *storeItem) {
	if it.req.AnnounceOnly {
		return
	}

	items := slices.DeleteFunc(q.byTree[it.req.Subtree], func(other *storeItem) bool { return other == it })
	if len(items) == 0 {
		delete(q.byTree, it.req.Subtree)
	} else {
		q.byTree[it.req.Subtree] = items
	}
}

func (q *StoreQueue) signalLocked() {
	close(q.wake)
	q.wake = make(chan struct{})
}

// answered notes that a worker answered the request's ErrChan, which can come after the request
// settled: a store that aborted settles before its worker answers.
func (q *StoreQueue) answered(it *storeItem, err error) {
	q.mu.Lock()
	defer q.mu.Unlock()

	select {
	case <-it.first:
	default:
		it.firstErr = err

		close(it.first)
	}
}

// settled ends the request's charge, and admits what now fits. It reports whether the request was
// stored (res.OK()) and was told to announce its subtree (AnnounceOnSuccess): the caller announces it, and
// since the flag is claimed and the request unregistered under one lock, a request is announced either
// here or by the announce-only request of a reorg that found it stored, not by both.
// The caller's announcement can still be given up when the notification sender stalls (a counted drop).
func (q *StoreQueue) settled(it *storeItem, res StoreResult) (announce bool) {
	q.mu.Lock()

	if it.done {
		q.mu.Unlock()

		return false
	}

	it.done = true
	if res.CompletedAt.IsZero() {
		res.CompletedAt = time.Now()
	}
	it.final = res
	close(it.finished)

	if res.OK() && it.ann != nil && !it.ann.claimed {
		it.ann.claimed = true
		root := *it.req.Subtree.RootHash()
		if q.announces[root] == it.ann {
			delete(q.announces, root)
		}
		announce = true
	}

	// a request that would have announced and failed for good takes the announcement with it: the
	// subtree is sent again by the stored-prefix watch, which asks announceWasLost. One that stored
	// announces it, which a sibling's earlier failure must not have the watch do again.
	switch root := *it.req.Subtree.RootHash(); {
	case !res.OK() && q.announceDutyLostLocked(it):
		q.noteAnnounceFailed(root)
	case res.OK() && (announce || (!it.req.AnnounceOnly && !it.req.SkipNotification)):
		delete(q.announceFailed, root)
		delete(q.announceLost, root)
	}

	if it.charged {
		q.held -= it.bytes
		it.charged = false
	}

	q.unregisterLocked(it)

	dropped := q.admitLocked()
	q.signalLocked()
	q.mu.Unlock()

	finishDropped(dropped)

	return announce
}

// finishDropped answers the callers of dropped requests: ErrChan with nil, as a retry that is still
// going would, and Result as cancelled, which is neither stored nor failed.
func finishDropped(dropped []*storeItem) {
	for _, it := range dropped {
		// no worker will build this request's meta; q.mu is not held, so this may empty its map
		it.req.ReleaseParentTxMap()

		if it.result != nil {
			select {
			case it.result <- it.final:
			default:
			}
		}

		if it.req.ErrChan != nil {
			select {
			case it.req.ErrChan <- nil:
			default:
			}
		}
	}
}

func removeAt[T any](s []T, i int) []T {
	if i == 0 {
		var zero T

		s[0] = zero

		return s[1:]
	}

	return slices.Delete(s, i, i+1)
}

// Answered is called by the worker after it answered the request's ErrChan, so a reorg waiting for
// the first attempt to end sees it. Without a queue it does nothing.
func (r NewSubtreeRequest) Answered(err error) {
	if r.answered != nil {
		r.answered(err)
	}
}

// SettledFunc is the request's settle hook, or nil without a queue, so a request that has none costs a
// holder of it nothing. It takes the request's final result and reports whether to announce.
func (r NewSubtreeRequest) SettledFunc() func(res StoreResult) bool { return r.settled }

// Failing is called when the request's store has ended failed for good, before the failure is
// published to the stored set and before Settled: a watch that sees the failure must find the lost
// announcement recorded. Without a queue it does nothing.
func (r NewSubtreeRequest) Failing() {
	if r.failing != nil {
		r.failing()
	}
}

// Settled is called when the request's store is settled without success (tests, aborted paths): the
// queue stops counting its bytes. Without a queue it does nothing.
func (r NewSubtreeRequest) Settled() {
	if r.settled != nil {
		r.settled(StoreResult{Err: errors.NewStorageError("store request settled without a result")})
	}
}
