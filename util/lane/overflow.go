package lane

import (
	"cmp"
	"container/list"
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
)

// The overflow of the reader's index: hole data past the index's byte budget.
//
// Take lane 7 with a budget of 100 MB and 120 MB of held rows with holes. When block 1,180's rows
// push the index past its budget, the index drops the hole data of its oldest held rows, block
// 1,101's first, until it is back under. Block 1,101's lane 7 row keeps its entry: block 1,101, first
// 1 to last 1,000 and first hole 400. A lookup of 150 still ends at the entry, since 150 is below
// the first hole. A lookup of 977 needs the bitmap. If the cache holds it, the lookup tests it. If
// not, the lookup answers "cannot judge" (ViaUnread) at once and queues block 1,101 for a read. The
// overflow's reader reads block 1,101's rows from the blockchain store in the background and offers
// every spilled row of the block to the cache, the row asked for last, so the next lookup of 977
// answers from memory. A small cache keeps fewer of the others.
// Rows are insert-only, so a cached bitmap never goes stale.
//
// Lookup never waits for a read. ChainView.LookupWait is for a caller that may wait: it waits, bounded,
// for the read its lookup queued (WaitRead). "Cannot judge" is never settled and never taken: every
// caller keeps what it would keep for a position the index has not loaded. A row whose read failed (a refusal, no
// answer within the overflow's timeout, or rows that do not match the entry) is not asked for again
// for up to overflowRetryAfter while the bounded table of failures holds it.

// OverflowRead reads every map row of a block, as the blockchain client's LaneMapRows does.
type OverflowRead func(ctx context.Context, blockID uint32) ([]MapRow, error)

const (
	// overflowQueueLen bounds the blocks waiting for the background reader. A lookup that finds the
	// queue full asks for nothing; a later lookup of the row asks again.
	overflowQueueLen = 64
	// overflowRetryAfter is how long a row whose read failed answers "cannot judge" without a read.
	overflowRetryAfter = 5 * time.Second
	// overflowMaxFailed bounds the rows remembered as failed; past it the expired ones go, then the
	// one whose retry comes first.
	overflowMaxFailed = 1_024
)

// Overflow holds an index's byte budget for hole data and the bounded cache that serves the rows past
// it. Its cache holds a quarter of the budget, and past that keeps every row the newest index call
// asked for or used (question), so that call can answer once the rows are read. One
// background reader reads the blocks lookups queue, one at a time, and a fold reads its block itself
// under a permit of its own, so at most two blocks' rows are read at once. One Overflow may serve
// several indexes in turn, as a reader's rebuilds do: a row is keyed by block, lane and first
// position, which name one row for good.
type Overflow struct {
	budget     uint64
	cacheBytes uint64
	read       OverflowRead
	timeout    time.Duration
	foldReads  chan struct{}
	now        func() time.Time

	mu     sync.Mutex
	cached map[rowKey]*list.Element
	lru    *list.List
	bytes  uint64
	failed map[rowKey]time.Time
	queue  []uint32
	queued map[uint32]*overflowRequest
	// reading is the request the background reader is reading, until its rows are settled.
	reading *overflowRequest
	// idle closes when the background reader ends with nothing queued; nil while no reader runs.
	idle chan struct{}
	// readDone closes when the background reader settles a block or ends, for WaitRead; nil while
	// no WaitRead waits. settled counts the blocks the reader has settled.
	readDone chan struct{}
	settled  uint64
	// asks numbers the asks of queued and read rows, so the row asked for last is admitted last.
	asks uint64
	// mismatch, when set, is told of each row a read returned that does not match its entry.
	mismatch func(error)
	// drop, when set, is told of each request the full queue turns away, under mu.
	drop func()

	hits, loads, failures, skips, dropped atomic.Uint64
	// questions numbers the index calls that may need spilled rows (question).
	questions atomic.Uint64
	// latestQuestion is the newest question that asked for a row or used one; under mu.
	latestQuestion uint64

	// ctx ends every read and a fold's wait for its permit once Close is called.
	ctx    context.Context
	cancel context.CancelFunc
}

// question returns a new number for one index call, such as one Lookup or TakenBefore, that may need
// several spilled rows at once. No row admitted pushes out the rows the newest call asked for or used,
// so once its reads land the call can answer (admit). A nil Overflow returns 0.
func (o *Overflow) question() uint64 {
	if o == nil {
		return 0
	}

	return o.questions.Add(1)
}

// rowKey names one map row for good: rows are insert-only, and a block's rows of one lane never share
// a first position.
type rowKey struct {
	blockID uint32
	lane    uint8
	first   uint64
}

func keyOf(r *indexRow) rowKey { return rowKey{blockID: r.blockID, lane: r.lane, first: r.first} }

type cachedRow struct {
	key   rowKey
	row   *indexRow
	bytes uint64
	// question is the latest index call that asked for the row or used it from the cache.
	question uint64
}

// overflowRequest is one block queued for a read: its spilled rows, and those a lookup asked for,
// which the cache takes last so they stay.
type overflowRequest struct {
	blockID uint32
	rows    map[rowKey]*indexRow
	// asked are the rows lookups asked for, each with its latest ask.
	asked map[rowKey]overflowAsk
}

// ask records a lookup's ask for row key: the latest ask's order, and the newer of the questions, so
// an older call asking again does not take the row from a newer one.
func (req *overflowRequest) ask(key rowKey, a overflowAsk) {
	if prev, ok := req.asked[key]; ok {
		a.question = max(a.question, prev.question)
	}

	req.asked[key] = a
}

// overflowAsk is a lookup's ask for a row: seq orders it among all asks (Overflow.asks), and question
// names the index call that asked (Overflow.question).
type overflowAsk struct {
	seq, question uint64
}

// OverflowStats is what the overflow has done since it was made: Hits are lookups the cache served,
// Loads rows read back into the cache, Failures rows whose read failed, Skips lookups answered
// "cannot judge" without asking because the row's read failed within overflowRetryAfter, and Dropped
// requests the full queue turned away. CachedBytes is the cache's size now.
type OverflowStats struct {
	Hits, Loads, Failures, Skips, Dropped uint64
	CachedBytes                           uint64
}

// NewOverflow returns an overflow with budget bytes of hole data per index, reading spilled rows with
// read, each read given timeout.
func NewOverflow(budget uint64, read OverflowRead, timeout time.Duration) *Overflow {
	ctx, cancel := context.WithCancel(context.Background())

	return &Overflow{
		ctx:        ctx,
		cancel:     cancel,
		budget:     budget,
		cacheBytes: budget / 4,
		read:       read,
		timeout:    timeout,
		foldReads:  make(chan struct{}, 1),
		now:        time.Now,
		cached:     map[rowKey]*list.Element{},
		lru:        list.New(),
		failed:     map[rowKey]time.Time{},
		queued:     map[uint32]*overflowRequest{},
	}
}

// Close cancels the context of the overflow's reads, running and later, and ends a fold's wait for
// its permit. A read callback that does not stop on its context runs until it returns. A row whose
// read fails this way cannot be judged, as after any failed read.
func (o *Overflow) Close() { o.cancel() }

// Budget is the hole data, in bytes, an index keeps in memory before it spills rows.
func (o *Overflow) Budget() uint64 { return o.budget }

// Stats is what the overflow has done.
func (o *Overflow) Stats() OverflowStats {
	o.mu.Lock()
	cached := o.bytes
	o.mu.Unlock()

	return OverflowStats{Hits: o.hits.Load(), Loads: o.loads.Load(), Failures: o.failures.Load(), Skips: o.skips.Load(), Dropped: o.dropped.Load(), CachedBytes: cached}
}

// errOverflowQueued is row's answer for a row not in the cache: its block is queued for a read, or
// the queue was full.
var errOverflowQueued = errors.NewProcessingError("lane index: this row's hole data is not in memory yet")

// errOverflowRecent is row's answer for a row whose read failed within overflowRetryAfter.
var errOverflowRecent = errors.NewProcessingError("lane index: this row's hole data could not be read moments ago")

// row returns the spilled row r with its hole data from the cache, without waiting. A row not there
// answers errOverflowQueued, and its block is queued for the background reader with every spilled row
// spilledOf names for it, unless it is queued or being read already.
func (o *Overflow) row(r *indexRow, spilledOf func(blockID uint32) []*indexRow, question uint64) (*indexRow, error) {
	key := keyOf(r)

	o.mu.Lock()
	defer o.mu.Unlock()

	o.latestQuestion = max(o.latestQuestion, question)

	if e, ok := o.cached[key]; ok {
		o.lru.MoveToFront(e)
		o.hits.Add(1)

		// An older call's hit leaves a newer call's tag, so it cannot take the newest call's rows away.
		c := e.Value.(*cachedRow)
		c.question = max(c.question, question)

		return c.row, nil
	}

	if until, ok := o.failed[key]; ok && o.now().Before(until) {
		o.skips.Add(1)

		return nil, errOverflowRecent
	}

	o.request(key, r, spilledOf, question)

	return nil, errOverflowQueued
}

// request queues r's block for a read. The caller holds the mutex.
func (o *Overflow) request(key rowKey, r *indexRow, spilledOf func(blockID uint32) []*indexRow, question uint64) {
	o.asks++
	ask := overflowAsk{seq: o.asks, question: question}

	if o.reading != nil && o.reading.blockID == r.blockID {
		if _, ok := o.reading.rows[key]; ok {
			o.reading.ask(key, ask)

			return
		}
	}

	if req, ok := o.queued[r.blockID]; ok {
		req.rows[key] = r
		req.ask(key, ask)

		return
	}

	if len(o.queue) >= overflowQueueLen {
		o.dropped.Add(1)

		if o.drop != nil {
			o.drop()
		}

		return
	}

	req := &overflowRequest{blockID: r.blockID, rows: map[rowKey]*indexRow{key: r}, asked: map[rowKey]overflowAsk{key: ask}}

	for _, s := range spilledOf(r.blockID) {
		req.rows[keyOf(s)] = s
	}

	o.queued[r.blockID] = req
	o.queue = append(o.queue, r.blockID)

	// idle is set exactly while a reader runs, so one reader serves the queue at a time.
	if o.idle == nil {
		o.idle = make(chan struct{})

		go o.readQueued()
	}
}

// Wait waits until the background reader has read every block queued so far, or ctx ends. A lookup
// never calls it; a caller that may wait, such as a one-shot command, asks again after it.
func (o *Overflow) Wait(ctx context.Context) error {
	o.mu.Lock()
	idle := o.idle
	o.mu.Unlock()

	if idle == nil {
		return nil
	}

	select {
	case <-idle:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Settled is how many blocks the background reader has settled, for WaitRead.
func (o *Overflow) Settled() uint64 {
	o.mu.Lock()
	defer o.mu.Unlock()

	return o.settled
}

// WaitRead waits until the background reader has settled more than after blocks (Settled), or ends,
// or ctx ends, and reports whether no reader runs after it. An ended ctx returns its error first, so
// a caller that loops on it keeps its deadline while blocks keep settling. Otherwise, with more
// settled already, or no reader running, it returns at once. Unlike Wait it does not wait for the whole queue, which other lookups
// can keep from emptying: a caller after one row takes Settled before it looks, and asks again after
// each read, so a read that lands between its look and its wait is not missed.
func (o *Overflow) WaitRead(ctx context.Context, after uint64) (idle bool, err error) {
	if err = ctx.Err(); err != nil {
		return false, err
	}

	o.mu.Lock()

	if o.settled > after || o.idle == nil {
		idle = o.idle == nil
		o.mu.Unlock()

		return idle, nil
	}

	if o.readDone == nil {
		o.readDone = make(chan struct{})
	}

	done := o.readDone
	o.mu.Unlock()

	select {
	case <-done:
		o.mu.Lock()
		idle = o.idle == nil
		o.mu.Unlock()

		return idle, nil
	case <-ctx.Done():
		return false, ctx.Err()
	}
}

// readSettled counts a block the reader settled and wakes the WaitRead calls waiting for it. The
// caller holds the mutex.
func (o *Overflow) readSettled() {
	o.settled++
	o.wakeReadWaiters()
}

// wakeReadWaiters wakes the WaitRead calls waiting, without counting a block: the reader settled
// none, it ended. The caller holds the mutex.
func (o *Overflow) wakeReadWaiters() {
	if o.readDone != nil {
		close(o.readDone)
		o.readDone = nil
	}
}

// readQueued reads the queued blocks one at a time, oldest first, and returns once the queue is empty.
func (o *Overflow) readQueued() {
	for {
		o.mu.Lock()

		if len(o.queue) == 0 {
			o.reading = nil
			close(o.idle)
			o.idle = nil
			o.wakeReadWaiters()
			o.mu.Unlock()

			return
		}

		id := o.queue[0]
		o.queue = append(o.queue[:0], o.queue[1:]...)
		req := o.queued[id]
		delete(o.queued, id)
		o.reading = req

		o.mu.Unlock()

		rows, err := o.readBlock(id)
		o.settle(req, rows, err)

		o.mu.Lock()
		o.readSettled()
		o.mu.Unlock()
	}
}

// readBlock reads every row of block blockID within the overflow's timeout.
func (o *Overflow) readBlock(blockID uint32) ([]MapRow, error) {
	ctx, cancel := context.WithTimeout(o.ctx, o.timeout)
	defer cancel()

	rows, err := o.read(ctx, blockID)
	if err != nil {
		return nil, errors.NewProcessingError("lane index: reading block %d's rows", blockID, err)
	}

	return rows, nil
}

// settle parses req's rows from the block's rows, outside the mutex, and caches them: rows no lookup
// asked for first, then the asked ones in the order of their latest ask, so the row asked for last
// stays. A failed read, or a row that does not match its entry, marks the row failed.
func (o *Overflow) settle(req *overflowRequest, rows []MapRow, err error) {
	type parsed struct {
		key rowKey
		row *indexRow
	}

	var (
		ok         []parsed
		bad        []rowKey
		mismatches []error
	)

	// The read is the only writer of req.rows by now; lookups still add to req.asked, under the mutex.
	for key, r := range req.rows {
		if err != nil {
			bad = append(bad, key)

			continue
		}

		row, perr := pick(r, rows)
		if perr != nil {
			bad = append(bad, key)
			mismatches = append(mismatches, perr)

			continue
		}

		ok = append(ok, parsed{key, row})
	}

	o.mu.Lock()

	// Rows no lookup asked for first, then the asked ones in the order of their latest ask.
	slices.SortFunc(ok, func(a, b parsed) int { return cmp.Compare(req.asked[a.key].seq, req.asked[b.key].seq) })

	// A row no lookup asked for is cached for no question.
	for _, p := range ok {
		o.loads.Add(1)
		delete(o.failed, p.key)
		o.admit(p.key, p.row, req.asked[p.key].question)
	}

	for _, key := range bad {
		o.failures.Add(1)
		o.rememberFailed(key)
	}

	// Settled: a lookup that misses from here on queues a read of its own.
	o.reading = nil
	o.mu.Unlock()

	for _, e := range mismatches {
		o.reportMismatch(e)
	}
}

// reportMismatch tells the OnMismatch function, if any, of err, a row read back different from its
// entry, by a lookup's read or a fold's.
func (o *Overflow) reportMismatch(err error) {
	if o == nil {
		return
	}

	o.mu.Lock()
	mismatch := o.mismatch
	o.mu.Unlock()

	if mismatch != nil {
		mismatch(err)
	}
}

// OnMismatch makes f told of each row a read returned that does not match the index's entry for it:
// a different range, first hole or tag, or no row at all. Such a row cannot be judged.
func (o *Overflow) OnMismatch(f func(error)) {
	o.mu.Lock()
	o.mismatch = f
	o.mu.Unlock()
}

// OnDrop sets f to be told of each request the full queue turns away. f runs under the overflow's
// mutex, so it must not call back into the overflow.
func (o *Overflow) OnDrop(f func()) {
	o.mu.Lock()
	o.drop = f
	o.mu.Unlock()
}

// Done is closed once Close has been called.
func (o *Overflow) Done() <-chan struct{} { return o.ctx.Done() }

// foldRows reads every row of block blockID for a fold, under the folds' own read permit, so a fold
// never waits behind lookups' reads. It waits up to the overflow's timeout for the permit and as long
// again for the read. release gives the permit back once the rows can go.
func (o *Overflow) foldRows(blockID uint32) (rows []MapRow, release func(), err error) {
	permit := time.NewTimer(o.timeout)
	defer permit.Stop()

	select {
	case o.foldReads <- struct{}{}:
	case <-permit.C:
		return nil, nil, errors.NewProcessingError("lane index: waited %s to read block %d for a fold", o.timeout, blockID)
	case <-o.ctx.Done():
		return nil, nil, errors.NewProcessingError("lane index: the overflow closed before block %d was read for a fold", blockID)
	}

	release = func() { <-o.foldReads }

	if rows, err = o.readBlock(blockID); err != nil {
		release()

		return nil, nil, err
	}

	return rows, release, nil
}

// pick parses r's row from its block's rows.
func pick(r *indexRow, rows []MapRow) (*indexRow, error) {
	for _, mr := range rows {
		if mr.Lane != r.lane || mr.First != r.first {
			continue
		}

		if mr.Last != r.last || mr.FirstHole != r.firstHole || mr.Tag != RowTagRoaring64 {
			return nil, errors.NewProcessingError("lane index: block %d lane %d row %d read back as %d to %d, first hole %d, tag %d; held as %d to %d, first hole %d", r.blockID, r.lane, r.first, mr.First, mr.Last, mr.FirstHole, mr.Tag, r.first, r.last, r.firstHole)
		}

		return loadRow(r.blockID, mr)
	}

	return nil, errors.NewProcessingError("lane index: block %d has no lane %d row at %d", r.blockID, r.lane, r.first)
}

// admit caches row for question (0 for a row no lookup asked for) in place of any cached copy,
// dropping the least recently used rows until it fits, but none kept for the newest question to ask
// for a row or use one: the rows that index call needs stay together, past the cache's size if they
// must, so once its reads land it answers. A caller that asks again is the newest question then. The
// row admitted last always stays. The caller holds the mutex.
func (o *Overflow) admit(key rowKey, row *indexRow, question uint64) {
	if el, ok := o.cached[key]; ok {
		old := o.lru.Remove(el).(*cachedRow)
		delete(o.cached, key)
		o.bytes -= old.bytes

		// A row read again keeps the newer of its copy's question and this one.
		question = max(question, old.question)
	}

	n := row.holeBytes()

	for el := o.lru.Back(); el != nil && o.bytes+n > o.cacheBytes; {
		prev := el.Prev()

		if old := el.Value.(*cachedRow); old.question == 0 || old.question != o.latestQuestion {
			o.lru.Remove(el)
			delete(o.cached, old.key)
			o.bytes -= old.bytes
		}

		el = prev
	}

	o.cached[key] = o.lru.PushFront(&cachedRow{key: key, row: row, bytes: n, question: question})
	o.bytes += n
}

// rememberFailed records key's failed read. Once overflowMaxFailed are held it forgets the expired
// ones, then the one whose retry comes first. The caller holds the mutex.
func (o *Overflow) rememberFailed(key rowKey) {
	now := o.now()

	if len(o.failed) >= overflowMaxFailed {
		var (
			first      rowKey
			firstUntil time.Time
		)

		for k, until := range o.failed {
			if !now.Before(until) {
				delete(o.failed, k)
			} else if firstUntil.IsZero() || until.Before(firstUntil) {
				first, firstUntil = k, until
			}
		}

		if len(o.failed) >= overflowMaxFailed {
			delete(o.failed, first)
		}
	}

	o.failed[key] = now.Add(overflowRetryAfter)
}
