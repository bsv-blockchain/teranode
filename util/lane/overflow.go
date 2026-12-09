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
// overflow's reader reads block 1,101's rows from the blockchain store in the background and puts
// every spilled row of the block in the cache, so the next lookup in any of them answers from memory.
// Rows are insert-only, so a cached bitmap never goes stale.
//
// No lookup waits for a read. "Cannot judge" is never settled and never taken: every caller keeps
// what it would keep for a position the index has not loaded. A row whose read failed (a refusal, no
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
// it. Its cache holds a quarter of the budget and always the row a lookup asked for last. One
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
	// asks numbers the asks of queued and read rows, so the row asked for last is admitted last.
	asks uint64
	// mismatch, when set, is told of each row a read returned that does not match its entry.
	mismatch func(error)

	hits, loads, failures, skips, dropped atomic.Uint64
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
}

// overflowRequest is one block queued for a read: its spilled rows, and those a lookup asked for,
// which the cache takes last so they stay.
type overflowRequest struct {
	blockID uint32
	rows    map[rowKey]*indexRow
	// asked are the rows lookups asked for, each with the order of its latest ask (Overflow.asks).
	asked map[rowKey]uint64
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
	return &Overflow{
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
func (o *Overflow) row(r *indexRow, spilledOf func(blockID uint32) []*indexRow) (*indexRow, error) {
	key := keyOf(r)

	o.mu.Lock()
	defer o.mu.Unlock()

	if e, ok := o.cached[key]; ok {
		o.lru.MoveToFront(e)
		o.hits.Add(1)

		return e.Value.(*cachedRow).row, nil
	}

	if until, ok := o.failed[key]; ok && o.now().Before(until) {
		o.skips.Add(1)

		return nil, errOverflowRecent
	}

	o.request(key, r, spilledOf)

	return nil, errOverflowQueued
}

// request queues r's block for a read. The caller holds the mutex.
func (o *Overflow) request(key rowKey, r *indexRow, spilledOf func(blockID uint32) []*indexRow) {
	o.asks++

	if o.reading != nil && o.reading.blockID == r.blockID {
		if _, ok := o.reading.rows[key]; ok {
			o.reading.asked[key] = o.asks

			return
		}
	}

	if req, ok := o.queued[r.blockID]; ok {
		req.rows[key] = r
		req.asked[key] = o.asks

		return
	}

	if len(o.queue) >= overflowQueueLen {
		o.dropped.Add(1)

		return
	}

	req := &overflowRequest{blockID: r.blockID, rows: map[rowKey]*indexRow{key: r}, asked: map[rowKey]uint64{key: o.asks}}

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

// readQueued reads the queued blocks one at a time, oldest first, and returns once the queue is empty.
func (o *Overflow) readQueued() {
	for {
		o.mu.Lock()

		if len(o.queue) == 0 {
			o.reading = nil
			close(o.idle)
			o.idle = nil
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
	}
}

// readBlock reads every row of block blockID within the overflow's timeout.
func (o *Overflow) readBlock(blockID uint32) ([]MapRow, error) {
	ctx, cancel := context.WithTimeout(context.Background(), o.timeout)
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
	slices.SortFunc(ok, func(a, b parsed) int { return cmp.Compare(req.asked[a.key], req.asked[b.key]) })

	for _, p := range ok {
		o.loads.Add(1)
		delete(o.failed, p.key)
		o.admit(p.key, p.row)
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

// admit caches row in place of any cached copy, dropping the least recently used rows until it fits;
// the row admitted last always stays. The caller holds the mutex.
func (o *Overflow) admit(key rowKey, row *indexRow) {
	if el, ok := o.cached[key]; ok {
		old := o.lru.Remove(el).(*cachedRow)
		delete(o.cached, key)
		o.bytes -= old.bytes
	}

	n := row.holeBytes()

	for o.lru.Len() > 0 && o.bytes+n > o.cacheBytes {
		old := o.lru.Remove(o.lru.Back()).(*cachedRow)
		delete(o.cached, old.key)
		o.bytes -= old.bytes
	}

	o.cached[key] = o.lru.PushFront(&cachedRow{key: key, row: row, bytes: n})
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
