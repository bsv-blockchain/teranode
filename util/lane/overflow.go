package lane

import (
	"container/list"
	"context"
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
// the first hole. A lookup of 977 needs the bitmap, so the overflow reads block 1,101's rows from the
// blockchain store once, keeps that row's bitmap in its cache, and every later lookup in that row
// tests the cached bitmap until the cache drops it for rows read since. Rows are insert-only, so a
// cached bitmap never goes stale.
//
// A read that fails answers "cannot judge" (ViaUnread): never settled, never taken. A row the store
// refused, or whose rows do not match its entry, is not read again for up to overflowRetryAfter while
// the bounded table of failures holds it, so a blockchain service that refuses costs about one failed
// read per row, not one per parent. A read that times out is tried again by the next lookup.

// OverflowRead reads every map row of a block, as the blockchain client's LaneMapRows does.
type OverflowRead func(ctx context.Context, blockID uint32) ([]MapRow, error)

const (
	// overflowReadsAtOnce bounds the reads running at once, and so the rows read but not yet parsed:
	// a read returns every row of its block.
	overflowReadsAtOnce = 2
	// overflowRetryAfter is how long a row whose read failed answers "cannot judge" without a read.
	overflowRetryAfter = 5 * time.Second
	// overflowMaxFailed bounds the rows remembered as failed; past it the expired ones go, then the
	// one whose retry comes first.
	overflowMaxFailed = 1_024
	// overflowLookupTimeout bounds how long a lookup waits for spilled rows' reads: the validator's
	// comparison waits for it. Converting and parsing rows that arrived in time come on top. A fold
	// waits the overflow's own timeout.
	overflowLookupTimeout = 2 * time.Second
)

// Overflow holds an index's byte budget for hole data and the bounded cache that serves the rows past
// it. Its cache holds a quarter of the budget and always the row read last, so many parents in one
// row read it once even at a budget of zero. One Overflow may serve several indexes in turn, as a
// reader's rebuilds do: a row is keyed by block, lane and first position, which name one row for good.
type Overflow struct {
	budget     uint64
	cacheBytes uint64
	read       OverflowRead
	timeout    time.Duration
	reads      chan struct{}
	now        func() time.Time

	mu       sync.Mutex
	cached   map[rowKey]*list.Element
	lru      *list.List
	bytes    uint64
	inflight map[rowKey]*overflowFlight
	failed   map[rowKey]time.Time

	hits, loads, failures, skips atomic.Uint64
}

// rowKey names one map row for good: rows are insert-only, and a block's rows of one lane never share
// a first position.
type rowKey struct {
	blockID uint32
	lane    uint8
	first   uint64
}

type cachedRow struct {
	key   rowKey
	row   *indexRow
	bytes uint64
}

type overflowFlight struct {
	done chan struct{}
	row  *indexRow
	err  error
}

// OverflowStats is what the overflow has done since it was made: Hits are lookups the cache served,
// Loads rows read from the store, Failures reads that failed, and Skips lookups answered "cannot
// judge" without a read because the row's read failed within overflowRetryAfter. CachedBytes is the
// cache's size now.
type OverflowStats struct {
	Hits, Loads, Failures, Skips uint64
	CachedBytes                  uint64
}

// NewOverflow returns an overflow with budget bytes of hole data per index, reading spilled rows with
// read, each read given timeout.
func NewOverflow(budget uint64, read OverflowRead, timeout time.Duration) *Overflow {
	return &Overflow{
		budget:     budget,
		cacheBytes: budget / 4,
		read:       read,
		timeout:    timeout,
		reads:      make(chan struct{}, overflowReadsAtOnce),
		now:        time.Now,
		cached:     map[rowKey]*list.Element{},
		lru:        list.New(),
		inflight:   map[rowKey]*overflowFlight{},
		failed:     map[rowKey]time.Time{},
	}
}

// Budget is the hole data, in bytes, an index keeps in memory before it spills rows.
func (o *Overflow) Budget() uint64 { return o.budget }

// Stats is what the overflow has done.
func (o *Overflow) Stats() OverflowStats {
	o.mu.Lock()
	cached := o.bytes
	o.mu.Unlock()

	return OverflowStats{Hits: o.hits.Load(), Loads: o.loads.Load(), Failures: o.failures.Load(), Skips: o.skips.Load(), CachedBytes: cached}
}

// errOverflowNoTime is row's answer to a caller with no time left to wait.
var errOverflowNoTime = errors.NewProcessingError("lane index: no time left to read a spilled row")

// errOverflowRecent is row's answer for a row whose read failed within overflowRetryAfter.
var errOverflowRecent = errors.NewProcessingError("lane index: this row's hole data could not be read moments ago")

// row returns the spilled row r with its hole data, from the cache or read from the store. wait bounds
// a joiner's wait and the context of the read; the first caller also converts and parses the rows the
// read returned, which can take it past wait. Lookups of one row share one read.
func (o *Overflow) row(ctx context.Context, r *indexRow, wait time.Duration) (*indexRow, error) {
	key := rowKey{blockID: r.blockID, lane: r.lane, first: r.first}

	o.mu.Lock()

	if e, ok := o.cached[key]; ok {
		o.lru.MoveToFront(e)
		o.mu.Unlock()
		o.hits.Add(1)

		return e.Value.(*cachedRow).row, nil
	}

	if until, ok := o.failed[key]; ok && o.now().Before(until) {
		o.mu.Unlock()
		o.skips.Add(1)

		return nil, errOverflowRecent
	}

	// A lookup out of time, or whose caller is done, neither reads nor marks the row failed.
	if wait <= 0 || ctx.Err() != nil {
		o.mu.Unlock()

		return nil, errOverflowNoTime
	}

	if f, ok := o.inflight[key]; ok {
		o.mu.Unlock()

		timer := time.NewTimer(wait)
		defer timer.Stop()

		select {
		case <-f.done:
			return f.row, f.err
		case <-timer.C:
			return nil, errors.NewProcessingError("lane index: waited %s for block %d lane %d row %d", wait, r.blockID, r.lane, r.first)
		case <-ctx.Done():
			return nil, errors.NewProcessingError("lane index: stopped waiting for block %d lane %d row %d", r.blockID, r.lane, r.first, ctx.Err())
		}
	}

	f := &overflowFlight{done: make(chan struct{})}
	o.inflight[key] = f
	o.mu.Unlock()

	var failed bool

	f.row, failed, f.err = o.load(ctx, r, wait)

	o.mu.Lock()
	delete(o.inflight, key)

	switch {
	case failed:
		o.failures.Add(1)
		o.rememberFailed(key)
	case f.err != nil:
		// The caller ran out of time: the row is not failed.
	default:
		o.loads.Add(1)
		delete(o.failed, key)
		o.admit(key, f.row)
	}

	o.mu.Unlock()
	close(f.done)

	return f.row, f.err
}

// load reads r's block's rows and parses r's, holding a read permit until the block's rows can go.
// failed is whether the row should be taken as failed: the store answered with an error before the
// deadline, or its rows do not match r. A read that ran out of time is never failed, since whose time
// ran out, the caller's or the store's, cannot be told.
func (o *Overflow) load(caller context.Context, r *indexRow, wait time.Duration) (row *indexRow, failed bool, err error) {
	ctx, cancel := context.WithTimeout(caller, wait)
	defer cancel()

	select {
	case o.reads <- struct{}{}:
	case <-ctx.Done():
		return nil, false, errors.NewProcessingError("lane index: waiting to read block %d lane %d row %d", r.blockID, r.lane, r.first, ctx.Err())
	}

	defer func() { <-o.reads }()

	rows, err := o.read(ctx, r.blockID)
	if err != nil {
		return nil, ctx.Err() == nil, errors.NewProcessingError("lane index: reading block %d's rows for its lane %d row %d", r.blockID, r.lane, r.first, err)
	}

	row, err = pick(r, rows)

	return row, err != nil, err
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

// admit caches row, dropping the least recently used rows until it fits; the row read last always
// stays. The caller holds the mutex.
func (o *Overflow) admit(key rowKey, row *indexRow) {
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
