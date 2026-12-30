package lane

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/stretchr/testify/require"
)

// rowStore is the blockchain store an overflow reads spilled rows from: every row added to the
// chain, the reads made per block, a switch that fails every read and a delay before each.
type rowStore struct {
	mu    sync.Mutex
	rows  map[uint32][]MapRow
	reads map[uint32]int
	fail  atomic.Bool
	delay atomic.Int64
}

func (s *rowStore) read(_ context.Context, blockID uint32) ([]MapRow, error) {
	time.Sleep(time.Duration(s.delay.Load()))

	s.mu.Lock()
	defer s.mu.Unlock()

	s.reads[blockID]++

	if s.fail.Load() {
		return nil, errors.NewServiceError("the blockchain service is down")
	}

	return s.rows[blockID], nil
}

func (s *rowStore) readsOf(blockID uint32) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.reads[blockID]
}

// waitIdle waits until the overflow's background reader has read every queued block.
func waitIdle(t *testing.T, o *Overflow) {
	t.Helper()

	for start := time.Now(); ; time.Sleep(time.Millisecond) {
		o.mu.Lock()
		idle := o.idle == nil && len(o.queue) == 0

		if idle {
			// The cache's map, list and byte count agree: one entry per row.
			var bytes uint64

			for el := o.lru.Front(); el != nil; el = el.Next() {
				c := el.Value.(*cachedRow)
				require.Same(t, el, o.cached[c.key], "a cached row has one entry")

				bytes += c.bytes
			}

			require.Len(t, o.cached, o.lru.Len())
			require.Equal(t, o.bytes, bytes)
		}

		o.mu.Unlock()

		if idle {
			return
		}

		require.Less(t, time.Since(start), 5*time.Second, "the background reader is still busy")
	}
}

// settled looks pos up on v again after each background read it queued, up to five times: a spilled
// row not yet in the cache answers ViaUnread at first.
func settled(t *testing.T, o *Overflow, v *ChainView, pos uint64) Answer {
	t.Helper()

	a := v.Lookup(pos)

	for i := 0; i < 5 && a.Via == ViaUnread; i++ {
		waitIdle(t, o)
		a = v.Lookup(pos)
	}

	return a
}

// spillChain is a testChain whose index spills past budget, and the store its rows are read back
// from.
type spillChain struct {
	*testChain
	store *rowStore
	over  *Overflow
}

func newSpillChain(t *testing.T, settleDepth uint32, budget uint64) *spillChain {
	store := &rowStore{rows: map[uint32][]MapRow{}, reads: map[uint32]int{}}
	over := NewOverflow(budget, store.read, time.Second)

	return &spillChain{testChain: &testChain{t: t, idx: NewIndexWithOverflow(settleDepth, over)}, store: store, over: over}
}

func (c *spillChain) add(id, parent, height uint32, rows ...[]MapRow) {
	c.store.mu.Lock()
	for _, r := range rows {
		c.store.rows[id] = append(c.store.rows[id], r...)
	}
	c.store.mu.Unlock()

	c.testChain.add(id, parent, height, rows...)
}

// holed takes every position of first to last but every fifth from first+10 up, so its first hole
// is first+10.
func holed(t *testing.T, laneNum uint8, first, last uint64) []MapRow {
	bm := roaring64.New()

	for p := first; p <= last; p++ {
		if p < first+10 || (p-first)%5 != 0 || p == last {
			bm.Add(p)
		}
	}

	rows, err := BuildMapRows(laneNum, bm)
	require.NoError(t, err)

	return rows
}

// fresh is holed's pattern for first to last less the positions took holds, which it then adds: a
// position is taken once on a chain.
func fresh(t *testing.T, took *roaring64.Bitmap, laneNum uint8, first, last uint64) []MapRow {
	bm := roaring64.New()

	for p := first; p <= last; p++ {
		if (p < first+10 || (p-first)%5 != 0 || p == last) && !took.Contains(p) {
			bm.Add(p)
		}
	}

	took.Or(bm)

	rows, err := BuildMapRows(laneNum, bm)
	require.NoError(t, err)

	return rows
}

// overflowChain builds one chain on c: overlapping holed rows on lanes 3 and 4, a range row, and a
// fork block at height 3 that took the holes of block 2's lane 3 row.
func overflowChain(t *testing.T, add func(id, parent, height uint32, rows ...[]MapRow)) {
	took3, took4 := roaring64.New(), roaring64.New()

	add(1, 0, 1, fresh(t, took3, 3, 1, 500), fresh(t, took4, 4, 1, 300))
	add(2, 1, 2, fresh(t, took3, 3, 400, 900), rangeRows(t, 5, 1, 50))

	forkTook := roaring64.New()
	for p := uint64(410); p < 900; p += 5 {
		forkTook.Add(p)
	}

	forkTook.AndNot(took3)

	add(3, 2, 3, fresh(t, took3, 3, 850, 1200), fresh(t, took4, 4, 250, 700))

	forkRows, err := BuildMapRows(3, forkTook)
	require.NoError(t, err)
	add(103, 2, 3, forkRows)

	for h := uint32(4); h <= 6; h++ {
		add(h, h-1, h, fresh(t, took3, 3, uint64(h)*300, uint64(h)*300+400))
	}
}

// TestOverflowReadsARowOncePerRow checks that many parents in one spilled row read it once, that a
// lookup below the row's first hole reads nothing, and that the cache keeps the row asked for last
// even at a budget of zero.
func TestOverflowReadsARowOncePerRow(t *testing.T) {
	c := newSpillChain(t, 100, 0)
	c.add(1, 0, 1, holed(t, 3, 1, 10_000))
	c.add(2, 1, 2, holed(t, 4, 1, 10_000))
	c.tip(2)

	v := c.main()

	for p := uint64(1); p <= 10; p++ {
		require.Equal(t, ViaRow, v.Lookup(Pack(3, p)).Via)
	}

	require.Zero(t, c.store.readsOf(1), "a lookup below the first hole ends at the entry")

	require.Equal(t, Answer{Via: ViaUnread}, v.Lookup(Pack(3, 12)), "not in the cache yet: cannot judge, and the block is queued")
	waitIdle(t, c.over)

	for p := uint64(11); p <= 10_000; p++ {
		require.Equal(t, (p-1)%5 != 0 || p == 10_000, v.Lookup(Pack(3, p)).Mined, "position %d", p)
	}

	require.Equal(t, 1, c.store.readsOf(1), "about 2,000 parents in the row, one read")

	// Two rows taking turns under a cache that holds one row each read again; one at a time reads once.
	settled(t, c.over, v, Pack(4, 20))
	settled(t, c.over, v, Pack(3, 20))
	settled(t, c.over, v, Pack(4, 20))
	require.Equal(t, 2, c.store.readsOf(1))
	require.Equal(t, 2, c.store.readsOf(2))

	// A block read for one row brings its other spilled rows; the row asked for stays cached.
	c.add(3, 2, 3, holed(t, 5, 1, 1_000), holed(t, 6, 1, 1_000))
	c.tip(3)
	require.True(t, settled(t, c.over, c.main(), Pack(5, 20)).Mined)
	require.True(t, c.main().Lookup(Pack(5, 22)).Mined)
	require.Equal(t, 1, c.store.readsOf(3))

	// A row asked for while its block is being read is the one that stays.
	c.add(4, 3, 4, holed(t, 7, 1, 1_000), holed(t, 8, 1, 1_000))
	c.tip(4)
	c.store.delay.Store(int64(300 * time.Millisecond))
	require.Equal(t, ViaUnread, c.main().Lookup(Pack(7, 20)).Via)
	require.Eventually(t, func() bool {
		c.over.mu.Lock()
		defer c.over.mu.Unlock()

		return c.over.reading != nil
	}, 5*time.Second, time.Millisecond)
	require.Equal(t, ViaUnread, c.main().Lookup(Pack(8, 20)).Via)
	waitIdle(t, c.over)
	c.store.delay.Store(0)
	require.True(t, c.main().Lookup(Pack(8, 20)).Mined)
	require.Equal(t, 1, c.store.readsOf(4))

	// A cache of one row still keeps both rows one question needs from two blocks, with block 6's
	// cached first and unasked lane 10 rows read beside them: a hole both cover answers unmined.
	c.add(5, 4, 5, holed(t, 9, 1, 100), holed(t, 10, 1, 100))
	c.add(6, 5, 6, holed(t, 9, 1, 200), holed(t, 10, 101, 200))
	c.tip(6)
	require.True(t, settled(t, c.over, c.main(), Pack(9, 150)).Mined, "only block 6's row covers 150")
	require.Equal(t, Answer{}, settled(t, c.over, c.main(), Pack(9, 11)))

	byRow, judged := uint64(0), false
	for i := 0; i < 5 && !judged; i++ {
		waitIdle(t, c.over)
		byRow, _, _, judged = c.main().TakenBefore(6)
	}

	require.True(t, judged, "block 6's row and block 5's are cached together")
	require.Positive(t, byRow)
}

// WaitRead wakes once the reader has settled more blocks than the count it is given: at once when it
// already has, so a read that lands before a wait starts is not missed, and not before otherwise.
func TestOverflowWaitReadWakesPastASettledCount(t *testing.T) {
	never := make(chan struct{})
	t.Cleanup(func() { close(never) })

	c := newSpillChain(t, 100, 0)
	c.over = NewOverflow(0, func(ctx context.Context, id uint32) ([]MapRow, error) {
		if id == 2 {
			<-never
		}

		return c.store.read(ctx, id)
	}, time.Minute)
	c.idx = NewIndexWithOverflow(100, c.over)
	c.add(1, 0, 1, holed(t, 3, 1, 100))
	c.add(2, 1, 2, holed(t, 4, 1, 100))
	c.tip(2)

	idle, err := c.over.WaitRead(t.Context(), 0)
	require.NoError(t, err)
	require.True(t, idle, "no reader runs")

	v := c.idx.Snapshot().Main()
	require.Equal(t, Answer{Via: ViaUnread}, v.Lookup(Pack(3, 16)))
	waitIdle(t, c.over)
	require.Equal(t, uint64(1), c.over.Settled(), "one block read; the reader ending counts none")

	// The reader is now held on block 2.
	seen := c.over.Settled()
	require.Equal(t, Answer{Via: ViaUnread}, v.Lookup(Pack(4, 16)))

	settledCtx, cancelSettled := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelSettled()

	idle, err = c.over.WaitRead(settledCtx, seen-1)
	require.NoError(t, err, "a block already settled past the count wakes the wait at once")
	require.False(t, idle)

	ended, end := context.WithCancel(t.Context())
	end()

	_, err = c.over.WaitRead(ended, seen-1)
	require.ErrorIs(t, err, context.Canceled, "an ended context wins over a block already settled")

	short, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()

	_, err = c.over.WaitRead(short, seen)
	require.ErrorIs(t, err, context.DeadlineExceeded, "no block settles past the count")
}

// TestOverflowLookupNeverWaits checks that a lookup answers at once while its block's read hangs, that
// a block is queued once however many lookups ask, that a full queue turns requests away, and that one
// read offers every spilled row of its block to the cache.
func TestOverflowLookupNeverWaits(t *testing.T) {
	lane3, lane4 := holed(t, 3, 1, 100), holed(t, 4, 1, 100)
	release := make(chan struct{})

	var reads atomic.Int32

	o := NewOverflow(1<<20, func(_ context.Context, blockID uint32) ([]MapRow, error) {
		reads.Add(1)

		if blockID == 1 {
			<-release
		}

		return append(append([]MapRow{}, lane3...), lane4...), nil
	}, time.Minute)

	spilled := func(id uint32, rows []MapRow) *indexRow {
		full, err := loadRow(id, rows[0])
		require.NoError(t, err)

		return full.spilledCopy()
	}

	r3, r4 := spilled(1, lane3), spilled(1, lane4)
	both := func(uint32) []*indexRow { return []*indexRow{r3, r4} }

	start := time.Now()

	for range 100 {
		_, err := o.row(r3, both, 0)
		require.ErrorIs(t, err, errOverflowQueued)
	}

	require.Less(t, time.Since(start), time.Second, "no lookup waited for the hanging read")
	require.Eventually(t, func() bool { return reads.Load() == 1 }, 5*time.Second, time.Millisecond)

	// Block 1's read hangs; the queue fills behind it, and past it a request is turned away and told.
	var told int

	o.OnDrop(func() { told++ })

	for id := uint32(2); id < 2+overflowQueueLen; id++ {
		_, err := o.row(spilled(id, lane3), func(uint32) []*indexRow { return nil }, 0)
		require.ErrorIs(t, err, errOverflowQueued)
	}

	_, err := o.row(spilled(1_000, lane3), func(uint32) []*indexRow { return nil }, 0)
	require.ErrorIs(t, err, errOverflowQueued)
	require.Equal(t, uint64(1), o.Stats().Dropped)
	require.Equal(t, 1, told)

	close(release)
	waitIdle(t, o)
	require.Equal(t, int32(1+overflowQueueLen), reads.Load(), "block 1 read once for its 100 lookups")

	row, err := o.row(r4, both, 0)
	require.NoError(t, err, "lane 4's row came with lane 3's read")
	require.Equal(t, r4.last, row.last)
	require.Equal(t, int32(1+overflowQueueLen), reads.Load())

	// Block 1 read again while both its rows are cached: each replaces its cached copy.
	o.mu.Lock()
	cachedRows := o.lru.Len()
	o.request(keyOf(r3), r3, both, 0)
	o.mu.Unlock()
	waitIdle(t, o)
	require.Equal(t, cachedRows, o.lru.Len())

	// A cache of one row: a read of block 2 keeps lane 3's row, the one asked for. A lookup of lane
	// 4's row after the read has settled, here while it reports lane 5's missing row, reads again.
	lane5 := holed(t, 5, 1, 100)
	o0 := NewOverflow(0, func(context.Context, uint32) ([]MapRow, error) {
		return append(append([]MapRow{}, lane3...), lane4...), nil
	}, time.Minute)

	s3, s4, s5 := spilled(2, lane3), spilled(2, lane4), spilled(2, lane5)
	all := func(uint32) []*indexRow { return []*indexRow{s3, s4, s5} }

	var (
		asked error
		calls int
	)

	o0.OnMismatch(func(error) {
		if calls++; calls == 1 {
			_, asked = o0.row(s4, all, 0)
		}
	})

	_, err = o0.row(s3, all, 0)
	require.ErrorIs(t, err, errOverflowQueued)
	waitIdle(t, o0)
	require.ErrorIs(t, asked, errOverflowQueued, "lane 4's row was evicted by lane 3's")

	row, err = o0.row(s4, all, 0)
	require.NoError(t, err, "the lookup after the read settled queued a read of its own")
	require.Equal(t, s4.last, row.last)

	// A cache of one row: question 2 uses block 3's row x and asks for block 4's row b while block 4
	// is read, or queued, for question 1's row a; question 1 then uses x and asks for b too. Both stay.
	for _, held := range []uint32{4, 2} {
		hold := make(chan struct{})
		o1 := NewOverflow(0, func(_ context.Context, id uint32) ([]MapRow, error) {
			if id == held {
				<-hold
			}

			return append(append([]MapRow{}, lane3...), lane4...), nil
		}, time.Minute)

		x, a, b := spilled(3, lane3), spilled(4, lane3), spilled(4, lane4)
		none := func(uint32) []*indexRow { return nil }
		inFour := func(uint32) []*indexRow { return []*indexRow{a, b} }

		_, err = o1.row(x, none, o1.question())
		require.ErrorIs(t, err, errOverflowQueued)
		waitIdle(t, o1)

		first := o1.question()
		if held != 4 {
			_, err = o1.row(spilled(held, lane3), none, first)
			require.ErrorIs(t, err, errOverflowQueued)
		}

		_, err = o1.row(a, inFour, first)
		require.ErrorIs(t, err, errOverflowQueued)
		require.Eventually(t, func() bool {
			o1.mu.Lock()
			defer o1.mu.Unlock()

			return o1.reading != nil && o1.reading.blockID == held
		}, 5*time.Second, time.Millisecond)

		second := o1.question()
		_, err = o1.row(x, none, second)
		require.NoError(t, err)
		_, err = o1.row(b, inFour, second)
		require.ErrorIs(t, err, errOverflowQueued)
		_, err = o1.row(x, none, first)
		require.NoError(t, err, "question 1 uses x too, after question 2")
		_, err = o1.row(b, inFour, first)
		require.ErrorIs(t, err, errOverflowQueued, "question 1 asks for b too")

		close(hold)
		waitIdle(t, o1)

		// Another read lands while question 2 is still the newest: it keeps x and b.
		_, err = o1.row(spilled(5, lane3), none, 0)
		require.ErrorIs(t, err, errOverflowQueued)
		waitIdle(t, o1)

		third := o1.question()
		_, err = o1.row(x, none, third)
		require.NoError(t, err, "x stays for question 2, block %d held", held)
		_, err = o1.row(b, inFour, third)
		require.NoError(t, err, "b stays for question 2, block %d held", held)
	}

	// Close ends a read still running and a fold's wait for its permit, so neither outlives the Reader.
	oc := NewOverflow(0, func(ctx context.Context, _ uint32) ([]MapRow, error) {
		<-ctx.Done()

		return nil, ctx.Err()
	}, time.Hour)

	_, err = oc.row(spilled(3, lane3), func(uint32) []*indexRow { return nil }, 0)
	require.ErrorIs(t, err, errOverflowQueued)

	oc.foldReads <- struct{}{}
	folded := make(chan error, 1)

	go func() {
		_, _, err := oc.foldRows(4)
		folded <- err
	}()

	oc.Close()
	waitIdle(t, oc)
	require.Equal(t, uint64(1), oc.Stats().Failures)

	select {
	case err := <-folded:
		require.Error(t, err)
	case <-time.After(5 * time.Second):
		require.Fail(t, "a fold waiting for its permit outlived Close")
	}
}

// TestOverflowFailedReadMarksTheRow checks that a store that refuses, or does not answer within the
// overflow's time, marks the rows of the read failed, so they answer at once without a read.
func TestOverflowFailedReadMarksTheRow(t *testing.T) {
	rows := holed(t, 3, 1, 100)

	var hang atomic.Bool

	o := NewOverflow(0, func(ctx context.Context, _ uint32) ([]MapRow, error) {
		if hang.Load() {
			<-ctx.Done()

			return nil, ctx.Err()
		}

		return nil, errors.NewServiceError("the blockchain service is down")
	}, 50*time.Millisecond)

	none := func(uint32) []*indexRow { return nil }

	for i, stuck := range []bool{false, true} {
		hang.Store(stuck)

		full, err := loadRow(uint32(1+i), rows[0])
		require.NoError(t, err)

		r := full.spilledCopy()

		_, err = o.row(r, none, 0)
		require.ErrorIs(t, err, errOverflowQueued)
		waitIdle(t, o)

		_, err = o.row(r, none, 0)
		require.ErrorIs(t, err, errOverflowRecent)
	}

	stats := o.Stats()
	require.Equal(t, []uint64{2, 2, 0}, []uint64{stats.Failures, stats.Skips, stats.Loads})

	// Past the 5 s back-off with the store still refusing, the row is read again and fails again.
	hang.Store(false)

	later := time.Now().Add(overflowRetryAfter)
	o.now = func() time.Time { return later }

	full, err := loadRow(1, rows[0])
	require.NoError(t, err)

	_, err = o.row(full.spilledCopy(), none, 0)
	require.ErrorIs(t, err, errOverflowQueued)
	waitIdle(t, o)

	_, err = o.row(full.spilledCopy(), none, 0)
	require.ErrorIs(t, err, errOverflowRecent)
	require.Equal(t, uint64(3), o.Stats().Failures)
}

// recountHoleBytes is heldHoleBytes counted afresh from the blocks' rows.
func (x *Index) recountHoleBytes() uint64 {
	var n uint64

	for _, b := range x.blocks {
		n += rowsHoleBytes(b.rows)
	}

	return n
}

// TestOverflowRemembersFailuresPastItsBound checks that a full table of failed rows still holds a new
// failure, dropping the one whose retry comes first.
func TestOverflowRemembersFailuresPastItsBound(t *testing.T) {
	o := NewOverflow(0, nil, time.Second)

	now := time.Now()
	o.now = func() time.Time { return now }

	for i := range uint32(overflowMaxFailed) {
		o.rememberFailed(rowKey{blockID: i})
		now = now.Add(time.Millisecond)
	}

	o.rememberFailed(rowKey{blockID: overflowMaxFailed})
	require.Equal(t, overflowMaxFailed, len(o.failed))
	require.Contains(t, o.failed, rowKey{blockID: overflowMaxFailed})
	require.NotContains(t, o.failed, rowKey{blockID: 0}, "the retry due first goes")
}

// TestOverflowFailedReadCannotJudge checks that a spilled row that cannot be read back gives "cannot
// judge", never mined or unmined, unless another row answers; that the row is not read again until
// the retry time; and that a fold that cannot read a spilled row leaves the index as it was.
func TestOverflowFailedReadCannotJudge(t *testing.T) {
	c := newSpillChain(t, 2, 0)
	c.add(1, 0, 1, holed(t, 3, 1, 100))
	// Block 2 took two of block 1's holes, 16 and 21.
	c.add(2, 1, 2, rowsOf(t, 3, 16, 21))
	c.tip(2)

	now := time.Now()
	c.over.now = func() time.Time { return now }
	c.store.fail.Store(true)

	v := c.main()
	require.Equal(t, Answer{Mined: true, Via: ViaRow, BlockID: 1, Height: 1}, v.Lookup(Pack(3, 5)), "below the first hole")
	require.Equal(t, Answer{Mined: true, Via: ViaRow, BlockID: 2, Height: 2}, v.Lookup(Pack(3, 16)), "block 2's entry answers whatever block 1's unread row holds")
	require.Zero(t, c.store.readsOf(1), "a held answer needs no spilled row read")
	require.Equal(t, Answer{Via: ViaUnread}, settled(t, c.over, v, Pack(3, 21)), "both rows may take 21")

	reads := c.store.readsOf(1)
	require.Equal(t, 1, reads)
	require.Equal(t, Answer{Via: ViaUnread}, v.Lookup(Pack(3, 26)))
	require.Equal(t, reads, c.store.readsOf(1), "a failed row is not read again within the retry time")

	_, _, _, judged := v.TakenBefore(2)
	require.False(t, judged)

	_, judged = v.Snapshot().TakenOffMain(Pack(3, 16), 1)
	require.True(t, judged, "no block off the main chain covers 16")

	// A row not in the cache does not hide a cached row's answer: block 2's row answers 21.
	c.store.fail.Store(false)
	now = now.Add(overflowRetryAfter)
	require.Equal(t, Answer{Mined: true, Via: ViaRow, BlockID: 2, Height: 2}, settled(t, c.over, v, Pack(3, 21)))
	waitIdle(t, c.over)

	c.store.fail.Store(true)
	now = now.Add(overflowRetryAfter)

	// The fold of block 1 needs its spilled row: the tip does not move, and while the store refuses,
	// each later try refuses again.
	c.line(3, 3)
	require.Error(t, c.idx.SetTip(blockHash(3)))
	require.Equal(t, uint32(2), c.idx.Snapshot().TipHeight())
	require.Equal(t, uint32(0), c.idx.Snapshot().AnchorHeight())

	now = now.Add(overflowRetryAfter)
	require.Error(t, c.idx.SetTip(blockHash(3)))
	require.Equal(t, uint32(0), c.idx.Snapshot().AnchorHeight())

	c.store.fail.Store(false)
	now = now.Add(overflowRetryAfter)

	c.tip(3)
	require.Equal(t, uint32(1), c.idx.Snapshot().AnchorHeight())

	v = c.main()
	require.Equal(t, Answer{Mined: true, Via: ViaFloor}, v.Lookup(Pack(3, 50)))
	require.Equal(t, Answer{}, v.Lookup(Pack(3, 26)), "a hole of block 1 no block took")
	require.Equal(t, Answer{Mined: true, Via: ViaRow, BlockID: 2, Height: 2}, settled(t, c.over, v, Pack(3, 21)))
}

// TestOverflowRowReadBackDifferent checks that a row read back with another range or first hole than
// its entry, or missing from its block, is not used: the lookup cannot judge.
func TestOverflowRowReadBackDifferent(t *testing.T) {
	c := newSpillChain(t, 100, 0)
	c.add(1, 0, 1, holed(t, 3, 1, 100), holed(t, 4, 1, 100))
	c.tip(1)

	c.store.mu.Lock()
	c.store.rows[1] = append(holed(t, 3, 1, 90), c.store.rows[1][1:]...)
	c.store.rows[1] = c.store.rows[1][:1]
	c.store.mu.Unlock()

	var mismatched []error

	c.over.OnMismatch(func(err error) { mismatched = append(mismatched, err) })
	require.Equal(t, Answer{Via: ViaUnread}, settled(t, c.over, c.main(), Pack(3, 30)), "lane 3's row reads back 1 to 90")
	require.Len(t, mismatched, 2, "both rows are told of")
	require.Equal(t, uint64(2), c.over.Stats().Failures, "one read for both rows: lane 4's row is missing")
	require.Equal(t, Answer{Via: ViaUnread}, c.main().Lookup(Pack(4, 30)))
	require.Equal(t, 1, c.store.readsOf(1))

	// A fold whose rows read back different fails and leaves the tip and anchor where they were. It
	// reports each of its block's rows, once the index's lock is released.
	f := newSpillChain(t, 1, 0)
	f.add(1, 0, 1, holed(t, 3, 1, 100), holed(t, 4, 1, 100))
	f.tip(1)

	f.store.mu.Lock()
	f.store.rows[1] = holed(t, 3, 1, 90)
	f.store.mu.Unlock()

	var unlocked []bool

	f.over.OnMismatch(func(err error) {
		mismatched = append(mismatched, err)

		free := f.idx.mu.TryLock()
		if free {
			f.idx.mu.Unlock()
		}

		unlocked = append(unlocked, free)
	})
	f.line(2, 2)
	require.Error(t, f.idx.SetTip(blockHash(2)))
	require.Equal(t, uint32(1), f.idx.Snapshot().TipHeight())
	require.Equal(t, uint32(0), f.idx.Snapshot().AnchorHeight())
	require.Len(t, mismatched, 4, "the fold's two mismatched rows are told of too")
	require.Equal(t, []bool{true, true}, unlocked)
}
