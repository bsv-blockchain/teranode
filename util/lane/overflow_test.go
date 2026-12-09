package lane

import (
	"context"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/stretchr/testify/require"
)

// rowStore is the blockchain store an overflow reads spilled rows from: every row added to the
// chain, the reads made per block, and a switch that fails every read.
type rowStore struct {
	mu    sync.Mutex
	rows  map[uint32][]MapRow
	reads map[uint32]int
	fail  atomic.Bool
}

func (s *rowStore) read(_ context.Context, blockID uint32) ([]MapRow, error) {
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

// TestOverflowAnswersAsHeld checks that an index that spills past its budget answers every question
// as one that holds every row, before and after the spilled rows fold, at every budget.
func TestOverflowAnswersAsHeld(t *testing.T) {
	for _, tc := range []struct {
		name   string
		budget uint64
	}{
		{"zero", 0},
		{"one row", 200},
		{"everything", 1 << 30},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ref := newTestChain(t, 3)
			c := newSpillChain(t, 3, tc.budget)

			overflowChain(t, ref.add)
			overflowChain(t, c.add)

			compare := func(tip uint32) {
				ref.tip(tip)
				c.tip(tip)

				refSnap, snap := ref.idx.Snapshot(), c.idx.Snapshot()
				require.LessOrEqual(t, snap.Stats().HoleBytes, tc.budget)
				require.Equal(t, ref.idx.recountHoleBytes(), ref.idx.heldHoleBytes)
				require.Equal(t, c.idx.recountHoleBytes(), c.idx.heldHoleBytes)

				// The fork block is forgotten once the floors pass its height; the main chain then
				// stands in for it.
				refFork, refOK := refSnap.ViewFrom(blockHash(103))
				fork, ok := snap.ViewFrom(blockHash(103))
				require.Equal(t, refOK, ok)

				if !ok {
					refFork, fork = refSnap.Main(), snap.Main()
				}

				for _, l := range []uint8{3, 4, 5} {
					for p := uint64(1); p <= 2200; p++ {
						pos := Pack(l, p)
						require.Equal(t, refSnap.Main().Lookup(context.Background(), pos), snap.Main().Lookup(context.Background(), pos), "lane %d position %d on the main chain", l, p)
						require.Equal(t, refFork.Lookup(context.Background(), pos), fork.Lookup(context.Background(), pos), "lane %d position %d on the fork", l, p)

						refTaken, _ := refSnap.TakenOffMain(context.Background(), pos, 3)
						taken, judged := snap.TakenOffMain(context.Background(), pos, 3)
						require.True(t, judged)
						require.Equal(t, refTaken, taken)

						refID, refHeight, refOK, _ := refSnap.OffMainTaker(context.Background(), pos)
						id, height, ok, judged := snap.OffMainTaker(context.Background(), pos)
						require.True(t, judged)
						require.Equal(t, []any{refID, refHeight, refOK}, []any{id, height, ok})
					}
				}

				for _, id := range []uint32{2, 3, 5, 6, 103} {
					refRow, refFloor, refHas, _ := refFork.TakenBefore(context.Background(), id)
					byRow, byFloor, has, judged := fork.TakenBefore(context.Background(), id)
					require.True(t, judged)
					require.Equal(t, []any{refRow, refFloor, refHas}, []any{byRow, byFloor, has}, "block %d", id)
				}
			}

			compare(3)

			if tc.budget == 0 {
				require.Positive(t, c.idx.Snapshot().Stats().Spilled)
			}

			if tc.budget == 1<<30 {
				require.Zero(t, c.idx.Snapshot().Stats().Spilled)
				require.Zero(t, c.over.Stats().Loads, "nothing spilled, nothing read")
			}

			// Blocks 1 to 3 fold, spilled rows included, so the floor must read them back.
			compare(6)
			require.Equal(t, uint32(3), c.idx.Snapshot().AnchorHeight())
		})
	}
}

// TestOverflowReadsARowOncePerRow checks that many parents in one spilled row read it once, that a
// lookup below the row's first hole reads nothing, and that the cache keeps the row read last even at
// a budget of zero.
func TestOverflowReadsARowOncePerRow(t *testing.T) {
	c := newSpillChain(t, 100, 0)
	c.add(1, 0, 1, holed(t, 3, 1, 10_000))
	c.add(2, 1, 2, holed(t, 4, 1, 10_000))
	c.tip(2)

	v := c.main()

	for p := uint64(1); p <= 10; p++ {
		require.Equal(t, ViaRow, v.Lookup(context.Background(), Pack(3, p)).Via)
	}

	require.Zero(t, c.store.readsOf(1), "a lookup below the first hole ends at the entry")

	for p := uint64(11); p <= 10_000; p++ {
		require.Equal(t, (p-1)%5 != 0 || p == 10_000, v.Lookup(context.Background(), Pack(3, p)).Mined, "position %d", p)
	}

	require.Equal(t, 1, c.store.readsOf(1), "about 2,000 parents in the row, one read")

	// Two rows taking turns under a cache that holds one read each again; one at a time reads once.
	v.Lookup(context.Background(), Pack(4, 20))
	v.Lookup(context.Background(), Pack(3, 20))
	v.Lookup(context.Background(), Pack(4, 20))
	require.Equal(t, 2, c.store.readsOf(1))
	require.Equal(t, 2, c.store.readsOf(2))
}

// TestOverflowKeepsTheNewestRows checks that the index spills its oldest rows first, so the newest
// block's rows stay in memory and answer without a read; that rows filled late spill too; and that a
// published snapshot keeps the rows it held.
func TestOverflowKeepsTheNewestRows(t *testing.T) {
	newest := holed(t, 3, 2_001, 3_000)

	ir, err := loadRow(3, newest[0])
	require.NoError(t, err)

	oneBlock := ir.holeBytes()

	c := newSpillChain(t, 100, oneBlock)
	c.add(1, 0, 1, holed(t, 3, 1, 1_000))
	c.add(2, 1, 2, holed(t, 3, 1_001, 2_000))
	c.tip(2)

	held := c.idx.Snapshot()

	c.add(3, 2, 3, newest)
	c.tip(3)

	snap := c.idx.Snapshot()
	require.Equal(t, 2, snap.Stats().Spilled)
	require.Equal(t, oneBlock, snap.Stats().HoleBytes)

	require.False(t, c.main().Lookup(context.Background(), Pack(3, 2_016)).Mined)
	require.Zero(t, c.store.readsOf(3), "the newest block's row is held")

	require.False(t, c.main().Lookup(context.Background(), Pack(3, 16)).Mined)
	require.Equal(t, 1, c.store.readsOf(1), "the oldest block's row was spilled")

	_, _, _, judged := held.Main().TakenBefore(context.Background(), 2)
	require.True(t, judged)
	require.Zero(t, c.store.readsOf(2), "the snapshot published before block 2 spilled still holds its row")

	c.add(4, 3, 4)
	got, err := c.idx.FillRows(4, holed(t, 3, 3_001, 4_000))
	require.NoError(t, err)
	require.True(t, got)
	c.idx.Publish()
	require.Equal(t, 3, c.idx.Snapshot().Stats().Spilled, "rows filled late push block 3's out")
	require.Equal(t, c.idx.recountHoleBytes(), c.idx.heldHoleBytes)
}

// recountHoleBytes is heldHoleBytes counted afresh from the blocks' rows.
func (x *Index) recountHoleBytes() uint64 {
	var n uint64

	for _, b := range x.blocks {
		n += rowsHoleBytes(b.rows)
	}

	return n
}

// TestOverflowJoinerWaitsItsOwnTime checks that a lookup joining another's slow read gives up at its
// own wait, while the read carries on for its first caller.
func TestOverflowJoinerWaitsItsOwnTime(t *testing.T) {
	rows := holed(t, 3, 1, 100)
	release := make(chan struct{})

	o := NewOverflow(0, func(context.Context, uint32) ([]MapRow, error) {
		<-release

		return rows, nil
	}, time.Minute)

	full, err := loadRow(1, rows[0])
	require.NoError(t, err)

	r := full.spilledCopy()

	first := make(chan error, 1)

	go func() {
		_, err := o.row(context.Background(), r, time.Minute)
		first <- err
	}()

	require.Eventually(t, func() bool {
		o.mu.Lock()
		defer o.mu.Unlock()

		return len(o.inflight) == 1
	}, 5*time.Second, time.Millisecond)

	start := time.Now()
	_, err = o.row(context.Background(), r, 20*time.Millisecond)
	require.Error(t, err)
	require.Less(t, time.Since(start), time.Second, "the joiner waited about its own 20 ms, not the first caller's minute")

	// A joiner whose caller is done stops waiting at once, whatever its own wait.
	done, stop := context.WithCancel(context.Background())
	time.AfterFunc(20*time.Millisecond, stop)

	start = time.Now()
	_, err = o.row(done, r, time.Minute)
	require.Error(t, err)
	require.Less(t, time.Since(start), time.Second, "the joiner stopped when its caller was done")

	close(release)
	require.NoError(t, <-first)
	require.Equal(t, uint64(1), o.Stats().Loads)

	// A caller with no time left neither reads nor marks the row failed.
	other, err := loadRow(2, rows[0])
	require.NoError(t, err)

	_, err = o.row(context.Background(), other.spilledCopy(), 0)
	require.Error(t, err)
	stats := o.Stats()
	require.Equal(t, []uint64{1, 0}, []uint64{stats.Loads, stats.Failures})

	// Nor does a caller that is already done, whatever its wait.
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()

	for id := uint32(10); id < 30; id++ {
		done, err := loadRow(id, rows[0])
		require.NoError(t, err)

		_, err = o.row(cancelled, done.spilledCopy(), time.Minute)
		require.Error(t, err)
	}

	stats = o.Stats()
	require.Equal(t, []uint64{1, 0}, []uint64{stats.Loads, stats.Failures})

	// A caller out of time waiting for a read permit has not asked the store: the row is not failed.
	o.reads <- struct{}{}
	o.reads <- struct{}{}

	_, err = o.row(context.Background(), other.spilledCopy(), 20*time.Millisecond)
	require.Error(t, err)

	<-o.reads
	<-o.reads

	_, err = o.row(context.Background(), other.spilledCopy(), time.Second)
	require.NoError(t, err)
}

// TestOverflowTimedOutReadIsNotAFailedRead checks that a read that runs out of time, short or long,
// does not mark the row failed, so the next lookup tries it again, while a store's refusal does.
func TestOverflowTimedOutReadIsNotAFailedRead(t *testing.T) {
	rows := holed(t, 3, 1, 100)

	var slow, refuse atomic.Bool

	slow.Store(true)

	o := NewOverflow(0, func(ctx context.Context, _ uint32) ([]MapRow, error) {
		switch {
		case slow.Load():
			<-ctx.Done()

			return nil, ctx.Err()
		case refuse.Load():
			return nil, errors.NewServiceError("the blockchain service is down")
		}

		return rows, nil
	}, time.Minute)

	full, err := loadRow(1, rows[0])
	require.NoError(t, err)

	for _, wait := range []time.Duration{20 * time.Millisecond, 200 * time.Millisecond} {
		_, err = o.row(context.Background(), full.spilledCopy(), wait)
		require.Error(t, err)
	}

	// A read whose caller is done stops then, and is not failed either.
	done, stop := context.WithCancel(context.Background())
	time.AfterFunc(20*time.Millisecond, stop)

	start := time.Now()
	_, err = o.row(done, full.spilledCopy(), time.Minute)
	require.Error(t, err)
	require.Less(t, time.Since(start), 10*time.Second, "the read stopped when its caller was done")

	require.Zero(t, o.Stats().Failures)

	slow.Store(false)

	_, err = o.row(context.Background(), full.spilledCopy(), time.Second)
	require.NoError(t, err, "the row was not marked failed")

	other, err := loadRow(2, rows[0])
	require.NoError(t, err)

	refuse.Store(true)

	_, err = o.row(context.Background(), other.spilledCopy(), time.Second)
	require.Error(t, err)
	require.Equal(t, uint64(1), o.Stats().Failures, "the store refused the read")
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
	require.Equal(t, Answer{Mined: true, Via: ViaRow, BlockID: 1, Height: 1}, v.Lookup(context.Background(), Pack(3, 5)), "below the first hole")
	require.Equal(t, Answer{Mined: true, Via: ViaRow, BlockID: 2, Height: 2}, v.Lookup(context.Background(), Pack(3, 16)), "block 2's entry answers whatever block 1's unread row holds")
	require.Zero(t, c.store.readsOf(1), "a held answer needs no spilled row read")
	require.Equal(t, Answer{Via: ViaUnread}, v.Lookup(context.Background(), Pack(3, 21)), "both rows may take 21")

	reads := c.store.readsOf(1)
	require.Equal(t, Answer{Via: ViaUnread}, v.Lookup(context.Background(), Pack(3, 26)))
	require.Equal(t, reads, c.store.readsOf(1), "a failed row is not read again within the retry time")

	_, _, _, judged := v.TakenBefore(context.Background(), 2)
	require.False(t, judged)

	_, judged = v.Snapshot().TakenOffMain(context.Background(), Pack(3, 16), 1)
	require.True(t, judged, "no block off the main chain covers 16")

	// With block 2's row cached, block 1's failed read no longer hides block 2's answer.
	c.store.fail.Store(false)
	now = now.Add(overflowRetryAfter)
	require.Equal(t, Answer{Mined: true, Via: ViaRow, BlockID: 2, Height: 2}, v.Lookup(context.Background(), Pack(3, 21)))

	c.store.fail.Store(true)
	now = now.Add(overflowRetryAfter)
	require.Equal(t, Answer{Mined: true, Via: ViaRow, BlockID: 2, Height: 2}, v.Lookup(context.Background(), Pack(3, 21)), "block 1's read fails, block 2's cached row answers")

	// The fold of block 1 needs its spilled row: the tip does not move.
	c.line(3, 3)
	require.Error(t, c.idx.SetTip(blockHash(3)))
	require.Equal(t, uint32(2), c.idx.Snapshot().TipHeight())
	require.Equal(t, uint32(0), c.idx.Snapshot().AnchorHeight())

	c.store.fail.Store(false)
	now = now.Add(overflowRetryAfter)

	c.tip(3)
	require.Equal(t, uint32(1), c.idx.Snapshot().AnchorHeight())

	v = c.main()
	require.Equal(t, Answer{Mined: true, Via: ViaFloor}, v.Lookup(context.Background(), Pack(3, 50)))
	require.Equal(t, Answer{}, v.Lookup(context.Background(), Pack(3, 26)), "a hole of block 1 no block took")
	require.Equal(t, Answer{Mined: true, Via: ViaRow, BlockID: 2, Height: 2}, v.Lookup(context.Background(), Pack(3, 21)))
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

	require.Equal(t, Answer{Via: ViaUnread}, c.main().Lookup(context.Background(), Pack(3, 30)), "lane 3's row reads back 1 to 90")
	require.Equal(t, Answer{Via: ViaUnread}, c.main().Lookup(context.Background(), Pack(4, 30)), "lane 4's row is missing")
	require.Equal(t, uint64(2), c.over.Stats().Failures)
}

// TestOverflowFailedReadOffTheMainChain checks the fork-side questions when a fork block's spilled
// row cannot be read back.
func TestOverflowFailedReadOffTheMainChain(t *testing.T) {
	c := newSpillChain(t, 100, 0)
	c.add(1, 0, 1)
	c.add(2, 1, 2, holed(t, 3, 1, 100))
	c.add(102, 1, 2, holed(t, 3, 1, 100))
	c.tip(2)

	c.store.fail.Store(true)

	taken, judged := c.idx.Snapshot().TakenOffMain(context.Background(), Pack(3, 30), 2)
	require.False(t, taken)
	require.False(t, judged)

	_, _, ok, judged := c.idx.Snapshot().OffMainTaker(context.Background(), Pack(3, 30))
	require.False(t, ok)
	require.False(t, judged)

	_, _, ok, judged = c.idx.Snapshot().OffMainTaker(context.Background(), Pack(3, 5))
	require.True(t, ok, "below the first hole the entry answers")
	require.True(t, judged)
}

// TestOverflowSplitBacklogRows checks a backlog block whose lane splits into several rows, as one past
// MaxRowHoleDataBytes does, under a budget smaller than any of them: each row reads back by its own
// first position and answers as the held block does.
func TestOverflowSplitBacklogRows(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 8))
	taken := roaring64.New()

	for p := uint64(1); p <= 400_000; p++ {
		if rng.IntN(2) == 0 {
			taken.Add(p)
		}
	}

	// A split limit of 16 KB, one Roaring container a row, gives the several rows a 64 MB limit gives
	// a design-rate backlog block.
	rows, err := buildMapRows(3, taken, 16<<10)
	require.NoError(t, err)
	require.Greater(t, len(rows), 4)

	ref := newTestChain(t, 100)
	c := newSpillChain(t, 100, 1<<10)

	for _, add := range []func(id, parent, height uint32, rows ...[]MapRow){ref.add, c.add} {
		add(1, 0, 1, rows)
	}

	ref.tip(1)
	c.tip(1)
	require.Equal(t, len(rows), c.idx.Snapshot().Stats().Spilled)

	// Parents in rising order: each row is read once, then serves every parent in it.
	for p := uint64(1); p <= 400_010; p += 1 + uint64(rng.IntN(40)) {
		require.Equal(t, ref.main().Lookup(context.Background(), Pack(3, p)), c.main().Lookup(context.Background(), Pack(3, p)), "position %d", p)
	}

	require.Equal(t, len(rows), c.store.readsOf(1), "one read per row")
	require.Equal(t, uint64(0), c.over.Stats().Failures)
}

// TestOverflowConcurrentLookupsAndWriters runs lookups of spilled rows beside a writer adding blocks
// and moving the tip, for the race detector.
func TestOverflowConcurrentLookupsAndWriters(t *testing.T) {
	c := newSpillChain(t, 5, 0)
	c.add(1, 0, 1, holed(t, 3, 1, 1_000))
	c.tip(1)

	var (
		wg   sync.WaitGroup
		stop atomic.Bool
	)

	for g := 0; g < 8; g++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			for p := uint64(1); !stop.Load(); p = p%30_000 + 1 {
				c.idx.Snapshot().Main().Lookup(context.Background(), Pack(3, p))
			}
		}()
	}

	for h := uint32(2); h <= 30; h++ {
		c.add(h, h-1, h, holed(t, 3, uint64(h-1)*1_000+1, uint64(h)*1_000))
		c.tip(h)
	}

	stop.Store(true)
	wg.Wait()

	require.Equal(t, uint32(25), c.idx.Snapshot().AnchorHeight())
	require.Equal(t, Answer{}, c.main().Lookup(context.Background(), Pack(3, 11)), "a hole of a folded spilled row")
}
