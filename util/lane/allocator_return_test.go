package lane

import (
	"context"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// A returned position goes out before the grant's next new one, and once given out again it is
// no longer held.
func TestAllocatorHandsOutAReturnedPositionBeforeTheNextNewOne(t *testing.T) {
	a := newTestAllocator(t, newFakeLeases(1000), quiet, nil)

	for i := uint64(1); i <= 3; i++ {
		require.Equal(t, Pack(0, i), next(t, a))
	}

	before := testutil.ToFloat64(prometheusLaneReused)

	require.True(t, a.Return(Pack(0, 2)))
	require.Equal(t, Pack(0, 2), next(t, a), "the returned position first")
	require.Equal(t, Pack(0, 4), next(t, a), "then the next new one")
	require.Equal(t, Pack(0, 5), next(t, a), "a reused position is not given out a second time")
	require.InDelta(t, 1, testutil.ToFloat64(prometheusLaneReused)-before, 0)
}

// A position waiting in the returned set is taken back once. A second return of it, while it
// waits, would hand it to two records.
func TestAllocatorTakesAPositionBackOnlyOnce(t *testing.T) {
	a := newTestAllocator(t, newFakeLeases(1000), quiet, nil)

	for i := 0; i < 3; i++ {
		next(t, a)
	}

	require.True(t, a.Return(Pack(0, 2)))
	require.False(t, a.Return(Pack(0, 2)), "already waiting")
	require.Equal(t, Pack(0, 2), next(t, a))
	require.Equal(t, Pack(0, 4), next(t, a), "given out once, not twice")

	// Given out again and returned again by the record that took it the second time, it comes
	// back again: each return answers one hand-out.
	require.True(t, a.Return(Pack(0, 2)))
	require.Equal(t, Pack(0, 2), next(t, a))
}

// Only a position of the current grant that has been given out comes back. Anything else, a
// position not yet given out, another lane's, None, or one of a grant the allocator has left,
// stays burned.
func TestAllocatorRefusesAReturnFromOutsideTheCurrentGrant(t *testing.T) {
	src := newFakeLeases(10)
	a := newTestAllocator(t, src, quiet, nil)

	for i := 0; i < 3; i++ {
		next(t, a)
	}

	require.False(t, a.Return(Pack(0, 4)), "not given out yet")
	require.False(t, a.Return(Pack(0, 9)), "not given out yet")
	require.False(t, a.Return(Pack(1, 2)), "another lane")
	require.False(t, a.Return(None))
	require.False(t, a.Return(Pack(0, 0)))

	for i := 0; i < 7; i++ {
		next(t, a)
	}

	require.Eventually(t, a.hasSpareGrant, 5*time.Second, time.Millisecond)
	require.Equal(t, Pack(0, 11), next(t, a), "on the spare now")

	require.False(t, a.Return(Pack(0, 5)), "a position of the grant left behind")
	require.Equal(t, Pack(0, 12), next(t, a))
}

// A used-up grant with returned positions stays current until they are given out, and only then
// moves to the spare.
func TestAllocatorGivesOutReturnedPositionsOfAUsedUpGrantBeforeTheSpare(t *testing.T) {
	src := newFakeLeases(10)
	a := newTestAllocator(t, src, quiet, nil)

	for i := 0; i < 10; i++ {
		next(t, a)
	}

	require.Eventually(t, a.hasSpareGrant, 5*time.Second, time.Millisecond)
	require.True(t, a.Return(Pack(0, 4)))
	require.True(t, a.Return(Pack(0, 9)))

	got := []uint64{next(t, a), next(t, a)}
	require.ElementsMatch(t, []uint64{Pack(0, 4), Pack(0, 9)}, got)
	require.Equal(t, Pack(0, 11), next(t, a), "then the spare")

	require.NoError(t, a.Close())

	src.mu.Lock()
	defer src.mu.Unlock()

	require.Equal(t, uint64(11), src.releases[0].LastTaken)
}

// Reuse changes neither the lease's last taken, which the release carries, nor the highest
// position given out in the lane, which guards the next grant, nor the count the rate is made
// from.
func TestAllocatorReuseLeavesTheReleaseAndTheHighestTakenAlone(t *testing.T) {
	src := newFakeLeases(1000)
	a := newTestAllocator(t, src, quiet, nil)

	for i := 0; i < 7; i++ {
		next(t, a)
	}

	read := func() (leaseTaken, highest, taken, nextNew uint64) {
		a.mu.Lock()
		defer a.mu.Unlock()

		return a.leaseTaken, a.highest[0], a.taken, a.next
	}

	lt, hi, tk, nx := read()

	require.True(t, a.Return(Pack(0, 3)))
	require.True(t, a.Return(Pack(0, 6)))
	next(t, a)
	next(t, a)

	lt2, hi2, tk2, nx2 := read()
	require.Equal(t, []uint64{lt, hi, tk, nx}, []uint64{lt2, hi2, tk2, nx2})

	require.NoError(t, a.Close())

	src.mu.Lock()
	defer src.mu.Unlock()

	require.Equal(t, uint64(7), src.releases[0].LastTaken)
}

// A lease the service closed takes its grant's returned positions with it.
func TestAllocatorDropsReturnedPositionsWhenItsLeaseIsClosed(t *testing.T) {
	src := newFakeLeases(1000)
	a := newTestAllocator(t, src, Timings{Renew: 10 * time.Millisecond, Stop: time.Hour}, nil)

	for i := 0; i < 3; i++ {
		next(t, a)
	}

	require.True(t, a.Return(Pack(0, 2)))

	src.closeAll()
	require.Eventually(t, func() bool { return src.openCount() == 2 }, 5*time.Second, time.Millisecond, "a new lease is opened")

	v := next(t, a)
	_, n := Unpack(v)
	require.Greater(t, n, uint64(1000), "from the new lease's grant, not the returned position")
	require.False(t, a.Return(Pack(0, 2)), "a position of the closed lease")

	// The new lease releases at the one position it gave out, not at the closed lease's number:
	// that lease's positions are not the new lease's to report.
	require.NoError(t, a.Close())

	src.mu.Lock()
	defer src.mu.Unlock()

	require.NotEmpty(t, src.releases)
	require.Equal(t, n, src.releases[len(src.releases)-1].LastTaken)
}

// Return and Next on the reuse path allocate nothing.
func TestReturnAndReuseDoNotAllocate(t *testing.T) {
	a := newTestAllocator(t, newFakeLeases(10_000_000), quiet, nil)
	next(t, a)

	ctx := context.Background()

	require.Zero(t, testing.AllocsPerRun(1000, func() {
		v, err := a.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}

		if !a.Return(v) {
			t.Fatal("not taken back")
		}

		if _, err = a.Next(ctx); err != nil {
			t.Fatal(err)
		}
	}))
}

// The returned set has a fixed size; a return past it stays burned.
func TestAllocatorBoundsTheReturnedSet(t *testing.T) {
	a := newTestAllocator(t, newFakeLeases(10_000), quiet, nil)

	for i := 0; i < maxReturned+1; i++ {
		next(t, a)
	}

	for i := uint64(1); i <= maxReturned; i++ {
		require.True(t, a.Return(Pack(0, i)))
	}

	require.False(t, a.Return(Pack(0, maxReturned+1)), "full")
}

// Many takers return about a third of what they take, as failed creates would. No position is
// ever held by two takers at once, and a position Return refused, which stays burned, is never
// given out again. Run under -race.
func TestAllocatorNeverHandsOutAPositionTwiceUnderConcurrentReturns(t *testing.T) {
	a := newTestAllocator(t, newFakeLeases(500), Timings{Renew: 5 * time.Millisecond, Stop: time.Hour}, nil)

	var (
		mu       sync.Mutex
		held     = map[uint64]bool{}
		dupes    []uint64
		returned int
	)

	var wg sync.WaitGroup

	for w := 0; w < 8; w++ {
		wg.Add(1)

		go func(seed uint64) {
			defer wg.Done()

			rng := rand.New(rand.NewPCG(seed, seed))

			for i := 0; i < 2000; i++ {
				v, err := a.Next(context.Background())
				if err != nil {
					t.Error(err)
					return
				}

				mu.Lock()
				if held[v] {
					dupes = append(dupes, v)
				}
				held[v] = true
				mu.Unlock()

				if rng.IntN(3) != 0 {
					continue // written: the position is held for good
				}

				// Released before the return, so a taker that gets it from Next is not seen as a
				// second holder; held again if the return is refused and the position burns.
				mu.Lock()
				delete(held, v)
				mu.Unlock()

				if a.Return(v) {
					mu.Lock()
					returned++
					mu.Unlock()

					continue
				}

				mu.Lock()
				held[v] = true
				mu.Unlock()
			}
		}(uint64(w))
	}

	wg.Wait()

	require.Empty(t, dupes)
	require.Positive(t, returned)
}

// A store whose write ends after the allocator closed does not get its position counted as
// returned: a closed allocator gives out nothing, so it takes nothing back.
func TestAllocatorRefusesAReturnAfterClose(t *testing.T) {
	a := newTestAllocator(t, newFakeLeases(1000), quiet, nil)

	v := next(t, a)
	next(t, a)

	require.NoError(t, a.Close())
	require.False(t, a.Return(v))
}

// A returned position waits behind the same stop as a new one: once Stop has passed since the last
// good renewal, the service may give the lane away, so Next hands out nothing, returned or new, even
// though the grant is young.
func TestAllocatorHandsOutNoReturnedPositionAfterStop(t *testing.T) {
	clk := newStepClock()
	src := newFakeLeases(1_000_000)
	a := newTestAllocator(t, src, Timings{Renew: 10 * time.Millisecond, Stop: 2 * time.Minute}, clk)
	a.takeWait = 200 * time.Millisecond

	v := next(t, a)
	next(t, a)
	src.setDown(true)

	require.True(t, a.Return(v))

	clk.step(2 * time.Minute)

	_, err := a.Next(context.Background())
	require.ErrorIs(t, err, errors.ErrServiceUnavailable, "the returned position stays put after Stop")
}
