package lane

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

// fakeLeases stands in for the blockchain service at the LeaseSource boundary. It follows the
// service's rules: a lease opens on the lowest lane with no open lease, every grant in a lane starts
// one above that lane's last grant, a grant request repeated after a lost reply gets the grant that
// reply carried (repeats), and a renewal or release of a closed lease is answered closed.
type fakeLeases struct {
	mu     sync.Mutex
	size   uint64
	high   map[uint8]uint64
	newest map[uint8]leaseGrantStart // each lane's newest grant, whose last is high
	open   map[LeaseID]uint8
	down   bool
	// loseReply makes the next grant request commit its grant and then fail, as a lost reply does.
	loseReply bool
	// noRepeat makes it a service from before the repeat-safe grant request.
	noRepeat bool
	gate     chan struct{} // when set, a grant request waits for it to close
	openGate chan struct{} // when set, an open waits for it to close, ignoring the caller's context
	opening  chan struct{} // when set, closed as an open starts waiting on openGate
	asking   chan struct{} // when set, closed as a grant request starts waiting on gate
	opens    int
	renewals []Renewal
	releases []Release
	seq      byte
}

// leaseGrantStart is a grant's first position and the lease it went to.
type leaseGrantStart struct {
	lease LeaseID
	first uint64
}

func newFakeLeases(size uint64) *fakeLeases {
	return &fakeLeases{size: size, high: map[uint8]uint64{}, newest: map[uint8]leaseGrantStart{}, open: map[LeaseID]uint8{}}
}

func (f *fakeLeases) OpenLaneLease(context.Context, string) (LeaseID, Grant, error) {
	f.mu.Lock()
	gate, opening := f.openGate, f.opening
	f.mu.Unlock()

	if gate != nil {
		close(opening)
		<-gate
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	if f.down {
		return LeaseID{}, Grant{}, errors.NewServiceUnavailableError("blockchain service down")
	}

	held := map[uint8]bool{}
	for _, l := range f.open {
		held[l] = true
	}

	var l uint8
	for held[l] {
		l++
	}

	f.seq++
	f.opens++

	id := LeaseID{f.seq}
	f.open[id] = l

	return id, f.grantLocked(id, l, f.size, 0), nil
}

// repeats is the service's repeat rule: the lane's newest grant is the lease's own and starts right
// after the last position of the holder's current grant.
func repeats(newest leaseGrantStart, id LeaseID, currentLast uint64) bool {
	return currentLast != 0 && newest.lease == id && newest.first == currentLast+1
}

func (f *fakeLeases) grantLocked(id LeaseID, l uint8, size uint64, currentLast uint64) Grant {
	if !f.noRepeat && repeats(f.newest[l], id, currentLast) {
		return Grant{Lane: l, First: f.newest[l].first, Last: f.high[l]}
	}

	g := Grant{Lane: l, First: f.high[l] + 1, Last: f.high[l] + size}
	f.high[l], f.newest[l] = g.Last, leaseGrantStart{id, g.First}

	return g
}

func (f *fakeLeases) RenewLaneLease(_ context.Context, r Renewal) (RenewResult, error) {
	f.mu.Lock()
	gate, asking := f.gate, f.asking
	if r.WantGrant && gate != nil {
		f.asking = nil
	}
	f.mu.Unlock()

	if r.WantGrant && gate != nil {
		if asking != nil {
			close(asking)
		}

		<-gate
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	if f.down {
		return RenewResult{}, errors.NewServiceUnavailableError("blockchain service down")
	}

	f.renewals = append(f.renewals, r)

	if l, ok := f.open[r.Lease]; !ok || l != r.Lane {
		return RenewResult{Closed: true}, nil
	}

	if !r.WantGrant {
		return RenewResult{}, nil
	}

	g := f.grantLocked(r.Lease, r.Lane, f.size, r.CurrentLast)

	if f.loseReply {
		f.loseReply = false
		return RenewResult{}, errors.NewServiceUnavailableError("reply lost")
	}

	return RenewResult{Granted: true, Grant: g}, nil
}

func (f *fakeLeases) ReleaseLaneLease(_ context.Context, r Release) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.releases = append(f.releases, r)

	if _, ok := f.open[r.Lease]; !ok {
		return true, nil
	}

	delete(f.open, r.Lease)

	return false, nil
}

func (f *fakeLeases) setDown(down bool) {
	f.mu.Lock()
	f.down = down
	f.mu.Unlock()
}

// closeAll closes every lease, as the service's sweep would.
func (f *fakeLeases) closeAll() {
	f.mu.Lock()
	f.open = map[LeaseID]uint8{}
	f.mu.Unlock()
}

func (f *fakeLeases) grantRequests() []Renewal {
	f.mu.Lock()
	defer f.mu.Unlock()

	var out []Renewal

	for _, r := range f.renewals {
		if r.WantGrant {
			out = append(out, r)
		}
	}

	return out
}

func (f *fakeLeases) openCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.opens
}

// stepClock is a clock a test moves by hand.
type stepClock struct {
	mu sync.Mutex
	t  time.Time
}

func newStepClock() *stepClock {
	return &stepClock{t: time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)}
}

func (c *stepClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.t
}

func (c *stepClock) step(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

// quiet timings: no renewal tick inside a test, so only the half-way and leave signals drive the loop.
var quiet = Timings{Renew: time.Hour, Stop: 2 * time.Hour}

func newTestAllocator(t *testing.T, src LeaseSource, tm Timings, clk *stepClock) *Allocator {
	t.Helper()

	a := NewAllocator(src, "pod-3", tm, nil)
	a.takeWait = 2 * time.Second

	if clk != nil {
		a.now = clk.Now
	}

	t.Cleanup(func() { _ = a.Close() })

	return a
}

// next takes one lane position and fails the test if none comes.
func next(t *testing.T, a *Allocator) uint64 {
	t.Helper()

	v, err := a.Next(context.Background())
	require.NoError(t, err)

	return v
}

func (a *Allocator) hasSpareGrant() bool {
	a.mu.Lock()
	defer a.mu.Unlock()

	return a.hasSpare
}

func TestAllocatorOpensALeaseAndHandsOutConsecutivePositions(t *testing.T) {
	a := newTestAllocator(t, newFakeLeases(1000), quiet, nil)
	require.NoError(t, a.Start(context.Background()))

	require.Equal(t, Pack(0, 1), next(t, a))
	require.Equal(t, Pack(0, 2), next(t, a))
	require.Equal(t, Pack(0, 3), next(t, a))
}

// The next grant arrives at half and waits as the spare; positions keep coming from the current
// grant until it is used up, and only then from the spare.
func TestAllocatorKeepsTheNextGrantAsASpare(t *testing.T) {
	src := newFakeLeases(10)
	a := newTestAllocator(t, src, quiet, nil)

	for i := uint64(1); i <= 5; i++ {
		require.Equal(t, Pack(0, i), next(t, a))
	}

	require.Eventually(t, a.hasSpareGrant, 5*time.Second, time.Millisecond, "the spare arrives at half")

	for i := uint64(6); i <= 10; i++ {
		require.Equal(t, Pack(0, i), next(t, a), "the current grant is used up first")
	}

	require.Equal(t, Pack(0, 11), next(t, a), "then the spare")
}

func TestAllocatorAsksForTheNextGrantAtHalf(t *testing.T) {
	src := newFakeLeases(10)
	a := newTestAllocator(t, src, quiet, nil)

	for i := 0; i < 4; i++ {
		next(t, a)
	}

	require.Never(t, func() bool { return len(src.grantRequests()) > 0 }, 100*time.Millisecond, 5*time.Millisecond, "not before half")

	next(t, a)

	require.Eventually(t, func() bool { return len(src.grantRequests()) == 1 }, 5*time.Second, time.Millisecond)
}

// A grant never ages. After six hours of quiet, with the lease renewed, the take after the grant's
// last position gets the spare's first, with no wait and no grant request past the one at half.
func TestAllocatorKeepsAGrantThroughAnyQuiet(t *testing.T) {
	clk := newStepClock()
	src := newFakeLeases(10)
	a := newTestAllocator(t, src, quiet, clk)
	before := readLaneMetrics()

	for i := uint64(1); i <= 5; i++ {
		require.Equal(t, Pack(0, i), next(t, a))
	}

	require.Eventually(t, a.hasSpareGrant, 5*time.Second, time.Millisecond)

	for range 3 {
		clk.step(2 * time.Hour)
		require.NoError(t, a.renew(false))
	}

	for i := uint64(6); i <= 11; i++ {
		require.Equal(t, Pack(0, i), next(t, a), "position %d after the quiet spell", i)
	}

	require.Len(t, src.grantRequests(), 1)
	require.Equal(t, laneMetrics{positions: 11, grants: 2, waits: 1}, readLaneMetrics().since(before), "only the first take, before Start, waited")
}

// A grant request names the current grant's last position, so the service can tell a repeat after a
// lost reply; a plain renewal names none.
func TestAllocatorSendsItsCurrentGrantsLastOnAGrantRequest(t *testing.T) {
	src := newFakeLeases(10)
	a := newTestAllocator(t, src, quiet, nil)

	for range 15 {
		next(t, a) // half of grant 1, then of grant 2
	}

	require.Eventually(t, func() bool { return len(src.grantRequests()) == 2 }, 5*time.Second, time.Millisecond)
	require.Equal(t, []uint64{10, 20}, []uint64{src.grantRequests()[0].CurrentLast, src.grantRequests()[1].CurrentLast})

	require.NoError(t, a.renew(false))

	src.mu.Lock()
	defer src.mu.Unlock()

	require.Zero(t, src.renewals[len(src.renewals)-1].CurrentLast)
}

// A grant request whose reply is lost after the service recorded the grant gets that same grant on
// its retry, so no position is skipped. A service from before the repeat rule grants above it.
func TestAllocatorGetsTheSameGrantAfterALostReply(t *testing.T) {
	for _, c := range []struct {
		name     string
		noRepeat bool
		next     uint64
	}{
		{"repeat-safe service", false, 11},
		{"older service", true, 21},
	} {
		t.Run(c.name, func(t *testing.T) {
			src := newFakeLeases(10)
			src.loseReply, src.noRepeat = true, c.noRepeat
			a := newTestAllocator(t, src, quiet, nil)

			for range 10 {
				next(t, a) // the fifth asks for the spare, whose reply is lost, and the retry asks again
			}

			require.Eventually(t, a.hasSpareGrant, 5*time.Second, time.Millisecond)
			require.Equal(t, Pack(0, c.next), next(t, a))
			require.Equal(t, []uint64{10, 10}, []uint64{src.grantRequests()[0].CurrentLast, src.grantRequests()[1].CurrentLast})
		})
	}
}

// noReopenLeases refuses every open once noOpen is set, so a closed lease stays closed.
type noReopenLeases struct {
	*fakeLeases
	noOpen atomic.Bool
}

func (n *noReopenLeases) OpenLaneLease(ctx context.Context, holder string) (LeaseID, Grant, error) {
	if n.noOpen.Load() {
		return LeaseID{}, Grant{}, errors.NewServiceUnavailableError("no lane free")
	}

	return n.fakeLeases.OpenLaneLease(ctx, holder)
}

// AwaitGrant returns once a lease and a grant are held, and fails within its bound when none comes,
// when the caller gives up, and after Close.
func TestAllocatorAwaitGrant(t *testing.T) {
	t.Run("granted", func(t *testing.T) {
		src := newFakeLeases(10)
		a := newTestAllocator(t, src, quiet, nil)
		before := readLaneMetrics()

		require.NoError(t, a.AwaitGrant(context.Background(), 5*time.Second))
		require.Equal(t, Pack(0, 1), next(t, a))
		require.Zero(t, readLaneMetrics().since(before).waits, "the first take did not wait")
	})

	t.Run("service down", func(t *testing.T) {
		src := newFakeLeases(10)
		src.setDown(true)
		a := newTestAllocator(t, src, quiet, nil)

		start := time.Now()
		require.ErrorIs(t, a.AwaitGrant(context.Background(), 200*time.Millisecond), errors.ErrServiceUnavailable)
		require.Less(t, time.Since(start), 5*time.Second)
	})

	t.Run("open refused", func(t *testing.T) {
		src := &timedDownLeases{openErr: errors.NewConfigurationError("lease timings refused")}
		a := newTestAllocator(t, src, quiet, nil)

		err := a.AwaitGrant(context.Background(), 200*time.Millisecond)
		require.ErrorIs(t, err, errors.ErrServiceUnavailable)
		require.ErrorIs(t, err, errors.ErrConfiguration, "the error says why no grant came")
	})

	t.Run("cause cleared once a request succeeds", func(t *testing.T) {
		src := &hangingLeases{fakeLeases: newFakeLeases(10)}
		src.setDown(true)
		a := newTestAllocator(t, src, quiet, nil)

		require.ErrorIs(t, a.AwaitGrant(context.Background(), 50*time.Millisecond), errors.ErrServiceUnavailable)
		src.hangRenews.Store(1) // the spare request hangs, so the grant runs out with no failure yet
		src.setDown(false)
		require.NoError(t, a.AwaitGrant(context.Background(), 5*time.Second))

		for i := 0; i < 10; i++ {
			next(t, a)
		}

		err := a.AwaitGrant(context.Background(), 50*time.Millisecond)
		require.ErrorIs(t, err, errors.ErrServiceUnavailable)
		require.NotContains(t, err.Error(), "blockchain service down", "the open's old failure is not named")
	})

	t.Run("a grant that lands as the wait runs out", func(t *testing.T) {
		src := newFakeLeases(10)
		a := newTestAllocator(t, src, quiet, nil)
		require.NoError(t, a.AwaitGrant(context.Background(), 5*time.Second))

		// The state a timer that fires between the open's publish and the loop clearing the old
		// cause would read.
		a.mu.Lock()
		a.lastErr = errors.NewServiceUnavailableError("blockchain service down")
		err := a.waitOverLocked(time.Second)
		a.mu.Unlock()

		require.NoError(t, err, "the grant is there, so the wait succeeds")
	})

	t.Run("first open still in flight", func(t *testing.T) {
		src := &hangingLeases{fakeLeases: newFakeLeases(10)}
		src.hangOpens.Store(1)
		a := newTestAllocator(t, src, quiet, nil)

		err := a.AwaitGrant(context.Background(), 50*time.Millisecond)
		require.ErrorIs(t, err, errors.ErrServiceUnavailable)
		require.NotContains(t, err.Error(), "EXTRA", "no failure yet, so no cause to name")
	})

	t.Run("caller gives up", func(t *testing.T) {
		src := newFakeLeases(10)
		src.setDown(true)
		a := newTestAllocator(t, src, quiet, nil)

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()

		require.ErrorIs(t, a.AwaitGrant(ctx, time.Hour), errors.ErrServiceUnavailable)
	})

	t.Run("closed", func(t *testing.T) {
		a := newTestAllocator(t, newFakeLeases(10), quiet, nil)
		require.NoError(t, a.AwaitGrant(context.Background(), 5*time.Second))
		require.NoError(t, a.Close())
		require.ErrorIs(t, a.AwaitGrant(context.Background(), time.Second), errors.ErrServiceUnavailable, "a grant still held after Close is no use")
	})

	t.Run("grant used up", func(t *testing.T) {
		src := newFakeLeases(2)
		src.gate = make(chan struct{})
		a := newTestAllocator(t, src, quiet, nil)
		t.Cleanup(func() { close(src.gate) })

		require.NoError(t, a.AwaitGrant(context.Background(), 5*time.Second))
		next(t, a) // half used, and the spare request waits on the gate
		require.NoError(t, a.AwaitGrant(context.Background(), 50*time.Millisecond), "the grant's last position is still there")

		next(t, a) // used up
		require.ErrorIs(t, a.AwaitGrant(context.Background(), 50*time.Millisecond), errors.ErrServiceUnavailable)

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
		defer cancel()

		_, err := a.Next(ctx) // leaves the used-up grant, so no grant is current
		require.ErrorIs(t, err, errors.ErrServiceUnavailable)
		require.ErrorIs(t, a.AwaitGrant(context.Background(), 50*time.Millisecond), errors.ErrServiceUnavailable)
	})

	t.Run("lease closed", func(t *testing.T) {
		src := &noReopenLeases{fakeLeases: newFakeLeases(10)}
		a := newTestAllocator(t, src, quiet, nil)

		require.NoError(t, a.AwaitGrant(context.Background(), 5*time.Second))
		src.noOpen.Store(true)
		src.closeAll()
		require.NoError(t, a.renew(false), "the service answers that the lease is closed")

		require.ErrorIs(t, a.AwaitGrant(context.Background(), 50*time.Millisecond), errors.ErrServiceUnavailable, "the closed lease's grant is no use")
	})

	t.Run("grant used up, spare held", func(t *testing.T) {
		src := newFakeLeases(2)
		a := newTestAllocator(t, src, quiet, nil)

		require.NoError(t, a.AwaitGrant(context.Background(), 5*time.Second))
		next(t, a)
		require.Eventually(t, a.hasSpareGrant, 5*time.Second, time.Millisecond)
		next(t, a)

		require.NoError(t, a.AwaitGrant(context.Background(), 50*time.Millisecond), "the next take moves to the spare")
	})

	t.Run("grant used up, a position returned", func(t *testing.T) {
		src := newFakeLeases(2)
		src.gate = make(chan struct{})
		a := newTestAllocator(t, src, quiet, nil)
		t.Cleanup(func() { close(src.gate) })

		require.NoError(t, a.AwaitGrant(context.Background(), 5*time.Second))
		next(t, a)
		v := next(t, a)
		require.True(t, a.Return(v))

		require.NoError(t, a.AwaitGrant(context.Background(), 50*time.Millisecond), "the next take gives the returned position")
	})

	t.Run("past the stop", func(t *testing.T) {
		clk := newStepClock()
		a := newTestAllocator(t, newFakeLeases(10), Timings{Renew: time.Hour, Stop: time.Minute}, clk)

		require.NoError(t, a.AwaitGrant(context.Background(), 5*time.Second))
		clk.step(time.Minute)
		require.ErrorIs(t, a.AwaitGrant(context.Background(), 50*time.Millisecond), errors.ErrServiceUnavailable)
	})
}

// simService is the blockchain service of the no-wait simulation, on a virtual clock. It sizes
// grants as the service does, at least min and gd of the reported rate, applies the repeat rule, and
// holds one hand-out lock for hold per grant. The simulation loop answers each request when its
// reply is due, so takes go on while it is in flight.
type simService struct {
	min    uint64
	gd     time.Duration
	high   map[uint8]uint64
	newest map[uint8]leaseGrantStart
	lanes  uint8
	seq    byte
	reqs   chan simRequest
	// handover is each lane's release with Handover; laneOf is each holder's last lane, which an
	// open by that holder takes back once it is released; first is each lease's first position.
	handover map[uint8]Release
	laneOf   map[string]uint8
	first    map[LeaseID]uint64
}

type simRequest struct {
	r     Renewal
	reply chan RenewResult
}

// OpenLaneLease opens on the holder's released lane, continuing it right after its last taken
// position with a grant sized like the lane's last, as the service does; otherwise on a new lane
// with the minimum.
func (s *simService) OpenLaneLease(_ context.Context, holder string) (LeaseID, Grant, error) {
	s.seq++
	id := LeaseID{s.seq}

	l, ok := s.laneOf[holder]
	h, released := s.handover[l]

	var g Grant

	switch {
	case ok && released && s.newest[l].lease == h.Lease:
		from := h.LastTaken + 1
		if h.LastTaken == 0 {
			from = s.first[h.Lease]
		}

		g = Grant{Lane: l, First: from, Last: from + s.high[l] - s.newest[l].first}
		delete(s.handover, l)
	default:
		l = s.lanes
		s.lanes++
		g = Grant{Lane: l, First: s.high[l] + 1, Last: s.high[l] + s.min}
	}

	s.laneOf[holder], s.first[id] = l, g.First
	s.high[l], s.newest[l] = g.Last, leaseGrantStart{id, g.First}

	return id, g, nil
}

func (s *simService) RenewLaneLease(_ context.Context, r Renewal) (RenewResult, error) {
	reply := make(chan RenewResult, 1)
	s.reqs <- simRequest{r, reply}

	return <-reply, nil
}

func (s *simService) ReleaseLaneLease(_ context.Context, r Release) (bool, error) {
	if r.Handover {
		s.handover[r.Lane] = r
	}

	return false, nil
}

func (s *simService) answer(r Renewal) RenewResult {
	if !r.WantGrant {
		return RenewResult{}
	}

	l := r.Lane
	if repeats(s.newest[l], r.Lease, r.CurrentLast) {
		return RenewResult{Granted: true, Grant: Grant{Lane: l, First: s.newest[l].first, Last: s.high[l]}}
	}

	size := s.min
	if secs := uint64(s.gd / time.Second); secs > 0 && r.Rate > 0 {
		size = max(s.min, r.Rate*secs)
	}

	g := Grant{Lane: l, First: s.high[l] + 1, Last: s.high[l] + size}
	s.high[l], s.newest[l] = g.Last, leaseGrantStart{r.Lease, g.First}

	return RenewResult{Granted: true, Grant: g}
}

// simCell is one run of the no-wait simulation.
type simCell struct {
	name    string
	holders int
	rate    float64       // takes a second per holder
	idle    time.Duration // the first idle of the run takes 40 a second, then rate: a burst from idle
	rtt     time.Duration // round trip to the service, jittered by up to a fifth either way
	gd      time.Duration // blockchain_laneGrantDuration
	run     time.Duration
	warmUp  time.Duration // steady running starts after it
	pause   [2]time.Duration
	// mayWait: the cell's burst outruns half a grant within a round trip (G / (2L)), so its takes
	// may wait.
	mayWait bool
	// restart, when set, restarts every holder then: it releases its lease, a new allocator opens
	// one, and takes resume startIdle later, as a daemon's services start after its first grant.
	restart, startIdle time.Duration
	// min is blockchain_laneGrantMin, 10,000 when 0.
	min uint64
}

type simResult struct {
	// waits counts takes that waited, and attempts every Next that found no position, a waiting
	// take's retries included. restartWaits counts the waits from the restart on.
	takes, waits, steadyWaits, attempts, restartWaits uint64
	worst                                             time.Duration
	// before and after are each holder's last grant before the restart and first grant after it;
	// lastTaken is what its release reported.
	before, after []Grant
	lastTaken     []uint64
}

// simHolder is one process in the simulation.
type simHolder struct {
	a                           *Allocator
	nextTake, nextTick, replyAt time.Time
	blocked                     time.Time // when a take started waiting; zero when none waits
	inflight                    bool
	req                         simRequest
	done                        chan error
}

// runSimCell drives cell on a virtual clock: each holder takes at its rate, renews every 30 s and
// asks for a grant when the allocator wants one, and each reply lands a jittered round trip later,
// after any queue on the hand-out lock and the pause. A take that finds no position counts a wait
// and is retried when the holder's next reply lands.
func runSimCell(t *testing.T, c simCell) simResult {
	const (
		renew = 30 * time.Second
		hold  = time.Millisecond // hand-out lock time per grant
	)

	clk := newStepClock()
	start := clk.Now()
	end, steady := start.Add(c.run), start.Add(c.warmUp)
	rng := rand.New(rand.NewPCG(uint64(c.rtt), uint64(c.holders))) //nolint:gosec // test randomness
	minimum := c.min
	if minimum == 0 {
		minimum = 10_000
	}

	svc := &simService{min: minimum, gd: c.gd, high: map[uint8]uint64{}, newest: map[uint8]leaseGrantStart{}, reqs: make(chan simRequest),
		handover: map[uint8]Release{}, laneOf: map[string]uint8{}, first: map[LeaseID]uint64{}}
	jitter := func(d time.Duration) time.Duration { return time.Duration(float64(d) * (0.8 + 0.4*rng.Float64())) }
	freeAt := start

	noWait, cancel := context.WithCancel(context.Background())
	cancel()

	open := func(i int) *Allocator {
		a := NewAllocator(svc, fmt.Sprintf("pod-%d", i), Timings{Renew: renew, Stop: 2 * time.Minute}, nil)
		a.now, a.started = clk.Now, true
		close(a.done)
		require.NoError(t, a.open(), "the lease and first grant come before any take")

		return a
	}

	hs := make([]*simHolder, c.holders)
	for i := range hs {
		hs[i] = &simHolder{a: open(i), nextTake: start, nextTick: start.Add(renew)}
	}

	var res simResult

	restartAt, restarted := start.Add(c.restart), c.restart == 0

	interval := func(now time.Time) time.Duration {
		if now.Sub(start) < c.idle {
			return time.Second / 40
		}

		return time.Duration(float64(time.Second) / c.rate)
	}

	send := func(h *simHolder) {
		h.a.mu.Lock()
		want := h.a.leased && h.a.wantGrantLocked()
		h.a.mu.Unlock()

		h.done = make(chan error, 1)
		go func() { h.done <- h.a.renew(want) }()
		h.req = <-svc.reqs

		arrive := clk.Now().Add(jitter(c.rtt / 2))
		if off := arrive.Sub(start); off >= c.pause[0] && off < c.pause[1] {
			arrive = start.Add(c.pause[1])
		}

		served := arrive
		if want {
			served = maxTime(arrive, freeAt).Add(hold)
			freeAt = served
		}

		h.replyAt, h.inflight = served.Add(jitter(c.rtt/2)), true
	}

	take := func(h *simHolder) {
		now := clk.Now()

		if _, err := h.a.Next(noWait); err != nil {
			res.attempts++

			if h.blocked.IsZero() {
				h.blocked = now
				res.waits++

				if !now.Before(steady) {
					res.steadyWaits++
				}

				if c.restart != 0 && !now.Before(restartAt) {
					res.restartWaits++
				}
			}

			return
		}

		if !h.blocked.IsZero() {
			res.worst = max(res.worst, now.Sub(h.blocked))
			h.blocked = time.Time{}
		}

		res.takes++
		h.nextTake = now.Add(interval(now))
	}

	for {
		var (
			at   time.Time
			who  *simHolder
			kind string
		)

		consider := func(h *simHolder, when time.Time, k string) {
			if who == nil || when.Before(at) {
				at, who, kind = when, h, k
			}
		}

		for _, h := range hs {
			if h.blocked.IsZero() {
				consider(h, h.nextTake, "take")
			}

			if h.inflight {
				consider(h, h.replyAt, "reply")
			} else {
				consider(h, h.nextTick, "tick")
			}
		}

		if !restarted && !at.Before(restartAt) {
			restarted = true
			clk.step(restartAt.Sub(clk.Now()))

			for i, h := range hs {
				if h.inflight { // the old process's request never gets its answer
					h.req.reply <- RenewResult{}
					_ = <-h.done
				}

				h.a.mu.Lock()
				l := h.a.lane
				res.before = append(res.before, Grant{Lane: l, First: svc.newest[l].first, Last: svc.high[l]})
				res.lastTaken = append(res.lastTaken, h.a.leaseTaken)
				h.a.mu.Unlock()

				require.NoError(t, h.a.Close())

				a := open(i)
				res.after = append(res.after, a.cur)
				hs[i] = &simHolder{a: a, nextTake: restartAt.Add(c.startIdle), nextTick: restartAt.Add(renew)}
			}

			continue
		}

		if at.After(end) {
			break
		}

		clk.step(at.Sub(clk.Now()))

		switch kind {
		case "take":
			take(who)
		case "reply":
			who.req.reply <- svc.answer(who.req.r)
			require.NoError(t, <-who.done)
			who.inflight = false

			if !who.blocked.IsZero() {
				take(who)
			}
		case "tick":
			who.nextTick = who.nextTick.Add(renew)
			send(who)
		}

		who.a.mu.Lock()
		want := who.a.wantGrantLocked()
		who.a.mu.Unlock()

		if want && !who.inflight {
			send(who)
		}
	}

	for _, h := range hs {
		if h.inflight {
			h.req.reply <- RenewResult{}
			_ = <-h.done // a renewal with nothing in it, so its answer does not matter
		}
	}

	return res
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}

	return b
}

// No take waits on a grant request in steady running, at 40/s, 100k/s and 1.3M/s, with round trips
// of 1, 50 and 500 ms. A burst from idle waits only where G / (2L) says it can, for at most two round
// trips.
func TestAllocatorTakesNeverWaitOnAGrant(t *testing.T) {
	initPrometheusMetrics()

	cells := make([]simCell, 0, 13)

	for _, rtt := range []time.Duration{time.Millisecond, 50 * time.Millisecond, 500 * time.Millisecond} {
		cells = append(cells,
			simCell{name: "40/s", holders: 1, rate: 40, rtt: rtt, gd: 2 * time.Minute, run: 15 * time.Minute},
			// Grants here are sized to 2 s, not 2 minutes, so a run of seconds crosses many of them;
			// a grant's runway at half is GD/2, so the short GD is the harder case.
			simCell{name: "100k/s", holders: 1, rate: 100_000, rtt: rtt, gd: 2 * time.Second, run: 6 * time.Second, warmUp: time.Second,
				mayWait: rtt >= 50*time.Millisecond},
			simCell{name: "1.3M/s over 13", holders: 13, rate: 100_000, rtt: rtt, gd: 2 * time.Second, run: 3 * time.Second, warmUp: time.Second,
				mayWait: rtt >= 50*time.Millisecond},
			simCell{name: "burst from idle", holders: 1, rate: 100_000, idle: 5 * time.Minute, rtt: rtt, gd: 2 * time.Minute, run: 5*time.Minute + 3*time.Second,
				warmUp: 6 * time.Minute, mayWait: rtt >= 50*time.Millisecond},
		)
	}

	cells = append(cells, simCell{name: "100k/s, 0.8 s pause", holders: 1, rate: 100_000, rtt: 50 * time.Millisecond, gd: 2 * time.Second,
		run: 6 * time.Second, warmUp: time.Second, pause: [2]time.Duration{3 * time.Second, 3800 * time.Millisecond}})

	// A restart: every holder releases, a new process opens on its lane five seconds before its takes
	// resume, as the daemon takes its first grant before its services start, at a grant minimum of
	// 500 as on mainnet-aero. Takes may wait only at the run's first, fresh open.
	for _, rtt := range []time.Duration{time.Millisecond, 50 * time.Millisecond, 500 * time.Millisecond} {
		cells = append(cells,
			simCell{name: "4,000/s restart", holders: 1, rate: 4000, rtt: rtt, gd: 2 * time.Minute, min: 500, restart: 3 * time.Minute,
				startIdle: 5 * time.Second, run: 6 * time.Minute, warmUp: 3 * time.Minute, mayWait: true},
			simCell{name: "100k/s restart", holders: 1, rate: 100_000, rtt: rtt, gd: 2 * time.Second, min: 500, restart: 3 * time.Second,
				startIdle: 5 * time.Second, run: 12 * time.Second, warmUp: 3 * time.Second, mayWait: true},
			simCell{name: "1.3M/s over 13 restart", holders: 13, rate: 100_000, rtt: rtt, gd: 2 * time.Second, min: 500, restart: 2 * time.Second,
				startIdle: 5 * time.Second, run: 10 * time.Second, warmUp: 2 * time.Second, mayWait: true},
		)
	}

	// Each cell has its own clock, service and allocators, so the cells run in parallel. The wait
	// counter is process-wide, so every wait is checked as counted across all cells once they end.
	before := readLaneMetrics()

	var attempts atomic.Uint64

	if !t.Run("cells", func(t *testing.T) {
		for _, c := range cells {
			t.Run(fmt.Sprintf("%s, %s", c.name, c.rtt), func(t *testing.T) {
				t.Parallel()

				res := runSimCell(t, c)
				attempts.Add(res.attempts)

				t.Logf("%s, rtt %s: %d takes, %d waits (%d in steady running, %d after the restart), worst wait %s", c.name, c.rtt, res.takes, res.waits, res.steadyWaits, res.restartWaits, res.worst)
				require.Zero(t, res.steadyWaits, "no take waits in steady running")

				if !c.mayWait {
					require.Zero(t, res.waits, "no take waits at all")
				}

				require.LessOrEqual(t, res.worst, 2*c.rtt*6/5+time.Duration(c.holders)*time.Millisecond+time.Millisecond, "a wait lasts at most two round trips")

				if c.restart != 0 {
					require.Zero(t, res.restartWaits, "no take waits after the restart")
					require.Len(t, res.after, c.holders)

					for i, g := range res.after {
						require.Equal(t, res.before[i].Lane, g.Lane, "the holder gets its lane back")
						require.Equal(t, res.lastTaken[i]+1, g.First, "right after its last taken")
						require.Equal(t, res.before[i].Len(), g.Len(), "sized like the lane's last grant")
					}
				}
			})
		}
	}) {
		return // a cell that failed part way never added its attempts
	}

	require.Equal(t, float64(attempts.Load()), readLaneMetrics().since(before).waits, "every wait is counted")
}

// The stop: with renewals failing, the allocator gives out positions until two minutes after it
// sent the last renewal that succeeded, and none after.
func TestAllocatorStopsTwoMinutesAfterItsLastGoodRenewal(t *testing.T) {
	clk := newStepClock()
	src := newFakeLeases(1_000_000)
	a := newTestAllocator(t, src, Timings{Renew: 10 * time.Millisecond, Stop: 2 * time.Minute}, clk)
	a.takeWait = 200 * time.Millisecond

	next(t, a)
	src.setDown(true)

	clk.step(2*time.Minute - time.Second)
	next(t, a)

	clk.step(time.Second)

	start := time.Now()
	_, err := a.Next(context.Background())
	require.ErrorIs(t, err, errors.ErrServiceUnavailable)
	require.Less(t, time.Since(start), 5*time.Second, "inside its bound")
	require.Error(t, a.Ready())
}

func TestAllocatorTakesANewLeaseWhenItsLeaseWasClosed(t *testing.T) {
	src := newFakeLeases(1000)
	a := newTestAllocator(t, src, Timings{Renew: 10 * time.Millisecond, Stop: time.Hour}, nil)

	before := next(t, a)

	src.closeAll()

	require.Eventually(t, func() bool { return src.openCount() == 2 }, 5*time.Second, time.Millisecond)

	after := next(t, a)
	require.Equal(t, Lane(before), Lane(after), "the fake gives the lowest free lane again")
	require.Greater(t, after, before, "the new lease's grant starts above the old one")
}

// lyingLeases forgets every lease and every lane's history on each open, so it grants lane 0 from
// position 1 every time, positions this process has already given out.
type lyingLeases struct {
	*fakeLeases
}

func (l lyingLeases) OpenLaneLease(ctx context.Context, holder string) (LeaseID, Grant, error) {
	l.mu.Lock()
	l.high = map[uint8]uint64{}
	l.open = map[LeaseID]uint8{}
	l.mu.Unlock()

	return l.fakeLeases.OpenLaneLease(ctx, holder)
}

func TestAllocatorRefusesAGrantNotAboveItsOwnHighest(t *testing.T) {
	src := lyingLeases{newFakeLeases(1000)}
	a := newTestAllocator(t, src, Timings{Renew: 10 * time.Millisecond, Stop: time.Hour}, nil)
	a.takeWait = 300 * time.Millisecond

	require.Equal(t, Pack(0, 1), next(t, a))

	refused := testutil.ToFloat64(prometheusLaneRefusedGrants)

	src.closeAll()

	require.Eventually(t, func() bool { return testutil.ToFloat64(prometheusLaneRefusedGrants) > refused }, 5*time.Second, time.Millisecond)

	_, err := a.Next(context.Background())
	require.ErrorIs(t, err, errors.ErrServiceUnavailable, "position 1 is never given out twice")

	// The refused lease is released with nothing taken, so it does not hold lane 0 until it lapses
	// while each retry of open holds another lane.
	src.mu.Lock()
	defer src.mu.Unlock()

	require.NotEmpty(t, src.releases, "a refused lease is released")
	require.Equal(t, uint8(0), src.releases[0].Lane)
	require.Zero(t, src.releases[0].LastTaken)
}

func TestAllocatorReleaseReportsTheHighestPositionTaken(t *testing.T) {
	src := newFakeLeases(1000)
	a := newTestAllocator(t, src, quiet, nil)

	for i := 0; i < 7; i++ {
		next(t, a)
	}

	require.NoError(t, a.Close())

	src.mu.Lock()
	defer src.mu.Unlock()

	require.Len(t, src.releases, 1)
	require.Equal(t, uint64(7), src.releases[0].LastTaken)
	require.Empty(t, src.open, "the lease is closed")
}

func TestNextFailsAfterClose(t *testing.T) {
	a := newTestAllocator(t, newFakeLeases(1000), quiet, nil)
	next(t, a)

	require.NoError(t, a.Close())

	_, err := a.Next(context.Background())
	require.ErrorIs(t, err, errors.ErrServiceUnavailable)
	require.ErrorIs(t, a.Ready(), errors.ErrServiceUnavailable, "a closed allocator is not ready, though its lease was recent")
}

// laneWaitCount is how many waits teranode_lane_wait_seconds holds for reason.
func laneWaitCount(t *testing.T, reason string) uint64 {
	t.Helper()

	var m dto.Metric

	require.NoError(t, prometheusLaneWaitSeconds.WithLabelValues(reason).(prometheus.Metric).Write(&m))

	return m.GetHistogram().GetSampleCount()
}

// laneMetrics reads the per-process lane counters, which are process-wide, so tests compare deltas.
type laneMetrics struct{ positions, grants, waits, failures float64 }

func readLaneMetrics() laneMetrics {
	return laneMetrics{
		positions: testutil.ToFloat64(prometheusLanePositions),
		grants:    testutil.ToFloat64(prometheusLaneGrants),
		waits:     testutil.ToFloat64(prometheusLaneWaits),
		failures:  testutil.ToFloat64(prometheusLaneTakeFailures),
	}
}

func (m laneMetrics) since(before laneMetrics) laneMetrics {
	return laneMetrics{m.positions - before.positions, m.grants - before.grants, m.waits - before.waits, m.failures - before.failures}
}

// Every way a take can end moves the counters: a take served at once or after a wait counts a
// position, a take that waits counts a wait, and each way of failing (the wait running out, the
// caller giving up, a close while waiting, a close before the take) counts a failure. The open and
// the spare each count a grant, and the current-lane gauge shows the lane leased.
func TestAllocatorCountsEveryTakeAndGrant(t *testing.T) {
	src := newFakeLeases(10)
	src.open[LeaseID{0xff}] = 0 // lane 0 is held elsewhere, so this allocator leases lane 1

	a := newTestAllocator(t, src, quiet, nil)
	a.takeWait = 100 * time.Millisecond

	before := readLaneMetrics()
	noLease, usedUp := laneWaitCount(t, waitNoLease), laneWaitCount(t, waitUsedUp)

	for i := uint64(1); i <= 10; i++ {
		require.Equal(t, Pack(1, i), next(t, a))
	}

	require.Equal(t, noLease+1, laneWaitCount(t, waitNoLease), "the first take waited for the lease")

	require.Eventually(t, a.hasSpareGrant, 5*time.Second, time.Millisecond)
	require.Equal(t, laneMetrics{positions: 10, grants: 2, waits: 1}, readLaneMetrics().since(before),
		"the first take waits for the open; the open and the spare are two grants")
	require.Equal(t, float64(1), testutil.ToFloat64(prometheusLaneCurrent))

	// With the service down, the spare is used up and the next take waits out takeWait.
	src.setDown(true)

	for i := 0; i < 10; i++ {
		next(t, a)
	}

	before = readLaneMetrics()
	_, err := a.Next(context.Background())
	require.ErrorIs(t, err, errors.ErrServiceUnavailable)
	require.Equal(t, laneMetrics{waits: 1, failures: 1}, readLaneMetrics().since(before), "the wait ran out")
	require.Equal(t, usedUp+1, laneWaitCount(t, waitUsedUp), "the wait is timed, under the grant it used up")

	// The caller gives up while it waits.
	a.takeWait = time.Hour
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	before = readLaneMetrics()
	_, err = a.Next(ctx)
	cancel()
	require.ErrorIs(t, err, errors.ErrServiceUnavailable)
	require.Equal(t, laneMetrics{waits: 1, failures: 1}, readLaneMetrics().since(before), "the caller gave up")

	// A close while a take waits fails that take.
	before = readLaneMetrics()
	failed := make(chan error)

	go func() {
		_, err := a.Next(context.Background())
		failed <- err
	}()

	require.Eventually(t, func() bool { return readLaneMetrics().since(before).waits == 1 }, 5*time.Second, time.Millisecond)
	require.NoError(t, a.Close())
	require.ErrorIs(t, <-failed, errors.ErrServiceUnavailable)
	require.Equal(t, laneMetrics{waits: 1, failures: 1}, readLaneMetrics().since(before), "closed while waiting")

	// A take after the close fails at once, with no wait.
	before = readLaneMetrics()
	_, err = a.Next(context.Background())
	require.ErrorIs(t, err, errors.ErrServiceUnavailable)
	require.Equal(t, laneMetrics{failures: 1}, readLaneMetrics().since(before), "closed before the take")
}

// Next runs at least once per record created, so with a grant in hand it must allocate nothing.
func TestNextDoesNotAllocate(t *testing.T) {
	a := newTestAllocator(t, newFakeLeases(10_000_000), quiet, nil)
	next(t, a)

	ctx := context.Background()

	require.Zero(t, testing.AllocsPerRun(1000, func() {
		if _, err := a.Next(ctx); err != nil {
			t.Fatal(err)
		}
	}))
}

// A process with no validator starts nothing until its first create, so a process that only reads
// the store never takes a lane.
func TestTheFirstNextStartsTheAllocator(t *testing.T) {
	src := newFakeLeases(1000)
	a := newTestAllocator(t, src, quiet, nil)

	require.Never(t, func() bool { return src.openCount() > 0 }, 50*time.Millisecond, 5*time.Millisecond, "building an allocator opens nothing")

	require.Equal(t, Pack(0, 1), next(t, a))
}

// Readiness tracks a live lease, not a grant in hand.
func TestReadyStaysNilWhileAGrantIsUsedUpForAMoment(t *testing.T) {
	src := newFakeLeases(2)
	src.gate = make(chan struct{})
	a := newTestAllocator(t, src, quiet, nil)

	require.Error(t, a.Ready(), "no lease before Start")
	require.NoError(t, a.Start(context.Background()))
	require.Eventually(t, func() bool { return a.Ready() == nil }, 5*time.Second, time.Millisecond)

	next(t, a)
	next(t, a)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	_, err := a.Next(ctx)
	require.ErrorIs(t, err, errors.ErrServiceUnavailable, "the grant is used up and the next one is held back")
	require.NoError(t, a.Ready())

	close(src.gate)
	require.Equal(t, Pack(0, 3), next(t, a))
}

// hangingLeases makes its first hangOpens opens and its first hangRenews grant requests wait until
// the caller's context ends, as a call on a half-open connection would.
type hangingLeases struct {
	*fakeLeases
	hangOpens, hangRenews atomic.Int32
}

func (h *hangingLeases) OpenLaneLease(ctx context.Context, holder string) (LeaseID, Grant, error) {
	if h.hangOpens.Add(-1) >= 0 {
		<-ctx.Done()
		return LeaseID{}, Grant{}, ctx.Err()
	}

	return h.fakeLeases.OpenLaneLease(ctx, holder)
}

func (h *hangingLeases) RenewLaneLease(ctx context.Context, r Renewal) (RenewResult, error) {
	if r.WantGrant && h.hangRenews.Add(-1) >= 0 {
		<-ctx.Done()
		return RenewResult{}, ctx.Err()
	}

	return h.fakeLeases.RenewLaneLease(ctx, r)
}

// An open that hangs is given up after attemptTimeout and retried, so one stuck call does not
// hold the lease back until Close.
func TestAllocatorGivesUpOnAHungOpenAndRetries(t *testing.T) {
	src := &hangingLeases{fakeLeases: newFakeLeases(1000)}
	src.hangOpens.Store(1)

	a := newTestAllocator(t, src, quiet, nil)
	a.attemptTimeout = 50 * time.Millisecond

	require.Equal(t, Pack(0, 1), next(t, a))
	require.Equal(t, 1, src.openCount(), "the hung open was given up and the retry opened the lease")
}

// A grant request that hangs is given up after attemptTimeout and retried, so the spare still comes.
func TestAllocatorGivesUpOnAHungGrantRequestAndRetries(t *testing.T) {
	src := &hangingLeases{fakeLeases: newFakeLeases(10)}
	src.hangRenews.Store(1)

	a := newTestAllocator(t, src, quiet, nil)
	a.attemptTimeout = 50 * time.Millisecond

	for i := 0; i < 5; i++ {
		next(t, a) // the fifth is half of the grant, so a grant request goes out and hangs
	}

	require.Eventually(t, a.hasSpareGrant, 5*time.Second, time.Millisecond, "the retry after the hung request brings the spare")
}

// timedDownLeases always fails, with openErr on an open when set, and records when each request came.
type timedDownLeases struct {
	mu      sync.Mutex
	times   []time.Time
	openErr error
}

func (s *timedDownLeases) OpenLaneLease(context.Context, string) (LeaseID, Grant, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.times = append(s.times, time.Now())

	if s.openErr != nil {
		return LeaseID{}, Grant{}, s.openErr
	}

	return LeaseID{}, Grant{}, errors.NewServiceUnavailableError("blockchain service down")
}

func (s *timedDownLeases) RenewLaneLease(context.Context, Renewal) (RenewResult, error) {
	return RenewResult{}, errors.NewServiceUnavailableError("blockchain service down")
}

func (s *timedDownLeases) ReleaseLaneLease(context.Context, Release) (bool, error) {
	return false, nil
}

func (s *timedDownLeases) requestTimes() []time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()

	return append([]time.Time(nil), s.times...)
}

// With the service down the loop must not spin: the wait before each retry doubles from retryMin.
// Timers only run late, so each gap being at least its backoff holds on a loaded machine.
func TestAllocatorBacksOffBetweenFailedRequests(t *testing.T) {
	src := &timedDownLeases{}
	a := newTestAllocator(t, src, quiet, nil)
	require.NoError(t, a.Start(context.Background()))

	const requests = 4

	require.Eventually(t, func() bool { return len(src.requestTimes()) >= requests }, 30*time.Second, 5*time.Millisecond)

	times := src.requestTimes()
	backoff := retryMin

	for i := 1; i < requests; i++ {
		require.GreaterOrEqual(t, times[i].Sub(times[i-1]), backoff, "the gap before request %d", i)

		backoff *= 2
	}
}

// closingLeases records the order of its release and its Close.
type closingLeases struct {
	*fakeLeases
	order []string
}

func (c *closingLeases) ReleaseLaneLease(ctx context.Context, r Release) (bool, error) {
	c.order = append(c.order, "release")

	return c.fakeLeases.ReleaseLaneLease(ctx, r)
}

func (c *closingLeases) Close() error {
	c.order = append(c.order, "close")

	return nil
}

// The allocator owns its blockchain client: Close releases the lease first and closes the client
// after, so the release can still go out.
func TestAllocatorReleasesBeforeItsClientCloses(t *testing.T) {
	src := &closingLeases{fakeLeases: newFakeLeases(1000)}
	a := NewAllocator(src, "pod-3", quiet, nil)

	next(t, a)
	require.NoError(t, a.Close())
	require.Equal(t, []string{"release", "close"}, src.order)

	// A process that never took a lease still closes its client.
	src2 := &closingLeases{fakeLeases: newFakeLeases(1000)}
	require.NoError(t, NewAllocator(src2, "pod-4", quiet, nil).Close())
	require.Equal(t, []string{"close"}, src2.order)
}

// An open that returns while Close waits for the loop is released, not left to lapse: Close stops
// the loop before it reads the lease to release. The fake answers even after Close cancels the
// call; a real client's open cut short by the cancel is not recorded, and its lease lapses.
func TestCloseReleasesALeaseOpenedWhileItRuns(t *testing.T) {
	src := newFakeLeases(1000)
	src.openGate, src.opening = make(chan struct{}), make(chan struct{})

	a := NewAllocator(src, "pod-3", quiet, nil)
	require.NoError(t, a.Start(context.Background()))

	<-src.opening

	closed := make(chan error, 1)

	go func() { closed <- a.Close() }()

	require.Never(t, func() bool { return len(closed) > 0 }, 50*time.Millisecond, 5*time.Millisecond, "Close waits for the loop")

	close(src.openGate)
	require.NoError(t, <-closed)

	src.mu.Lock()
	defer src.mu.Unlock()

	require.Len(t, src.releases, 1, "the lease opened during Close is released")
	require.Empty(t, src.open)
}

// slowLeases moves a step clock while a call is in flight, as a slow reply would: it steps the
// clock by delay before it answers an open or a renewal.
type slowLeases struct {
	*fakeLeases
	clk   *stepClock
	delay atomic.Int64
}

func (s *slowLeases) setDelay(d time.Duration) { s.delay.Store(int64(d)) }

func (s *slowLeases) OpenLaneLease(ctx context.Context, holder string) (LeaseID, Grant, error) {
	s.clk.step(time.Duration(s.delay.Load()))

	return s.fakeLeases.OpenLaneLease(ctx, holder)
}

func (s *slowLeases) RenewLaneLease(ctx context.Context, r Renewal) (RenewResult, error) {
	s.clk.step(time.Duration(s.delay.Load()))

	return s.fakeLeases.RenewLaneLease(ctx, r)
}

// requireStopsTwoMinutesAfter checks that a holder whose last good call went out at start gives out
// a position one second before start plus two minutes, and none from then on.
func requireStopsTwoMinutesAfter(t *testing.T, a *Allocator, clk *stepClock, start time.Time) {
	t.Helper()

	clk.step(start.Add(2*time.Minute - time.Second).Sub(clk.Now()))
	next(t, a)

	clk.step(time.Second)

	_, err := a.Next(context.Background())
	require.ErrorIs(t, err, errors.ErrServiceUnavailable, "the stop counts from when the call was sent, not from its reply")
}

// The stop counts from when the open was sent. The reply came a minute later, which must not push
// the stop out, because the service measures its close time from when it received the call.
func TestAllocatorStopCountsFromWhenTheOpenWasSent(t *testing.T) {
	clk := newStepClock()
	start := clk.Now()
	src := &slowLeases{fakeLeases: newFakeLeases(1_000_000), clk: clk}
	src.setDelay(time.Minute)

	a := newTestAllocator(t, src, Timings{Renew: time.Hour, Stop: 2 * time.Minute}, clk)
	a.takeWait = 200 * time.Millisecond

	next(t, a)
	require.Equal(t, time.Minute, clk.Now().Sub(start), "the open took a minute to answer")

	requireStopsTwoMinutesAfter(t, a, clk, start)
}

// The same for a renewal: it went out at the start, its reply a minute later.
func TestAllocatorStopCountsFromWhenTheRenewalWasSent(t *testing.T) {
	clk := newStepClock()
	start := clk.Now()
	src := &slowLeases{fakeLeases: newFakeLeases(10), clk: clk}

	a := newTestAllocator(t, src, Timings{Renew: time.Hour, Stop: 2 * time.Minute}, clk)
	a.takeWait = 200 * time.Millisecond

	next(t, a)
	src.setDelay(time.Minute)

	for i := 0; i < 4; i++ {
		next(t, a) // the fifth position is half of the grant, so a renewal with a grant request goes out
	}

	require.Eventually(t, a.hasSpareGrant, 5*time.Second, time.Millisecond, "the renewal succeeded")
	require.Equal(t, time.Minute, clk.Now().Sub(start), "the renewal took a minute to answer")

	requireStopsTwoMinutesAfter(t, a, clk, start)
}

// badGrantLeases answers with grant instead of the real one, on an open or on a renewal with a
// grant request.
type badGrantLeases struct {
	*fakeLeases
	onOpen  bool
	onRenew bool
	grant   Grant
}

func (b *badGrantLeases) OpenLaneLease(ctx context.Context, holder string) (LeaseID, Grant, error) {
	id, g, err := b.fakeLeases.OpenLaneLease(ctx, holder)
	if err == nil && b.onOpen {
		return id, b.grant, nil
	}

	return id, g, err
}

func (b *badGrantLeases) RenewLaneLease(ctx context.Context, r Renewal) (RenewResult, error) {
	res, err := b.fakeLeases.RenewLaneLease(ctx, r)
	if err == nil && b.onRenew && res.Granted {
		res.Grant = b.grant
	}

	return res, err
}

// A grant the allocator refuses is never used, on an open or a renewal: one with no positions, one
// that starts at position 0 or ends above the largest position, one on the coinbase lane, and one
// that does not start above what the process already gave out in the lane.
func TestAllocatorRefusesABadGrant(t *testing.T) {
	cases := []struct {
		name      string
		grant     Grant
		renewOnly bool // a first grant is judged against nothing given out yet
	}{
		{"empty", Grant{Lane: 0, First: 20, Last: 19}, false},
		{"starts at zero", Grant{Lane: 0, First: 0, Last: 5}, false},
		{"ends above the largest position", Grant{Lane: 0, First: 20, Last: MaxPosition + 1}, false},
		{"on the coinbase lane", Grant{Lane: firstUnleasedLane, First: 20, Last: 30}, false},
		{"not above the highest given out", Grant{Lane: 0, First: 3, Last: 30}, true},
	}

	for _, tc := range cases {
		// TestAllocatorRefusesAGrantNotAboveItsOwnHighest covers the open for the renewOnly case.
		if !tc.renewOnly {
			t.Run("open "+tc.name, func(t *testing.T) {
				src := &badGrantLeases{fakeLeases: newFakeLeases(10), onOpen: true, grant: tc.grant}
				a := newTestAllocator(t, src, Timings{Renew: 10 * time.Millisecond, Stop: time.Hour}, nil)
				a.takeWait = 300 * time.Millisecond

				_, err := a.Next(context.Background())
				require.ErrorIs(t, err, errors.ErrServiceUnavailable, "no position comes from a refused first grant")
			})
		}

		t.Run("renewal "+tc.name, func(t *testing.T) {
			src := &badGrantLeases{fakeLeases: newFakeLeases(10), onRenew: true, grant: tc.grant}
			a := newTestAllocator(t, src, quiet, nil)
			a.takeWait = 300 * time.Millisecond

			for i := 0; i < 10; i++ {
				next(t, a) // the fifth asks for the next grant, which the fake answers with the bad one
			}

			_, err := a.Next(context.Background())
			require.ErrorIs(t, err, errors.ErrServiceUnavailable, "the refused spare is not moved to")
			require.False(t, a.hasSpareGrant())
		})
	}
}

// The rate a renewal reports is the positions given out since the renewal before last, per second,
// so the service can size the next grant to it. It counts from 100 ms before the lease's first take,
// or from the open when that is later, so a burst right after a long idle is not taken for a flood.
func TestAllocatorReportsItsRateOnAGrantRequest(t *testing.T) {
	for _, tc := range []struct {
		name      string
		idle, gap time.Duration
		rate      uint64
	}{
		{"500 positions in 10 seconds", 0, 10 * time.Second, 50},
		{"500 positions in a millisecond, 5 seconds after the open", 5 * time.Second, time.Millisecond, 4950},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clk := newStepClock()
			src := newFakeLeases(1000)
			a := newTestAllocator(t, src, Timings{Renew: time.Hour, Stop: 2 * time.Hour}, clk)

			require.NoError(t, a.AwaitGrant(context.Background(), 5*time.Second))
			clk.step(tc.idle)
			next(t, a)
			clk.step(tc.gap)

			for i := 1; i < 500; i++ {
				next(t, a) // the 500th is half of the grant, so a grant request goes out
			}

			require.Eventually(t, func() bool { return len(src.grantRequests()) == 1 }, 5*time.Second, time.Millisecond)
			require.Equal(t, tc.rate, src.grantRequests()[0].Rate)
		})
	}
}

// duringRenewal runs during while a renewal is in flight.
type duringRenewal struct {
	*fakeLeases
	during func()
}

func (d *duringRenewal) RenewLaneLease(ctx context.Context, r Renewal) (RenewResult, error) {
	if d.during != nil {
		d.during()
	}

	return d.fakeLeases.RenewLaneLease(ctx, r)
}

// A renewal sent before the lease's first take restarted the rate, and answered after, keeps no
// sample: it would put a sample older than the restart after it.
func TestAllocatorDropsTheSampleOfARenewalInFlightAcrossTheFirstTake(t *testing.T) {
	clk := newStepClock()
	src := &duringRenewal{fakeLeases: newFakeLeases(1000)}
	a := NewAllocator(src, "pod-3", Timings{Renew: time.Hour, Stop: 2 * time.Hour}, nil)
	a.now, a.started = clk.Now, true
	close(a.done)
	require.NoError(t, a.open())

	var from time.Time

	src.during = func() {
		clk.step(5 * time.Second)

		a.mu.Lock()
		defer a.mu.Unlock()

		from = clk.Now().Add(-rateLeadIn)
		_, ok, _, err := a.takeLocked()
		require.NoError(t, err)
		require.True(t, ok)
	}

	require.NoError(t, a.renew(false))

	a.mu.Lock()
	require.Equal(t, [2]rateSample{{from, 0}, {from, 0}}, a.samples, "the renewal sent before the take keeps no sample")
	a.mu.Unlock()

	// A renewal sent after the take keeps its sample.
	src.during = nil
	clk.step(time.Second)
	sent := clk.Now()
	require.NoError(t, a.renew(false))

	a.mu.Lock()
	defer a.mu.Unlock()

	require.Equal(t, [2]rateSample{{from, 0}, {sent, 1}}, a.samples)
}

// scriptedLeases is the lease source of the invariant test. The test sets how it answers the next
// open or renewal; an "ok" answer follows the service's rules. It records what it was sent, and
// every hand-out row it wrote, in the order written.
type scriptedLeases struct {
	clk      *stepClock
	rng      *rand.Rand
	highest  map[uint8]uint64 // the model's highest position given out in each lane
	high     map[uint8]uint64
	newest   map[uint8]leaseGrantStart // each lane's newest grant, for the repeat rule
	open     map[LeaseID]uint8
	seq      byte
	answer   string // ok, slow, error, lost, closed, bad or nogrant
	during   func() // runs while a renewal is in flight
	last     Grant  // the grant last answered
	sent     []Renewal
	releases []Release
	closedAt int // releases sent before the first Close, -1 until then
	// releaseAnswer is how the next release is answered: ok (or empty), lost (recorded, then an
	// error, as a lost reply) or error (not recorded).
	releaseAnswer string
	// handover is each lane's release with Handover, until the lane's next open; handovers counts
	// the opens that continued one.
	handover  map[uint8]Release
	handovers int
	// rows is every hand-out row standing, with the event number it was written at; a handover
	// deletes the released lease's rows at and above its start.
	rows  []scriptedRow
	event *int
}

// handoverStart is where a new lease on lane l starts after a release with Handover, 0 for none:
// right after the released lease's last taken, or at its first row when it took nothing, as long as
// the lane's newest row is that lease's own.
func (f *scriptedLeases) handoverStart(l uint8) uint64 {
	h, ok := f.handover[l]
	if !ok || f.newest[l].lease != h.Lease {
		return 0
	}

	if h.LastTaken != 0 {
		return h.LastTaken + 1
	}

	first := uint64(0)

	for _, r := range f.rows {
		if r.lease == h.Lease && (first == 0 || r.g.First < first) {
			first = r.g.First
		}
	}

	return first
}

// scriptedRow is a hand-out row the scripted service wrote, and when.
type scriptedRow struct {
	g     Grant
	lease LeaseID
	at    int
}

// grant is the next grant in lane l for lease id, or the lane's newest when the request repeats
// one whose reply was lost, as the service does.
func (f *scriptedLeases) grant(id LeaseID, l uint8, currentLast uint64) Grant {
	if repeats(f.newest[l], id, currentLast) {
		return Grant{Lane: l, First: f.newest[l].first, Last: f.high[l]}
	}

	first := f.high[l] + 1
	g := Grant{Lane: l, First: first, Last: first + f.rng.Uint64N(8)}
	f.high[l], f.newest[l] = g.Last, leaseGrantStart{id, g.First}

	*f.event++
	f.rows = append(f.rows, scriptedRow{g, id, *f.event})

	return g
}

// badGrant is a grant the allocator must refuse: malformed, on the coinbase lane, or, once the
// process has given out a position in the lane, not above it.
func (f *scriptedLeases) badGrant(l uint8) Grant {
	bad := []Grant{
		{Lane: l, First: 20, Last: 19}, {Lane: l, First: 0, Last: 5}, {Lane: l, First: 20, Last: MaxPosition + 1},
		{Lane: firstUnleasedLane, First: 20, Last: 30},
	}
	if h := f.highest[l]; h > 0 {
		bad = append(bad, Grant{Lane: l, First: h, Last: h + 3})
	}

	return bad[f.rng.IntN(len(bad))]
}

func (f *scriptedLeases) OpenLaneLease(context.Context, string) (LeaseID, Grant, error) {
	switch f.answer {
	case "slow":
		f.clk.step(time.Minute)
	case "error", "lost":
		return LeaseID{}, Grant{}, errors.NewServiceUnavailableError("blockchain service down")
	}

	var l uint8
	for slices.Contains(slices.Collect(maps.Values(f.open)), l) {
		l++
	}

	f.seq++
	id := LeaseID{f.seq}
	f.open[id] = l

	if from := f.handoverStart(l); from != 0 {
		f.handovers++
		f.rows = slices.DeleteFunc(f.rows, func(r scriptedRow) bool { return r.g.Lane == l && r.g.First >= from })
		f.high[l] = from - 1
	}

	delete(f.handover, l)

	f.last = f.grant(id, l, 0)
	if f.answer == "bad" {
		f.last = f.badGrant(l)
	}

	return id, f.last, nil
}

func (f *scriptedLeases) RenewLaneLease(_ context.Context, r Renewal) (RenewResult, error) {
	f.sent = append(f.sent, r)

	if f.during != nil {
		f.during()
	}

	switch f.answer {
	case "slow":
		f.clk.step(time.Minute)
	case "error":
		return RenewResult{}, errors.NewServiceUnavailableError("blockchain service down")
	case "closed":
		delete(f.open, r.Lease)
		return RenewResult{Closed: true}, nil
	}

	if !r.WantGrant || f.answer == "nogrant" {
		if f.answer == "lost" {
			return RenewResult{}, errors.NewServiceUnavailableError("reply lost")
		}

		return RenewResult{}, nil
	}

	f.last = f.grant(r.Lease, r.Lane, r.CurrentLast)

	switch f.answer {
	case "bad":
		f.last = f.badGrant(r.Lane)
	case "lost":
		return RenewResult{}, errors.NewServiceUnavailableError("reply lost")
	}

	return RenewResult{Granted: true, Grant: f.last}, nil
}

func (f *scriptedLeases) ReleaseLaneLease(_ context.Context, r Release) (bool, error) {
	if f.releaseAnswer == "error" {
		return false, errors.NewServiceUnavailableError("blockchain service down")
	}

	f.releases = append(f.releases, r)

	if _, open := f.open[r.Lease]; open && r.Handover {
		f.handover[r.Lane] = r
	}

	delete(f.open, r.Lease)

	if f.releaseAnswer == "lost" {
		return false, errors.NewServiceUnavailableError("reply lost")
	}

	return false, nil
}

func (f *scriptedLeases) Close() error {
	if f.closedAt < 0 {
		f.closedAt = len(f.releases)
	}

	return nil
}

// allocModel is what the allocator should do, kept by the test from the rules alone.
type allocModel struct {
	t        Timings
	leased   bool
	lease    LeaseID
	lane     uint8
	cur      Grant
	next     uint64
	spare    Grant
	hasSpare bool
	returned []uint64 // returned positions of cur, given out again last in first out
	taken    uint64   // the highest new position this lease gave out
	highest  map[uint8]uint64
	lastGood time.Time
	released bool
}

func (m *allocModel) install(g Grant) {
	m.cur, m.next, m.returned = g, g.First, nil
}

func (m *allocModel) acceptable(g Grant) bool {
	return g.Len() > 0 && g.First > 0 && g.Last <= MaxPosition && g.Lane < firstUnleasedLane && g.First > m.highest[g.Lane]
}

// take is the position a Next at now gives out, or None. A grant is left only when it is used up
// with no returned position waiting, whatever its age.
func (m *allocModel) take(now time.Time) uint64 {
	if m.released || !m.leased || now.Sub(m.lastGood) >= m.t.Stop {
		return None
	}

	if m.next != 0 && m.next > m.cur.Last && len(m.returned) == 0 {
		m.next = 0

		if m.hasSpare {
			m.install(m.spare)
			m.hasSpare = false
		}
	}

	if m.next == 0 {
		return None
	}

	if n := len(m.returned); n > 0 {
		p := m.returned[n-1]
		m.returned = m.returned[:n-1]

		return Pack(m.cur.Lane, p)
	}

	m.highest[m.cur.Lane], m.taken = m.next, m.next
	m.next++

	return Pack(m.cur.Lane, m.next-1)
}

// giveBack is whether Return takes v back: on the current grant, below its next new position,
// once, and within the bound.
func (m *allocModel) giveBack(v uint64) bool {
	l, p := Unpack(v)
	if m.released || !m.leased || m.next == 0 || l != m.cur.Lane || p < m.cur.First || p >= m.next ||
		len(m.returned) == maxReturned || slices.Contains(m.returned, p) {
		return false
	}

	m.returned = append(m.returned, p)

	return true
}

// want reports whether the allocator should ask for the next grant: no spare, and the current grant
// missing, half used or used up.
func (m *allocModel) want() bool {
	return m.leased && !m.hasSpare && (m.next == 0 || m.next > m.cur.Last || m.next-m.cur.First >= (m.cur.Len()+1)/2)
}

// Seeded random takes, returns and service answers (lost, slow, refused, closed) keep the allocator
// in step with a model of its rules and keep the two-grant ordering block assembly's restart relies
// on. The test turns the loop itself, so the seed fixes every interleaving.
func TestAllocatorKeepsItsInvariants(t *testing.T) {
	handovers := 0

	for seed := uint64(1); seed <= 60; seed++ {
		handovers += runAllocModel(t, seed, 400)
	}

	require.Positive(t, handovers, "some restart continues its lane")
}

// runAllocModel returns how many opens continued a released lane.
func runAllocModel(t *testing.T, seed uint64, steps int) int {
	rng := rand.New(rand.NewPCG(seed, seed)) //nolint:gosec // test randomness
	clk := newStepClock()
	tm := Timings{Renew: time.Hour, Stop: 2 * time.Minute}
	m := &allocModel{t: tm, highest: map[uint8]uint64{}}
	event := 0
	src := &scriptedLeases{clk: clk, rng: rng, highest: m.highest, high: map[uint8]uint64{}, newest: map[uint8]leaseGrantStart{}, open: map[LeaseID]uint8{},
		closedAt: -1, handover: map[uint8]Release{}, event: &event}

	// The test turns the loop, so the loop never starts and Close has none to wait for.
	start := func() *Allocator {
		a := NewAllocator(src, "pod-3", tm, nil)
		a.now, a.started = clk.Now, true
		close(a.done)

		return a
	}

	a := start()

	var releases []Release // the releases every process of the run should send, in order

	type takeAt struct {
		v     uint64
		lease LeaseID
		at    int // the event number of the take
	}

	var (
		ops    []string
		takes  []takeAt
		grants = map[LeaseID][]Grant{} // the grants each lease accepted, in order
	)

	defer func() {
		if t.Failed() {
			t.Logf("seed %d, ops:\n%s", seed, strings.Join(ops, "\n"))
		}
	}()

	noWait, cancel := context.WithCancel(context.Background())
	cancel() // so a Next with no position fails at once

	takeOne := func() {
		now, lease := clk.Now(), m.lease
		want := m.take(now)
		v, err := a.Next(noWait)
		ops = append(ops, fmt.Sprintf("next at %s -> %d:%d", now.Format("15:04:05"), Lane(v), v&MaxPosition))

		if want == None {
			require.ErrorIs(t, err, errors.ErrServiceUnavailable)
			return
		}

		require.NoError(t, err)
		require.Equal(t, want, v)

		event++
		takes = append(takes, takeAt{v, lease, event})
	}

	// returnOne hands back a position this lease took, the newest or an older one, as a store that
	// proved no record carries it would.
	returnOne := func() {
		if len(takes) == 0 {
			return
		}

		tk := takes[len(takes)-1-rng.IntN(min(len(takes), 4))]
		want := m.giveBack(tk.v)
		ops = append(ops, fmt.Sprintf("return %d:%d -> %v", Lane(tk.v), tk.v&MaxPosition, want))
		require.Equal(t, want, a.Return(tk.v), "return %d:%d", Lane(tk.v), tk.v&MaxPosition)
	}

	for step := 0; step <= steps && !m.released; step++ {
		now := clk.Now()
		require.Equal(t, !m.released && m.leased && now.Sub(m.lastGood) < tm.Stop, a.Ready() == nil, "ready")

		op := rng.IntN(100)
		if step == steps {
			op = 99 // every run ends with a Close
		}

		switch {
		case op < 40:
			takeOne()

		case op < 48:
			returnOne()

		case op < 64:
			d := []time.Duration{0, 10 * time.Second, 40 * time.Second, 70 * time.Second, 3 * time.Minute, 6 * time.Hour}[rng.IntN(6)]
			ops = append(ops, fmt.Sprintf("step %s", d))
			clk.step(d)

		case op < 97:
			// One turn of the allocator's loop, as run takes it.
			src.answer = []string{"ok", "ok", "ok", "ok", "slow", "error", "lost", "lost", "closed", "bad", "nogrant"}[rng.IntN(11)]
			src.during = nil
			tick := rng.IntN(4) == 0

			a.mu.Lock()
			leased, want := a.leased, a.leased && a.wantGrantLocked()
			a.mu.Unlock()

			ops = append(ops, fmt.Sprintf("loop at %s leased %v want %v tick %v answer %s", now.Format("15:04:05"), leased, want, tick, src.answer))
			require.Equal(t, m.leased, leased)
			require.Equal(t, m.want(), want, "want a grant")

			if !leased {
				err := a.open()

				switch {
				case src.answer == "error" || src.answer == "lost":
					require.Error(t, err)
				case !m.acceptable(src.last):
					require.Error(t, err)
					releases = append(releases, Release{Lease: LeaseID{src.seq}, Lane: src.last.Lane})
				default:
					require.NoError(t, err)

					m.leased, m.lease, m.lane, m.hasSpare, m.taken, m.lastGood = true, LeaseID{src.seq}, src.last.Lane, false, 0, now
					m.install(src.last)
					grants[m.lease] = append(grants[m.lease], src.last)
				}

				break
			}

			if !want && !tick {
				break
			}

			req := Renewal{Lease: m.lease, Lane: m.lane, WantGrant: want}
			if want {
				req.CurrentLast = m.cur.Last
			}

			if rng.IntN(3) == 0 {
				src.during = func() { // takes and returns while the request is in flight
					for range 1 + rng.IntN(4) {
						if rng.IntN(4) == 0 {
							returnOne()
						} else {
							takeOne()
						}
					}
				}
			}

			sent := len(src.sent)
			err := a.renew(want)

			require.Len(t, src.sent, sent+1)
			got := src.sent[sent]
			got.Rate = 0 // TestAllocatorReportsItsRateOnAGrantRequest covers the rate
			require.Equal(t, req, got, "the renewal sent")

			switch {
			case src.answer == "error" || src.answer == "lost":
				require.Error(t, err)
			case src.answer == "closed":
				require.NoError(t, err)

				m.leased, m.next, m.hasSpare, m.returned = false, 0, false, nil
			case !want:
				require.NoError(t, err)

				m.lastGood = now
			default:
				m.lastGood = now

				if src.answer == "nogrant" || !m.acceptable(src.last) {
					require.Error(t, err)
					break
				}

				require.NoError(t, err)

				grants[m.lease] = append(grants[m.lease], src.last)

				if m.next == 0 {
					m.install(src.last)
				} else {
					m.spare, m.hasSpare = src.last, true
				}
			}

		case step == steps:
			ops = append(ops, "close")

			m.released = true
			if m.leased {
				releases = append(releases, Release{Lease: m.lease, Lane: m.lane, LastTaken: m.taken, Handover: true})
			}

			src.closedAt = -1
			require.NoError(t, a.Close())
			require.Equal(t, len(src.releases), src.closedAt, "the release goes out before the client closes")
			takeOne()

		default:
			// The process restarts: it stops cleanly, its release reply is lost, its release fails, or
			// it crashes and sends none. The next process remembers nothing of what this one gave out.
			kind := []string{"clean", "clean", "lost", "error", "crash"}[rng.IntN(5)]
			ops = append(ops, "restart "+kind)

			if kind != "crash" {
				if m.leased && kind != "error" {
					releases = append(releases, Release{Lease: m.lease, Lane: m.lane, LastTaken: m.taken, Handover: true})
				}

				src.releaseAnswer, src.closedAt = kind, -1
				require.NoError(t, a.Close())
				src.releaseAnswer = ""
			}

			m = &allocModel{t: tm, highest: map[uint8]uint64{}}
			src.highest = m.highest
			a = start()
		}
	}

	require.Equal(t, releases, src.releases)

	// The invariants, from what the allocator gave out and what the service wrote alone, across every
	// process of the run. No position lies outside a grant its lease accepted, a position comes twice
	// in a lane only after it was returned, no grant is accepted twice, a lane's standing rows rise by
	// first in the order they were written, and every position of a row's effective range (its first to
	// one below the next row's first) is taken before the row two after it is written. (The model
	// checks the stop on every take.)
	highest, leaseTaken := map[uint8]uint64{}, map[LeaseID]uint64{}

	for _, tk := range takes {
		l, p := Unpack(tk.v)
		if p > highest[l] {
			highest[l], leaseTaken[tk.lease] = p, p
		}

		require.True(t, slices.ContainsFunc(grants[tk.lease], func(g Grant) bool { return g.Lane == l && g.First <= p && p <= g.Last }),
			"position %d:%d lies in no grant its lease accepted", l, p)

		rows := slices.DeleteFunc(slices.Clone(src.rows), func(r scriptedRow) bool { return r.g.Lane != l })
		slices.SortFunc(rows, func(a, b scriptedRow) int { return cmp.Compare(a.g.First, b.g.First) })

		for i := 1; i < len(rows); i++ {
			require.Greater(t, rows[i].at, rows[i-1].at, "lane %d: row %d starts above row %d but was written before it", l, i, i-1)
		}

		k := slices.IndexFunc(rows, func(r scriptedRow) bool { return r.g.First > p }) - 1
		if k == -2 {
			k = len(rows) - 1
		}

		require.True(t, k >= 0 && p <= rows[k].g.Last, "position %d:%d lies in no row the service wrote", l, p)

		if k+2 < len(rows) {
			require.Less(t, tk.at, rows[k+2].at, "position %d:%d of row %d is taken after row %d was written", l, p, k, k+2)
		}
	}

	for id, gs := range grants {
		require.Len(t, slices.CompactFunc(slices.Clone(gs), func(a, b Grant) bool { return a == b }), len(gs), "lease %x accepted a grant twice", id[0])
	}

	reused := map[uint64]int{}

	for _, tk := range takes {
		reused[tk.v]++
	}

	for v, n := range reused {
		if n > 1 {
			require.True(t, slices.ContainsFunc(ops, func(op string) bool {
				return op == fmt.Sprintf("return %d:%d -> true", Lane(v), v&MaxPosition)
			}), "position %d:%d given out %d times with no return taken back", Lane(v), v&MaxPosition, n)
		}
	}

	for i, r := range src.releases {
		if _, ok := grants[r.Lease]; ok {
			require.Equal(t, leaseTaken[r.Lease], src.releases[i].LastTaken, "the release carries the highest position taken")
			require.True(t, r.Handover, "a lease's release hands over")
		} else {
			// A first grant the allocator refused is released with nothing taken.
			require.Equal(t, Release{Lease: r.Lease, Lane: r.Lane}, r)
		}
	}

	return src.handovers
}

// BenchmarkAllocatorNextParallel measures Next with every goroutine of the run contending on the
// allocator's one mutex, as concurrent creates in one process do. The grants are large enough that
// a run never waits on the lease loop, so it measures the lock and the take alone. Run it with
// -cpu 1,4,8,16 to see how the per-take cost grows with contention.
func BenchmarkAllocatorNextParallel(b *testing.B) {
	a := NewAllocator(newFakeLeases(1<<40), "pod-3", quiet, nil)
	require.NoError(b, a.Start(context.Background()))

	b.Cleanup(func() { _ = a.Close() })

	_, err := a.Next(context.Background())
	require.NoError(b, err)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		ctx := context.Background()
		for pb.Next() {
			if _, err := a.Next(ctx); err != nil {
				b.Error(err)
				return
			}
		}
	})
}
