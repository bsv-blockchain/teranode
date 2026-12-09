package lane

import (
	"context"
	"io"
	"slices"
	"sync"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/ulogger"
)

const (
	retryMin = 100 * time.Millisecond
	retryMax = 10 * time.Second

	// attemptTimeout bounds one request to the blockchain service. The context the loop owns only
	// ends at Close, and nothing below it sets a deadline, so without this a call that hangs would
	// stop the renewals and the logging until it returned.
	attemptTimeout = 10 * time.Second

	// defaultTakeWait bounds how long one Next waits for a position before it fails the create: one
	// round trip to the blockchain service when that service is up.
	defaultTakeWait = 5 * time.Second

	// releaseTimeout bounds the release Close sends.
	releaseTimeout = 5 * time.Second

	// rateLeadIn is how far before a lease's first take its rate is measured from, never before the
	// open. Measured from the first take itself, a burst in its first microseconds would report a
	// rate many times the real one, and the service would size a grant from it.
	rateLeadIn = 100 * time.Millisecond

	// maxReturned bounds the positions of one grant held for reuse. Next hands a returned position
	// out before a new one, so in steady running the stack holds one or two; the bound keeps a flood
	// of returns from growing it, and a return past it stays burned.
	maxReturned = 256

	// firstUnleasedLane is the first lane a lease never holds: 254 is the coinbase lane and 255 the
	// backfill lane.
	firstUnleasedLane = 254
)

// Why a take found no position in hand, the reason label of teranode_lane_wait_seconds.
const (
	waitUsedUp  = "used_up"
	waitNoLease = "no_lease"
)

// Timings are the lease timings a holder runs on (the blockchain_laneLease* settings).
type Timings struct {
	// Renew is how often the holder renews its lease.
	Renew time.Duration
	// Stop is how long after the last renewal that succeeded was sent the holder stops giving out
	// positions. That renewal went out up to Renew before the service failed, so an outage stops
	// creates up to Renew sooner than Stop. Positions can run out sooner still: the spare is asked
	// for only at half of a grant, so at a steady rate a holder can use up its grant about half of
	// blockchain_laneGrantDuration into an outage. Set it shorter than the service's close time, on
	// every process.
	Stop time.Duration
}

// Allocator hands out lane positions to the records one process creates, under a lease on one
// lane from the blockchain service.
//
// It holds the grant it is handing out and one spare. At half the current grant used it asks for
// the next grant and keeps it as the spare; the service starts the spare right after the current
// grant. It takes from the current grant until the grant is used up, with no returned position
// (Return) still waiting in it, and then moves to the spare. A grant never ages: take grant 5,161 to
// 5,660 on a quiet lane, with spare 5,661 to 6,160 asked for at 5,411. However long the quiet
// lasts, the take after 5,660 gets 5,661, with no wait and no position skipped. A take waits only
// when the current grant is used up before its spare arrives.
//
// Every position of a grant is taken before the grant two after it is asked for: the spare is asked
// for only after the move to the current grant, and the move happens only once every position of the
// grant before, returned ones included, is given out. Block assembly's restart relies on that, in the
// lane-wide form CapGrant states: a lane's rows rise by first in time, and the positions of a row's
// effective range, from its first to one below the next row's first, are given out under its own
// lease before the row two after it is recorded.
//
// Close releases the lease with the highest position given out and Handover, so the lane's next
// lease, usually this process's own after a restart, can continue right after it.
//
// It renews the lease every Renew. Once Stop has passed since the last renewal that succeeded was
// sent, it gives out no position, because the service closes a silent lease after its close time
// and may then give the lane to another holder. With no position to give, Next waits a bounded time
// and then fails with service unavailable, and the create fails with it: no record goes out without
// a position. A lease the service reports closed is dropped, and a new one opened, usually on the
// same lane again, which the service then starts above its newest grant: a closed lease hands
// nothing over.
//
// A store hands back, with Return, a position it took and can prove no record carries. Next gives
// a returned position out again before the grant's next new one, but only from the grant it came
// from: a grant with returned positions waiting stays current until they are given out, and a
// position returned after its grant was left stays burned.
type Allocator struct {
	src    LeaseSource
	holder string
	t      Timings
	logger ulogger.Logger

	// now is the clock the stop and the rate are measured on. A field so a test can step it.
	now func() time.Time
	// attemptTimeout and takeWait are the consts of those names. Fields so a test can shorten them.
	attemptTimeout time.Duration
	takeWait       time.Duration

	mu sync.Mutex
	// leased is true while the allocator holds a lease the service has not reported closed.
	leased bool
	lease  LeaseID
	lane   uint8
	// cur is the grant positions come from; next is its next position, and 0 when there is none.
	cur  Grant
	next uint64
	// halfAsked is true once Next has signalled the loop that cur is half used.
	halfAsked bool
	// returned holds the numbers of positions of cur that were given out and handed back by Return,
	// each below next and each once. Next takes from it before next. Its capacity is maxReturned,
	// fixed when the allocator is built, so neither a take nor a return allocates.
	returned []uint64
	spare    Grant
	hasSpare bool
	// leaseTaken is the highest position this lease has given out; 0 for none.
	leaseTaken uint64
	// highest is the highest position this process has given out in each lane, across leases. A
	// grant that does not start above it is refused.
	highest [MaxLane + 1]uint64
	// lastGood is when the last renewal (or the open) that succeeded was sent.
	lastGood time.Time
	released bool
	// lastErr is the last lease request that failed since one last succeeded. AwaitGrant names it
	// when its own wait runs out.
	lastErr error
	// changed is closed and replaced whenever a waiting Next could now succeed or should give up.
	changed chan struct{}
	// taken counts new positions given out, not returned ones given out again, and samples hold it
	// at the last two renewals, for the rate.
	taken   uint64
	samples [2]rateSample
	// rateFromTake is set at an open and cleared by the lease's first new take, which restarts the
	// samples rateLeadIn before it, or at the open when that is later.
	rateFromTake bool

	wake      chan struct{}
	startOnce sync.Once
	started   bool

	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
}

type rateSample struct {
	at    time.Time
	taken uint64
}

// NewAllocator returns an allocator that takes leases from src in holder's name. It opens its lease
// on Start, or on the first Next.
func NewAllocator(src LeaseSource, holder string, t Timings, logger ulogger.Logger) *Allocator {
	if logger == nil {
		logger = ulogger.TestLogger{}
	}

	// Registered here, before any Next, so the counters are never swapped under a running allocator.
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())

	return &Allocator{
		src:            src,
		holder:         holder,
		t:              t,
		logger:         logger,
		now:            time.Now,
		attemptTimeout: attemptTimeout,
		takeWait:       defaultTakeWait,
		changed:        make(chan struct{}),
		returned:       make([]uint64, 0, maxReturned),
		wake:           make(chan struct{}, 1),
		ctx:            ctx,
		cancel:         cancel,
		done:           make(chan struct{}),
	}
}

// Start opens the lease in the background and keeps it. It never waits, so it never blocks a
// create; Ready reports when a lease is held. Calling it again does nothing.
func (a *Allocator) Start(context.Context) error {
	a.startOnce.Do(func() {
		a.mu.Lock()
		a.started = true
		a.mu.Unlock()

		go a.run()
	})

	return nil
}

// Timings returns the lease timings the allocator runs on.
func (a *Allocator) Timings() Timings {
	return a.t
}

// Ready returns nil while the allocator holds a lease whose stop has not passed. It does not ask
// for a grant in hand: a grant used up for a moment is not a reason to take a process out of
// service.
func (a *Allocator) Ready() error {
	a.mu.Lock()
	defer a.mu.Unlock()

	switch {
	case a.released:
		return errors.NewServiceUnavailableError("[lane] %s has released its lane lease", a.holder)
	case !a.leased:
		return errors.NewServiceUnavailableError("[lane] %s holds no lane lease yet", a.holder)
	case !a.withinStopLocked():
		return errors.NewServiceUnavailableError("[lane] %s has had no good lane lease renewal for %s", a.holder, a.t.Stop)
	default:
		return nil
	}
}

// AwaitGrant starts the allocator and waits until it holds a lease and a grant to take from, at most
// wait or until ctx ends. The daemon calls it before it hands the store to any service, so no create
// waits for the first grant.
func (a *Allocator) AwaitGrant(ctx context.Context, wait time.Duration) error {
	_ = a.Start(ctx)

	timer := time.NewTimer(wait)
	defer timer.Stop()

	for {
		a.mu.Lock()
		released, ready, changed := a.released, a.canTakeLocked() && a.withinStopLocked(), a.changed
		a.mu.Unlock()

		switch {
		case released:
			return errors.NewServiceUnavailableError("[lane] %s has released its lane lease", a.holder)
		case ready:
			return nil
		}

		select {
		case <-changed:
		case <-timer.C:
			a.mu.Lock()
			defer a.mu.Unlock()

			return a.waitOverLocked(wait)
		case <-ctx.Done():
			return errors.NewServiceUnavailableError("[lane] %s got no lane grant before the caller gave up", a.holder, ctx.Err())
		}
	}
}

// waitOverLocked is AwaitGrant's answer once its wait runs out. It reads the state again under the
// lock, so a grant that landed as the timer fired still counts. Otherwise it names the last failed
// request the loop recorded, if there is one.
func (a *Allocator) waitOverLocked(wait time.Duration) error {
	switch {
	case a.released:
		return errors.NewServiceUnavailableError("[lane] %s has released its lane lease", a.holder)
	case a.canTakeLocked() && a.withinStopLocked():
		return nil
	case a.lastErr == nil:
		return errors.NewServiceUnavailableError("[lane] %s got no lane grant within %s", a.holder, wait)
	default:
		return errors.NewServiceUnavailableError("[lane] %s got no lane grant within %s", a.holder, wait, a.lastErr)
	}
}

// canTakeLocked reports whether a take has a position to give: a new one in the current grant, a
// returned one, or the spare after a used-up grant. A grant is installed only with a lease, and a
// lease the service closes drops it (next 0).
func (a *Allocator) canTakeLocked() bool {
	return a.next != 0 && (a.next <= a.cur.Last || len(a.returned) > 0 || a.hasSpare)
}

// Close stops the allocator, releases its lease with the highest position it gave out and Handover,
// and then closes src if src is an io.Closer. A release that returns an error is only logged. If it
// never reached the store, such as one sent to a blockchain service that has already stopped, the
// lease lapses at the service's close time and its untaken positions stay unused. Returned positions
// not yet given out again stay unused either way.
func (a *Allocator) Close() error {
	a.mu.Lock()
	a.released = true
	started := a.started
	a.broadcastLocked()
	a.mu.Unlock()

	// The loop stops first, so a grant it took, or an open that returned before the cancel, is in
	// the state read below and released with it. Two leases are not: an open the cancel cuts short,
	// and one opened by a loop that a Next racing this Close started after started was read. Each
	// lapses at the service's close time, as the lease of a process that dies does.
	a.cancel()

	if started {
		<-a.done
	}

	a.mu.Lock()
	leased, release := a.leased, Release{Lease: a.lease, Lane: a.lane, LastTaken: a.leaseTaken, Handover: true}
	a.mu.Unlock()

	if leased {
		ctx, cancel := context.WithTimeout(context.Background(), releaseTimeout)

		if _, err := a.src.ReleaseLaneLease(ctx, release); err != nil {
			a.logger.Warnf("[lane] could not release the lease on lane %d for %s; unless the release reached the store, it closes as lapsed: %v", release.Lane, a.holder, err)
		}

		cancel()
	}

	if closer, ok := a.src.(io.Closer); ok {
		return closer.Close()
	}

	return nil
}

// Next returns the next lane position. A create calls it once per attempt to write a record, and
// with a position in hand it takes a lock and an add and allocates nothing. With none in hand it
// waits until one comes, at most takeWait or until ctx ends, and then fails with service
// unavailable. The first call of a process with no Start starts the allocator.
func (a *Allocator) Next(ctx context.Context) (uint64, error) {
	a.mu.Lock()

	if !a.started {
		a.mu.Unlock()
		_ = a.Start(ctx)
		a.mu.Lock()
	}

	v, ok, changed, err := a.takeLocked()

	var reason string
	if !ok && err == nil {
		reason = a.waitReasonLocked()
	}

	a.mu.Unlock()

	if ok {
		prometheusLanePositions.Inc()
		return v, nil
	}

	if err != nil {
		prometheusLaneTakeFailures.Inc()
		return None, err
	}

	prometheusLaneWaits.Inc()

	waitStart := time.Now()
	defer func() { prometheusLaneWaitSeconds.WithLabelValues(reason).Observe(time.Since(waitStart).Seconds()) }()

	timer := time.NewTimer(a.takeWait)
	defer timer.Stop()

	for {
		select {
		case <-changed:
		case <-timer.C:
			prometheusLaneTakeFailures.Inc()
			return None, errors.NewServiceUnavailableError("[lane] no lane position for %s within %s", a.holder, a.takeWait)
		case <-ctx.Done():
			prometheusLaneTakeFailures.Inc()
			return None, errors.NewServiceUnavailableError("[lane] no lane position for %s before the caller gave up", a.holder, ctx.Err())
		}

		a.mu.Lock()
		v, ok, changed, err = a.takeLocked()
		a.mu.Unlock()

		if ok {
			prometheusLanePositions.Inc()
			return v, nil
		}

		if err != nil {
			prometheusLaneTakeFailures.Inc()
			return None, err
		}
	}
}

// takeLocked gives out the next position if it can. Otherwise it returns the channel to wait on,
// or an error when waiting cannot help.
func (a *Allocator) takeLocked() (v uint64, ok bool, changed chan struct{}, err error) {
	if a.released {
		return None, false, nil, errors.NewServiceUnavailableError("[lane] %s has released its lane lease", a.holder)
	}

	if !a.leased || !a.withinStopLocked() {
		return None, false, a.changed, nil
	}

	// A used-up grant with returned positions stays current until they are given out.
	if a.next > a.cur.Last && len(a.returned) == 0 {
		a.leaveCurrentLocked()
	}

	if a.next == 0 {
		return None, false, a.changed, nil
	}

	// A returned position goes out first. It is below next, so the highest taken and the lease's last
	// taken stay as they are, and it is not counted in the rate: the service sizes grants by the new
	// positions a holder uses.
	if n := len(a.returned); n > 0 {
		reused := a.returned[n-1]
		a.returned = a.returned[:n-1]

		prometheusLaneReused.Inc()

		return Pack(a.cur.Lane, reused), true, nil, nil
	}

	v = Pack(a.cur.Lane, a.next)

	if a.rateFromTake {
		// The rate counts from just before the lease's first take, not from its open: a process opens
		// its lease before its services start, and the wait in between would dilute the rate its
		// first grant requests report, so their grants would come small and soon.
		a.rateFromTake = false

		from := a.now().Add(-rateLeadIn)
		if from.Before(a.samples[0].at) {
			from = a.samples[0].at
		}

		a.samples = [2]rateSample{{from, a.taken}, {from, a.taken}}
	}

	a.highest[a.cur.Lane] = a.next
	a.leaseTaken = a.next
	a.taken++

	if !a.halfAsked && a.next-a.cur.First+1 >= (a.cur.Len()+1)/2 {
		a.halfAsked = true
		a.signal()
	}

	a.next++

	return v, true, nil, nil
}

// leaveCurrentLocked moves from the used-up current grant to the spare, or to no grant when there is
// none, and the loop asks for one at once. With no grant installed next is 0, which Return and
// takeLocked both refuse.
func (a *Allocator) leaveCurrentLocked() {
	if a.hasSpare {
		a.installLocked(a.spare)
		a.hasSpare = false
	} else {
		a.next = 0
	}

	a.signal()
}

// waitReasonLocked is why a take that must wait found no position in hand. With a live lease, the
// only way to have none is a grant used up with no spare to move to (leaveCurrentLocked).
func (a *Allocator) waitReasonLocked() string {
	if !a.leased || !a.withinStopLocked() {
		return waitNoLease
	}

	return waitUsedUp
}

// installLocked makes g the current grant. The grant before it is left only with no returned
// position waiting, so the returned set is already empty, except after a lease change, which drops
// the returned positions of the old lease's grant.
func (a *Allocator) installLocked(g Grant) {
	a.cur, a.next, a.halfAsked = g, g.First, false
	a.returned = a.returned[:0]
}

// Return hands back v, a position Next gave out that no record carries, so a later Next gives it
// out again. The caller must know that no record carries it, not just that its own write failed:
// a position returned while a record carries it goes to a second record. Return takes v back only
// while the allocator is on the grant v came from, only below the grant's next new position, and
// only once while it waits; it reports whether it did. A position it does not take back stays
// burned, which is safe.
func (a *Allocator) Return(v uint64) bool {
	l, n := Unpack(v)

	a.mu.Lock()
	defer a.mu.Unlock()

	if a.released || !a.leased || a.next == 0 || l != a.cur.Lane || n < a.cur.First || n >= a.next {
		return false
	}

	if len(a.returned) == cap(a.returned) || slices.Contains(a.returned, n) {
		return false
	}

	a.returned = append(a.returned, n)

	return true
}

func (a *Allocator) withinStopLocked() bool {
	return a.now().Sub(a.lastGood) < a.t.Stop
}

// wantGrantLocked reports whether the loop should ask for the next grant: no spare is held, and
// the current grant is missing, half used or used up.
func (a *Allocator) wantGrantLocked() bool {
	if a.hasSpare {
		return false
	}

	if a.next == 0 || a.next > a.cur.Last {
		return true
	}

	return a.next-a.cur.First >= (a.cur.Len()+1)/2
}

func (a *Allocator) broadcastLocked() {
	close(a.changed)
	a.changed = make(chan struct{})
}

func (a *Allocator) signal() {
	select {
	case a.wake <- struct{}{}:
	default:
	}
}

// run keeps the lease: it opens one when it has none, renews it every Renew, and asks for the next
// grant when wantGrantLocked says so. A failed request is retried with a backoff from retryMin to
// retryMax.
func (a *Allocator) run() {
	defer close(a.done)

	ticker := time.NewTicker(a.t.Renew)
	defer ticker.Stop()

	backoff := retryMin
	renewDue := false

	for {
		if a.ctx.Err() != nil {
			return
		}

		a.mu.Lock()
		leased, want := a.leased, a.leased && a.wantGrantLocked()
		a.mu.Unlock()

		var err error

		switch {
		case !leased:
			err = a.open()
		case want || renewDue:
			err = a.renew(want)
			if err == nil {
				renewDue = false
			}
		}

		if err != nil {
			if a.ctx.Err() != nil {
				return
			}

			a.logger.Warnf("[lane] lane lease request for %s failed, retrying in %s: %v", a.holder, backoff, err)

			a.mu.Lock()
			a.lastErr = err
			a.mu.Unlock()

			select {
			case <-time.After(backoff):
			case <-ticker.C:
				renewDue = true
			case <-a.ctx.Done():
				return
			}

			backoff = min(2*backoff, retryMax)

			continue
		}

		backoff = retryMin

		a.mu.Lock()
		a.lastErr = nil
		again := !a.leased || a.wantGrantLocked()
		a.mu.Unlock()

		if again {
			continue
		}

		select {
		case <-ticker.C:
			renewDue = true
		case <-a.wake:
		case <-a.ctx.Done():
			return
		}
	}
}

// acceptableLocked checks a grant before it is used: well formed, in a leasable lane, and above
// every position this process has already given out in that lane.
func (a *Allocator) acceptableLocked(g Grant) error {
	if g.Len() == 0 || g.First == 0 || g.Last > MaxPosition || g.Lane >= firstUnleasedLane {
		return errors.NewProcessingError("[lane] blockchain service granted an invalid stretch %d:%d-%d", g.Lane, g.First, g.Last)
	}

	if g.First <= a.highest[g.Lane] {
		prometheusLaneRefusedGrants.Inc()
		return errors.NewProcessingError("[lane] refused grant %d:%d-%d: this process already gave out position %d in that lane", g.Lane, g.First, g.Last, a.highest[g.Lane])
	}

	return nil
}

func (a *Allocator) open() error {
	sent := a.now()

	ctx, cancel := context.WithTimeout(a.ctx, a.attemptTimeout)
	id, g, err := a.src.OpenLaneLease(ctx, a.holder)
	cancel()

	if err != nil {
		return err
	}

	a.mu.Lock()

	// Recorded even when Close has begun: Close waits for this loop, so it releases a lease whose
	// open returned rather than leaving it to lapse.
	if err = a.acceptableLocked(g); err != nil {
		a.mu.Unlock()
		a.logger.Errorf("%v", err)
		a.releaseRefused(id, g.Lane)

		return err
	}

	defer a.mu.Unlock()

	a.leased, a.lease, a.lane = true, id, g.Lane
	a.installLocked(g)
	a.hasSpare, a.leaseTaken = false, 0
	a.lastGood = sent
	a.samples, a.rateFromTake = [2]rateSample{{sent, a.taken}, {sent, a.taken}}, true
	a.broadcastLocked()

	prometheusLaneCurrent.Set(float64(g.Lane))
	prometheusLaneGrants.Inc()

	a.logger.Infof("[lane] %s holds lane %d, positions %d to %d", a.holder, g.Lane, g.First, g.Last)

	return nil
}

// releaseRefused closes a lease whose first grant this process refused, with no position taken.
// Left open, it would hold its lane until it lapsed, and every retry of open would hold another
// lane the same way. It reports nothing taken and no handover, and the service does not give a
// holder back a lane whose last lease closed that way, so the retry takes another lane. The release
// is best effort: an error is only logged.
func (a *Allocator) releaseRefused(id LeaseID, l uint8) {
	ctx, cancel := context.WithTimeout(context.Background(), releaseTimeout)
	defer cancel()

	if _, err := a.src.ReleaseLaneLease(ctx, Release{Lease: id, Lane: l}); err != nil {
		a.logger.Warnf("[lane] could not release the refused lease on lane %d for %s: %v", l, a.holder, err)
	}
}

func (a *Allocator) renew(want bool) error {
	sent := a.now()

	// A grant request names the current grant's last position, so a request repeated after a lost
	// reply gets the grant that reply carried. The current grant cannot change while the request is
	// in flight: it is asked for only with no spare held, and a used-up grant with no spare is left
	// for no grant, not for another.
	a.mu.Lock()
	r := Renewal{Lease: a.lease, Lane: a.lane, Rate: a.rateLocked(sent), WantGrant: want}
	if want {
		r.CurrentLast = a.cur.Last
	}
	a.mu.Unlock()

	ctx, cancel := context.WithTimeout(a.ctx, a.attemptTimeout)
	res, err := a.src.RenewLaneLease(ctx, r)
	cancel()

	if err != nil {
		return err
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	if !a.leased || a.lease != r.Lease {
		return nil
	}

	if res.Closed {
		a.logger.Warnf("[lane] the blockchain service closed the lease of %s on lane %d; opening a new one", a.holder, a.lane)

		// The spare goes with the next open, which starts the new lease with none.
		a.leased, a.next = false, 0
		a.broadcastLocked()

		return nil
	}

	a.lastGood = sent

	// A renewal sent before the first take restarted the samples would put a sample older than the
	// restart after it.
	if !sent.Before(a.samples[1].at) {
		a.samples[0], a.samples[1] = a.samples[1], rateSample{sent, a.taken}
	}

	if want && !res.Granted {
		return errors.NewProcessingError("[lane] blockchain service renewed the lease of %s without the grant it asked for", a.holder)
	}

	if res.Granted {
		if err = a.acceptableLocked(res.Grant); err != nil {
			a.logger.Errorf("%v", err)
			a.broadcastLocked()

			return err
		}

		if a.next == 0 {
			a.installLocked(res.Grant)
		} else {
			a.spare, a.hasSpare = res.Grant, true
		}

		prometheusLaneGrants.Inc()
	}

	a.broadcastLocked()

	return nil
}

// rateLocked is new positions given out per second, returned ones given out again left out, since
// the request before last that succeeded, renewal or grant request alike, or since rateLeadIn before
// the lease's first take when that is later: between 30 and 60 seconds at a 30-second renewal with no grant request in
// between, and shorter when grant requests come close together.
func (a *Allocator) rateLocked(at time.Time) uint64 {
	base := a.samples[0]

	secs := at.Sub(base.at).Seconds()
	if secs <= 0 {
		return 0
	}

	return uint64(float64(a.taken-base.taken) / secs)
}
