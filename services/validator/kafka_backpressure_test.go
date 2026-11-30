package validator

import (
	"context"
	"maps"
	"math"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/blockassembly"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/kafka"
	inmemorykafka "github.com/bsv-blockchain/teranode/util/kafka/in_memory_kafka"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// fakeConsumer records PauseAll/ResumeAll calls.
type fakeConsumer struct {
	mu      sync.Mutex
	pauses  int
	resumes int
}

func (f *fakeConsumer) PauseAll() {
	f.mu.Lock()
	f.pauses++
	f.mu.Unlock()
}

func (f *fakeConsumer) ResumeAll() {
	f.mu.Lock()
	f.resumes++
	f.mu.Unlock()
}

func (f *fakeConsumer) pauseCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.pauses
}

func (f *fakeConsumer) resumeCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.resumes
}

// fakeReader is a controllable queue-stats source. windowMillis is the
// double-spend window the "producer" reports, which is the value the controller
// must base its control decision on.
type fakeReader struct {
	mu           sync.Mutex
	ageMillis    int64
	windowMillis int64
	count        int64
	maxItems     int64
	heldCount    int64
	maxHeld      int64
	err          error
}

func (f *fakeReader) set(ageMillis int64, err error) {
	f.mu.Lock()
	f.ageMillis = ageMillis
	f.err = err
	f.mu.Unlock()
}

// setWithWindow sets the reported head age and the reported drain floor together.
func (f *fakeReader) setWithWindow(ageMillis, windowMillis int64, err error) {
	f.mu.Lock()
	f.ageMillis = ageMillis
	f.windowMillis = windowMillis
	f.err = err
	f.mu.Unlock()
}

// setFill sets the reported depth, the reported item cap and the reported head age
// together — the three terms the fill predicate and the age predicate share.
func (f *fakeReader) setFill(count, maxItems, ageMillis int64) {
	f.mu.Lock()
	f.count = count
	f.maxItems = maxItems
	f.ageMillis = ageMillis
	f.err = nil
	f.mu.Unlock()
}

// setHeld sets the reported held count, the reported in-memory limit and the reported head age
// together, with the ingest queue empty and unbounded: the regime the held predicate is for.
func (f *fakeReader) setHeld(held, maxHeld, ageMillis int64) {
	f.mu.Lock()
	f.count = 0
	f.maxItems = 0
	f.heldCount = held
	f.maxHeld = maxHeld
	f.ageMillis = ageMillis
	f.err = nil
	f.mu.Unlock()
}

func (f *fakeReader) GetBlockAssemblyQueueStats(_ context.Context) (blockassembly.QueueStats, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.err != nil {
		return blockassembly.QueueStats{}, f.err
	}

	return blockassembly.QueueStats{
		Count:             f.count,
		MaxItems:          f.maxItems,
		HeldCount:         f.heldCount,
		MaxHeld:           f.maxHeld,
		HeadAge:           time.Duration(f.ageMillis) * time.Millisecond,
		DoubleSpendWindow: time.Duration(f.windowMillis) * time.Millisecond,
	}, nil
}

func testBackpressureConfig() settings.ValidatorKafkaBackpressureSettings {
	return settings.ValidatorKafkaBackpressureSettings{
		Enabled:             true,
		PauseQueueAge:       500 * time.Millisecond,
		ResumeQueueAge:      100 * time.Millisecond,
		PollInterval:        5 * time.Millisecond,
		ReadTimeout:         100 * time.Millisecond,
		MaxPause:            30 * time.Second,
		MaxFailOpenCooldown: time.Second,
		StaleErrorLimit:     3,
		ResumeHeldPercent:   80,
	}
}

func newTestController(reader queueStatsReader, consumer pausableConsumer) *kafkaBackpressureController {
	initPrometheusMetrics()
	return newKafkaBackpressureController(ulogger.TestLogger{}, testBackpressureConfig(), 0, reader, consumer)
}

// newFillController is newTestController with the fill predicate armed at
// fillPercent. The base config leaves it at 0, so every other test in this file
// exercises age-only behaviour.
func newFillController(reader queueStatsReader, consumer pausableConsumer, fillPercent int) *kafkaBackpressureController {
	initPrometheusMetrics()

	cfg := testBackpressureConfig()
	cfg.PauseQueueFillPercent = fillPercent

	return newKafkaBackpressureController(ulogger.TestLogger{}, cfg, 0, reader, consumer)
}

// TestBackpressure_HysteresisPauseThenResume covers the core watermark logic
// deterministically: exactly one pause when the age crosses the high watermark,
// no flapping while the age sits between the watermarks, and exactly one resume
// once it falls to the low watermark. The real-consumer in-flight semantics are
// covered separately by TestBackpressure_InMemoryKafkaInFlightAndResumeByAge.
func TestBackpressure_HysteresisPauseThenResume(t *testing.T) {
	consumer := &fakeConsumer{}
	c := newTestController(&fakeReader{}, consumer)

	// Below the high watermark: nothing happens.
	c.evaluate(400 * time.Millisecond)
	require.Equal(t, 0, consumer.pauseCount())

	// At/above the high watermark: exactly one pause.
	c.evaluate(600 * time.Millisecond)
	require.Equal(t, 1, consumer.pauseCount())
	require.True(t, c.paused.Load())

	// Between the watermarks (still above resume): no flapping, still paused.
	for _, age := range []time.Duration{590, 400, 200, 150} {
		c.evaluate(age * time.Millisecond)
	}
	require.Equal(t, 1, consumer.pauseCount())
	require.Equal(t, 0, consumer.resumeCount())
	require.True(t, c.paused.Load())

	// Drop to the low watermark: exactly one resume.
	c.evaluate(100 * time.Millisecond)
	require.Equal(t, 1, consumer.resumeCount())
	require.False(t, c.paused.Load())
}

// TestBackpressure_MaxPauseForcesResume verifies a pause held past MaxPause is
// force-resumed even while the queue is still hot.
func TestBackpressure_MaxPauseForcesResume(t *testing.T) {
	consumer := &fakeConsumer{}
	c := newTestController(&fakeReader{}, consumer)

	base := time.Unix(1000, 0)
	now := base
	c.now = func() time.Time { return now }

	c.evaluate(600 * time.Millisecond)
	require.True(t, c.paused.Load())

	// Still hot, but not yet past the cap: no resume.
	now = base.Add(29 * time.Second)
	c.evaluate(600 * time.Millisecond)
	require.Equal(t, 0, consumer.resumeCount())

	// Past the cap: fail-open resume even though still hot.
	now = base.Add(31 * time.Second)
	c.evaluate(600 * time.Millisecond)
	require.Equal(t, 1, consumer.resumeCount())
	require.False(t, c.paused.Load())
}

// TestBackpressure_DoubleSpendWindowExcludedFromControl verifies the control
// decision is based on the head age PAST the double-spend drain floor: a healthy
// hold-back (head aged only up to the floor plus a small epsilon) must not pause,
// while a genuine stall past the floor must.
//
// It is driven through tick() with the window carried by the READ, because that —
// not the reader's own setting — is now the control input.
func TestBackpressure_DoubleSpendWindowExcludedFromControl(t *testing.T) {
	ctx := context.Background()
	reader := &fakeReader{}
	consumer := &fakeConsumer{}
	c := newTestController(reader, consumer)

	// Healthy hold-back: raw head age = window + 50ms → effectiveAge 50ms, below
	// the 500ms pause watermark. Must not pause.
	reader.setWithWindow(1050, 1000, nil)
	c.tick(ctx)
	require.Equal(t, 0, consumer.pauseCount(), "a healthy hold-back at the drain floor must not pause")
	require.False(t, c.paused.Load())

	// Genuine stall: raw head age = window + 600ms → effectiveAge 600ms, above
	// the pause watermark. Must pause.
	reader.setWithWindow(1600, 1000, nil)
	c.tick(ctx)
	require.Equal(t, 1, consumer.pauseCount(), "a stall past the drain floor must pause")
	require.True(t, c.paused.Load())
}

// TestBackpressure_UsesReportedDoubleSpendWindow pins that the REPORTED window is
// what the control decision subtracts, not the reader's own setting.
//
// The two live in independent per-process settings contexts, and a mismatch used to
// break the feature silently in both directions: block assembly at 10s with the
// validator at 0 left the effective age permanently above the pause watermark, so
// the controller paused on the first tick and stayed in the pause/max-pause cycle
// forever; the reverse clamped the effective age to 0 and made the feature inert.
func TestBackpressure_UsesReportedDoubleSpendWindow(t *testing.T) {
	ctx := context.Background()
	reader := &fakeReader{}
	consumer := &fakeConsumer{}
	c := newTestController(reader, consumer)

	// The reader's own idea of the window is zero (the default), while the producer
	// reports 500ms. Head age 600ms → effective 100ms, which is below the 500ms
	// pause watermark: no pause. Keying on the local value would have paused here.
	require.Equal(t, time.Duration(0), c.localDoubleSpendWindow, "precondition: the local setting disagrees")

	reader.setWithWindow(600, 500, nil)
	c.tick(ctx)

	require.Equal(t, 0, consumer.pauseCount(), "the reported window must be subtracted, not the local one")
	require.False(t, c.paused.Load())

	// A stall past the REPORTED floor still pauses, so the feature is not merely
	// disabled by the subtraction.
	reader.setWithWindow(1100, 500, nil)
	c.tick(ctx)
	require.Equal(t, 1, consumer.pauseCount())
}

// TestBackpressure_LogsWindowMismatchOnce pins that a persistent mismatch is
// operator-visible without spamming at the 50ms poll cadence: one line the first
// time, and one more only when the REPORTED value changes.
func TestBackpressure_LogsWindowMismatchOnce(t *testing.T) {
	consumer := &fakeConsumer{}
	c := newTestController(&fakeReader{}, consumer)
	c.localDoubleSpendWindow = 10 * time.Second

	// First disagreement: logged.
	require.Equal(t, 500*time.Millisecond, c.observeReportedWindow(500*time.Millisecond))
	require.True(t, c.windowMismatchLogged, "the first mismatch must be logged")

	// Same reported value over many ticks: not logged again.
	for i := 0; i < 100; i++ {
		c.observeReportedWindow(500 * time.Millisecond)
		require.True(t, c.windowMismatchLogged, "a persistent mismatch must not re-log every tick")
	}

	// The reported value changes: the latch resets so the new disagreement is
	// logged once.
	c.observeReportedWindow(2 * time.Second)
	require.True(t, c.windowMismatchLogged)
	require.Equal(t, 2*time.Second, c.lastReportedWindow)

	// Agreement clears nothing but must not be reported as a mismatch.
	c.observeReportedWindow(10 * time.Second)
	require.False(t, c.windowMismatchLogged, "matching values must not be reported as a mismatch")
}

// TestBackpressure_NegativeReportedWindowClampedToZero pins the trust boundary: a
// negative reported window would be ADDED to the effective age by the subtraction
// in evaluate and could invert the control decision, so a bad peer must not be able
// to steer it.
func TestBackpressure_NegativeReportedWindowClampedToZero(t *testing.T) {
	ctx := context.Background()
	reader := &fakeReader{}
	consumer := &fakeConsumer{}
	c := newTestController(reader, consumer)

	require.Equal(t, time.Duration(0), c.observeReportedWindow(-5*time.Second))

	// Head age below the watermark with a negative reported window: the clamp means
	// the effective age stays 400ms and no pause happens. Without it, 400ms minus a
	// negative 5s would read as 5.4s and pause.
	reader.setWithWindow(400, -5000, nil)
	c.tick(ctx)

	require.Equal(t, 0, consumer.pauseCount(), "a negative reported window must not be able to force a pause")
	require.Equal(t, time.Duration(0), c.reportedWindow)
}

// TestBackpressure_MaxPauseCooldownBoundsDutyCycle verifies that after a
// max-pause fail-open resume the controller does not immediately re-pause while
// the signal stays hot — and that the suppression is PROPORTIONAL and CAPPED rather
// than lasting a full MaxPause.
//
// The old behaviour suppressed backpressure for a whole MaxPause (30s by default).
// During a sustained stall that is 30s of hard shedding with a positive queue cap,
// or 30s of unbounded growth toward the very OOM the feature exists to prevent with
// the default unbounded queue. A 30s pause now yields
// min(30s/4, MaxFailOpenCooldown) = min(7.5s, 1s) = 1s of suppression.
func TestBackpressure_MaxPauseCooldownBoundsDutyCycle(t *testing.T) {
	consumer := &fakeConsumer{}
	c := newTestController(&fakeReader{}, consumer)

	base := time.Unix(2000, 0)
	now := base
	c.now = func() time.Time { return now }

	// Hot → pause.
	c.evaluate(600 * time.Millisecond)
	require.True(t, c.paused.Load())
	require.Equal(t, 1, consumer.pauseCount())

	// Held hot past MaxPause → fail-open resume, proportional cooldown armed.
	now = base.Add(31 * time.Second)
	c.evaluate(600 * time.Millisecond)
	require.False(t, c.paused.Load())
	require.Equal(t, 1, consumer.resumeCount())
	require.Equal(t, time.Second, c.failOpenCooldown,
		"31s/4 = 7.75s, capped by MaxFailOpenCooldown to 1s - not a full MaxPause")

	// Still hot but inside the cooldown → must NOT re-pause.
	now = base.Add(31*time.Second + 900*time.Millisecond)
	c.evaluate(600 * time.Millisecond)
	require.False(t, c.paused.Load())
	require.Equal(t, 1, consumer.pauseCount(), "must not re-pause during the cooldown")

	// First tick at or after the cooldown → re-pause allowed. Under the old
	// MaxPause-long latch the queue would have been unprotected for another 29s.
	now = base.Add(32 * time.Second)
	c.evaluate(600 * time.Millisecond)
	require.True(t, c.paused.Load())
	require.Equal(t, 2, consumer.pauseCount(), "re-pause allowed once the proportional cooldown elapses")
}

// TestBackpressure_StaleSignalResumeArmsCooldown is the A7 regression guard.
//
// The stale-signal fail-open resume used to arm no cooldown at all, so a flapping
// stats endpoint cycled StaleErrorLimit error ticks paused, one tick resumed, then
// re-paused on the very next hot read — a ~75% paused duty cycle with the default
// limit of 3, which is precisely the wedge the controller's comment claimed could
// not happen. That resume is a fail-open, not an observed drain, so it must arm the
// same cooldown the max-pause resume does.
func TestBackpressure_StaleSignalResumeArmsCooldown(t *testing.T) {
	ctx := context.Background()
	reader := &fakeReader{}
	consumer := &fakeConsumer{}
	c := newTestController(reader, consumer)

	base := time.Unix(4000, 0)
	now := base
	c.now = func() time.Time { return now }

	// A hot read pauses the consumer.
	reader.set(600, nil)
	c.tick(ctx)
	require.True(t, c.paused.Load())
	require.Equal(t, 1, consumer.pauseCount())

	// StaleErrorLimit consecutive read errors → fail-open resume.
	readErr := errors.NewProcessingError("queue stats unavailable")
	reader.set(0, readErr)

	for i := 0; i < c.cfg.StaleErrorLimit; i++ {
		now = now.Add(c.cfg.PollInterval)
		c.tick(ctx)
	}

	require.False(t, c.paused.Load(), "the stale signal fails open")
	require.Equal(t, 1, consumer.resumeCount())
	require.NotZero(t, c.failOpenCooldown, "a stale-signal resume must arm a cooldown, not resume bare")

	// A hot read on the very next tick must NOT re-pause. This is the assertion that
	// fails without the fix.
	now = now.Add(c.cfg.PollInterval)
	reader.set(600, nil)
	c.tick(ctx)

	require.False(t, c.paused.Load(), "a hot read on the tick after a fail-open resume must not re-pause")
	require.Equal(t, 1, consumer.pauseCount())

	// Past the cooldown, protection returns.
	now = now.Add(c.failOpenCooldown)
	c.tick(ctx)

	require.True(t, c.paused.Load(), "protection must return once the cooldown elapses")
	require.Equal(t, 2, consumer.pauseCount())
}

// TestBackpressure_CooldownFlooredAtTwicePollInterval pins the other end of the
// clamp: a very short pause still arms at least two poll intervals of cooldown, so
// a fast-flapping signal cannot busy-toggle pause/resume on consecutive ticks.
func TestBackpressure_CooldownFlooredAtTwicePollInterval(t *testing.T) {
	consumer := &fakeConsumer{}
	c := newTestController(&fakeReader{}, consumer)

	base := time.Unix(5000, 0)
	now := base
	c.now = func() time.Time { return now }

	c.pauseStart = base
	c.paused.Store(true)

	// A 4ms pause would yield 1ms of cooldown on the raw formula — less than a
	// single poll interval, i.e. no suppression at all in practice.
	now = base.Add(4 * time.Millisecond)
	c.armFailOpenCooldown()

	require.Equal(t, 2*c.cfg.PollInterval, c.failOpenCooldown,
		"a tiny pause must still arm the anti-busy-toggle floor")
}

// TestBackpressure_CooldownFloorSurvivesAZeroPollInterval is the other end of the
// same clamp: the floor must hold for a config the settings loader never produced.
//
// A hand-built Settings carrying PollInterval == 0 made 2*PollInterval zero, so the
// clamp was a no-op and a short preceding pause armed a near-zero cooldown — the
// anti-busy-toggle property gone, while the method's own docstring claimed it was
// the property worth keeping. The floor now derives from the effective interval, the
// same fallback run and readTimeout already apply.
func TestBackpressure_CooldownFloorSurvivesAZeroPollInterval(t *testing.T) {
	consumer := &fakeConsumer{}
	c := newTestController(&fakeReader{}, consumer)

	// The shape the settings loader cannot produce (it disables the controller for a
	// non-positive interval) but direct construction can.
	c.cfg.PollInterval = 0

	base := time.Unix(6000, 0)
	now := base
	c.now = func() time.Time { return now }

	c.pauseStart = base
	c.paused.Store(true)

	// 4ms of pause is 1ms on the raw formula; with a zero interval the floor could not
	// raise it.
	now = base.Add(4 * time.Millisecond)
	c.armFailOpenCooldown()

	require.Equal(t, 2*defaultKafkaBackpressurePollInterval, c.failOpenCooldown,
		"the floor must fall back to the documented default interval, not collapse to zero")

	// Arm-then-resume is the shipped sequence — armFailOpenCooldown consumes pauseStart
	// and resume then clears the paused flag — so the suppression is exercised as it runs.
	c.resume("fail open for test")
	require.False(t, c.paused.Load())
	require.Equal(t, 0, consumer.pauseCount())

	// One effective poll interval later, still inside the armed cooldown, the signal is
	// hot again. With the collapsed floor the cooldown was 1ms and had already elapsed,
	// so this re-paused on the very next tick.
	now = now.Add(defaultKafkaBackpressurePollInterval)
	c.evaluate(600 * time.Millisecond)

	require.False(t, c.paused.Load(), "a hot read inside the armed cooldown must not re-pause")
	require.Equal(t, 0, consumer.pauseCount())

	// Past the cooldown, protection returns — the floor suppresses, it does not disable.
	now = now.Add(2 * defaultKafkaBackpressurePollInterval)
	c.evaluate(600 * time.Millisecond)

	require.True(t, c.paused.Load(), "protection must return once the floored cooldown elapses")
	require.Equal(t, 1, consumer.pauseCount())
}

// TestBackpressure_PollInterval covers the accessor's two arms directly, including
// the loaded-config case where it must return the configured value unchanged.
func TestBackpressure_PollInterval(t *testing.T) {
	c := newTestController(&fakeReader{}, &fakeConsumer{})

	require.Equal(t, 5*time.Millisecond, c.pollInterval(), "a positive configured interval is used as-is")

	c.cfg.PollInterval = 0
	require.Equal(t, defaultKafkaBackpressurePollInterval, c.pollInterval())

	c.cfg.PollInterval = -time.Second
	require.Equal(t, defaultKafkaBackpressurePollInterval, c.pollInterval())
}

// TestBackpressure_StaleErrorLimit covers the accessor's two arms directly, the way
// TestBackpressure_PollInterval does for the poll cadence.
//
// The read was raw before, so a hand-built config with 0 — which bypasses the loader's
// floor — made the FIRST failed read fail open, because the streak is incremented
// before the comparison. Everything shipped rides out three, so the two differed by
// three-fold in how much transient error the controller tolerates.
func TestBackpressure_StaleErrorLimit(t *testing.T) {
	c := newTestController(&fakeReader{}, &fakeConsumer{})

	require.Equal(t, 3, c.staleErrorLimit(), "a positive configured limit is used as-is")

	c.cfg.StaleErrorLimit = 7
	require.Equal(t, 7, c.staleErrorLimit())

	c.cfg.StaleErrorLimit = 0
	require.Equal(t, defaultKafkaBackpressureStaleErrorLimit, c.staleErrorLimit())

	c.cfg.StaleErrorLimit = -2
	require.Equal(t, defaultKafkaBackpressureStaleErrorLimit, c.staleErrorLimit())
}

// TestBackpressure_ZeroStaleErrorLimitStillRidesOutTwoErrors is the controller-level
// half of the same fix: a paused consumer under a hand-built StaleErrorLimit of 0 must
// behave like the shipped default of 3, not fail open on the first failed read.
//
// Flooring at 1 — the literal remedy that was suggested — would not have changed this:
// the streak is incremented before the comparison, so 1 >= 1 fires on the first error
// exactly as 1 >= 0 did. Falling back to the documented default is what closes it.
func TestBackpressure_ZeroStaleErrorLimitStillRidesOutTwoErrors(t *testing.T) {
	initPrometheusMetrics()

	cfg := testBackpressureConfig()
	cfg.StaleErrorLimit = 0

	reader := &fakeReader{}
	consumer := &fakeConsumer{}
	c := newKafkaBackpressureController(ulogger.TestLogger{}, cfg, 0, reader, consumer)

	ctx := context.Background()

	// A hot read pauses the consumer, so there is a pause to fail open from.
	reader.set(600, nil)
	c.tick(ctx)
	require.True(t, c.paused.Load())

	reader.set(0, errors.NewProcessingError("queue stats unavailable"))

	c.tick(ctx)
	require.Equal(t, 0, consumer.resumeCount(), "one transient error must not fail open")
	require.True(t, c.paused.Load())

	c.tick(ctx)
	require.Equal(t, 0, consumer.resumeCount(), "nor must two")
	require.True(t, c.paused.Load())

	c.tick(ctx)
	require.Equal(t, 1, consumer.resumeCount(), "the third consecutive error fails open, as the shipped default does")
	require.False(t, c.paused.Load())
}

// TestBackpressure_MaxPauseCooldownClearedByDrain verifies a genuine drain to
// the resume watermark clears the cooldown latch immediately, re-arming normal
// pause behaviour without waiting out the full cooldown.
func TestBackpressure_MaxPauseCooldownClearedByDrain(t *testing.T) {
	consumer := &fakeConsumer{}
	c := newTestController(&fakeReader{}, consumer)

	base := time.Unix(3000, 0)
	now := base
	c.now = func() time.Time { return now }

	c.evaluate(600 * time.Millisecond)
	require.True(t, c.paused.Load())

	now = base.Add(31 * time.Second)
	c.evaluate(600 * time.Millisecond)
	require.False(t, c.paused.Load())
	require.NotZero(t, c.failOpenCooldown, "precondition: a cooldown is armed")

	// A genuine drain to the low watermark clears the latch. The timestamp is kept
	// strictly INSIDE the armed cooldown, so this proves the drain cleared it rather
	// than the cooldown having simply elapsed.
	now = base.Add(31*time.Second + 100*time.Millisecond)
	c.evaluate(50 * time.Millisecond)
	require.False(t, c.paused.Load())
	require.Zero(t, c.failOpenCooldown, "a genuine drain clears the cooldown early")

	// Immediately hot again → pause allowed (latch cleared by the drain).
	c.evaluate(600 * time.Millisecond)
	require.True(t, c.paused.Load(), "a drain clears the cooldown so a later spike can pause again")
}

// TestBackpressure_FailOpenOnStaleSignal verifies that after StaleErrorLimit
// consecutive read errors while paused the controller resumes, and that a
// subsequent good read resets the error streak.
func TestBackpressure_FailOpenOnStaleSignal(t *testing.T) {
	reader := &fakeReader{}
	consumer := &fakeConsumer{}
	c := newTestController(reader, consumer)

	ctx := context.Background()

	// A hot read pauses the consumer.
	reader.set(600, nil)
	c.tick(ctx)
	require.True(t, c.paused.Load())
	require.Equal(t, 1, consumer.pauseCount())

	// Two errors: below the limit, stay paused.
	readErr := errors.NewProcessingError("queue stats unavailable")
	reader.set(0, readErr)
	c.tick(ctx)
	c.tick(ctx)
	require.Equal(t, 0, consumer.resumeCount())
	require.True(t, c.paused.Load())

	// Third consecutive error hits the limit: fail-open resume.
	c.tick(ctx)
	require.Equal(t, 1, consumer.resumeCount())
	require.False(t, c.paused.Load())

	// A good read resets the error streak.
	reader.set(50, nil)
	c.tick(ctx)
	require.Equal(t, 0, c.consecutiveErrors)
}

// TestBackpressure_FailOpenResetsErrorStreak verifies that the fail-open resume
// itself clears the consecutive-error streak (and the read-errors gauge with it),
// so it does not climb without bound while reads keep failing.
func TestBackpressure_FailOpenResetsErrorStreak(t *testing.T) {
	reader := &fakeReader{}
	consumer := &fakeConsumer{}
	c := newTestController(reader, consumer)

	ctx := context.Background()

	// A hot read pauses the consumer.
	reader.set(600, nil)
	c.tick(ctx)
	require.True(t, c.paused.Load())

	// StaleErrorLimit consecutive errors trip the fail-open resume.
	reader.set(0, errors.NewProcessingError("queue stats unavailable"))
	for i := 0; i < c.cfg.StaleErrorLimit; i++ {
		c.tick(ctx)
	}
	require.Equal(t, 1, consumer.resumeCount())
	require.False(t, c.paused.Load())

	// The streak is cleared by the resume itself, not only by a later good read.
	require.Equal(t, 0, c.consecutiveErrors)

	// A further failed read starts a fresh streak rather than continuing to climb.
	c.tick(ctx)
	require.Equal(t, 1, c.consecutiveErrors)
}

// TestBackpressure_RunZeroPollIntervalDoesNotPanic verifies the run loop clamps a
// non-positive poll interval instead of panicking in time.NewTicker. The settings
// loader disables the controller in that case, but a hand-built Settings — as the
// repo's own tests use — can still reach run().
func TestBackpressure_RunZeroPollIntervalDoesNotPanic(t *testing.T) {
	initPrometheusMetrics()

	cfg := testBackpressureConfig()
	cfg.PollInterval = 0

	c := newKafkaBackpressureController(ulogger.TestLogger{}, cfg, 0, &fakeReader{}, &fakeConsumer{})

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // the run loop returns on the already-cancelled context after the ticker is built

	require.NotPanics(t, func() { c.run(ctx) })
}

// deadlineRecordingReader records the deadline of the context each read is handed,
// so the per-poll bound tick actually applies is observable rather than inferred.
// It records the time REMAINING at the moment of the read rather than the absolute
// deadline, so the assertion is exact instead of racing the scheduler.
type deadlineRecordingReader struct {
	mu        sync.Mutex
	remaining time.Duration
	hasDDL    bool
	calls     int

	ageMillis int64
}

func (r *deadlineRecordingReader) GetBlockAssemblyQueueStats(ctx context.Context) (blockassembly.QueueStats, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.calls++

	var deadline time.Time

	deadline, r.hasDDL = ctx.Deadline()
	r.remaining = time.Until(deadline)

	return blockassembly.QueueStats{HeadAge: time.Duration(r.ageMillis) * time.Millisecond}, nil
}

// TestBackpressure_ZeroReadTimeoutStillReads covers the missing lower bound on
// ReadTimeout. PollInterval is clamped in run(), but ReadTimeout was passed to
// context.WithTimeout verbatim: a zero deadline has already expired when the read
// starts, so EVERY read fails and the controller silently never pauses anything —
// the failure mode the feature exists to prevent, with no signal that it is off.
// The settings loader disables the controller on a non-positive value, but a
// hand-built Settings (as the repo's own tests use) still reaches tick.
func TestBackpressure_ZeroReadTimeoutStillReads(t *testing.T) {
	initPrometheusMetrics()

	cfg := testBackpressureConfig()
	cfg.ReadTimeout = 0

	reader := &deadlineRecordingReader{ageMillis: 600}
	consumer := &fakeConsumer{}

	c := newKafkaBackpressureController(ulogger.TestLogger{}, cfg, 0, reader, consumer)

	c.tick(context.Background())

	require.Equal(t, 1, reader.calls, "the read was attempted")
	require.True(t, reader.hasDDL, "the read is still bounded by a deadline")
	require.Positive(t, reader.remaining, "a zero configured timeout must not hand the read an already-expired deadline")
	require.LessOrEqual(t, reader.remaining, defaultKafkaBackpressureReadTimeout,
		"the fallback deadline is the documented default, not an unbounded read")

	require.Equal(t, 0, c.consecutiveErrors, "the read succeeded rather than failing on an expired context")
	require.True(t, c.paused.Load(), "a hot queue must still pause; a zero read timeout silently disabled that")
	require.Equal(t, 1, consumer.pauseCount())
}

// TestBackpressure_DarkSignalWarnsOnceWhileRunning covers the other half of the
// error-streak behaviour. While the consumer is RUNNING there is no pause to fail
// open from, so the streak keeps climbing — that is deliberate (it is the "how long
// has the signal been dark" reading) and is asserted here so it cannot be
// "corrected" into a reset that loses the measurement. What was missing is
// visibility: a dark signal was only ever reported at Debugf. Exactly one warning
// per dark stretch, re-armed by a good read.
func TestBackpressure_DarkSignalWarnsOnceWhileRunning(t *testing.T) {
	initPrometheusMetrics()

	logger := &capturingLogger{}
	reader := &fakeReader{}
	consumer := &fakeConsumer{}

	c := newKafkaBackpressureController(logger, testBackpressureConfig(), 0, reader, consumer)

	ctx := context.Background()
	const darkSignalWarning = "queue-stats signal dark after"

	ticks := c.cfg.StaleErrorLimit + 3

	reader.set(0, errors.NewProcessingError("queue stats unavailable"))

	for i := 0; i < ticks; i++ {
		c.tick(ctx)
	}

	require.False(t, c.paused.Load(), "precondition: the consumer was never paused, so the fail-open arm never runs")
	require.Equal(t, 0, consumer.pauseCount())
	require.Equal(t, 0, consumer.resumeCount())

	require.Equal(t, ticks, c.consecutiveErrors,
		"with the consumer running the streak is meant to climb — it is the dark-signal duration, and only a good read clears it")
	require.Equal(t, float64(ticks), testutil.ToFloat64(prometheusKafkaBackpressureReadErrors))

	require.Equal(t, 1, strings.Count(logger.joined(), darkSignalWarning),
		"a dark signal must be visible above Debugf, and exactly once — not at the poll cadence")

	// A good read clears the streak and re-arms the warning.
	reader.set(50, nil)
	c.tick(ctx)
	require.Equal(t, 0, c.consecutiveErrors)

	reader.set(0, errors.NewProcessingError("queue stats unavailable"))

	for i := 0; i < c.cfg.StaleErrorLimit; i++ {
		c.tick(ctx)
	}

	require.Equal(t, 2, strings.Count(logger.joined(), darkSignalWarning),
		"a fresh dark stretch after the signal came back warns again")
}

// TestBackpressure_DisabledOrNilClient verifies startKafkaBackpressure is a safe
// no-op when disabled or when a required client is nil.
func TestBackpressure_DisabledOrNilClient(t *testing.T) {
	initPrometheusMetrics()

	logger := ulogger.TestLogger{}
	ctx := context.Background()

	t.Run("disabled", func(t *testing.T) {
		tSettings := settings.NewSettings()
		tSettings.Validator.KafkaBackpressure.Enabled = false

		v := &Server{logger: logger, settings: tSettings}
		require.NotPanics(t, func() { v.startKafkaBackpressure(ctx) })
	})

	t.Run("enabled but nil clients", func(t *testing.T) {
		tSettings := settings.NewSettings()
		tSettings.Validator.KafkaBackpressure.Enabled = true

		v := &Server{logger: logger, settings: tSettings}
		require.NotPanics(t, func() { v.startKafkaBackpressure(ctx) })
	})

	t.Run("disabled with non-nil clients starts no goroutine", func(t *testing.T) {
		tSettings := settings.NewSettings()
		tSettings.Validator.KafkaBackpressure.Enabled = false

		// Both clients are non-nil so this proves the disabled-branch short-circuit,
		// not merely the nil guard. The mock has no expectations: any queue-stats
		// read (which is the only thing that could precede a pause/resume) would be
		// recorded, so asserting zero calls proves no controller goroutine ran.
		baMock := blockassembly.NewMock()

		consumer := newInMemoryConsumer(t, "mvp-disabled")
		defer func() { _ = consumer.Close() }()

		v := &Server{
			logger:              logger,
			settings:            tSettings,
			consumerClient:      consumer,
			blockAssemblyClient: baMock,
		}

		require.NotPanics(t, func() { v.startKafkaBackpressure(ctx) })
		require.Never(t, func() bool { return len(baMock.Calls) > 0 }, 100*time.Millisecond, 20*time.Millisecond,
			"disabled controller must not read queue stats or pause/resume")
	})
}

// newInMemoryConsumer builds a real KafkaConsumerGroup backed by the in-memory
// broker on a unique topic, so tests exercise the actual PauseAll/ResumeAll path
// rather than a hand-rolled double.
func newInMemoryConsumer(t *testing.T, topic string) *kafka.KafkaConsumerGroup {
	t.Helper()

	kafkaURL, err := url.Parse("memory://localhost/" + topic)
	require.NoError(t, err)

	consumer, err := kafka.NewKafkaConsumerGroupFromURL(ulogger.TestLogger{}, kafkaURL, topic+"-group", true, nil)
	require.NoError(t, err)

	return consumer
}

// TestBackpressure_InMemoryKafkaRealPauseResume drives the controller against a
// real in-memory KafkaConsumerGroup and proves that PauseAll actually stops
// message delivery to the handler and ResumeAll restarts it — i.e. the real
// consumer pause/resume path is exercised, not just a fake.
func TestBackpressure_InMemoryKafkaRealPauseResume(t *testing.T) {
	initPrometheusMetrics()

	const topic = "mvp-real-pause-resume"
	broker := inmemorykafka.GetSharedBroker()
	broker.DropTopic(topic)

	consumer := newInMemoryConsumer(t, topic)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() {
		cancel()
		_ = consumer.Close()
		broker.DropTopic(topic)
	})

	var processed atomic.Int64
	consumer.Start(ctx, func(*kafka.KafkaMessage) error {
		processed.Add(1)
		return nil
	}, kafka.WithLogErrorAndMoveOn())

	require.Eventually(t, func() bool { return broker.HasConsumer(topic) }, 2*time.Second, 5*time.Millisecond)

	// Baseline: not paused, messages flow.
	require.NoError(t, broker.Produce(ctx, topic, nil, []byte("m0")))
	require.Eventually(t, func() bool { return processed.Load() == 1 }, 2*time.Second, 5*time.Millisecond)

	reader := &fakeReader{}
	c := newTestController(reader, consumer)

	// Hot read → controller pauses the real consumer.
	reader.set(600, nil)
	c.tick(ctx)
	require.True(t, c.paused.Load())

	// Messages produced while paused must not reach the handler.
	require.NoError(t, broker.Produce(ctx, topic, nil, []byte("m1")))
	require.Never(t, func() bool { return processed.Load() > 1 }, 200*time.Millisecond, 20*time.Millisecond,
		"a paused consumer must not deliver new messages")

	// Cool read → controller resumes; the backlog now flows.
	reader.set(50, nil)
	c.tick(ctx)
	require.False(t, c.paused.Load())
	require.Eventually(t, func() bool { return processed.Load() == 2 }, 2*time.Second, 5*time.Millisecond)
}

// TestBackpressure_InMemoryKafkaInFlightAndResumeByAge proves the documented
// in-flight semantics against a real in-memory consumer: a record already being
// processed when PauseAll fires still completes, and — crucially — the resume is
// driven by the observed queue-head age falling to the low watermark, never by
// the mere fact that the controller paused ("paused" is not treated as
// "drained").
func TestBackpressure_InMemoryKafkaInFlightAndResumeByAge(t *testing.T) {
	initPrometheusMetrics()

	const topic = "mvp-inflight-resume-by-age"
	broker := inmemorykafka.GetSharedBroker()
	broker.DropTopic(topic)

	consumer := newInMemoryConsumer(t, topic)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() {
		cancel()
		_ = consumer.Close()
		broker.DropTopic(topic)
	})

	var processed atomic.Int64
	enteredFirst := make(chan struct{})
	releaseFirst := make(chan struct{})
	var firstOnce sync.Once

	consumer.Start(ctx, func(*kafka.KafkaMessage) error {
		// Hold only the first record in-flight until the test releases it.
		firstOnce.Do(func() {
			close(enteredFirst)
			<-releaseFirst
		})
		processed.Add(1)
		return nil
	}, kafka.WithLogErrorAndMoveOn())

	require.Eventually(t, func() bool { return broker.HasConsumer(topic) }, 2*time.Second, 5*time.Millisecond)

	// Produce the first record and wait until it is actually in the handler.
	require.NoError(t, broker.Produce(ctx, topic, nil, []byte("inflight")))
	select {
	case <-enteredFirst:
	case <-time.After(2 * time.Second):
		t.Fatal("first record never reached the handler")
	}

	reader := &fakeReader{}
	c := newTestController(reader, consumer)

	// Pause while the first record is still in-flight.
	reader.set(600, nil)
	c.tick(ctx)
	require.True(t, c.paused.Load())

	// The in-flight record completes despite the pause.
	close(releaseFirst)
	require.Eventually(t, func() bool { return processed.Load() == 1 }, 2*time.Second, 5*time.Millisecond,
		"an already-fetched record must finish processing even after PauseAll")

	// A second record produced while paused must not be delivered.
	require.NoError(t, broker.Produce(ctx, topic, nil, []byte("backlog")))

	// Age stays hot (between the watermarks) across several ticks: the controller
	// must NOT resume just because it paused — resume is age-driven.
	for i := 0; i < 5; i++ {
		reader.set(400, nil)
		c.tick(ctx)
	}
	require.True(t, c.paused.Load(), "controller must not treat 'paused' as 'drained'")
	require.Equal(t, int64(1), processed.Load(), "no new delivery while paused")

	// Age falls to the low watermark → resume, and the backlog flows.
	reader.set(50, nil)
	c.tick(ctx)
	require.False(t, c.paused.Load())
	require.Eventually(t, func() bool { return processed.Load() == 2 }, 2*time.Second, 5*time.Millisecond)
}

// TestBackpressure_ShutdownResumes drives the real run loop and verifies that a
// context cancel while paused triggers a final resume, so a restart never
// inherits a paused consumer. Exercised under -race for the goroutine + shared
// paused flag.
func TestBackpressure_ShutdownResumes(t *testing.T) {
	reader := &fakeReader{}
	reader.set(600, nil) // permanently hot so the controller pauses

	consumer := &fakeConsumer{}
	c := newTestController(reader, consumer)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		c.run(ctx)
		close(done)
	}()

	require.Eventually(t, c.paused.Load, 2*time.Second, 5*time.Millisecond, "controller should pause while hot")

	cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("run did not return after cancel")
	}

	require.False(t, c.paused.Load(), "consumer must be resumed on shutdown")
	require.GreaterOrEqual(t, consumer.resumeCount(), 1)
}

// Age-only control is blind in exactly the regime the hard shed occupies: a burst
// whose arrival rate exceeds the drain rate pins the queue at its cap while each
// batch still waits only until the next drain pass, so the head age stays an
// order of magnitude below the pause watermark while every ingest call sheds.
// Kafka's durable log is the thing that should absorb that, and without a fill
// predicate it never gets used.
func TestBackpressure_PausesOnQueueFillWithYoungHead(t *testing.T) {
	ctx := context.Background()
	reader := &fakeReader{}
	consumer := &fakeConsumer{}
	c := newFillController(reader, consumer, 90)

	// 95% full, head age 10ms against a 500ms pause watermark.
	reader.setFill(950, 1000, 10)
	c.tick(ctx)

	require.Equal(t, 1, consumer.pauseCount(), "a queue pinned at its cap must pause even with a young head")
	require.True(t, c.paused.Load())

	// And it does not flap: a second identical read changes nothing.
	c.tick(ctx)
	require.Equal(t, 1, consumer.pauseCount())
}

// The property that makes the fill predicate safe to ship enabled: with the
// default blockassembly_maxQueueItems=0 the producer reports no cap, there is no
// denominator, and the controller must behave exactly as it did before.
func TestBackpressure_FillPredicateInertWhenQueueUnbounded(t *testing.T) {
	ctx := context.Background()
	reader := &fakeReader{}
	consumer := &fakeConsumer{}
	c := newFillController(reader, consumer, 90)

	reader.setFill(10_000_000, 0, 10)
	c.tick(ctx)

	require.Equal(t, 0, consumer.pauseCount(), "no reported cap means no fill signal, whatever the depth")
	require.False(t, c.paused.Load())
}

// Resuming takes BOTH predicates. Without that, a fill-triggered pause resumes on
// the very next tick — the head is young by construction in this regime, which is
// why the fill predicate exists — and the pause achieves nothing.
func TestBackpressure_FillResumeRequiresBothAgeAndFill(t *testing.T) {
	ctx := context.Background()
	reader := &fakeReader{}
	consumer := &fakeConsumer{}
	c := newFillController(reader, consumer, 90)

	reader.setFill(950, 1000, 10)
	c.tick(ctx)
	require.Equal(t, 1, consumer.pauseCount())

	// Age is already at the resume watermark, but the queue is still nearly full.
	reader.setFill(900, 1000, 10)
	c.tick(ctx)
	require.Equal(t, 0, consumer.resumeCount(), "a young head alone must not resume a fill-triggered pause")
	require.True(t, c.paused.Load())

	// Fill falls to half the pause threshold (450 items) and the age is still low.
	reader.setFill(400, 1000, 10)
	c.tick(ctx)
	require.Equal(t, 1, consumer.resumeCount(), "both predicates cool: resume")
	require.False(t, c.paused.Load())
}

// Zero percent is the explicit opt-out and must restore age-only behaviour even on
// a completely full bounded queue.
func TestBackpressure_FillDisabledByZeroPercent(t *testing.T) {
	ctx := context.Background()
	reader := &fakeReader{}
	consumer := &fakeConsumer{}
	c := newFillController(reader, consumer, 0)

	reader.setFill(1000, 1000, 10)
	c.tick(ctx)

	require.Equal(t, 0, consumer.pauseCount(), "the fill predicate is off, and the head is young")
	require.False(t, c.paused.Load())
}

// A fail-open cooldown must survive the fill regime. The cooldown's early-clear
// test used to be age-only, and in the regime the fill predicate exists for the
// head age is young BY CONSTRUCTION — so the very first tick inside the cooldown
// satisfied it, cleared the latch, and the fill predicate re-paused on that same
// tick. That is the busy-toggle the cooldown exists to prevent, reintroduced
// through the new predicate.
func TestBackpressure_FillHotDoesNotClearFailOpenCooldown(t *testing.T) {
	ctx := context.Background()
	reader := &fakeReader{}
	consumer := &fakeConsumer{}
	c := newFillController(reader, consumer, 90)

	base := time.Unix(3000, 0)
	now := base
	c.now = func() time.Time { return now }

	// Pinned at 95% with a 10ms head age: a fill-triggered pause, age nowhere near
	// its 500ms watermark.
	reader.setFill(950, 1000, 10)
	c.tick(ctx)
	require.Equal(t, 1, consumer.pauseCount())
	require.True(t, c.paused.Load())

	// Held hot past MaxPause → max-pause fail-open resume, cooldown armed.
	now = base.Add(31 * time.Second)
	c.tick(ctx)
	require.False(t, c.paused.Load())
	require.Equal(t, 1, consumer.resumeCount())
	require.Equal(t, time.Second, c.failOpenCooldown, "31s/4 capped by MaxFailOpenCooldown")

	// Inside the cooldown, still hot by fill, head still young. The age is at or
	// below the resume watermark, so an age-only early clear would fire here.
	now = base.Add(31*time.Second + 100*time.Millisecond)
	c.tick(ctx)
	require.Equal(t, 1, consumer.pauseCount(),
		"a young head must not clear the cooldown while the queue is still hot by fill")
	require.False(t, c.failOpenResumeAt.IsZero(), "the latch must still be armed")

	// Once the cooldown elapses, re-pausing on fill is allowed again — the
	// suppression is bounded, not permanent.
	now = base.Add(32 * time.Second)
	c.tick(ctx)
	require.Equal(t, 2, consumer.pauseCount(), "re-pause allowed once the cooldown expires")
}

// The other half of C1's fix: requiring both predicates must not turn the early
// clear into "never clear early". A genuine drain — cool age AND cool fill — still
// releases the latch before the cooldown expires, which is what stops an
// already-recovered node from sitting unprotected for the rest of the window.
func TestBackpressure_GenuineDrainStillClearsFailOpenCooldownEarly(t *testing.T) {
	ctx := context.Background()
	reader := &fakeReader{}
	consumer := &fakeConsumer{}
	c := newFillController(reader, consumer, 90)

	base := time.Unix(4000, 0)
	now := base
	c.now = func() time.Time { return now }

	reader.setFill(950, 1000, 10)
	c.tick(ctx)
	require.Equal(t, 1, consumer.pauseCount())

	now = base.Add(31 * time.Second)
	c.tick(ctx)
	require.False(t, c.paused.Load())
	require.Equal(t, time.Second, c.failOpenCooldown)

	// Well inside the cooldown, but genuinely drained: 400 items is below the 450
	// resume threshold and the head age is below its watermark.
	now = base.Add(31*time.Second + 100*time.Millisecond)
	reader.setFill(400, 1000, 10)
	c.tick(ctx)
	require.True(t, c.failOpenResumeAt.IsZero(), "a genuine drain clears the latch early")
	require.Equal(t, 1, consumer.pauseCount(), "clearing the latch is not itself a pause")

	// With the latch cleared, protection is back immediately rather than at cooldown
	// expiry: the next hot read pauses.
	reader.setFill(950, 1000, 10)
	c.tick(ctx)
	require.Equal(t, 2, consumer.pauseCount(), "protection is restored as soon as the latch cleared")
}

// fillThresholds must always leave a hysteresis gap. The pause threshold is
// floored at 1 item so a percentage that truncates to 0 cannot pause an empty
// queue; the resume threshold is not floored, because at a pause threshold of 1
// item the only value that leaves a gap is 0 — drain to empty. Flooring resume at 1
// too would make a one-item pause resumable at one item.
func TestBackpressure_FillThresholdsAlwaysLeaveAHysteresisGap(t *testing.T) {
	cases := []struct {
		name                  string
		maxItems              int64
		percent               int
		wantPause, wantResume int64
	}{
		{"unbounded queue is inert", 0, 90, 0, 0},
		{"zero percent is inert", 1000, 0, 0, 0},
		{"ordinary sizing", 1000, 90, 900, 450},
		{"percentage truncates to zero items", 64, 1, 1, 0},
		{"tiny cap", 2, 50, 1, 0},
		{"full cap", 1000, 100, 1000, 500},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newFillController(&fakeReader{}, &fakeConsumer{}, tc.percent)
			c.queueMaxItems = tc.maxItems

			pause, resume := c.fillThresholds()
			require.Equal(t, tc.wantPause, pause)
			require.Equal(t, tc.wantResume, resume)

			if pause > 0 {
				require.Less(t, resume, pause, "pause and resume must never coincide, or there is no hysteresis")
			}
		})
	}
}

// The degenerate sizing end to end: with a pause threshold of one item, a single
// queued item pauses and the queue must drain to empty before fill reads cool.
func TestBackpressure_OneItemPauseThresholdRequiresDrainToEmpty(t *testing.T) {
	ctx := context.Background()
	reader := &fakeReader{}
	consumer := &fakeConsumer{}
	c := newFillController(reader, consumer, 1)

	// 64 x 1% truncates to 0 items, floored to a pause threshold of 1.
	reader.setFill(1, 64, 10)
	c.tick(ctx)
	require.Equal(t, 1, consumer.pauseCount(), "one item is at the floored pause threshold")

	// Still one item: must NOT resume, or the pause was pointless.
	c.tick(ctx)
	require.Equal(t, 0, consumer.resumeCount(), "pause and resume must not coincide at one item")
	require.True(t, c.paused.Load())

	// Drained to empty → resumes.
	reader.setFill(0, 64, 0)
	c.tick(ctx)
	require.Equal(t, 1, consumer.resumeCount(), "an empty queue is cool by fill")
	require.False(t, c.paused.Load())
}

// The ingest queue reads near empty while the in-memory limit is the bound that is full: nothing
// is admitted, so nothing queues and the head age is 0. Without a held predicate the controller
// has no signal and Kafka transactions are validated, written and dropped one by one.
func TestBackpressure_PausesWhenInMemoryLimitIsFillingAndQueueIsEmpty(t *testing.T) {
	ctx := context.Background()
	reader := &fakeReader{}
	consumer := &fakeConsumer{}
	c := newFillController(reader, consumer, 90)

	reader.setHeld(950, 1000, 0)
	c.tick(ctx)

	require.Equal(t, 1, consumer.pauseCount(), "a node near its in-memory limit must pause Kafka consumption")
	require.True(t, c.paused.Load())

	c.tick(ctx)
	require.Equal(t, 1, consumer.pauseCount(), "and it does not flap")
}

func TestBackpressure_HeldOnlyPauseOutlastsMaxPauseAndReportsItsDuration(t *testing.T) {
	ctx := context.Background()
	reader := &fakeReader{}
	consumer := &fakeConsumer{}
	c := newFillController(reader, consumer, 90)

	base := time.Unix(5000, 0)
	now := base
	c.now = func() time.Time { return now }

	reader.setHeld(950, 1000, 0)
	c.tick(ctx)
	require.True(t, c.paused.Load())

	now = base.Add(31 * time.Second)
	c.tick(ctx)

	require.True(t, c.paused.Load(), "a held-only pause is exempt from MaxPause")
	require.Equal(t, 0, consumer.resumeCount())
	require.Equal(t, 31.0, testutil.ToFloat64(prometheusKafkaBackpressurePauseSeconds.WithLabelValues("held")), "the gauge reports the elapsed pause under the held cause")

	now = base.Add(10 * time.Minute)
	c.tick(ctx)

	require.True(t, c.paused.Load())
	require.Equal(t, 600.0, testutil.ToFloat64(prometheusKafkaBackpressurePauseSeconds.WithLabelValues("held")), "there is no cap, so the gauge keeps growing")

	reader.setHeld(400, 1000, 0)
	c.tick(ctx)

	require.False(t, c.paused.Load())
	require.Equal(t, 0.0, testutil.ToFloat64(prometheusKafkaBackpressurePauseSeconds.WithLabelValues("held")), "the gauge returns to 0 on resume")
}

func TestBackpressure_HeldOnlyPauseFailsOpenAtTheTopicRetention(t *testing.T) {
	ctx := context.Background()
	reader := &fakeReader{}
	consumer := &fakeConsumer{}
	c := newFillController(reader, consumer, 90)
	c.heldMaxPause = 10 * time.Minute

	base := time.Unix(5000, 0)
	now := base
	c.now = func() time.Time { return now }

	reader.setHeld(950, 1000, 0)
	c.tick(ctx)
	require.True(t, c.paused.Load())

	now = base.Add(10*time.Minute - time.Second)
	c.tick(ctx)

	require.True(t, c.paused.Load(), "a held-only pause holds until the topic retention")
	require.Equal(t, 0, consumer.resumeCount())

	now = base.Add(10 * time.Minute)
	c.tick(ctx)

	require.False(t, c.paused.Load(), "at the topic retention the broker has dropped the backlog, so the pause ends")
	require.Equal(t, 1, consumer.resumeCount())
	require.False(t, c.failOpenResumeAt.IsZero(), "the forced resume arms the cooldown so the next tick does not re-pause")
}

func TestKafkaTopicRetention(t *testing.T) {
	tSettings := settings.NewSettings()
	v := &Server{settings: tSettings}

	tSettings.Kafka.ValidatorTxsConfig = nil
	require.Equal(t, 10*time.Minute, v.kafkaTopicRetention(), "no topic URL uses the producer default")
	require.Equal(t, 10*time.Minute, (&Server{}).kafkaTopicRetention(), "no settings use it too")

	for raw, want := range map[string]time.Duration{
		"kafka://localhost:9092/txs?partitions=1":                 10 * time.Minute,
		"kafka://localhost:9092/txs?partitions=1&retention=60000": time.Minute,
		"kafka://localhost:9092/txs?retention=abc":                0,
		"kafka://localhost:9092/txs?retention=-5":                 0,
	} {
		u, err := url.Parse(raw)
		require.NoError(t, err)

		tSettings.Kafka.ValidatorTxsConfig = u
		require.Equal(t, want, v.kafkaTopicRetention(), raw)
	}
}

func TestBackpressure_HeldPredicateInertWithoutALimit(t *testing.T) {
	ctx := context.Background()
	reader := &fakeReader{}
	consumer := &fakeConsumer{}
	c := newFillController(reader, consumer, 90)

	reader.setHeld(10_000_000, 0, 0)
	c.tick(ctx)

	require.Equal(t, 0, consumer.pauseCount(), "no reported limit means no held signal, so the default behaves as before")
}

func TestBackpressure_HeldPredicateOffAtZeroPercent(t *testing.T) {
	ctx := context.Background()
	reader := &fakeReader{}
	consumer := &fakeConsumer{}
	c := newFillController(reader, consumer, 0)

	reader.setHeld(1000, 1000, 0)
	c.tick(ctx)

	require.Equal(t, 0, consumer.pauseCount(), "zero percent opts out of both fill predicates")
}

func TestBackpressure_HeldResumeNeedsTheHeldCountToFall(t *testing.T) {
	ctx := context.Background()
	reader := &fakeReader{}
	consumer := &fakeConsumer{}
	c := newFillController(reader, consumer, 90)

	reader.setHeld(950, 1000, 0)
	c.tick(ctx)
	require.Equal(t, 1, consumer.pauseCount())

	reader.setHeld(900, 1000, 0)
	c.tick(ctx)
	require.Equal(t, 0, consumer.resumeCount(), "a young head and an empty queue alone must not resume while the node is still held full")
	require.True(t, c.paused.Load())

	reader.setHeld(400, 1000, 0)
	c.tick(ctx)
	require.Equal(t, 1, consumer.resumeCount(), "a block cleared the subtrees and the held count fell to half the pause threshold")
	require.False(t, c.paused.Load())
}

func TestBackpressure_HeldAndQueueFillBothMustCoolToResume(t *testing.T) {
	ctx := context.Background()
	reader := &fakeReader{}
	consumer := &fakeConsumer{}
	c := newFillController(reader, consumer, 90)

	reader.setFill(950, 1000, 10)
	c.tick(ctx)
	require.Equal(t, 1, consumer.pauseCount())

	reader.mu.Lock()
	reader.count = 0
	reader.heldCount = 900
	reader.maxHeld = 1000
	reader.mu.Unlock()

	c.tick(ctx)
	require.Equal(t, 0, consumer.resumeCount(), "the queue cooled but the held count has not")

	reader.mu.Lock()
	reader.heldCount = 100
	reader.mu.Unlock()

	c.tick(ctx)
	require.Equal(t, 1, consumer.resumeCount())
}

func TestBackpressure_HeldSmallLimitPausesAtTwoAndResumesAtOne(t *testing.T) {
	ctx := context.Background()
	reader := &fakeReader{}
	consumer := &fakeConsumer{}
	c := newFillController(reader, consumer, 90)

	c.maxHeld = 2
	pause, resume := c.heldThresholds()
	require.Equal(t, int64(2), pause, "the pause threshold is at least 2 at a tiny limit")
	require.Equal(t, int64(1), resume, "the resume count is one below it, so it is reachable with the coinbase placeholder held")

	reader.setHeld(1, 2, 0)
	c.tick(ctx)
	require.Equal(t, 0, consumer.pauseCount(), "the placeholder alone is not a pause")

	reader.setHeld(2, 2, 0)
	c.tick(ctx)
	require.Equal(t, 1, consumer.pauseCount())
	require.True(t, c.paused.Load())

	reader.setHeld(1, 2, 0)
	c.tick(ctx)
	require.Equal(t, 1, consumer.resumeCount(), "the held count fell below the pause threshold")
	require.False(t, c.paused.Load())
}

func TestBackpressure_HeldResumesOnlyOnceTheCountReachesTheResumeBand(t *testing.T) {
	ctx := context.Background()
	reader := &fakeReader{}
	consumer := &fakeConsumer{}
	c := newFillController(reader, consumer, 90)

	c.maxHeld = 1000
	pause, resume := c.heldThresholds()
	require.Equal(t, int64(900), pause)
	require.Equal(t, int64(800), resume)

	reader.setHeld(900, 1000, 0)
	c.tick(ctx)
	require.Equal(t, 1, consumer.pauseCount(), "the held count at the pause threshold pauses")

	reader.setHeld(899, 1000, 0)
	c.tick(ctx)
	require.Equal(t, 0, consumer.resumeCount(), "one below the pause threshold is inside the band, so a small block does not resume")

	reader.setHeld(801, 1000, 0)
	c.tick(ctx)
	require.Equal(t, 0, consumer.resumeCount(), "one above the resume threshold is still inside the band")

	reader.setHeld(800, 1000, 0)
	c.tick(ctx)
	require.Equal(t, 1, consumer.resumeCount(), "the held count at the resume threshold resumes")
	require.False(t, c.paused.Load())
}

func TestBackpressure_HeldResumeThresholdStaysBelowPauseAndAboveZero(t *testing.T) {
	c := newFillController(&fakeReader{}, &fakeConsumer{}, 90)

	c.cfg.ResumeHeldPercent = 100
	c.maxHeld = 1000
	pause, resume := c.heldThresholds()
	require.Equal(t, int64(900), pause)
	require.Equal(t, int64(899), resume, "a resume percentage at or above the pause percentage still leaves a gap")

	c.cfg.ResumeHeldPercent = 0
	_, resume = c.heldThresholds()
	require.Equal(t, int64(1), resume, "the coinbase placeholder keeps the held count at 1 or more, so 0 would never be reached")
}

func TestBackpressure_HeldPauseLogsTheHeldNumbers(t *testing.T) {
	ctx := context.Background()
	reader := &fakeReader{}
	consumer := &fakeConsumer{}
	logger := &capturingLogger{}

	initPrometheusMetrics()

	cfg := testBackpressureConfig()
	cfg.PauseQueueFillPercent = 90
	c := newKafkaBackpressureController(logger, cfg, 0, reader, consumer)

	reader.setHeld(950, 1000, 0)
	c.tick(ctx)

	require.Equal(t, 1, consumer.pauseCount())
	require.Contains(t, logger.joined(), "held 950/1000 >= 900 transactions", "a pause caused by the held count names the held numbers")
	require.NotContains(t, logger.joined(), "queue fill 0/0 >= ", "and not queue-fill numbers that did not fire")
}

func TestBackpressure_HeldAndAgeBothHotNamesTheAge(t *testing.T) {
	ctx := context.Background()
	reader := &fakeReader{}
	consumer := &fakeConsumer{}
	logger := &capturingLogger{}

	initPrometheusMetrics()

	cfg := testBackpressureConfig()
	cfg.PauseQueueFillPercent = 90
	c := newKafkaBackpressureController(logger, cfg, 0, reader, consumer)

	reader.setHeld(950, 1000, 600)
	c.tick(ctx)

	require.Equal(t, 1, consumer.pauseCount())
	require.Contains(t, logger.joined(), "queue-head age 600ms >= pause watermark 500ms", "age fired, so the log names the age")
	require.NotContains(t, logger.joined(), "still below pause watermark", "and does not claim the age is below its watermark")
}

func TestBackpressure_HeldPauseIsExemptFromMaxPause(t *testing.T) {
	ctx := context.Background()
	reader := &fakeReader{}
	consumer := &fakeConsumer{}
	c := newFillController(reader, consumer, 90)

	base := time.Unix(1000, 0)
	now := base
	c.now = func() time.Time { return now }

	reader.setHeld(950, 1000, 0)
	c.tick(ctx)
	require.Equal(t, 1, consumer.pauseCount())

	now = base.Add(31 * time.Second)
	c.tick(ctx)
	require.Equal(t, 0, consumer.resumeCount(), "the held count clears only on a block, so resuming at the cap only drops every transaction")
	require.True(t, c.paused.Load())

	now = base.Add(10 * time.Minute)
	c.tick(ctx)
	require.True(t, c.paused.Load(), "and it holds for as long as the held count does")

	reader.setHeld(100, 1000, 0)
	c.tick(ctx)
	require.Equal(t, 1, consumer.resumeCount(), "a block connected and the held count fell")
}

func TestBackpressure_HeldAndAgeHotStillFailsOpenAtMaxPause(t *testing.T) {
	ctx := context.Background()
	reader := &fakeReader{}
	consumer := &fakeConsumer{}
	c := newFillController(reader, consumer, 90)

	base := time.Unix(1000, 0)
	now := base
	c.now = func() time.Time { return now }

	reader.setHeld(950, 1000, 600)
	c.tick(ctx)
	require.Equal(t, 1, consumer.pauseCount())

	now = base.Add(31 * time.Second)
	c.tick(ctx)
	require.Equal(t, 1, consumer.resumeCount(), "an age-hot pause keeps the cap even while the held count is also hot")
	require.False(t, c.paused.Load())
}

func TestBackpressure_HeldAndQueueFillHotStillFailsOpenAtMaxPause(t *testing.T) {
	ctx := context.Background()
	reader := &fakeReader{}
	consumer := &fakeConsumer{}
	c := newFillController(reader, consumer, 90)

	base := time.Unix(1000, 0)
	now := base
	c.now = func() time.Time { return now }

	reader.setFill(950, 1000, 10)
	reader.mu.Lock()
	reader.heldCount = 950
	reader.maxHeld = 1000
	reader.mu.Unlock()
	c.tick(ctx)
	require.Equal(t, 1, consumer.pauseCount())

	now = base.Add(31 * time.Second)
	c.tick(ctx)
	require.Equal(t, 1, consumer.resumeCount(), "a queue-fill-hot pause keeps the cap even while the held count is also hot")
}

func TestBackpressure_HeldThresholdsDoNotOverflowAtAnUnlimitedLimit(t *testing.T) {
	c := newFillController(&fakeReader{}, &fakeConsumer{}, 90)
	c.maxHeld = math.MaxInt64

	pause, resume := c.heldThresholds()

	require.Greater(t, pause, int64(8_000_000_000_000_000_000), "90 percent of the saturated limit, not the 2 an overflowed product floors to")
	require.Less(t, pause, int64(math.MaxInt64))
	require.Greater(t, resume, int64(7_000_000_000_000_000_000), "80 percent of the saturated limit, not the 1 an overflowed product floors to")
	require.Less(t, resume, pause)
}

func TestBackpressure_PauseThatBecomesHeldOnlyIsRelabelledHeld(t *testing.T) {
	ctx := context.Background()
	reader := &fakeReader{}
	consumer := &fakeConsumer{}
	c := newFillController(reader, consumer, 90)

	base := time.Unix(7000, 0)
	now := base
	c.now = func() time.Time { return now }

	reader.setFill(950, 1000, 10)
	reader.mu.Lock()
	reader.heldCount = 950
	reader.maxHeld = 1000
	reader.mu.Unlock()
	c.tick(ctx)
	require.Equal(t, 1, consumer.pauseCount())
	require.Equal(t, "fill", c.pauseCause, "the queue fill fired first, so the pause starts under that cause")

	now = base.Add(5 * time.Second)
	c.tick(ctx)
	require.Equal(t, 5.0, testutil.ToFloat64(prometheusKafkaBackpressurePauseSeconds.WithLabelValues("fill")))

	reader.setHeld(950, 1000, 0)
	now = base.Add(31 * time.Second)
	c.tick(ctx)

	require.True(t, c.paused.Load(), "the queue cooled and only the held count is hot, so the pause is exempt from MaxPause")
	require.Equal(t, 0, consumer.resumeCount())
	require.Equal(t, "held", c.pauseCause)
	require.Equal(t, 31.0, testutil.ToFloat64(prometheusKafkaBackpressurePauseSeconds.WithLabelValues("held")), "the held series reports the elapsed time, so the recommended alert fires")
	require.Equal(t, 0.0, testutil.ToFloat64(prometheusKafkaBackpressurePauseSeconds.WithLabelValues("fill")), "the old cause no longer reports a pause")

	reader.setHeld(800, 1000, 0)
	c.tick(ctx)

	require.False(t, c.paused.Load())
	require.Equal(t, 0.0, testutil.ToFloat64(prometheusKafkaBackpressurePauseSeconds.WithLabelValues("held")), "the resume clears the series it relabelled")
}

func TestBackpressure_WarnsOnceWhenOffWithInMemoryLimit(t *testing.T) {
	ctx := context.Background()

	newServer := func(enabled bool, maxHeld int64) (*Server, *capturingLogger, *blockassembly.Mock) {
		tSettings := settings.NewSettings()
		tSettings.Validator.KafkaBackpressure.Enabled = enabled

		logger := &capturingLogger{}
		baMock := blockassembly.NewMock()
		baMock.On("GetBlockAssemblyQueueStats", mock.Anything).Return(blockassembly.QueueStats{MaxHeld: maxHeld}, nil)

		return &Server{logger: logger, settings: tSettings, blockAssemblyClient: baMock}, logger, baMock
	}

	t.Run("off with a limit warns once", func(t *testing.T) {
		v, logger, baMock := newServer(false, 1000)

		v.warnBackpressureOffWithLimit(ctx)
		v.warnBackpressureOffWithLimit(ctx)

		require.Len(t, logger.lines, 1)
		require.Contains(t, logger.lines[0], "validator_kafkaBackpressureEnabled=true")
		require.Contains(t, logger.lines[0], "blockassembly_maxTransactionsInMemory=1000")
		require.Len(t, baMock.Calls, 1, "the limit is read once")
	})

	t.Run("off without a limit stays quiet", func(t *testing.T) {
		v, logger, _ := newServer(false, 0)

		v.warnBackpressureOffWithLimit(ctx)

		require.Empty(t, logger.lines)
	})

	t.Run("enabled stays quiet and reads nothing", func(t *testing.T) {
		v, logger, baMock := newServer(true, 1000)

		v.warnBackpressureOffWithLimit(ctx)

		require.Empty(t, logger.lines)
		require.Empty(t, baMock.Calls)
	})

	t.Run("a failed read retries on the next call", func(t *testing.T) {
		tSettings := settings.NewSettings()
		tSettings.Validator.KafkaBackpressure.Enabled = false

		logger := &capturingLogger{}
		baMock := blockassembly.NewMock()
		baMock.On("GetBlockAssemblyQueueStats", mock.Anything).Return(blockassembly.QueueStats{}, errors.NewProcessingError("down")).Once()
		baMock.On("GetBlockAssemblyQueueStats", mock.Anything).Return(blockassembly.QueueStats{MaxHeld: 5}, nil)

		v := &Server{logger: logger, settings: tSettings, blockAssemblyClient: baMock}

		v.warnBackpressureOffWithLimit(ctx)
		require.Empty(t, logger.lines)

		v.warnBackpressureOffWithLimit(ctx)
		require.Len(t, logger.lines, 1)
	})
}

// The consumer is paused while any owner holds its reason and resumed only when
// the last releases, so one owner's resume cannot cancel another's pause.
func TestFetchPauser_PausedWhileAnyReasonHolds(t *testing.T) {
	consumer := &fakeConsumer{}
	pauser := newFetchPauser(consumer)

	for _, step := range []struct {
		reason              string
		paused              bool
		wantPause, wantResu int
	}{
		{fetchPauseCheckpoint, false, 0, 0}, // releasing with nothing held resumes nothing
		{fetchPauseBackpressure, true, 1, 0},
		{fetchPauseCheckpoint, true, 1, 0},    // already paused: no second PauseAll
		{fetchPauseBackpressure, false, 1, 0}, // checkpoint still holds
		{fetchPauseBackpressure, false, 1, 0}, // releasing a reason not held changes nothing
		{fetchPauseCheckpoint, false, 1, 1},
		{fetchPauseCheckpoint, true, 2, 1},
	} {
		pauser.set(step.reason, step.paused)
		require.Equal(t, step.wantPause, consumer.pauseCount(), "%s=%v", step.reason, step.paused)
		require.Equal(t, step.wantResu, consumer.resumeCount(), "%s=%v", step.reason, step.paused)
	}
}

// A capped hold is released at its cap, once, and a cap left over from an
// earlier hold of the same reason cannot release a later one.
func TestFetchPauser_HoldCappedReleasesAtTheCap(t *testing.T) {
	consumer := &fakeConsumer{}
	pauser := newFetchPauser(consumer)

	var capped atomic.Int32

	pauser.holdCapped(fetchPauseCheckpoint, 50*time.Millisecond, func() { capped.Add(1) })
	require.Equal(t, 1, consumer.pauseCount())
	require.Eventually(t, func() bool { return consumer.resumeCount() == 1 }, 2*time.Second, 5*time.Millisecond)
	require.Equal(t, int32(1), capped.Load())

	// A hold released before its cap: the cap goes with it.
	pauser.holdCapped(fetchPauseCheckpoint, 50*time.Millisecond, func() { capped.Add(1) })
	pauser.set(fetchPauseCheckpoint, false)
	require.Empty(t, pauser.caps)
	time.Sleep(150 * time.Millisecond)
	require.Equal(t, int32(1), capped.Load(), "a released hold's cap never fires")

	// Held again with no cap in reach.
	pauser.holdCapped(fetchPauseCheckpoint, time.Hour, func() { capped.Add(1) })
	time.Sleep(200 * time.Millisecond)
	require.Equal(t, 3, consumer.pauseCount())
	require.Equal(t, 2, consumer.resumeCount(), "only the explicit releases resumed")
	require.Equal(t, int32(1), capped.Load())

	pauser.set(fetchPauseCheckpoint, false)
	require.Equal(t, 3, consumer.resumeCount())

	// No cap when the retention is unknown, and an earlier hold's cap goes.
	pauser.holdCapped(fetchPauseCheckpoint, 50*time.Millisecond, func() { capped.Add(1) })
	pauser.holdCapped(fetchPauseCheckpoint, 0, func() { capped.Add(1) })
	require.Empty(t, pauser.caps)
	time.Sleep(200 * time.Millisecond)
	require.Equal(t, int32(1), capped.Load())
}

// A Kafka message waiting on a utxoset node whose height reads fail pauses
// the consumer NewServer was given, and fetching resumes when the wait ends;
// the stalled message is returned as an error, so it stays uncommitted.
func TestNewServer_StalledKafkaMessagePausesFetching(t *testing.T) {
	running := blockchain.FSMStateRUNNING
	client := &blockchain.Mock{}
	client.On("GetFSMCurrentState", mock.Anything).Return(&running, nil)
	client.On("GetBestBlockHeader", mock.Anything).Return(nil, nil, errors.NewServiceError("blockchain down"))

	kafkaURL, err := url.Parse("memory://localhost/new-server-fetch-pauser")
	require.NoError(t, err)

	group, err := kafka.NewKafkaConsumerGroupFromURL(ulogger.TestLogger{}, kafkaURL, "new-server-fetch-pauser-group", true, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = group.Close() })

	consumer := &spyPausableConsumer{KafkaConsumerGroup: group}
	pauses := func() int { count, _ := consumer.counts(); return count }
	resumes := func() int { _, count := consumer.counts(); return count }

	// A two-second topic retention caps the gate's pause within the test.
	tSettings := nettingSettings(t)
	tSettings.Kafka.ValidatorTxsConfig, err = url.Parse("kafka://localhost/validator-txs?retention=2000")
	require.NoError(t, err)

	server := NewServer(ulogger.TestLogger{}, tSettings, nil, client, consumer, nil, nil, nil, nil)
	server.validator = &MockValidator{}

	ctx, cancel := context.WithCancel(context.Background())
	handled := make(chan error, 1)
	msg := kafkaTxMessage(t)

	go func() { handled <- server.handleKafkaTxMessage(ctx, msg) }()

	require.Eventually(t, func() bool { return pauses() == 1 }, 3*time.Second, 10*time.Millisecond)
	require.Zero(t, resumes())
	require.InDelta(t, 1.0, testutil.ToFloat64(prometheusKafkaCheckpointPaused), 0)

	// The backpressure controller's lever holds its own reason on the same
	// pauser, so its resume cannot undo the gate's pause.
	backpressure := server.fetchPauseFor(fetchPauseBackpressure)
	backpressure.PauseAll()

	server.fetchPauser.mu.Lock()
	held := maps.Clone(server.fetchPauser.held)
	server.fetchPauser.mu.Unlock()
	require.Equal(t, map[string]bool{fetchPauseBackpressure: true, fetchPauseCheckpoint: true}, held)

	backpressure.ResumeAll()
	require.Zero(t, resumes())

	// Reads still fail: the pause is released at the topic retention.
	require.Eventually(t, func() bool { return resumes() == 1 }, 5*time.Second, 10*time.Millisecond)
	require.InDelta(t, 0.0, testutil.ToFloat64(prometheusKafkaCheckpointPaused), 0)

	cancel()
	require.Error(t, <-handled)
	require.Equal(t, 1, resumes(), "the stall's end finds the pause already released")
	require.InDelta(t, 0.0, testutil.ToFloat64(prometheusKafkaCheckpointPaused), 0)

	// A second stall that ends before the cap: the stall's end releases it.
	ctx2, cancel2 := context.WithCancel(context.Background())
	go func() { handled <- server.handleKafkaTxMessage(ctx2, msg) }()

	require.Eventually(t, func() bool { return pauses() == 2 }, 3*time.Second, 10*time.Millisecond)
	require.InDelta(t, 1.0, testutil.ToFloat64(prometheusKafkaCheckpointPaused), 0)

	cancel2()
	require.Error(t, <-handled)
	require.Equal(t, 2, resumes())
	require.InDelta(t, 0.0, testutil.ToFloat64(prometheusKafkaCheckpointPaused), 0)
}
