package validator

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/teranode/services/blockassembly"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
)

// cooldownDutyDivisor sets how much of the pause that preceded a fail-open
// resume is spent suppressing the next pause: cooldown = pausedFor / divisor,
// then clamped. At 4 a pause can occupy at most ~80% of a pause+cooldown cycle
// instead of the ~100% a same-tick re-pause produced, while the cooldown stays
// short enough that a genuinely overloaded node regains protection quickly.
const cooldownDutyDivisor = 4

// defaultKafkaBackpressurePollInterval mirrors the settings loader's default and
// is the fallback the run loop clamps to when handed a non-positive interval.
// The loader disables the controller when the interval is <= 0, but a hand-built
// Settings (as tests use) can still reach the run loop, where a zero interval
// would panic time.NewTicker.
const defaultKafkaBackpressurePollInterval = 50 * time.Millisecond

// defaultKafkaBackpressureReadTimeout mirrors the settings loader's default and
// is the fallback tick uses when handed a non-positive read timeout. The loader
// disables the controller in that case, but a hand-built Settings can still reach
// tick, where a zero deadline expires before the read starts, so every read fails
// and the controller silently never pauses anything.
const defaultKafkaBackpressureReadTimeout = 100 * time.Millisecond

// defaultKafkaBackpressureStaleErrorLimit mirrors the settings loader's default and
// is the fallback onReadError uses when handed a non-positive limit. The loader
// floors the value at 1, but a hand-built Settings can still reach the controller,
// where a non-positive limit makes the very first failed read fail open — a third
// of the transient error the shipped configuration rides out.
const defaultKafkaBackpressureStaleErrorLimit = 3

// queueStatsReader is the slim signal source the controller reads each tick. It
// is satisfied by blockassembly.ClientI and deliberately narrow so the read can
// never touch the subtree-processor main loop (GetBlockAssemblyQueueStats reads
// atomics, and its held count waits only while the running cap records a move
// between the pool and its dropped set). It returns native Go types, so the controller
// never imports the block-assembly protobuf.
type queueStatsReader interface {
	GetBlockAssemblyQueueStats(ctx context.Context) (blockassembly.QueueStats, error)
}

// pausableConsumer is the lever the controller pulls. It is satisfied by
// kafka.KafkaConsumerGroupI. PauseAll stops future fetches only; records already
// returned by PollFetches keep processing in per-partition goroutines, so a
// bounded amount of ingest continues after a pause — the resume decision
// therefore gates on the observed queue-head age falling below the low
// watermark, never on "we paused, so it must be drained".
type pausableConsumer interface {
	PauseAll()
	ResumeAll()
}

// kafkaBackpressureController pauses and resumes the validator's transaction
// Kafka consumer based on the block-assembly ingest queue-head age, with
// hysteresis (distinct pause/resume watermarks), a hard per-pause cap, and
// fail-open resume when the signal is unavailable. The per-pause cap does not apply to a pause
// caused only by the held count, which clears when a block connects. It complements — and never
// replaces — the block-assembly hard shed and queue cap: pausing lets bursts
// ride on Kafka's durable log so fewer transactions hit the shed path.
//
// All mutable state except the paused flag is touched only from the single run
// goroutine. The paused flag is an atomic so tests and shutdown can observe it.
type kafkaBackpressureController struct {
	logger   ulogger.Logger
	cfg      settings.ValidatorKafkaBackpressureSettings
	reader   queueStatsReader
	consumer pausableConsumer

	// localDoubleSpendWindow is this process's copy of the block-assembly drain
	// floor. It is DIAGNOSTIC ONLY and must never feed a control decision: the
	// hold-back is applied by the block-assembly process from ITS settings
	// context, and the two are independent per-process settings that can differ
	// silently in both directions. The control value is the window the producer
	// reports on each queue-stats read (reportedWindow); this field exists so a
	// disagreement between the two can be logged.
	localDoubleSpendWindow time.Duration

	// reportedWindow is the drain floor carried by the most recent successful
	// read — the value evaluate subtracts from the raw head age. It is written
	// only by tick and read only by evaluate, both on the single run goroutine.
	reportedWindow time.Duration

	// queueCount and queueMaxItems carry the depth and the enforced item cap from
	// the most recent successful read — the two terms of the fill predicate. Like
	// reportedWindow the cap is the value the PRODUCER reports, never this process's
	// own setting: the two settings contexts are independent processes. Written only
	// by tick and read only by evaluate, both on the single run goroutine.
	queueCount    int64
	queueMaxItems int64

	// heldCount and maxHeld carry the transactions block assembly holds in memory and its
	// enforced limit on them, from the same read. They are the terms of a second fill predicate:
	// the ingest queue reads near empty while that limit is the bound that is full, so the queue
	// terms alone leave the controller blind to it. Written only by tick and read only by
	// evaluate.
	heldCount int64
	maxHeld   int64

	// lastReportedWindow and windowMismatchLogged bound the mismatch warning to
	// one line per distinct reported value, so a persistent misconfiguration
	// cannot spam at the poll cadence.
	lastReportedWindow   time.Duration
	windowMismatchLogged bool

	// onStats, when set, receives every successful queue-stats read. The validator's held-limit
	// gate takes its readings from it, so the stats are read once and not twice.
	onStats func(blockassembly.QueueStats)

	// now supplies the current time; overridable in tests for deterministic
	// max-pause behaviour.
	now func() time.Time

	// paused reflects whether the consumer is currently paused by this
	// controller. Atomic so shutdown/tests can read it safely.
	paused atomic.Bool

	// pauseStart is when the current pause began; valid only while paused.
	pauseStart time.Time

	// pauseCause is the label of the predicate that started the current pause: age, fill or held.
	pauseCause string

	// heldMaxPause is the hard cap on a pause held up by the held count alone, which MaxPause does
	// not bound. It is the retention of the Kafka topic the consumer reads: past it the broker
	// has already dropped what the pause is holding back, so waiting longer saves nothing. Zero
	// means no cap.
	heldMaxPause time.Duration

	// failOpenResumeAt is when the last fail-open resume happened, and
	// failOpenCooldown is how long a new pause stays suppressed from that
	// instant; both zero when no cooldown is armed.
	//
	// The invariant: a resume that was NOT a genuine drain to the low watermark
	// arms a bounded cooldown. That covers both fail-open arms — the max-pause
	// forced resume and the stale-signal resume — because in neither case is the
	// queue known to have drained, so a re-pause on the very next tick would
	// wedge ingest to a near-zero duty cycle. The cooldown is proportional to
	// the pause it follows (see cooldownDutyDivisor) and capped by
	// cfg.MaxFailOpenCooldown, so backpressure is never suppressed for a full
	// MaxPause window. A genuine drain to the resume watermark clears it early.
	failOpenResumeAt time.Time
	failOpenCooldown time.Duration

	// consecutiveErrors counts back-to-back failed reads for fail-open. Only a
	// good read clears it (tick) — while the consumer is RUNNING nothing else
	// does, and that is deliberate: with no pause to fail open from, the streak
	// and the kafka_backpressure_read_errors gauge are the "how long has the
	// queue-stats signal been dark" reading. The reset inside onReadError's
	// fail-open arm exists only because that arm has ACTED on the streak.
	consecutiveErrors int

	// darkSignalLogged latches the single warning emitted the first time the
	// streak crosses StaleErrorLimit with the consumer running, so a dark signal
	// is visible above Debugf without spamming at the poll cadence. Cleared by a
	// good read.
	darkSignalLogged bool
}

// newKafkaBackpressureController builds a controller. It does not start any
// goroutine; call run to begin.
//
// localDoubleSpendWindow is the reader process's own copy of the block-assembly
// drain floor. It is retained for mismatch logging only — the control decision
// uses the window each read reports.
func newKafkaBackpressureController(logger ulogger.Logger, cfg settings.ValidatorKafkaBackpressureSettings,
	localDoubleSpendWindow time.Duration, reader queueStatsReader, consumer pausableConsumer) *kafkaBackpressureController {
	return &kafkaBackpressureController{
		logger:                 logger,
		cfg:                    cfg,
		localDoubleSpendWindow: localDoubleSpendWindow,
		reader:                 reader,
		consumer:               consumer,
		now:                    time.Now,
	}
}

// run drives the poll loop until the context is cancelled. On exit it always
// resumes a paused consumer so a shutdown (or an unexpected loop exit) never
// leaves ingest wedged.
func (c *kafkaBackpressureController) run(ctx context.Context) {
	c.logger.Infof("[Validator] kafka backpressure controller started (pause>=%s, resume<=%s, poll=%s, maxPause=%s, maxFailOpenCooldown=%s)",
		c.cfg.PauseQueueAge, c.cfg.ResumeQueueAge, c.cfg.PollInterval, c.cfg.MaxPause, c.cfg.MaxFailOpenCooldown)

	pollInterval := c.pollInterval()
	if c.cfg.PollInterval <= 0 {
		// A non-positive interval would panic time.NewTicker. The settings loader
		// disables the controller in that case, but a hand-built Settings can
		// still reach here, so the fallback applies — pollInterval() has already
		// substituted the documented default; this is the operator-facing half.
		c.logger.Warnf("[Validator] kafka backpressure: pollInterval=%s must be > 0; using %s", c.cfg.PollInterval, defaultKafkaBackpressurePollInterval)
	}

	if c.cfg.ReadTimeout <= 0 {
		// Symmetric with the poll-interval clamp: a non-positive deadline expires
		// before the read starts, so the controller would never pause anything. The
		// fallback is applied per read by readTimeout().
		c.logger.Warnf("[Validator] kafka backpressure: readTimeout=%s must be > 0; using %s", c.cfg.ReadTimeout, defaultKafkaBackpressureReadTimeout)
	}

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	defer c.resumeOnExit()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.tick(ctx)
		}
	}
}

// pollInterval returns the effective poll cadence, falling back to the documented
// default when the configured value is non-positive. Applied here rather than only
// in run so every derived quantity — the ticker AND the fail-open cooldown floor —
// sees the same value.
func (c *kafkaBackpressureController) pollInterval() time.Duration {
	if c.cfg.PollInterval > 0 {
		return c.cfg.PollInterval
	}

	return defaultKafkaBackpressurePollInterval
}

// readTimeout returns the per-poll read deadline, falling back to the documented
// default when the configured value is non-positive. It is applied here rather
// than clamped once in run so a directly-driven tick is covered too.
func (c *kafkaBackpressureController) readTimeout() time.Duration {
	if c.cfg.ReadTimeout > 0 {
		return c.cfg.ReadTimeout
	}

	return defaultKafkaBackpressureReadTimeout
}

// staleErrorLimit returns the effective fail-open error budget, falling back to the
// documented default when the configured value is non-positive. Same reason as
// pollInterval and readTimeout: a hand-built config bypasses the loader's clamp, and
// a non-positive value here makes the very first failed read fail open — the streak
// is incremented before the comparison, so flooring at 1 would not change that.
func (c *kafkaBackpressureController) staleErrorLimit() int {
	if c.cfg.StaleErrorLimit > 0 {
		return c.cfg.StaleErrorLimit
	}

	return defaultKafkaBackpressureStaleErrorLimit
}

// tick performs one poll-and-decide cycle. The read is bounded by a per-poll
// deadline so the controller can never inherit a downstream stall.
func (c *kafkaBackpressureController) tick(ctx context.Context) {
	readCtx, cancel := context.WithTimeout(ctx, c.readTimeout())
	stats, err := c.reader.GetBlockAssemblyQueueStats(readCtx)
	cancel()

	if err != nil {
		c.onReadError(err)
		return
	}

	// A good read clears the fail-open error streak.
	c.consecutiveErrors = 0
	c.darkSignalLogged = false
	prometheusKafkaBackpressureReadErrors.Set(0)

	c.reportedWindow = c.observeReportedWindow(stats.DoubleSpendWindow)
	c.queueCount = stats.Count
	c.queueMaxItems = stats.MaxItems
	c.heldCount = stats.HeldCount
	c.maxHeld = stats.MaxHeld

	if c.onStats != nil {
		c.onStats(stats)
	}

	c.evaluate(stats.HeadAge)
}

// observeReportedWindow sanity-clamps the drain floor carried by a read and logs
// a disagreement with this process's own setting.
//
// The clamp is a trust boundary, not defensiveness for its own sake: a negative
// or absurd reported window would be ADDED to the effective age by the
// subtraction in evaluate and could invert the control decision, so a bad peer
// must not be able to steer it. A negative value is treated as zero.
//
// The warning fires the first time the reported value differs from the local one
// and again only when the reported value itself changes, so a persistent
// mismatch cannot spam at the poll cadence.
func (c *kafkaBackpressureController) observeReportedWindow(reported time.Duration) time.Duration {
	if reported < 0 {
		reported = 0
	}

	if reported != c.lastReportedWindow {
		c.lastReportedWindow = reported
		c.windowMismatchLogged = false
	}

	if reported != c.localDoubleSpendWindow && !c.windowMismatchLogged {
		c.windowMismatchLogged = true

		c.logger.Warnf("[Validator] kafka backpressure: block assembly reports doubleSpendWindow=%s but this process is configured with %s; using the reported value for control (align blockassembly_doubleSpendWindow across both settings contexts)",
			reported, c.localDoubleSpendWindow)
	}

	return reported
}

// onReadError applies the fail-open policy: after StaleErrorLimit consecutive
// failed reads, a paused consumer is resumed rather than left wedged on a signal
// that has gone dark.
//
// That resume is a fail-open, not an observed drain, so it arms the same cooldown
// the max-pause resume does. Without it a flapping stats endpoint cycles
// StaleErrorLimit error ticks paused, one tick resumed, then re-pauses on the
// next hot read — a paused duty cycle approaching StaleErrorLimit/(limit+1).
func (c *kafkaBackpressureController) onReadError(err error) {
	c.consecutiveErrors++
	prometheusKafkaBackpressureReadErrors.Set(float64(c.consecutiveErrors))

	c.logger.Debugf("[Validator] kafka backpressure: queue-stats read failed (%d/%d): %v",
		c.consecutiveErrors, c.staleErrorLimit(), err)

	if c.consecutiveErrors >= c.staleErrorLimit() && c.paused.Load() {
		c.armFailOpenCooldown()
		c.resume(fmt.Sprintf("stale signal: %d consecutive read errors", c.consecutiveErrors))

		// The fail-open resume has acted on the streak, so clear it (and the
		// gauge) rather than letting it climb without bound while reads keep
		// failing.
		c.consecutiveErrors = 0
		prometheusKafkaBackpressureReadErrors.Set(0)
	}

	// With the consumer RUNNING there is no pause to fail open from, so the streak
	// keeps climbing by design and nothing above Debugf would say the signal has
	// gone dark. Emit exactly one warning per dark stretch.
	if c.consecutiveErrors >= c.staleErrorLimit() && !c.paused.Load() && !c.darkSignalLogged {
		c.darkSignalLogged = true

		c.logger.Warnf("[Validator] kafka backpressure: queue-stats signal dark after %d consecutive read errors with the consumer running; no pause can be applied until it returns: %v", c.consecutiveErrors, err)
	}
}

// armFailOpenCooldown records a fail-open resume and computes how long a new
// pause stays suppressed:
//
//	cooldown = clamp(pausedFor / cooldownDutyDivisor, 2*PollInterval, MaxFailOpenCooldown)
//
// The cap bounds how long the queue grows unprotected after a fail-open — the A6
// defect was suppressing backpressure for a full MaxPause (30s by default), which
// on an unbounded queue is 30s of growth toward the OOM the feature exists to
// prevent. The floor bounds the paused duty cycle from the other side, so a
// fast-flapping signal cannot busy-toggle pause/resume every tick.
//
// The floor is applied last: the settings loader already guarantees
// MaxFailOpenCooldown >= 2*PollInterval, and if a hand-built config violates that
// the anti-busy-toggle floor is the property worth keeping. The floor is derived
// from pollInterval(), not from the raw config field, so a hand-built config
// carrying a non-positive interval cannot reduce it to no floor at all.
//
// It must be called BEFORE resume, which is what consumes pauseStart.
func (c *kafkaBackpressureController) armFailOpenCooldown() {
	cooldown := c.now().Sub(c.pauseStart) / cooldownDutyDivisor

	if cooldown > c.cfg.MaxFailOpenCooldown {
		cooldown = c.cfg.MaxFailOpenCooldown
	}

	if floor := 2 * c.pollInterval(); cooldown < floor {
		cooldown = floor
	}

	c.failOpenResumeAt = c.now()
	c.failOpenCooldown = cooldown
}

// fillThresholds returns the pause and resume item counts derived from the
// reported item cap, or 0, 0 when there is no usable fill signal.
//
// It returns 0, 0 — the whole predicate inert — whenever the reported cap is <= 0.
// That is the property that makes the fill predicate safe to ship enabled: with
// the default blockassembly_maxQueueItems=0 the block-assembly queue is unbounded,
// there is no denominator, and the controller behaves exactly as it did before.
// PauseQueueFillPercent=0 disables it explicitly for a bounded queue too.
//
// The resume threshold is derived as half the pause threshold rather than being a
// second key, so the change adds no new cross-key relationship to validate.
//
// Only the PAUSE threshold is floored at 1 item: a configured percentage that
// truncates to 0 items would otherwise pause on an empty queue. The resume
// threshold is deliberately NOT floored. When the pause threshold is 1 item, half of
// it is 0, and 0 is the right answer — the queue then has to drain to empty before
// fill reads cool, which is the only value that leaves a hysteresis gap at all. A
// floor of 1 there would make pause and resume both 1, so a pause at one item would
// resume at one item and the gap would be gone. This cannot wedge ingest: resuming
// also requires a cool head age, an empty queue reports a head age of 0, and the
// MaxPause fail-open bounds any pause regardless.
func (c *kafkaBackpressureController) fillThresholds() (pause, resume int64) {
	if c.queueMaxItems <= 0 || c.cfg.PauseQueueFillPercent <= 0 {
		return 0, 0
	}

	pause = c.queueMaxItems * int64(c.cfg.PauseQueueFillPercent) / 100
	if pause < 1 {
		pause = 1
	}

	return pause, pause / 2
}

// heldThresholds returns the pause and resume counts for the transactions block assembly holds
// in memory, or 0, 0 when there is no usable signal. It pauses at the same percentage as
// fillThresholds and is inert in the same cases: no reported limit, or the percentage set to 0.
// With the default blockassembly_maxTransactionsInMemory=0 the controller behaves exactly as it
// did before.
//
// It resumes at ResumeHeldPercent of the limit, so a block that frees one transaction does not
// toggle the consumer. The held count steps down only when a block connects and never reaches 0,
// because the coinbase placeholder stays. The pause threshold is at least 2, and the resume
// threshold is held between 1 and one below it, so a resume is always reachable and always below
// the pause.
func (c *kafkaBackpressureController) heldThresholds() (pause, resume int64) {
	if c.maxHeld <= 0 || c.cfg.PauseQueueFillPercent <= 0 {
		return 0, 0
	}

	pause = max(c.percentOfMaxHeld(c.cfg.PauseQueueFillPercent), 2)
	resume = min(max(c.percentOfMaxHeld(c.cfg.ResumeHeldPercent), 1), pause-1)

	return pause, resume
}

// percentOfMaxHeld returns pct percent of the reported held limit, without overflowing for a
// limit near the top of the int64 range.
func (c *kafkaBackpressureController) percentOfMaxHeld(pct int) int64 {
	p := int64(pct)

	return c.maxHeld/100*p + c.maxHeld%100*p/100
}

// evaluate applies the hysteresis decision to a freshly-read queue-head age and
// queue fill.
//
// The age decision is based on the effective age — the raw head age minus the drain
// floor the PRODUCER reported (reportedWindow) — so a healthy hold-back (head aged
// only up to the floor) does not read as a stall, and a difference between the two
// processes' settings cannot silently invert the decision.
//
// Age alone is blind in one regime, which is why fill is a second predicate: a burst
// whose arrival rate exceeds the drain rate pins the queue at its cap while each
// batch still waits only until the next drain pass, so the head age stays well below
// the pause watermark while the hard shed rejects on every call — exactly the regime
// Kafka's durable log exists to absorb. Pausing takes EITHER predicate; resuming
// takes BOTH, so a fill-triggered pause cannot resume immediately on a young head.
func (c *kafkaBackpressureController) evaluate(age time.Duration) {
	effectiveAge := age - c.reportedWindow
	if effectiveAge < 0 {
		effectiveAge = 0
	}

	fillPause, fillResume := c.fillThresholds()
	heldPause, heldResume := c.heldThresholds()
	hotByHeld := heldPause > 0 && c.heldCount >= heldPause
	hotByQueue := fillPause > 0 && c.queueCount >= fillPause
	coolByHeld := heldPause == 0 || c.heldCount <= heldResume

	hotByFill := hotByQueue || hotByHeld
	coolByFill := (fillPause == 0 || c.queueCount <= fillResume) && coolByHeld

	// A genuine drain means BOTH predicates are cool, and it means the same thing
	// everywhere it is used: it is what resumes a pause, and it is what clears a
	// fail-open cooldown early. Age alone is not it. In the regime the fill predicate
	// exists for, the head age is young by construction, so an age-only test is
	// satisfied on the first tick after a fail-open — the latch would clear and the
	// fill predicate would re-pause immediately, which is the exact busy-toggle the
	// cooldown exists to prevent.
	drained := effectiveAge <= c.cfg.ResumeQueueAge && coolByFill

	if !c.paused.Load() {
		// Within a fail-open cooldown: suppress a new pause so a persistently
		// dark/hot signal cannot re-pause every tick. Clear the latch on a
		// genuine drain or once the armed cooldown elapses, then fall through to
		// normal evaluation.
		if !c.failOpenResumeAt.IsZero() {
			if drained || c.now().Sub(c.failOpenResumeAt) >= c.failOpenCooldown {
				c.failOpenResumeAt = time.Time{}
				c.failOpenCooldown = 0
			} else {
				return
			}
		}

		hotByAge := effectiveAge >= c.cfg.PauseQueueAge

		if hotByAge || hotByFill {
			// Age takes the log line when both fired: the fill wording exists to name
			// the regime age cannot see, and claiming it while age is also hot would
			// be false.
			c.pause(effectiveAge, hotByFill && !hotByAge, hotByHeld && !hotByQueue && !hotByAge, fillPause, heldPause)
		}

		return
	}

	prometheusKafkaBackpressurePauseSeconds.WithLabelValues(c.pauseCause).Set(c.now().Sub(c.pauseStart).Seconds())

	// Already paused: resume on a genuine drain (low watermark AND cool fill), or
	// when the pause has run past its hard cap (fail-open) even if it is still hot.
	if drained {
		c.resume(fmt.Sprintf("queue-head age %s fell to resume watermark %s, queue fill %d at or below %d", effectiveAge, c.cfg.ResumeQueueAge, c.queueCount, fillResume))
		return
	}

	if pausedFor := c.now().Sub(c.pauseStart); pausedFor >= c.cfg.MaxPause {
		// The held pause is exempt from the cap while the queue and age predicates are cool. The
		// held count clears only when a block connects, so resuming earlier does not relieve it:
		// the consumer would pull at line rate and every transaction would be refused, unwound and
		// dropped until then. Waiting in Kafka is the better outcome. A queue or age pause, or a
		// stale signal, still fails open. The pause is bounded by heldMaxPause, the topic retention:
		// past it the broker has dropped the backlog the pause holds back, so it fails open like the
		// others. Before that, the operator's signal is the gauge
		// teranode_validator_kafka_backpressure_pause_seconds with cause held.
		heldOnly := hotByHeld && !hotByQueue && effectiveAge < c.cfg.PauseQueueAge
		heldCapReached := c.heldMaxPause > 0 && pausedFor >= c.heldMaxPause

		if heldOnly && heldCapReached {
			c.logger.Errorf("[Validator] kafka backpressure: held pause reached the topic retention %s with %d/%d transactions still held, so the broker is dropping the backlog this pause holds back; resuming", c.heldMaxPause, c.heldCount, c.maxHeld)
		}

		if heldOnly && !heldCapReached {
			if c.pauseCause != "held" {
				prometheusKafkaBackpressurePauseSeconds.WithLabelValues(c.pauseCause).Set(0)

				c.pauseCause = "held"
			}

			prometheusKafkaBackpressurePauseSeconds.WithLabelValues(c.pauseCause).Set(pausedFor.Seconds())

			return
		}

		// The queue is still hot, so this resume is a fail-open: arm a bounded,
		// proportional cooldown rather than suppressing backpressure for a whole
		// MaxPause window.
		c.armFailOpenCooldown()
		c.resume(fmt.Sprintf("max-pause %s reached while age still %s (cooldown %s)", c.cfg.MaxPause, effectiveAge, c.failOpenCooldown))
	}
}

// pause suspends the consumer and records the pause start. byFill says a fill predicate fired
// without the age predicate, and byHeld says that predicate was the held count alone, so the
// log names the numbers an operator has to act on.
func (c *kafkaBackpressureController) pause(age time.Duration, byFill, byHeld bool, fillPause, heldPause int64) {
	c.consumer.PauseAll()
	c.pauseStart = c.now()
	c.pauseCause = "age"

	if byHeld {
		c.pauseCause = "held"
	} else if byFill {
		c.pauseCause = "fill"
	}

	c.paused.Store(true)

	prometheusKafkaBackpressurePaused.Set(1)
	prometheusKafkaBackpressurePauseTotal.Inc()

	if byHeld {
		c.logger.Warnf("[Validator] kafka backpressure: paused tx consumer (held %d/%d >= %d transactions, queue fill %d/%d, queue-head age %s still below pause watermark %s)",
			c.heldCount, c.maxHeld, heldPause, c.queueCount, c.queueMaxItems, age, c.cfg.PauseQueueAge)

		return
	}

	if byFill {
		c.logger.Warnf("[Validator] kafka backpressure: paused tx consumer (queue fill %d/%d >= %d items, held %d/%d, queue-head age %s still below pause watermark %s)",
			c.queueCount, c.queueMaxItems, fillPause, c.heldCount, c.maxHeld, age, c.cfg.PauseQueueAge)

		return
	}

	c.logger.Warnf("[Validator] kafka backpressure: paused tx consumer (queue-head age %s >= pause watermark %s)",
		age, c.cfg.PauseQueueAge)
}

// resume resumes the consumer, records how long it was paused, and clears the
// paused flag. reason is a caller-built, human-readable cause.
func (c *kafkaBackpressureController) resume(reason string) {
	c.consumer.ResumeAll()

	pausedFor := c.now().Sub(c.pauseStart)
	c.paused.Store(false)

	prometheusKafkaBackpressurePaused.Set(0)
	prometheusKafkaBackpressurePauseSeconds.WithLabelValues(c.pauseCause).Set(0)
	prometheusKafkaBackpressureResumeTotal.Inc()
	prometheusKafkaBackpressurePausedSecondsTotal.Add(pausedFor.Seconds())

	c.logger.Warnf("[Validator] kafka backpressure: released its pause on the tx consumer after %s (%s); the consumer resumes unless another pause reason still holds", pausedFor, reason)
}

// resumeOnExit is the shutdown/exit guard: if still paused, resume so a restart
// (or a stalled controller) never inherits a paused consumer.
func (c *kafkaBackpressureController) resumeOnExit() {
	if c.paused.Load() {
		c.resume("controller shutting down")
	}
}

// startKafkaBackpressure launches the backpressure controller goroutine when it
// is enabled and both the Kafka consumer and block-assembly client are wired.
// It is a safe no-op otherwise (disabled config, or a nil client — e.g. in tests
// or a local-validator deployment without a Kafka consumer).
//
// The controller is bound to the CONSUMER's context, not to the caller's, so it
// shares the lifetime of the thing it controls by construction: Stop's
// consumerCancel is what ends it, its resume-on-exit runs, and a Start/Stop cycle
// leaks no goroutine. Bound to the Start context instead, run's select on
// ctx.Done() would never fire on Stop and the controller would keep pausing and
// resuming a closed consumer.
//
// Ordering preference, not a guarantee: Stop cancels the consumer context before
// closing the consumer, so resume-on-exit has a chance to observe a live client — but
// nothing joins this goroutine, so the two can interleave. That is acceptable because
// the property is immaterial: pause state is client-local and dies with the client
// (franz-go's on the kgo.Client that closeClient closes, the in-memory arm's on the
// consumer group object built per consumer), so a resume landing after Close changes
// nothing a later Start could observe. The closed guard in
// KafkaConsumerGroup.setFetchPaused is what makes such a late call safe rather than
// merely pointless.
//
// The consumer context is nil when Start has not run (a Stop-before-Start, and the
// controller unit tests); fall back to the passed context so the caller still
// gets a controller with a cancellable lifetime.
func (v *Server) startKafkaBackpressure(ctx context.Context) {
	cfg := v.settings.Validator.KafkaBackpressure

	if !cfg.Enabled {
		return
	}

	if v.consumerClient == nil || v.blockAssemblyClient == nil {
		v.logger.Warnf("[Validator] kafka backpressure enabled but consumer or block-assembly client is nil; controller not started")
		return
	}

	controllerCtx := v.consumerContext()
	if controllerCtx == nil {
		controllerCtx = ctx
	}

	controller := newKafkaBackpressureController(v.logger, cfg, v.settings.BlockAssembly.DoubleSpendWindow, v.blockAssemblyClient, v.fetchPauseFor(fetchPauseBackpressure))
	if observer, ok := v.validator.(interface {
		observeQueueStats(blockassembly.QueueStats)
	}); ok {
		controller.onStats = observer.observeQueueStats
	}

	controller.heldMaxPause = v.kafkaTopicRetention()

	go controller.run(controllerCtx)
}

// kafkaTopicRetention returns the retention of the validator transaction topic, read from the
// retention query parameter of the topic URL in milliseconds, with the producer's default of ten
// minutes when it is absent. It returns zero when the value does not parse as a positive number.
func (v *Server) kafkaTopicRetention() time.Duration {
	retentionMs := int64(600000)

	if v.settings == nil {
		return time.Duration(retentionMs) * time.Millisecond
	}

	if u := v.settings.Kafka.ValidatorTxsConfig; u != nil {
		parsed, err := strconv.ParseInt(util.GetQueryParam(u, "retention", "600000"), 10, 64)
		if err != nil || parsed <= 0 {
			return 0
		}

		retentionMs = parsed
	}

	return time.Duration(retentionMs) * time.Millisecond
}

// warnBackpressureOffWithLimit logs once per process that Kafka backpressure is off while block
// assembly enforces an in-memory transaction limit. It runs on the first Kafka transaction
// refused by that limit, reads the reported limit once to confirm it, and is a no-op when
// backpressure is enabled, the client is nil or no limit is reported. A failed read releases the
// latch so a later refusal tries again.
func (v *Server) warnBackpressureOffWithLimit(ctx context.Context) {
	if v.settings.Validator.KafkaBackpressure.Enabled || v.blockAssemblyClient == nil {
		return
	}

	if !v.backpressureOffWarned.CompareAndSwap(false, true) {
		return
	}

	readCtx, cancel := context.WithTimeout(ctx, defaultKafkaBackpressureReadTimeout)
	stats, err := v.blockAssemblyClient.GetBlockAssemblyQueueStats(readCtx)

	cancel()

	if err != nil {
		v.backpressureOffWarned.Store(false)
		return
	}

	if stats.MaxHeld <= 0 {
		return
	}

	v.logger.Warnf("[Validator] kafka backpressure is off while block assembly limits transactions in memory (blockassembly_maxTransactionsInMemory=%d): every Kafka transaction refused by that limit, including all of them during an unmined load or reset, is validated, refused, unwound and dropped; set validator_kafkaBackpressureEnabled=true so the backlog waits in Kafka instead", stats.MaxHeld)
}

// Reasons the validator's transaction consumer can be paused for. Each owner
// pauses and resumes only its own reason through a fetchPauser.
const (
	fetchPauseBackpressure = "backpressure"
	fetchPauseCheckpoint   = "checkpoint"
)

// fetchPauser shares one Kafka consumer between owners that pause it for
// different reasons. Fetching stays paused while any reason holds, so one
// owner's resume cannot undo another's pause.
type fetchPauser struct {
	mu       sync.Mutex
	consumer pausableConsumer
	held     map[string]bool
	caps     map[string]*time.Timer
}

func newFetchPauser(consumer pausableConsumer) *fetchPauser {
	return &fetchPauser{consumer: consumer, held: make(map[string]bool), caps: make(map[string]*time.Timer)}
}

// set holds or releases reason, pausing the consumer when the first reason is
// held and resuming it when the last is released. Releasing a reason also
// stops its cap.
func (p *fetchPauser) set(reason string, paused bool) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.setLocked(reason, paused)
}

// holdCapped holds reason, and releases it after maxPause unless it was
// released first, calling onCap under the pauser's lock just before. A cap
// from an earlier hold never releases a later one. maxPause <= 0 means no cap.
func (p *fetchPauser) holdCapped(reason string, maxPause time.Duration, onCap func()) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.setLocked(reason, true)

	if earlier := p.caps[reason]; earlier != nil {
		earlier.Stop()
		delete(p.caps, reason)
	}

	if maxPause <= 0 {
		return
	}

	var capTimer *time.Timer

	capTimer = time.AfterFunc(maxPause, func() {
		p.mu.Lock()
		defer p.mu.Unlock()

		if p.caps[reason] != capTimer {
			return
		}

		onCap()
		p.setLocked(reason, false)
	})
	p.caps[reason] = capTimer
}

func (p *fetchPauser) setLocked(reason string, paused bool) {
	if !paused {
		if capTimer := p.caps[reason]; capTimer != nil {
			capTimer.Stop()
			delete(p.caps, reason)
		}
	}

	wasPaused := len(p.held) > 0

	if paused {
		p.held[reason] = true
	} else {
		delete(p.held, reason)
	}

	switch isPaused := len(p.held) > 0; {
	case isPaused && !wasPaused:
		p.consumer.PauseAll()
	case !isPaused && wasPaused:
		p.consumer.ResumeAll()
	}
}

// fetchPauseReason is the pausableConsumer one owner sees: its PauseAll and
// ResumeAll hold and release that owner's reason.
type fetchPauseReason struct {
	pauser *fetchPauser
	reason string
}

func (r fetchPauseReason) PauseAll()  { r.pauser.set(r.reason, true) }
func (r fetchPauseReason) ResumeAll() { r.pauser.set(r.reason, false) }

// fetchPauseFor returns the consumer lever for one pause reason. NewServer arms
// the shared pauser before any owner asks; a server built as a struct literal,
// as tests do, is armed here the same way.
func (v *Server) fetchPauseFor(reason string) pausableConsumer {
	if v.fetchPauser == nil {
		v.armFetchPauser(v.consumerClient)
	}

	return fetchPauseReason{pauser: v.fetchPauser, reason: reason}
}

// armFetchPauser shares consumer between the backpressure controller and the
// unmined transaction gate. The gate pauses fetching while a Kafka message waits
// for its checkpoint answer and a height read has failed since it began, because
// the consumer keeps fetching into per-partition queues with no bound while every
// handler waits. A read that succeeds, however slowly, never pauses.
//
// The pause is capped at the topic retention, as the backpressure controller's
// held pause is: past it the broker would delete records the consumer never
// fetched, which propagation has already acknowledged. At the cap fetching
// resumes, and fetched records queue in memory until reads recover.
func (v *Server) armFetchPauser(consumer pausableConsumer) {
	v.fetchPauser = newFetchPauser(consumer)

	v.unminedTxGate.SetStallHooks(
		func() {
			retention := v.kafkaTopicRetention()

			if retention > 0 {
				v.logger.Warnf("[Validator] pausing the Kafka transaction consumer for up to %s: the unmined transaction gate cannot read the best height to judge a message", retention)
			} else {
				v.logger.Warnf("[Validator] pausing the Kafka transaction consumer with no cap, because the topic retention is not a positive number of milliseconds (-1 means unlimited): the unmined transaction gate cannot read the best height to judge a message")
			}
			prometheusKafkaCheckpointPaused.Set(1)
			v.fetchPauser.holdCapped(fetchPauseCheckpoint, retention, func() {
				v.logger.Errorf("[Validator] the unmined transaction gate's pause on the Kafka transaction consumer reached the topic retention %s with height reads still failing; resuming so the broker does not delete records not yet fetched, which queue in memory until reads recover", retention)
				prometheusKafkaCheckpointPaused.Set(0)
			})
		},
		func() {
			v.logger.Infof("[Validator] the unmined transaction gate is answering again; releasing its pause on the Kafka transaction consumer")
			prometheusKafkaCheckpointPaused.Set(0)
			v.fetchPauser.set(fetchPauseCheckpoint, false)
		},
	)
}
