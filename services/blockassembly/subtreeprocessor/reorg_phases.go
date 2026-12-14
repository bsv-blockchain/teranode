package subtreeprocessor

import (
	"fmt"
	"strings"
	"time"

	"github.com/bsv-blockchain/teranode/ulogger"
)

// phaseTimer gives each phase of a long block-assembly operation (a fork reorg, a reset) its wall
// time: one debug line per phase as it ends, one observation of
// teranode_subtreeprocessor_reorg_phase_seconds{op,phase}, and one summary line at the end with the
// counts and every phase. A phase that repeats, such as each forward step of a reorg, is logged and
// observed each time.
//
// The counts of a fork reorg's summary line come in the order they are recorded: tip_to_start_ms
// (only when the request carries when the announcement pass started), pending, tx_map, queue;
// then for each forward step: remainder, hits, last_hit_position (the index of the last node the
// block mined in the remainder pass's input: the chained subtrees minus the ones the block shares,
// then the current subtree; -1 when there is none) and drain_queue (unless the step skips the drain), then d2; then
// mark_true and mark_false. A step without a remainder pass records -1 for remainder, hits, and
// last_hit_position, so every d2 has a preceding count group in the same order.
//
// The fast path's final drain runs after the reorg has answered and has its own timer, op
// "reorgDrain", with one phase and one count, fast_drain_queue (the queue length when the drain
// starts). The phase is fast_drain, or after_last_phase when the drain itself returns an error; a
// disk tx map write failure seen by the flush after it still records fast_drain. A fork reorg the
// fast path applied has no drain_queue in its own summary line: the fast path does not run the
// forward steps that record it.
//
// While such an operation runs, the processor holds its timer in stp.phases, so the steps it calls
// (moveForwardBlock, the remainder pass) report their sub-phases without new parameters. Outside one
// stp.phases is nil, and every method of a nil timer does nothing. Only the processor goroutine
// touches it.
type phaseTimer struct {
	op          string
	logger      ulogger.Logger
	clock       clock
	start, last time.Time
	counts      []phaseCount
	timings     []phaseTiming
	failed      bool
}

type phaseCount struct {
	name  string
	value int
}

type phaseTiming struct {
	name     string
	duration time.Duration
}

func newPhaseTimer(op string, logger ulogger.Logger, c clock) *phaseTimer {
	initPrometheusMetrics()

	now := c.Now()

	return &phaseTimer{op: op, logger: logger, clock: c, start: now, last: now}
}

// count records a size for the summary line.
func (p *phaseTimer) count(name string, value int) {
	if p == nil {
		return
	}

	p.counts = append(p.counts, phaseCount{name, value})
}

// skipRemainderCounts keeps forward-step count groups aligned when there is no remainder pass.
func (p *phaseTimer) skipRemainderCounts() {
	p.count("remainder", -1)
	p.count("hits", -1)
	p.count("last_hit_position", -1)
}

// done ends the phase that started when the previous phase ended (or the timer started).
func (p *phaseTimer) done(phase string) {
	if p == nil {
		return
	}

	now := p.clock.Now()
	d := now.Sub(p.last)
	p.last = now
	p.timings = append(p.timings, phaseTiming{phase, d})

	// Debug: the summary line repeats every phase at Info, and the histogram has them in production.
	p.logger.Debugf("[%s] phase %s took %s", p.op, phase, d)
	prometheusSubtreeProcessorReorgPhase.WithLabelValues(p.op, phase).Observe(d.Seconds())
}

// fail records the time since the last phase as after_last_phase, once. A failed operation calls
// it before the cleanup that follows a failure (disk_map_cleanup in a reorg, the drain's bookkeeping
// in reorgDrain), which does not count as the phase that failed. A failing forward step's own
// deferred rollback (moveForwardBlockDeferringDrain) runs before fail is reached, so
// after_last_phase includes it.
func (p *phaseTimer) fail() {
	if p == nil || p.failed {
		return
	}

	p.failed = true
	p.done("after_last_phase")
}

// finish logs the summary line: the total, the counts, and every phase in order. When the operation
// failed it first records the time since the last phase as after_last_phase, which is the phase
// that failed. A success records no such phase: the tail to the deferred call is not a phase, and
// a dashboard reads after_last_phase as a failure.
func (p *phaseTimer) finish(failed bool) {
	if p == nil {
		return
	}

	if failed {
		p.fail()
	}

	var b strings.Builder

	fmt.Fprintf(&b, "[%s] phases total=%s", p.op, p.last.Sub(p.start))

	for _, c := range p.counts {
		fmt.Fprintf(&b, " %s=%d", c.name, c.value)
	}

	for _, t := range p.timings {
		fmt.Fprintf(&b, " %s=%s", t.name, t.duration)
	}

	p.logger.Infof("%s", b.String())
}

// startPhases installs a timer for op as stp.phases and returns the function that logs its summary
// and removes it.
func (stp *SubtreeProcessor) startPhases(op string, errp *error) (finish func()) {
	stp.phases = newPhaseTimer(op, stp.logger, stp.clock)

	return func() {
		r := recover()
		stp.phases.finish(*errp != nil || r != nil)
		stp.phases = nil
		if r != nil {
			panic(r)
		}
	}
}

// reportTipToStart records how long the request that started this reorg waited, from block
// assembly starting the announcement pass behind it (the processor's queue wait included, and any
// earlier move in the same pass) to now: the tip_to_start_ms count and an observation of
// reorg_tip_to_start_seconds. A request that did not say when the pass started reports nothing.
func (stp *SubtreeProcessor) reportTipToStart() {
	if stp.reorgTipSeenAt.IsZero() {
		return
	}

	d := max(stp.clock.Now().Sub(stp.reorgTipSeenAt), 0)

	stp.phases.count("tip_to_start_ms", int(d.Milliseconds()))
	prometheusSubtreeProcessorReorgTipToStart.Observe(d.Seconds())
}
