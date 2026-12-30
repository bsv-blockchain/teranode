package tracing

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test/mocklogger"
	"github.com/ordishs/gocore"
	"github.com/stretchr/testify/require"
)

// leveledMockLogger is a mock logger that reports a fixed log level, including
// through the Duplicate and WithTraceContext copies the span end path uses.
type leveledMockLogger struct {
	*mocklogger.MockLogger
	level int
}

func newLeveledMockLogger(level int) *leveledMockLogger {
	return &leveledMockLogger{MockLogger: mocklogger.NewTestLogger(), level: level}
}

func (l *leveledMockLogger) LogLevel() int { return l.level }

func (l *leveledMockLogger) Duplicate(_ ...ulogger.Option) ulogger.Logger { return l }

func (l *leveledMockLogger) WithTraceContext(_ context.Context) ulogger.Logger { return l }

func TestStart_DebugMessageBelowLoggerLevelIsDropped(t *testing.T) {
	logger := newLeveledMockLogger(ulogger.LogLevelInfo)

	_, _, endFn := Tracer("test").Start(context.Background(), "op",
		WithDebugLogMessage(logger, "debug %s", "x"),
	)
	endFn(errors.NewProcessingError("boom"))

	logger.AssertNumberOfCalls(t, "Debugf", 0)
	logger.AssertNumberOfCalls(t, "Errorf", 0)
}

func TestStart_DebugMessageAtDebugLevelIsKept(t *testing.T) {
	logger := newLeveledMockLogger(ulogger.LogLevelDebug)

	_, _, endFn := Tracer("test").Start(context.Background(), "op",
		WithDebugLogMessage(logger, "debug %s", "x"),
	)
	endFn()

	// once at span start, once at span end
	logger.AssertNumberOfCalls(t, "Debugf", 2)
}

func TestStart_WarnMessageBelowLoggerLevelIsDropped(t *testing.T) {
	logger := newLeveledMockLogger(ulogger.LogLevelError)

	_, _, endFn := Tracer("test").Start(context.Background(), "op",
		WithWarnLogMessage(logger, "warn %s", "x"),
	)
	endFn(errors.NewProcessingError("boom"))

	logger.AssertNumberOfCalls(t, "Warnf", 0)
	logger.AssertNumberOfCalls(t, "Errorf", 0)
}

// An INFO message is promoted to Errorf when the span ends with an error, which
// a logger at WARN still writes, so it must not be dropped.
func TestStart_InfoMessageWithErrorStillLogsAtWarnLevel(t *testing.T) {
	logger := newLeveledMockLogger(ulogger.LogLevelWarning)

	_, _, endFn := Tracer("test").Start(context.Background(), "op",
		WithLogMessage(logger, "info %s", "x"),
	)
	endFn(errors.NewProcessingError("boom"))

	logger.AssertNumberOfCalls(t, "Errorf", 1)
}

func TestStart_UnsampledSpanSkipsStat(t *testing.T) {
	defer setupRatioTracer(t, 0)()

	ctx, endRoot := unsampledParentContext(t)
	defer endRoot()

	parentStat := gocore.NewStat("unsampled-parent")

	childCtx, _, endFn := Tracer("test").Start(ctx, "child", WithParentStat(parentStat))
	endFn()

	require.Nil(t, childCtx.Value(statsKey{}), "no gocore.Stat should be built for an unsampled span")
}

func TestStart_UnsampledRootSkipsStat(t *testing.T) {
	defer setupRatioTracer(t, 0)()

	ctx, span, endFn := Tracer("test").Start(context.Background(), "root",
		WithParentStat(gocore.NewStat("unsampled-root-parent")),
	)
	endFn()

	require.False(t, span.SpanContext().IsSampled())
	require.Nil(t, ctx.Value(statsKey{}), "no gocore.Stat should be built for an unsampled root span")
}

func TestStart_SampledSpanBuildsStat(t *testing.T) {
	defer setupRatioTracer(t, 1)()

	parentStat := gocore.NewStat("sampled-parent")

	ctx, span, endFn := Tracer("test").Start(context.Background(), "root", WithParentStat(parentStat))
	endFn()

	require.True(t, span.SpanContext().IsSampled())

	stat, ok := ctx.Value(statsKey{}).(*gocore.Stat)
	require.True(t, ok, "a sampled span should carry a gocore.Stat")
	require.NotNil(t, stat)
}

// A per-span override that forces sampling under an unsampled parent still
// gets a recording span and its Stat.
func TestStart_ForcedSampleUnderUnsampledParentBuildsStat(t *testing.T) {
	defer setupRatioTracer(t, 0)()

	ctx, endRoot := unsampledParentContext(t)
	defer endRoot()

	childCtx, span, endFn := Tracer("test").Start(ctx, "child",
		WithAlwaysSample(),
		WithParentStat(gocore.NewStat("forced-parent")),
	)
	endFn()

	require.True(t, span.SpanContext().IsSampled())
	require.NotNil(t, childCtx.Value(statsKey{}))
}

// A short-circuited child of an unsampled parent with nothing to finalise gets
// the shared no-op end function, so ending it allocates nothing.
func TestStart_UnsampledChildNoOptionsDoesNotAllocate(t *testing.T) {
	defer setupRatioTracer(t, 0)()

	ctx, endRoot := unsampledParentContext(t)
	defer endRoot()

	tracer := Tracer("test")

	allocs := testing.AllocsPerRun(1000, func() {
		_, _, endFn := tracer.Start(ctx, "aerospike:Create")
		endFn()
	})

	require.Zero(t, allocs)
}
