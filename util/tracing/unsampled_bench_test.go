package tracing

import (
	"bytes"
	"context"
	"testing"

	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/ordishs/gocore"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// setupRatioTracer installs a real SDK provider with the production sampler
// (parent-based ratio, wrapped in the override sampler) and enables tracing.
// It returns a restore function.
func setupRatioTracer(tb testing.TB, ratio float64) func() {
	tb.Helper()

	originalEnabled := IsTracingEnabled()
	originalProvider := otel.GetTracerProvider()

	provider := sdktrace.NewTracerProvider(
		sdktrace.WithSyncer(tracetest.NewNoopExporter()),
		sdktrace.WithSampler(newOverrideSampler(
			sdktrace.ParentBased(sdktrace.TraceIDRatioBased(ratio)),
		)),
	)
	otel.SetTracerProvider(provider)
	SetTracingEnabled(true)

	return func() {
		_ = provider.Shutdown(context.Background())
		otel.SetTracerProvider(originalProvider)
		SetTracingEnabled(originalEnabled)
	}
}

// unsampledParentContext returns a context carrying an unsampled root span, as
// the validator sees for ~99% of transactions at tracing_SampleRate=0.01.
func unsampledParentContext(tb testing.TB) (context.Context, func(...error)) {
	tb.Helper()

	ctx, span, endFn := Tracer("bench").Start(context.Background(), "root")
	if span.SpanContext().IsSampled() {
		tb.Fatal("expected an unsampled root span with a ratio of 0")
	}

	return ctx, endFn
}

// BenchmarkStart_EnabledUnsampled_ValidatorHotPath mirrors the per-transaction
// child spans in the validator with tracing enabled at a low sample rate: an
// unsampled parent in the context, a parent stat, a histogram and a DEBUG log
// message on a logger running at INFO.
func BenchmarkStart_EnabledUnsampled_ValidatorHotPath(b *testing.B) {
	defer setupRatioTracer(b, 0)()

	ctx, endRoot := unsampledParentContext(b)
	defer endRoot()

	logger := ulogger.NewZeroLogger("bench", ulogger.WithLevel("INFO"), ulogger.WithWriter(&bytes.Buffer{}))
	histogram := prometheus.NewHistogram(prometheus.HistogramOpts{Name: "bench_unsampled_hot", Help: "bench"})
	parentStat := gocore.NewStat("bench-parent")
	tracer := Tracer("bench")

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		_, _, endFn := tracer.Start(ctx, "Validator:validateTransaction",
			WithParentStat(parentStat),
			WithHistogram(histogram),
			WithDebugLogMessage(logger, "[validateTransaction][%s] validating transaction", "abc123"),
		)
		endFn()
	}
}

// BenchmarkStart_EnabledUnsampled_NoOptions mirrors an option-less child span
// (e.g. aerospike:Create) under an unsampled parent.
func BenchmarkStart_EnabledUnsampled_NoOptions(b *testing.B) {
	defer setupRatioTracer(b, 0)()

	ctx, endRoot := unsampledParentContext(b)
	defer endRoot()

	tracer := Tracer("bench")

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		_, _, endFn := tracer.Start(ctx, "aerospike:Create")
		endFn()
	}
}

// BenchmarkStart_EnabledUnsampled_Root mirrors a root span (no parent in the
// context) that the sampler drops.
func BenchmarkStart_EnabledUnsampled_Root(b *testing.B) {
	defer setupRatioTracer(b, 0)()

	tracer := Tracer("bench")
	ctx := context.Background()
	parentStat := gocore.NewStat("bench-root-parent")

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		_, _, endFn := tracer.Start(ctx, "ValidateTransactionBatch", WithParentStat(parentStat))
		endFn()
	}
}
