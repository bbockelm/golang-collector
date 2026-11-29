package tracing

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

func TestServerKind(t *testing.T) {
	cfg := trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}, TraceFlags: trace.FlagsSampled}
	local := trace.NewSpanContext(cfg)
	cfg.Remote = true
	remote := trace.NewSpanContext(cfg)
	for name, tc := range map[string]struct {
		ctx  context.Context
		want trace.SpanKind
	}{
		"no parent":     {context.Background(), trace.SpanKindServer},
		"remote parent": {trace.ContextWithRemoteSpanContext(context.Background(), remote), trace.SpanKindServer},
		"local parent":  {trace.ContextWithSpanContext(context.Background(), local), trace.SpanKindInternal},
	} {
		if got := ServerKind(tc.ctx); got != tc.want {
			t.Errorf("%s: ServerKind = %v, want %v", name, got, tc.want)
		}
	}
}

func TestDBRPCTraceContext(t *testing.T) {
	sc := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1, 2}, SpanID: trace.SpanID{3, 4}, TraceFlags: trace.FlagsSampled})
	ctx := trace.ContextWithSpanContext(context.Background(), sc)

	prev := SetEnabled(false)
	defer SetEnabled(prev)
	if _, ok := DBRPCTraceContext(ctx); ok {
		t.Error("reported a trace context with tracing disabled")
	}
	SetEnabled(true)
	tc, ok := DBRPCTraceContext(ctx)
	if !ok || tc.TraceID != [16]byte(sc.TraceID()) || tc.SpanID != [8]byte(sc.SpanID()) || !tc.Sampled() {
		t.Errorf("DBRPCTraceContext = %+v, %v; want the span's context, sampled", tc, ok)
	}
	if _, ok := DBRPCTraceContext(context.Background()); ok {
		t.Error("reported a trace context for a context with no span")
	}
}

// TestStartChildOnlyInSampledTrace checks that StartChild never roots a trace, even
// under a sampler that would record any root, and never continues an unsampled one:
// an update or invalidation is spanned only inside a trace someone sampled.
func TestStartChildOnlyInSampledTrace(t *testing.T) {
	tp := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.AlwaysSample()))
	defer func() { _ = tp.Shutdown(context.Background()) }()
	prevTP := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	defer otel.SetTracerProvider(prevTP)
	prev := SetEnabled(true)
	defer SetEnabled(prev)

	cfg := trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}}
	unsampled := trace.ContextWithRemoteSpanContext(context.Background(), trace.NewSpanContext(cfg))
	cfg.TraceFlags = trace.FlagsSampled
	sampled := trace.ContextWithRemoteSpanContext(context.Background(), trace.NewSpanContext(cfg))

	for name, ctx := range map[string]context.Context{"no parent": context.Background(), "unsampled parent": unsampled} {
		got, span := StartChild(ctx, "x", trace.SpanKindInternal)
		if span.IsRecording() || got != ctx {
			t.Errorf("%s: StartChild started a span", name)
		}
	}
	_, span := StartChild(sampled, "x", trace.SpanKindInternal)
	if !span.IsRecording() || span.SpanContext().TraceID() != cfg.TraceID {
		t.Error("StartChild did not continue a sampled trace")
	}
	span.End()
}

// TestRefFromContext checks that a SpanRef is taken only from a sampled span: an
// unsampled one is not carried to a flush or a forward.
func TestRefFromContext(t *testing.T) {
	prev := SetEnabled(true)
	defer SetEnabled(prev)
	cfg := trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}}
	if r := RefFromContext(trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(cfg))); r.IsValid() {
		t.Error("an unsampled span gave a SpanRef")
	}
	cfg.TraceFlags = trace.FlagsSampled
	r := RefFromContext(trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(cfg)))
	if !r.IsValid() || r.TraceID != cfg.TraceID || r.SpanID != cfg.SpanID || !r.SpanContext().IsSampled() {
		t.Errorf("RefFromContext = %+v, want the sampled span", r)
	}
}
