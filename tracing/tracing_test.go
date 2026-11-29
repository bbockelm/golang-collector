package tracing

import (
	"context"
	"testing"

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
