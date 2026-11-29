// Package tracingtest installs an in-memory TracerProvider for tests of the
// collector's span sites.
package tracingtest

import (
	"context"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/bbockelm/golang-collector/tracing"
)

// Install makes the global TracerProvider one that records every root span into the
// returned recorder (AlwaysSample, so a test needs no incoming trace context), and
// enables the collector's span sites. Cleanup restores both. Tests that call it must
// not run in parallel with other tests that trace.
func Install(t testing.TB) *tracetest.SpanRecorder {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
		sdktrace.WithSpanProcessor(rec),
	)
	prevTP := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	prevOn := tracing.SetEnabled(true)
	t.Cleanup(func() {
		tracing.SetEnabled(prevOn)
		otel.SetTracerProvider(prevTP)
		_ = tp.Shutdown(context.Background())
	})
	return rec
}

// Named returns the ended spans called name.
func Named(rec *tracetest.SpanRecorder, name string) []sdktrace.ReadOnlySpan {
	var out []sdktrace.ReadOnlySpan
	for _, s := range rec.Ended() {
		if s.Name() == name {
			out = append(out, s)
		}
	}
	return out
}

// Attr returns span's attribute key, and whether it is set.
func Attr(span sdktrace.ReadOnlySpan, key attribute.Key) (attribute.Value, bool) {
	for _, kv := range span.Attributes() {
		if kv.Key == key {
			return kv.Value, true
		}
	}
	return attribute.Value{}, false
}

// AssertNoValueContains fails the test if any ended span's name, attribute (key or
// value), event, link attribute or status description contains one of secrets.
func AssertNoValueContains(t testing.TB, rec *tracetest.SpanRecorder, secrets ...string) {
	t.Helper()
	for _, s := range rec.Ended() {
		texts := []string{s.Name(), s.Status().Description}
		for _, kv := range s.Attributes() {
			texts = append(texts, string(kv.Key), kv.Value.String())
		}
		for _, ev := range s.Events() {
			texts = append(texts, ev.Name)
			for _, kv := range ev.Attributes {
				texts = append(texts, string(kv.Key), kv.Value.String())
			}
		}
		for _, l := range s.Links() {
			for _, kv := range l.Attributes {
				texts = append(texts, string(kv.Key), kv.Value.String())
			}
		}
		for _, text := range texts {
			for _, secret := range secrets {
				if strings.Contains(text, secret) {
					t.Errorf("span %s records %q, which contains %q", s.Name(), text, secret)
				}
			}
		}
	}
}

// AssertAttrs fails the test unless span has each attribute in want with that value
// (an int64, float64, bool or string).
func AssertAttrs(t testing.TB, span sdktrace.ReadOnlySpan, want map[string]any) {
	t.Helper()
	for k, v := range want {
		got, ok := Attr(span, attribute.Key(k))
		if !ok {
			t.Errorf("span %s: attribute %s missing", span.Name(), k)
			continue
		}
		if got.AsInterface() != v {
			t.Errorf("span %s: attribute %s = %v (%T), want %v (%T)", span.Name(), k, got.AsInterface(), got.AsInterface(), v, v)
		}
	}
}

// Linked reports whether span has a link to the span sc names.
func Linked(span sdktrace.ReadOnlySpan, sc trace.SpanContext) bool {
	for _, l := range span.Links() {
		if l.SpanContext.TraceID() == sc.TraceID() && l.SpanContext.SpanID() == sc.SpanID() {
			return true
		}
	}
	return false
}
