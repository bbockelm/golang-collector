package store

import (
	"context"
	"fmt"
	"testing"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/bbockelm/golang-collector/tracing"
	"github.com/bbockelm/golang-collector/tracing/tracingtest"
)

// TestFlushSpan checks that a read-triggered flush is recorded as a
// collector.store.flush child of the reader's span, with the batch's size.
func TestFlushSpan(t *testing.T) {
	under, err := NewDBBackend(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	b, err := NewBufferedBackend(under, 0, 100, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = b.Close() }()
	for _, text := range []string{`Name = "slot1@host.example"`, `Name = "slot2@host.example"`} {
		if err := b.UpdateOldText(context.Background(), StartdAd, text); err != nil {
			t.Fatal(err)
		}
	}

	rec := tracingtest.Install(t)
	ctx, parent := tracing.Start(context.Background(), "test.read", 0)
	if n, err := b.Len(ctx, StartdAd); err != nil || n != 2 {
		t.Fatalf("Len = %d, %v; want 2", n, err)
	}
	parent.End()

	flushes := tracingtest.Named(rec, "collector.store.flush")
	if len(flushes) != 1 {
		t.Fatalf("got %d flush spans, want 1", len(flushes))
	}
	f := flushes[0]
	if f.Parent().SpanID() != parent.SpanContext().SpanID() {
		t.Error("the flush span is not a child of the read that triggered it")
	}
	if v, _ := tracingtest.Attr(f, tracing.AttrFlushAds); v.AsInt64() != 2 {
		t.Errorf("%s = %d, want 2", tracing.AttrFlushAds, v.AsInt64())
	}
	tracingtest.AssertNoValueContains(t, rec, "slot1", "slot2")
}

// TestFlushLinksTracedUpdates checks that a flush links to the span of each traced
// update it carries (and only those), that the update's span is told it was buffered,
// that the links are capped at tracing.MaxFlushLinks with the rest counted, and that
// an invalidation deferred behind the flush is linked too.
func TestFlushLinksTracedUpdates(t *testing.T) {
	b, err := NewBufferedBackend(New(), time.Hour, 1000, nil) // the writer never fires on its own
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = b.Close() }()
	rec := tracingtest.Install(t)

	const traced = tracing.MaxFlushLinks + 3
	var updateSpans []trace.Span
	for i := range traced {
		ctx, span := tracing.Start(context.Background(), "test.update", trace.SpanKindInternal)
		if err := b.UpdateOldText(ctx, StartdAd, fmt.Sprintf(`Name = "slot%d@host.example"`, i)); err != nil {
			t.Fatal(err)
		}
		span.End()
		updateSpans = append(updateSpans, span)
	}
	// An untraced update in the same batch is not linked.
	if err := b.UpdateOldText(context.Background(), StartdAd, `Name = "untraced@host.example"`); err != nil {
		t.Fatal(err)
	}
	for _, s := range tracingtest.Named(rec, "test.update") {
		if v, ok := tracingtest.Attr(s, tracing.AttrUpdateBuffered); !ok || !v.AsBool() {
			t.Fatalf("buffered update's span has %s = %v, %v; want true", tracing.AttrUpdateBuffered, v.AsInterface(), ok)
		}
	}
	// Defer an invalidation behind the flush, as a stalled backend does.
	b.markStall("test")
	ictx, ispan := tracing.Start(context.Background(), "test.invalidate", trace.SpanKindInternal)
	if _, err := b.Invalidate(ictx, StartdAd, `Name == "slot0@host.example"`, nil); err != nil {
		t.Fatal(err)
	}
	ispan.End()
	if v, ok := tracingtest.Attr(tracingtest.Named(rec, "test.invalidate")[0], tracing.AttrInvalidateDeferred); !ok || !v.AsBool() {
		t.Errorf("deferred invalidation's span has %s = %v, %v; want true", tracing.AttrInvalidateDeferred, v.AsInterface(), ok)
	}

	f := flushCarrying(t, b, rec)
	if f.Parent().IsValid() {
		t.Error("a background flush has a parent; it should be a root that links")
	}
	if n := len(f.Links()); n != tracing.MaxFlushLinks {
		t.Errorf("flush has %d links, want the cap %d", n, tracing.MaxFlushLinks)
	}
	// traced updates + 1 invalidation, of which MaxFlushLinks are linked.
	if v, _ := tracingtest.Attr(f, tracing.AttrFlushLinksDropped); v.AsInt64() != traced+1-tracing.MaxFlushLinks {
		t.Errorf("%s = %d, want %d", tracing.AttrFlushLinksDropped, v.AsInt64(), traced+1-tracing.MaxFlushLinks)
	}
	linked := 0
	for _, s := range updateSpans {
		if tracingtest.Linked(f, s.SpanContext()) {
			linked++
		}
	}
	if linked != tracing.MaxFlushLinks {
		t.Errorf("%d of the update spans are linked, want %d", linked, tracing.MaxFlushLinks)
	}
	tracingtest.AssertNoValueContains(t, rec, "slot", "untraced", "host.example")
}

// flushCarrying flushes b, waits for any flush the background writer had in progress
// (a deferred invalidation signals it), and returns the one flush span that carried
// work: a flush snapshots the buffer and the invalidation queue together, so exactly
// one does. Any other is an empty flush that lost the race.
func flushCarrying(t *testing.T, b *BufferedBackend, rec *tracetest.SpanRecorder) sdktrace.ReadOnlySpan {
	t.Helper()
	if err := b.flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	b.flushMu.Lock()
	b.flushMu.Unlock() //nolint:staticcheck // waiting for an in-progress flush to end
	var carrying []sdktrace.ReadOnlySpan
	for _, f := range tracingtest.Named(rec, "collector.store.flush") {
		ads, _ := tracingtest.Attr(f, tracing.AttrFlushAds)
		inv, _ := tracingtest.Attr(f, tracing.AttrFlushInvalidations)
		if ads.AsInt64()+inv.AsInt64() > 0 {
			carrying = append(carrying, f)
		}
	}
	if len(carrying) != 1 {
		t.Fatalf("got %d flush spans that carried work, want 1", len(carrying))
	}
	return carrying[0]
}

// TestFlushLinksDeferredInvalidation checks that a flush carrying only a deferred
// invalidation links to the invalidation's span.
func TestFlushLinksDeferredInvalidation(t *testing.T) {
	b, err := NewBufferedBackend(New(), time.Hour, 1000, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = b.Close() }()
	rec := tracingtest.Install(t)
	b.markStall("test")
	ctx, span := tracing.Start(context.Background(), "test.invalidate", trace.SpanKindInternal)
	if _, err := b.Invalidate(ctx, StartdAd, `Name == "zz-constraint-marker"`, nil); err != nil {
		t.Fatal(err)
	}
	span.End()
	f := flushCarrying(t, b, rec)
	if !tracingtest.Linked(f, span.SpanContext()) {
		t.Fatal("the flush that applied a deferred invalidation does not link to its span")
	}
	if v, _ := tracingtest.Attr(f, tracing.AttrFlushInvalidations); v.AsInt64() != 1 {
		t.Errorf("%s = %d, want 1", tracing.AttrFlushInvalidations, v.AsInt64())
	}
	tracingtest.AssertNoValueContains(t, rec, "zz-constraint-marker")
}

// TestUntracedEnqueueNoTracingWork checks that buffering an update records no span
// reference when the update is untraced or tracing is off, even with a sampled span
// on ctx, and that the tracing check adds no allocation to the enqueue path.
func TestUntracedEnqueueNoTracingWork(t *testing.T) {
	b, err := NewBufferedBackend(New(), time.Hour, 1<<20, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = b.Close() }()
	tracingtest.Install(t)
	sampledCtx, span := tracing.Start(context.Background(), "test.update", trace.SpanKindInternal)
	defer span.End()
	tracing.SetEnabled(false)
	if err := b.UpdateOldText(sampledCtx, StartdAd, `Name = "off@host.example"`); err != nil {
		t.Fatal(err)
	}
	for _, p := range b.buf {
		if p.Span.IsValid() {
			t.Error("tracing off: a buffered update recorded a span reference")
		}
	}

	text := `Name = "alloc@host.example"`
	measure := func(ctx context.Context) float64 {
		return testing.AllocsPerRun(500, func() { _ = b.UpdateOldText(ctx, StartdAd, text) })
	}
	off := measure(sampledCtx)
	tracing.SetEnabled(true)
	onUntraced := measure(context.Background())
	if onUntraced != off {
		t.Errorf("enqueue allocates %v with tracing on and an untraced update, %v with tracing off; tracing must add none", onUntraced, off)
	}
	if tracing.RefFromContext(context.Background()).IsValid() {
		t.Error("RefFromContext of a context with no span is valid")
	}
}
