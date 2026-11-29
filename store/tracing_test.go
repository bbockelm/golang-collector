package store

import (
	"context"
	"testing"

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
