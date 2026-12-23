package source

import (
	"context"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/bbockelm/golang-collector/negotiator"
	"github.com/bbockelm/golang-collector/store"
	"github.com/bbockelm/golang-collector/tracing"
	"github.com/bbockelm/golang-collector/tracing/tracingtest"
)

// TestSnapshotQuerySpans runs a snapshot inside a traced span from both sources and
// checks one negotiator.snapshot.query child per table, with its ad count, and that
// no span records a name, an address or the claim id the pool holds.
func TestSnapshotQuerySpans(t *testing.T) {
	st := store.New()
	seedRemotePool(t, st)
	addr, stop := startTestCollector(t, st)
	defer stop()

	remote, err := NewRemote(Config{CollectorAddr: addr, Security: plaintextSec(), SubmitterConstraint: "IdleJobs >= 0"})
	if err != nil {
		t.Fatal(err)
	}
	embedded, err := NewEmbedded(st, Config{SubmitterConstraint: "IdleJobs >= 0"})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		src  negotiator.AdSource
		kind trace.SpanKind
	}{{"remote", remote, trace.SpanKindClient}, {"embedded", embedded, trace.SpanKindInternal}} {
		t.Run(tc.name, func(t *testing.T) {
			rec := tracingtest.Install(t)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			ctx, root := tracing.Start(ctx, "test.cycle", trace.SpanKindInternal)
			if _, err := tc.src.Snapshot(ctx); err != nil {
				t.Fatal(err)
			}
			root.End()

			want := map[string]struct {
				ads         int64
				constrained bool
			}{
				"Startd":    {2, false},
				"Submitter": {2, true},
				"StartdPvt": {1, false},
			}
			spans := tracingtest.Named(rec, SpanQuery)
			if len(spans) != len(want) {
				t.Fatalf("%d query spans, want %d", len(spans), len(want))
			}
			for _, s := range spans {
				if s.Parent().SpanID() != root.SpanContext().SpanID() {
					t.Errorf("query span is not the snapshot caller's child")
				}
				if s.SpanKind() != tc.kind {
					t.Errorf("query span kind %v, want %v", s.SpanKind(), tc.kind)
				}
				table, _ := tracingtest.Attr(s, tracing.AttrAdType)
				w, ok := want[table.AsString()]
				if !ok {
					t.Errorf("query span for unexpected table %q", table.AsString())
					continue
				}
				tracingtest.AssertAttrs(t, s, map[string]any{
					"condor.query.ads":                w.ads,
					"condor.query.constraint_present": w.constrained,
				})
				if tc.name == "remote" && table.AsString() == "StartdPvt" {
					if v, ok := tracingtest.Attr(s, attribute.Key("condor.negotiator.bytes_received")); !ok || v.AsInt64() <= 0 {
						t.Errorf("private-ad query span has no bytes received")
					}
				}
			}
			tracingtest.AssertNoValueContains(t, rec, "alice", "bob", "pool.test", "10.0.0.", "remote-claim", "IdleJobs", addr)
		})
	}
}

// TestSnapshotUntracedStartsNoSpan checks that a snapshot outside a sampled trace
// starts no query span, with tracing on.
func TestSnapshotUntracedStartsNoSpan(t *testing.T) {
	st := store.New()
	seedRemotePool(t, st)
	src, err := NewEmbedded(st, Config{})
	if err != nil {
		t.Fatal(err)
	}
	rec := tracingtest.Install(t)
	if _, err := src.Snapshot(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n := len(rec.Ended()); n != 0 {
		t.Errorf("an untraced snapshot recorded %d spans", n)
	}
}
