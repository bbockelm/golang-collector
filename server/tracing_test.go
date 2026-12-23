package server

import (
	"context"
	"testing"
	"time"

	"github.com/htcondor/cedar/commands"
	htcondor "github.com/htcondor/golang-htcondor"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/bbockelm/golang-collector/store"
	"github.com/bbockelm/golang-collector/tracing"
	"github.com/bbockelm/golang-collector/tracing/tracingtest"
)

// Distinctive values that appear only in the ads and the constraint below, so a span
// that recorded either would contain them.
const (
	traceSecretValue      = "zz-ad-value-marker"
	traceConstraintMarker = "zz-constraint-marker"
)

// TestQuerySpan checks the collector.query span of a single-type query: the command,
// table, shape of the query and what it sent are recorded, and neither the constraint
// nor any ad value is.
func TestQuerySpan(t *testing.T) {
	st, addr, stop := startCollector(t)
	defer stop()

	ctx, cancel := context.WithTimeout(htcondor.WithSecurityConfig(context.Background(), plaintextSec()), 10*time.Second)
	defer cancel()
	col := htcondor.NewCollector(addr)
	for _, ad := range []string{
		`[MyType="Machine"; Name="slot1@host.example"; Cpus=8; Note="` + traceSecretValue + `"; MyAddress="<192.0.2.1:9618>"]`,
		`[MyType="Machine"; Name="slot2@host.example"; Cpus=2; Note="` + traceSecretValue + `"; MyAddress="<192.0.2.1:9618>"]`,
	} {
		if err := col.Advertise(ctx, mustAd(t, ad), &htcondor.AdvertiseOptions{Command: commands.UPDATE_STARTD_AD}); err != nil {
			t.Fatalf("advertise: %v", err)
		}
	}
	waitUntil(t, "the updates to be stored", func() bool { return mustLen(t, st, store.StartdAd) == 2 })

	rec := tracingtest.Install(t)
	queryAd := mustAd(t, `[MyType="Query"; TargetType="Machine"; Requirements = Cpus > 4 && Note =!= "`+traceConstraintMarker+`"; Projection = "Name Cpus Note"]`)
	got := runQuery(t, addr, commands.QUERY_STARTD_ADS, queryAd)
	if len(got) != 1 {
		t.Fatalf("query returned %d ads, want 1", len(got))
	}
	stop() // the handler's span ends when it returns; stop waits for it

	spans := tracingtest.Named(rec, spanQuery)
	if len(spans) != 1 {
		t.Fatalf("got %d %s spans, want 1", len(spans), spanQuery)
	}
	span := spans[0]
	if span.SpanKind() != trace.SpanKindServer {
		t.Errorf("span kind = %v, want server (no incoming trace context)", span.SpanKind())
	}
	want := map[string]any{
		string(tracing.AttrCommand):           "QUERY_STARTD_ADS",
		string(tracing.AttrAdType):            "Startd",
		string(tracing.AttrConstraintPresent): true,
		string(tracing.AttrProjection):        int64(3),
		string(tracing.AttrLimit):             int64(0),
		string(tracing.AttrRedacted):          true,
		string(tracing.AttrAds):               int64(1),
	}
	for k, v := range want {
		val, ok := tracingtest.Attr(span, attribute.Key(k))
		if !ok {
			t.Errorf("attribute %s missing", k)
			continue
		}
		if val.AsInterface() != v {
			t.Errorf("attribute %s = %v, want %v", k, val.AsInterface(), v)
		}
	}
	for _, k := range []string{string(tracing.AttrPath), string(tracing.AttrBytes), string(tracing.AttrMatchMS), string(tracing.AttrWriteMS), string(tracing.AttrFirstAdMS)} {
		if _, ok := tracingtest.Attr(span, attribute.Key(k)); !ok {
			t.Errorf("attribute %s missing", k)
		}
	}
	if v, _ := tracingtest.Attr(span, tracing.AttrBytes); v.AsInt64() <= 0 {
		t.Errorf("%s = %d, want > 0", tracing.AttrBytes, v.AsInt64())
	}
	tracingtest.AssertNoValueContains(t, rec, traceSecretValue, traceConstraintMarker, "Cpus > 4")
}

// TestMultiQuerySpan checks that QUERY_MULTIPLE_ADS records one collector.query span
// with a collector.query.table child per target type, each with its own counts.
func TestMultiQuerySpan(t *testing.T) {
	st, addr, stop := startCollector(t)
	defer stop()
	advertiseMultiQueryFixture(t, addr)
	waitUntil(t, "the updates to be stored", func() bool {
		return mustLen(t, st, store.StartdAd) == 2 && mustLen(t, st, store.SubmitterAd) == 1
	})

	rec := tracingtest.Install(t)
	queryAd := mustAd(t, `[MyType="Query"; TargetType="Submitter,Machine"; MachineRequirements = Cpus > 5; MachineProjection="Name MyType"]`)
	got := runQuery(t, addr, commands.QUERY_MULTIPLE_ADS, queryAd)
	if len(got) != 2 {
		t.Fatalf("multi-query returned %d ads, want 2", len(got))
	}
	stop()

	parents := tracingtest.Named(rec, spanQuery)
	if len(parents) != 1 {
		t.Fatalf("got %d %s spans, want 1", len(parents), spanQuery)
	}
	parent := parents[0]
	if v, _ := tracingtest.Attr(parent, tracing.AttrTargets); v.AsInt64() != 2 {
		t.Errorf("%s = %d, want 2", tracing.AttrTargets, v.AsInt64())
	}
	if v, _ := tracingtest.Attr(parent, tracing.AttrCommand); v.AsString() != "QUERY_MULTIPLE_ADS" {
		t.Errorf("%s = %q, want QUERY_MULTIPLE_ADS", tracing.AttrCommand, v.AsString())
	}
	children := tracingtest.Named(rec, spanQueryTable)
	if len(children) != 2 {
		t.Fatalf("got %d %s spans, want 2", len(children), spanQueryTable)
	}
	byType := map[string]int64{}
	for _, c := range children {
		if c.Parent().SpanID() != parent.SpanContext().SpanID() {
			t.Errorf("%s is not a child of the %s span", spanQueryTable, spanQuery)
		}
		at, _ := tracingtest.Attr(c, tracing.AttrAdType)
		ads, _ := tracingtest.Attr(c, tracing.AttrAds)
		byType[at.AsString()] = ads.AsInt64()
	}
	if byType["Startd"] != 1 || byType["Submitter"] != 1 {
		t.Errorf("ads per table = %v, want Startd:1 Submitter:1", byType)
	}
	tracingtest.AssertNoValueContains(t, rec, "Cpus > 5")
}

// TestQueryUntracedWhenDisabled checks that with tracing off a query records nothing,
// even with a TracerProvider installed.
func TestQueryUntracedWhenDisabled(t *testing.T) {
	_, addr, stop := startCollector(t)
	defer stop()
	rec := tracingtest.Install(t)
	tracing.SetEnabled(false)
	_ = runQuery(t, addr, commands.QUERY_STARTD_ADS, mustAd(t, `[MyType="Query"; TargetType="Machine"]`))
	stop()
	if n := len(rec.Ended()); n != 0 {
		t.Fatalf("recorded %d spans with tracing disabled, want 0", n)
	}
}
