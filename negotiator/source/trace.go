package source

import (
	"context"

	"go.opentelemetry.io/otel/trace"

	"github.com/bbockelm/golang-collector/store"
	"github.com/bbockelm/golang-collector/tracing"
)

// SpanQuery is the span of one table read for a snapshot: slots, submitters or
// startd private ads. It exists only inside a traced cycle.
const SpanQuery = "negotiator.snapshot.query"

// Table names, as a query span's condor.ad_type gives them: the collector's.
var (
	tableSlots      = store.StartdAd.String()
	tableSubmitters = store.SubmitterAd.String()
	tablePrivate    = store.StartdPvtAd.String()
)

// startQuery starts the span for one table read when ctx is in a sampled trace.
// constrained says whether the read had a constraint; the constraint itself is
// never recorded. Untraced, it returns ctx and a span that records nothing,
// without allocating.
func startQuery(ctx context.Context, table string, constrained bool, kind trace.SpanKind) (context.Context, trace.Span) {
	if !tracing.InSampledTrace(ctx) {
		return ctx, tracing.NoSpan()
	}
	return tracing.StartChild(ctx, SpanQuery, kind, trace.WithAttributes(
		tracing.AttrAdType.String(table),
		tracing.AttrConstraintPresent.Bool(constrained),
	))
}

// endQuery records how many ads the read returned, and its error's class, and
// ends span.
func endQuery(span trace.Span, ads int, err error) {
	if span.IsRecording() {
		span.SetAttributes(tracing.AttrAds.Int(ads))
		tracing.SetError(span, err)
	}
	span.End()
}
