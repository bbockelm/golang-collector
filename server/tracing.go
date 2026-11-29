package server

import (
	"context"
	"time"

	"github.com/htcondor/cedar/message"
	"github.com/htcondor/cedar/watch"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/bbockelm/golang-collector/store"
	"github.com/bbockelm/golang-collector/tracing"
)

// Span names. A query handler's span is collector.query; a QUERY_MULTIPLE_ADS
// handler's span has one collector.query.table child per target type it read.
// Updates and invalidations are spanned only inside a trace a trusted sender sampled
// (tracing.StartChild); their forwards to view hosts are collector.forward children.
const (
	spanQuery          = "collector.query"
	spanQueryTable     = "collector.query.table"
	spanUpdate         = "collector.update"
	spanInvalidate     = "collector.invalidate"
	spanForward        = "collector.forward"
	spanWatchSubscribe = "collector.watch.subscribe"
	// eventForwardDropped is the update or invalidate span's event for an ad a full
	// view-host queue dropped.
	eventForwardDropped = "collector.forward.dropped"
)

// Store read paths, as the condor.query.path attribute names them (see relay).
const (
	pathWireRows             = "wire_rows"
	pathRawRedacted          = "raw_redacted"
	pathRawStream            = "raw_stream"
	pathRaw                  = "raw"
	pathProjectedRawRedacted = "projected_raw_redacted"
	pathProjectedRawStream   = "projected_raw_stream"
	pathProjectedRaw         = "projected_raw"
	pathMaterialized         = "materialized"
)

// relayStats is what relay measured for a span. relay fills it only when it is
// non-nil, which the callers arrange only for a recording span, so an untraced query
// pays nothing per ad.
type relayStats struct {
	start   time.Time
	path    string
	ads     int
	bytes   int64
	write   time.Duration
	firstAd time.Duration
}

// wrote records one ad of size bytes relayed to the client, whose write began at
// begin.
func (rs *relayStats) wrote(begin time.Time, size int) {
	now := time.Now()
	if rs.ads == 0 {
		rs.firstAd = begin.Sub(rs.start)
	}
	rs.ads++
	rs.bytes += int64(size)
	rs.write += now.Sub(begin)
}

// exprBytes is the rendered size of an ad's expressions: each line plus its newline.
func exprBytes(exprs [][]byte) int {
	n := 0
	for _, e := range exprs {
		n += len(e) + 1
	}
	return n
}

// ms is d in fractional milliseconds, the unit htcondordb's spans use.
func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

// queryAttrs are the attributes describing one table read, all known before it runs.
// The constraint is reported only as present or not.
func queryAttrs(t store.AdType, constraint string, projection []string, limit int, redact bool) []trace.SpanStartOption {
	return []trace.SpanStartOption{trace.WithAttributes(
		tracing.AttrAdType.String(t.String()),
		tracing.AttrConstraintPresent.Bool(constraint != ""),
		tracing.AttrProjection.Int(len(projection)),
		tracing.AttrLimit.Int(limit),
		tracing.AttrRedacted.Bool(redact),
	)}
}

// finishRelay records rs on span: what was sent, and where the time went.
func finishRelay(span trace.Span, rs *relayStats) {
	total := time.Since(rs.start)
	match := total - rs.write
	if match < 0 {
		match = 0
	}
	span.SetAttributes(
		tracing.AttrPath.String(rs.path),
		tracing.AttrAds.Int(rs.ads),
		tracing.AttrBytes.Int64(rs.bytes),
		tracing.AttrWriteMS.Float64(ms(rs.write)),
		tracing.AttrMatchMS.Float64(ms(match)),
	)
	if rs.ads > 0 {
		span.SetAttributes(tracing.AttrFirstAdMS.Float64(ms(rs.firstAd)))
	}
}

// commandName is cmd's name as the collector's command table spells it.
func commandName(cmd int) string {
	if c, ok := collectorCommands[cmd]; ok {
		return c.name
	}
	if cmd == watch.WatchAds {
		return watchAdsName
	}
	return "UNKNOWN"
}

// startQuerySpan starts a query handler's span. It is a server span when the
// collector starts the trace itself (sampled at the configured ratio), and an
// internal span under the CEDAR layer's server span once that layer passes a
// caller's trace context in ctx.
func startQuerySpan(ctx context.Context, cmd int, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	return tracing.Start(ctx, spanQuery, tracing.ServerKind(ctx),
		append(opts, trace.WithAttributes(tracing.AttrCommand.String(commandName(cmd))))...)
}

// tracedRelay is relay with its measurements recorded on span when span is recording.
func tracedRelay(ctx context.Context, span trace.Span, resp *message.Message, st store.Backend, t store.AdType, constraint string, projection []string, limit int, redact bool) error {
	if !span.IsRecording() {
		return relay(ctx, resp, st, t, constraint, projection, limit, redact, nil)
	}
	rs := &relayStats{start: time.Now()}
	err := relay(ctx, resp, st, t, constraint, projection, limit, redact, rs)
	finishRelay(span, rs)
	tracing.SetError(span, err)
	return err
}

// startUpdateSpan starts an update handler's collector.update span, which exists only
// under a sampled span (the CEDAR hook's server span for a traced sender): updates
// are never locally rooted. Untraced, it returns ctx and a non-recording span without
// allocating.
func startUpdateSpan(ctx context.Context, cmd int, t store.AdType) (context.Context, trace.Span) {
	if !tracing.InSampledTrace(ctx) {
		return ctx, tracing.NoSpan()
	}
	return tracing.StartChild(ctx, spanUpdate, trace.SpanKindInternal, trace.WithAttributes(
		tracing.AttrCommand.String(commandName(cmd)),
		tracing.AttrAdType.String(t.String()),
	))
}

// finishUpdate records an update's sizes and its store call on span, if it is
// recording. rejected is a store refusal of the ad, which the handler skips without
// failing the connection; it is recorded as error.type "rejected", never with the
// error's text, which can quote the ad.
func finishUpdate(span trace.Span, text string, pvtBytes int, storeTime time.Duration, err error) {
	if !span.IsRecording() {
		return
	}
	span.SetAttributes(
		tracing.AttrUpdateBytes.Int(len(text)),
		tracing.AttrUpdatePvtBytes.Int(pvtBytes),
		tracing.AttrUpdateStoreMS.Float64(ms(storeTime)),
	)
	switch {
	case err == nil:
	case isCanceled(err):
		tracing.SetError(span, err)
	default:
		span.SetAttributes(tracing.AttrErrorType.String("rejected"))
		span.SetStatus(codes.Error, "")
	}
}

// startInvalidateSpan starts an invalidate handler's collector.invalidate span, under
// the same rule as startUpdateSpan. byConstraint says how the invalidation named its
// ads; the constraint itself is never recorded.
func startInvalidateSpan(ctx context.Context, cmd int, t store.AdType, byConstraint bool) (context.Context, trace.Span) {
	if !tracing.InSampledTrace(ctx) {
		return ctx, tracing.NoSpan()
	}
	by := "key"
	if byConstraint {
		by = "constraint"
	}
	return tracing.StartChild(ctx, spanInvalidate, trace.SpanKindInternal, trace.WithAttributes(
		tracing.AttrCommand.String(commandName(cmd)),
		tracing.AttrAdType.String(t.String()),
		tracing.AttrInvalidateBy.String(by),
	))
}
