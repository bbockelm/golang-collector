// Package tracing holds the collector's span helpers. It depends only on the
// OpenTelemetry API: the SDK, the OTLP exporter and the configuration live in
// tracing/export, which a binary imports when it turns tracing on, so a program
// embedding the collector library does not link an exporter it never starts.
//
// Tracing is off until a TracerProvider is installed and SetEnabled(true) is
// called (export.Start does both). Off, Start returns the caller's context and a
// span that records nothing, without allocating, so a span site costs one atomic
// load. On, Start starts a real span, recording or not as the sampler decides; a
// caller builds attributes only when the span IsRecording.
//
// No span may carry a query's constraint, an attribute value from an ad, or a
// peer's identity: spans are exported off the host, and a constraint can name
// private attributes and their values. Spans carry counts, sizes and durations.
package tracing

import (
	"context"
	"errors"
	"sync/atomic"

	"github.com/PelicanPlatform/classad/dbrpc"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

// Scope is the instrumentation scope of every collector span.
const Scope = "github.com/bbockelm/golang-collector"

// Attribute keys. Every value is a count, a size, a duration or a fixed name;
// see the package comment for what must never be recorded.
const (
	// AttrCommand is the CEDAR command's name, e.g. QUERY_STARTD_ADS.
	AttrCommand = attribute.Key("condor.command")
	// AttrAdType is the ad table a query read, e.g. Machine.
	AttrAdType = attribute.Key("condor.ad_type")
	// AttrTargets is how many target types a QUERY_MULTIPLE_ADS named.
	AttrTargets = attribute.Key("condor.query.targets")
	// AttrConstraintPresent reports whether the query had a non-trivial constraint.
	// The constraint itself is never recorded.
	AttrConstraintPresent = attribute.Key("condor.query.constraint_present")
	// AttrProjection is how many attributes the query projected to; 0 is the whole ad.
	AttrProjection = attribute.Key("condor.query.projection")
	// AttrLimit is the query's result limit; 0 is none.
	AttrLimit = attribute.Key("condor.query.limit")
	// AttrRedacted reports whether private attributes were stripped from the reply.
	AttrRedacted = attribute.Key("condor.query.redacted")
	// AttrPath names the store read path that served the query.
	AttrPath = attribute.Key("condor.query.path")
	// AttrAds is how many ads were sent to the client.
	AttrAds = attribute.Key("condor.query.ads")
	// AttrBytes is the rendered size of the ads sent, before CEDAR framing and
	// encryption.
	AttrBytes = attribute.Key("condor.query.bytes")
	// AttrMatchMS is the time spent waiting on the store for matching ads: the
	// query's duration less the time spent writing to the client.
	AttrMatchMS = attribute.Key("condor.query.match_ms")
	// AttrWriteMS is the time spent writing ads to the client. When it is most of
	// the query, the client's reading set the pace, not the store.
	AttrWriteMS = attribute.Key("condor.query.write_ms")
	// AttrFirstAdMS is the time from the start of the read to the first ad.
	AttrFirstAdMS = attribute.Key("condor.query.first_ad_ms")
	// AttrFlushAds is how many buffered ad updates a store flush applied.
	AttrFlushAds = attribute.Key("condor.flush.ads")
	// AttrFlushInvalidations is how many deferred invalidations a flush applied.
	AttrFlushInvalidations = attribute.Key("condor.flush.invalidations")
	// AttrErrorType is a coarse error class; an error's text is never recorded.
	AttrErrorType = attribute.Key("error.type")
)

var enabled atomic.Bool

// Enabled reports whether a TracerProvider has been installed for the collector.
func Enabled() bool { return enabled.Load() }

// SetEnabled records whether a TracerProvider is installed. export.Start calls it;
// a program that embeds the collector and installs its own provider calls it too.
// It returns the previous value.
func SetEnabled(on bool) (prev bool) { return enabled.Swap(on) }

// noSpan is what Start returns when tracing is off. A package variable, so
// returning it converts nothing to an interface.
var noSpan trace.Span = noop.Span{}

// Start starts a span named name as a child of the span ctx carries. With no span
// in ctx it is a new root, which the sampler records at the configured ratio.
//
// The tracer is taken from the global provider on every call rather than held in a
// package variable: a tracer obtained from the global provider before one is
// installed delegates to the first provider ever installed.
func Start(ctx context.Context, name string, kind trace.SpanKind, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	if !Enabled() {
		return ctx, noSpan
	}
	return otel.GetTracerProvider().Tracer(Scope).Start(ctx, name, append(opts, trace.WithSpanKind(kind))...)
}

// ServerKind is the kind for a span that handles a request: SpanKindServer when it
// is the request's first span in this process (ctx holds no span, or only a caller's
// remote span context), else SpanKindInternal, so a span started under a server span
// that a CEDAR-layer hook already started does not claim to be a second server span.
func ServerKind(ctx context.Context) trace.SpanKind {
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() && !sc.IsRemote() {
		return trace.SpanKindInternal
	}
	return trace.SpanKindServer
}

// SetError marks span as failed by err without recording err's text: an error
// from a query can quote its constraint. A nil err, or a span that is not
// recording, is left alone.
func SetError(span trace.Span, err error) {
	if err == nil || !span.IsRecording() {
		return
	}
	class := "error"
	switch {
	case errors.Is(err, context.Canceled):
		class = "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		class = "deadline_exceeded"
	}
	span.SetAttributes(AttrErrorType.String(class))
	span.SetStatus(codes.Error, "")
}

// DBRPCTraceContext is the dbrpc.WithTraceContext adapter: it reports the span
// context ctx carries, so a request the collector makes to its ad database is
// recorded there as a child of the collector's span. dbrpc attaches it only when
// it is valid and sampled and the server supports it. Off, it reports nothing
// after one atomic load.
func DBRPCTraceContext(ctx context.Context) (dbrpc.TraceContext, bool) {
	if !Enabled() {
		return dbrpc.TraceContext{}, false
	}
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return dbrpc.TraceContext{}, false
	}
	return dbrpc.TraceContext{
		TraceID: sc.TraceID(),
		SpanID:  sc.SpanID(),
		Flags:   byte(sc.TraceFlags()),
	}, true
}
