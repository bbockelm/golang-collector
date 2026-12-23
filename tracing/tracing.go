// Package tracing holds the collector's and the negotiator's span helpers. It
// depends only on the OpenTelemetry API: the SDK, the OTLP exporter and the
// configuration live in tracing/export, which a binary imports when it turns
// tracing on, so a program embedding the collector library does not link an
// exporter it never starts.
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
	// AttrFlushLinksDropped is how many buffered updates' span links a flush left
	// out past MaxFlushLinks.
	AttrFlushLinksDropped = attribute.Key("condor.flush.links_dropped")
	// AttrUpdateBytes is the size of an update's public ad, in wire text.
	AttrUpdateBytes = attribute.Key("condor.update.bytes")
	// AttrUpdatePvtBytes is the size of the private ad a startd sent with its
	// public one; 0 when it sent none.
	AttrUpdatePvtBytes = attribute.Key("condor.update.pvt_bytes")
	// AttrUpdateBuffered reports that the store queued the update for a later
	// flush, which links back to the update's span, rather than writing it on the
	// handler's goroutine.
	AttrUpdateBuffered = attribute.Key("condor.update.buffered")
	// AttrUpdateStoreMS is the time the store call took on the handler's goroutine.
	AttrUpdateStoreMS = attribute.Key("condor.update.store_ms")
	// AttrInvalidateBy is how an invalidation named its ads: "key" (one ad) or
	// "constraint". The constraint itself is never recorded.
	AttrInvalidateBy = attribute.Key("condor.invalidate.by")
	// AttrInvalidateRemoved is how many ads an invalidation removed. 0 for one the
	// store deferred, whose count is not yet known.
	AttrInvalidateRemoved = attribute.Key("condor.invalidate.removed")
	// AttrInvalidateDeferred reports that the store queued the invalidation behind
	// a flush, which links back to the invalidation's span.
	AttrInvalidateDeferred = attribute.Key("condor.invalidate.deferred")
	// AttrForwardWaitMS is how long a forwarded ad waited in the view host's queue.
	AttrForwardWaitMS = attribute.Key("condor.forward.wait_ms")
	// AttrCedarAuthMethod is the authentication method the session negotiated
	// (FS, TOKEN, SSL, ...), or empty for none.
	AttrCedarAuthMethod = attribute.Key("condor.cedar.auth_method")
	// AttrCedarAuthenticated reports that the session authenticated its peer.
	AttrCedarAuthenticated = attribute.Key("condor.cedar.authenticated")
	// AttrCedarEncrypted reports that the session is encrypted.
	AttrCedarEncrypted = attribute.Key("condor.cedar.encrypted")
	// AttrCedarResumed reports that the command resumed a cached session rather
	// than running a full handshake.
	AttrCedarResumed = attribute.Key("condor.cedar.resumed")
	// AttrCedarHandshakeMS is how long the command's security handshake took.
	AttrCedarHandshakeMS = attribute.Key("condor.cedar.handshake_ms")
	// AttrCedarKeepAlive reports that the handler kept the connection open for
	// follow-on commands, which carry no trace context and are not spanned.
	AttrCedarKeepAlive = attribute.Key("condor.cedar.keep_alive")
	// AttrCedarBytesSent and AttrCedarBytesReceived are the bytes exchanged while
	// the command ran, its handshake excluded.
	AttrCedarBytesSent     = attribute.Key("condor.cedar.bytes_sent")
	AttrCedarBytesReceived = attribute.Key("condor.cedar.bytes_received")
	// AttrErrorType is a coarse error class; an error's text is never recorded.
	AttrErrorType = attribute.Key("error.type")
)

// MaxFlushLinks caps the span links one store flush records to buffered updates
// and deferred invalidations; the rest are counted in AttrFlushLinksDropped.
const MaxFlushLinks = 32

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

// StartChild is Start for a span that exists only inside a trace someone else
// sampled: with no sampled span on ctx it starts nothing and returns ctx and a span
// that records nothing, without allocating. Ad updates and invalidations use it.
// They arrive by the thousand per second, so the collector never roots a trace for
// one; it records one only when a trusted sender traced it (see
// tracing/cedarhook).
//
// A caller that builds attributes for the span checks InSampledTrace first, so the
// untraced path does not build them.
func StartChild(ctx context.Context, name string, kind trace.SpanKind, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	if !InSampledTrace(ctx) {
		return ctx, noSpan
	}
	return otel.GetTracerProvider().Tracer(Scope).Start(ctx, name, append(opts, trace.WithSpanKind(kind))...)
}

// InSampledTrace reports whether tracing is on and ctx carries a sampled span: whether
// StartChild would start one.
func InSampledTrace(ctx context.Context) bool {
	return Enabled() && trace.SpanContextFromContext(ctx).IsSampled()
}

// NoSpan is the span that records nothing, which Start and StartChild return when
// they start none.
func NoSpan() trace.Span { return noSpan }

// Annotate sets attrs on the span ctx carries, if it is recording. The store uses it
// to say which path an update or invalidation took (AttrUpdateBuffered,
// AttrInvalidateDeferred) on the handler's span. Off, it is one atomic load.
func Annotate(ctx context.Context, attrs ...attribute.KeyValue) {
	if !Enabled() {
		return
	}
	if span := trace.SpanFromContext(ctx); span.IsRecording() {
		span.SetAttributes(attrs...)
	}
}

// SpanRef identifies a sampled span compactly, for work queued now and done later
// under a different span: a buffered update or a deferred invalidation, which the
// flush that applies it links to, and an ad queued for a view host, whose forward
// is the update's child. The zero value is no span. It is 24 bytes, so a queue entry
// that carries none pays only that.
type SpanRef struct {
	TraceID trace.TraceID
	SpanID  trace.SpanID
}

// RefFromContext is the SpanRef of the sampled span ctx carries, or the zero SpanRef
// when there is none or tracing is off (one atomic load).
func RefFromContext(ctx context.Context) SpanRef {
	if !Enabled() {
		return SpanRef{}
	}
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsSampled() {
		return SpanRef{}
	}
	return SpanRef{TraceID: sc.TraceID(), SpanID: sc.SpanID()}
}

// IsValid reports whether r names a span.
func (r SpanRef) IsValid() bool { return r.TraceID.IsValid() && r.SpanID.IsValid() }

// SpanContext is the sampled span context r names.
func (r SpanRef) SpanContext() trace.SpanContext {
	return trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    r.TraceID,
		SpanID:     r.SpanID,
		TraceFlags: trace.FlagsSampled,
	})
}
