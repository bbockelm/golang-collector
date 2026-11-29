// Package cedarhook joins the collector's spans to the traces its callers send over
// CEDAR. It is the only package that imports both cedar's trace types and
// OpenTelemetry.
//
// cedar (v0.7.19 and later) carries a W3C trace context in the security handshake
// that opens a command, and calls Server.TraceCommand once for every command it
// dispatches. Hook builds that function: for a command whose context the collector
// honours it starts a server span, parented on the caller's span, starting when the
// connection's handshake started, and puts it on the handler's context, so the
// handler's collector.query, collector.update or collector.invalidate span and
// everything under it (store flushes, dbrpc round trips, forwards to view hosts)
// join the caller's trace.
//
// A context is honoured only when all of these hold:
//
//   - it is valid and sampled: the caller chose to record the trace;
//   - it came with the command's own handshake, not on a follow-on command of a
//     kept-alive connection (cedar puts it on the follow-on's ctx in neither case);
//   - cedar trusts it: the session authenticated its peer and is encrypted, so the
//     peer is known and nobody rewrote the context on the way (TracedCommand.Trusted);
//   - the peer is one of Config.TrustedPeers (COLLECTOR_OTEL_TRUSTED_PEERS);
//   - the command is a collector command not in Config.Untraced
//     (COLLECTOR_OTEL_UNTRACED_COMMANDS);
//   - for an update or invalidation, the per-second cap (COLLECTOR_OTEL_MAX_UPDATE_SPANS)
//     has room.
//
// Otherwise the hook declines: it returns ctx unchanged and no completion, and the
// command runs untraced. A query that is declined can still be recorded as a trace
// the collector roots itself (COLLECTOR_OTEL_SAMPLE_RATIO); an update cannot.
//
// cedar calls the hook for every command, whether or not a context arrived, so the
// first test is the cheap one: a command without a sampled context costs a few field
// reads and allocates nothing.
//
// No span records the peer's identity or address, an ad, or a constraint. The
// identity is read for the trusted-peer check and dropped.
package cedarhook

import (
	"context"
	"sync"
	"time"

	"github.com/htcondor/cedar/rpctrace"
	cedarserver "github.com/htcondor/cedar/server"
	"github.com/htcondor/golang-htcondor/authz"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/bbockelm/golang-collector/store"
	"github.com/bbockelm/golang-collector/tracing"
)

// SpanName is the name of the server span the hook starts for a traced command.
// The command's name is its condor.command attribute.
const SpanName = "cedar.server"

// DefaultMaxUpdateSpans is COLLECTOR_OTEL_MAX_UPDATE_SPANS's default.
const DefaultMaxUpdateSpans = 100

// Decline reasons, as condor_collector_trace_declined_total labels them. Each counts
// a command that arrived with a valid, sampled trace context and got no span.
const (
	// ReasonUntrusted: cedar does not trust the context, because the session did not
	// authenticate its peer or is not encrypted.
	ReasonUntrusted = "untrusted"
	// ReasonPeer: the peer authenticated but is not in TrustedPeers.
	ReasonPeer = "peer"
	// ReasonCommand: the command is not a collector command, or the site opted it out.
	ReasonCommand = "command"
	// ReasonRate: the per-second cap on update and invalidation spans was reached.
	ReasonRate = "rate"
	// ReasonFollowOn: a follow-on command on a kept-alive connection, which carries no
	// context of its own; the connection's context belongs to its first command.
	ReasonFollowOn = "follow_on"
)

var declined = promauto.With(store.MetricsRegistry).NewCounterVec(prometheus.CounterOpts{
	Name: "condor_collector_trace_declined_total",
	Help: "CEDAR commands that arrived with a sampled trace context the collector did not record, by reason.",
}, []string{"reason"})

// Counters bound once, so a decline is an atomic add.
var (
	declinedUntrusted = declined.WithLabelValues(ReasonUntrusted)
	declinedPeer      = declined.WithLabelValues(ReasonPeer)
	declinedCommand   = declined.WithLabelValues(ReasonCommand)
	declinedRate      = declined.WithLabelValues(ReasonRate)
	declinedFollowOn  = declined.WithLabelValues(ReasonFollowOn)
)

// Config is what the hook decides with.
type Config struct {
	// TrustedPeers are the authenticated identities whose trace context is honoured,
	// compared with authz.SameUser (the user part exactly, the domain
	// case-insensitively). No wildcards. Empty honours nobody.
	TrustedPeers []string

	// MaxUpdateSpans caps the update and invalidation commands spanned per second
	// (a token bucket with a one-second burst). 0 spans none; negative is no cap.
	MaxUpdateSpans int

	// Traced reports whether cmd is a command the hook may span: a collector
	// command the site did not opt out of. Required.
	Traced func(cmd int) bool

	// Capped reports whether cmd counts against MaxUpdateSpans: an update or an
	// invalidation. Required.
	Capped func(cmd int) bool

	// Name is cmd's name, for the span's condor.command attribute. Required.
	Name func(cmd int) string
}

// Hook returns the function to set as the collector's Server.TraceCommand.
func Hook(cfg Config) func(context.Context, cedarserver.TracedCommand) (context.Context, func(cedarserver.TraceResult)) {
	h := &hook{cfg: cfg}
	if cfg.MaxUpdateSpans >= 0 {
		h.bucket = newBucket(cfg.MaxUpdateSpans)
	}
	return h.trace
}

type hook struct {
	cfg    Config
	bucket *bucket // nil: no cap
}

// trace is Server.TraceCommand. Its ctx carries the caller's trace context exactly
// when cmd.Trusted and cmd is not a follow-on; the hook builds the remote parent
// from cmd.Trace in that case.
func (h *hook) trace(ctx context.Context, cmd cedarserver.TracedCommand) (context.Context, func(cedarserver.TraceResult)) {
	// The common case first: a C++ peer, or a Go one that is not tracing. No context,
	// or an unsampled one: nothing to honour, and nothing to count.
	if cmd.Raw || !cmd.Trace.IsValid() || !cmd.Trace.Sampled() || !tracing.Enabled() {
		return ctx, nil
	}
	if cmd.FollowOn {
		declinedFollowOn.Inc()
		return ctx, nil
	}
	if !cmd.Trusted || cmd.Negotiation == nil {
		declinedUntrusted.Inc()
		return ctx, nil
	}
	if !h.peerTrusted(cmd.Negotiation.User) {
		declinedPeer.Inc()
		return ctx, nil
	}
	if !h.cfg.Traced(cmd.Command) {
		declinedCommand.Inc()
		return ctx, nil
	}
	if h.cfg.Capped(cmd.Command) && h.bucket != nil && !h.bucket.allow(time.Now()) {
		declinedRate.Inc()
		return ctx, nil
	}

	neg := cmd.Negotiation
	parent := trace.ContextWithRemoteSpanContext(ctx, remoteSpanContext(cmd.Trace))
	opts := []trace.SpanStartOption{
		trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(
			tracing.AttrCommand.String(h.cfg.Name(cmd.Command)),
			tracing.AttrCedarAuthMethod.String(string(neg.NegotiatedAuth)),
			tracing.AttrCedarAuthenticated.Bool(neg.Authentication),
			tracing.AttrCedarEncrypted.Bool(neg.Encryption),
			tracing.AttrCedarResumed.Bool(neg.SessionResumed),
			tracing.AttrCedarHandshakeMS.Float64(float64(neg.HandshakeDuration)/float64(time.Millisecond)),
		),
	}
	// The span covers the handshake too: that is when the caller's command began.
	if !neg.HandshakeStart.IsZero() {
		opts = append(opts, trace.WithTimestamp(neg.HandshakeStart))
	}
	sctx, span := otel.GetTracerProvider().Tracer(tracing.Scope).Start(parent, SpanName, opts...)
	return sctx, func(res cedarserver.TraceResult) {
		span.SetAttributes(
			tracing.AttrCedarKeepAlive.Bool(res.KeepAlive),
			tracing.AttrCedarBytesSent.Int64(int64(res.BytesSent)),
			tracing.AttrCedarBytesReceived.Int64(int64(res.BytesReceived)),
		)
		if class := errorType(res.Class); class != "" {
			span.SetAttributes(tracing.AttrErrorType.String(class))
			span.SetStatus(codes.Error, "")
		}
		span.End()
	}
}

// peerTrusted reports whether user is one of the trusted identities. An empty user
// (a session that did not authenticate) is never trusted.
func (h *hook) peerTrusted(user string) bool {
	if user == "" {
		return false
	}
	for _, t := range h.cfg.TrustedPeers {
		if authz.SameUser(user, t) {
			return true
		}
	}
	return false
}

// errorType is the error.type a command's outcome records, or "" for success.
func errorType(c rpctrace.ErrorClass) string {
	switch c {
	case rpctrace.ErrorNone:
		return ""
	case rpctrace.ErrorDenied:
		return "denied"
	case rpctrace.ErrorCanceled:
		return "canceled"
	}
	return "error"
}

// remoteSpanContext is t as OpenTelemetry's remote span context: the layouts match,
// so it is array copies.
func remoteSpanContext(t rpctrace.TraceContext) trace.SpanContext {
	return trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID(t.TraceID),
		SpanID:     trace.SpanID(t.SpanID),
		TraceFlags: trace.TraceFlags(t.Flags),
		Remote:     true,
	})
}

// OutgoingTraceContext is a security.SecurityConfig.TraceContext: it reports the span
// ctx carries, so a command the collector sends (a forward to a view host) carries it
// in its handshake and the receiving daemon's span joins the trace. cedar sends it
// only when it is valid and sampled. Off, it is one atomic load.
func OutgoingTraceContext(ctx context.Context) (rpctrace.TraceContext, bool) {
	if !tracing.Enabled() {
		return rpctrace.TraceContext{}, false
	}
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return rpctrace.TraceContext{}, false
	}
	return rpctrace.TraceContext{
		TraceID: sc.TraceID(),
		SpanID:  sc.SpanID(),
		Flags:   byte(sc.TraceFlags()),
	}, true
}

// bucket is a token bucket refilled at rate tokens a second, holding at most rate.
type bucket struct {
	mu     sync.Mutex
	rate   float64
	tokens float64
	last   time.Time
}

func newBucket(perSecond int) *bucket {
	return &bucket{rate: float64(perSecond), tokens: float64(perSecond)}
}

// allow takes a token if one is available at now.
func (b *bucket) allow(now time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.last.IsZero() {
		if dt := now.Sub(b.last).Seconds(); dt > 0 {
			b.tokens += dt * b.rate
			if b.tokens > b.rate {
				b.tokens = b.rate
			}
		}
	}
	b.last = now
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}
