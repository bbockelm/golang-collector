package cedarhook

import (
	"context"
	"testing"
	"time"

	"github.com/htcondor/cedar/commands"
	"github.com/htcondor/cedar/rpctrace"
	"github.com/htcondor/cedar/security"
	cedarserver "github.com/htcondor/cedar/server"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/bbockelm/golang-collector/tracing"
	"github.com/bbockelm/golang-collector/tracing/tracingtest"
)

// Markers that a span must never contain: the peer's identity and its address.
const (
	peerUser = "zz-peer-identity@example.org"
	peerAddr = "192.0.2.77:40123"
)

var sampled = rpctrace.TraceContext{
	TraceID: [16]byte{0x4b, 0xf9, 0x2f, 0x35, 0x77, 0xb3, 0x4d, 0xa6, 0xa3, 0xce, 0x92, 0x9d, 0x0e, 0x0e, 0x47, 0x36},
	SpanID:  [8]byte{0x00, 0xf0, 0x67, 0xaa, 0x0b, 0xa9, 0x02, 0xb7},
	Flags:   0x01,
}

func testConfig() Config {
	return Config{
		TrustedPeers:   []string{"zz-peer-identity@EXAMPLE.org"}, // domain compared case-insensitively
		MaxUpdateSpans: -1,
		Traced:         func(cmd int) bool { return cmd != commands.DC_NOP && cmd != commands.QUERY_HAD_ADS },
		Capped:         func(cmd int) bool { return cmd == commands.UPDATE_STARTD_AD || cmd == commands.INVALIDATE_STARTD_ADS },
		Name: func(cmd int) string {
			if cmd == commands.UPDATE_STARTD_AD {
				return "UPDATE_STARTD_AD"
			}
			return "OTHER"
		},
	}
}

// trustedCommand is a command cedar trusts: authenticated, encrypted, with a sampled
// context, from a trusted peer.
func trustedCommand(cmd int) cedarserver.TracedCommand {
	return cedarserver.TracedCommand{
		Command: cmd,
		Peer:    peerAddr,
		Negotiation: &security.SecurityNegotiation{
			NegotiatedAuth:    security.AuthToken,
			Authentication:    true,
			Encryption:        true,
			SessionResumed:    true,
			User:              peerUser,
			HandshakeStart:    time.Now().Add(-50 * time.Millisecond),
			HandshakeDuration: 3 * time.Millisecond,
		},
		Trace:   sampled,
		Trusted: true,
	}
}

// call runs the hook as cedar does: with the caller's context on ctx when trusted and
// not a follow-on.
func call(h func(context.Context, cedarserver.TracedCommand) (context.Context, func(cedarserver.TraceResult)), cmd cedarserver.TracedCommand) (context.Context, context.Context, func(cedarserver.TraceResult)) {
	base := context.Background()
	if cmd.Trusted && !cmd.FollowOn {
		base = rpctrace.ContextWithTraceContext(base, cmd.Trace)
	}
	ctx, finish := h(base, cmd)
	return base, ctx, finish
}

// TestHookSpansTrustedCommand checks the server span for a command whose context the
// collector honours: parented on the caller's span, starting at the handshake,
// labelled with the session's facts, put on the handler's context without changing
// its Done channel, and ended by the completion with the result's facts.
func TestHookSpansTrustedCommand(t *testing.T) {
	rec := tracingtest.Install(t)
	h := Hook(testConfig())
	cmd := trustedCommand(commands.UPDATE_STARTD_AD)
	base, ctx, finish := call(h, cmd)
	if finish == nil {
		t.Fatal("hook declined a trusted command")
	}
	if ctx.Done() != base.Done() {
		t.Error("hook returned a context with a different Done channel; cedar would ignore it")
	}
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() || sc.IsRemote() || sc.TraceID() != trace.TraceID(sampled.TraceID) {
		t.Fatalf("handler context carries %v, want a local span in the caller's trace", sc)
	}
	finish(cedarserver.TraceResult{Class: rpctrace.ErrorNone, KeepAlive: true, BytesSent: 10, BytesReceived: 300})

	spans := tracingtest.Named(rec, SpanName)
	if len(spans) != 1 {
		t.Fatalf("got %d %s spans, want 1", len(spans), SpanName)
	}
	s := spans[0]
	if s.Parent().SpanID() != trace.SpanID(sampled.SpanID) || !s.Parent().IsRemote() {
		t.Errorf("parent = %v, want the caller's remote span", s.Parent())
	}
	if s.SpanKind() != trace.SpanKindServer {
		t.Errorf("kind = %v, want server", s.SpanKind())
	}
	if !s.StartTime().Equal(cmd.Negotiation.HandshakeStart) {
		t.Errorf("start = %v, want the handshake's start %v", s.StartTime(), cmd.Negotiation.HandshakeStart)
	}
	want := map[string]any{
		"condor.command":              "UPDATE_STARTD_AD",
		"condor.cedar.auth_method":    "TOKEN",
		"condor.cedar.authenticated":  true,
		"condor.cedar.encrypted":      true,
		"condor.cedar.resumed":        true,
		"condor.cedar.handshake_ms":   3.0,
		"condor.cedar.keep_alive":     true,
		"condor.cedar.bytes_sent":     int64(10),
		"condor.cedar.bytes_received": int64(300),
	}
	tracingtest.AssertAttrs(t, s, want)
	if _, ok := tracingtest.Attr(s, tracing.AttrErrorType); ok {
		t.Error("a successful command has error.type")
	}
	tracingtest.AssertNoValueContains(t, rec, peerUser, "zz-peer-identity", peerAddr, "192.0.2.77")
}

// TestHookDeniedCommand checks that a refused command's span is an error of class
// denied.
func TestHookDeniedCommand(t *testing.T) {
	rec := tracingtest.Install(t)
	_, _, finish := call(Hook(testConfig()), trustedCommand(commands.UPDATE_STARTD_AD))
	finish(cedarserver.TraceResult{Class: rpctrace.ErrorDenied})
	s := tracingtest.Named(rec, SpanName)[0]
	if v, _ := tracingtest.Attr(s, tracing.AttrErrorType); v.AsString() != "denied" {
		t.Errorf("error.type = %q, want denied", v.AsString())
	}
	if s.Status().Code != codes.Error || s.Status().Description != "" {
		t.Errorf("status = %+v, want Error with no description", s.Status())
	}
}

// TestHookDeclines checks every reason the hook declines: it returns ctx unchanged and
// no completion, starts no span, and counts the decline under its reason (or, for a
// command with no sampled context, counts nothing).
func TestHookDeclines(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*cedarserver.TracedCommand, *Config)
		reason string // "" counts nothing
	}{
		{"no context", func(c *cedarserver.TracedCommand, _ *Config) { c.Trace = rpctrace.TraceContext{}; c.Trusted = false }, ""},
		{"unsampled", func(c *cedarserver.TracedCommand, _ *Config) { c.Trace.Flags = 0 }, ""},
		{"raw", func(c *cedarserver.TracedCommand, _ *Config) { c.Raw = true; c.Negotiation = nil; c.Trusted = false }, ""},
		{"untrusted by cedar", func(c *cedarserver.TracedCommand, _ *Config) { c.Trusted = false }, ReasonUntrusted},
		{"unauthenticated", func(c *cedarserver.TracedCommand, _ *Config) { c.Trusted = false; c.Negotiation.User = "" }, ReasonUntrusted},
		{"follow-on", func(c *cedarserver.TracedCommand, _ *Config) { c.FollowOn = true; c.Sequence = 1 }, ReasonFollowOn},
		{"peer not trusted", func(c *cedarserver.TracedCommand, _ *Config) { c.Negotiation.User = "someone-else@example.org" }, ReasonPeer},
		{"trusted session with no identity", func(c *cedarserver.TracedCommand, _ *Config) { c.Negotiation.User = "" }, ReasonPeer},
		{"peer without domain", func(c *cedarserver.TracedCommand, _ *Config) { c.Negotiation.User = "zz-peer-identity" }, ReasonPeer},
		{"no trusted peers", func(_ *cedarserver.TracedCommand, cfg *Config) { cfg.TrustedPeers = nil }, ReasonPeer},
		{"opted-out command", func(c *cedarserver.TracedCommand, _ *Config) { c.Command = commands.QUERY_HAD_ADS }, ReasonCommand},
		{"not a collector command", func(c *cedarserver.TracedCommand, _ *Config) { c.Command = commands.DC_NOP }, ReasonCommand},
		{"update cap zero", func(_ *cedarserver.TracedCommand, cfg *Config) { cfg.MaxUpdateSpans = 0 }, ReasonRate},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := tracingtest.Install(t)
			cmd := trustedCommand(commands.UPDATE_STARTD_AD)
			cfg := testConfig()
			tc.mutate(&cmd, &cfg)
			before := map[string]float64{}
			for _, r := range []string{ReasonUntrusted, ReasonPeer, ReasonCommand, ReasonRate, ReasonFollowOn} {
				before[r] = testutil.ToFloat64(declined.WithLabelValues(r))
			}
			base, ctx, finish := call(Hook(cfg), cmd)
			if finish != nil {
				t.Fatal("hook did not decline")
			}
			if ctx != base {
				t.Error("a declining hook changed the context")
			}
			if n := len(rec.Started()); n != 0 {
				t.Errorf("a declining hook started %d spans", n)
			}
			for r, b := range before {
				got := testutil.ToFloat64(declined.WithLabelValues(r)) - b
				want := 0.0
				if r == tc.reason {
					want = 1
				}
				if got != want {
					t.Errorf("declined{reason=%q} += %v, want %v", r, got, want)
				}
			}
		})
	}
}

// TestHookRateCap checks that updates and invalidations past MaxUpdateSpans in a
// second are declined, that queries are never capped, and that the bucket refills.
func TestHookRateCap(t *testing.T) {
	tracingtest.Install(t)
	cfg := testConfig()
	cfg.MaxUpdateSpans = 2
	h := Hook(cfg)
	got := 0
	for range 5 {
		if _, _, finish := call(h, trustedCommand(commands.UPDATE_STARTD_AD)); finish != nil {
			finish(cedarserver.TraceResult{})
			got++
		}
	}
	if got != 2 {
		t.Errorf("spanned %d of 5 updates in a burst with a cap of 2", got)
	}
	for range 5 {
		_, _, finish := call(h, trustedCommand(commands.QUERY_STARTD_ADS))
		if finish == nil {
			t.Fatal("a query was capped")
		}
		finish(cedarserver.TraceResult{})
	}

	// allowed is how many of n takes at the same instant the bucket allows.
	allowed := func(b *bucket, at time.Time, n int) int {
		got := 0
		for range n {
			if b.allow(at) {
				got++
			}
		}
		return got
	}
	b := newBucket(2)
	now := time.Now()
	if got := allowed(b, now, 3); got != 2 {
		t.Fatalf("a bucket of 2 allows %d of 3 at once, want 2", got)
	}
	if !b.allow(now.Add(600 * time.Millisecond)) {
		t.Error("the bucket did not refill after 0.6s at 2/s")
	}
	if b.allow(now.Add(700 * time.Millisecond)) {
		t.Error("the bucket refilled faster than its rate")
	}
	if got := allowed(b, now.Add(time.Hour), 3); got != 2 {
		t.Errorf("after an idle hour the bucket allows %d of 3 at once, want 2: it holds one second's worth", got)
	}
}

// TestHookUntracedCommandAllocatesNothing checks that the command cedar calls the hook
// for most often -- one with no trace context, from a C++ peer -- costs no allocation,
// nor does a follow-on.
func TestHookUntracedCommandAllocatesNothing(t *testing.T) {
	tracingtest.Install(t)
	h := Hook(testConfig())
	untraced := trustedCommand(commands.UPDATE_STARTD_AD)
	untraced.Trace, untraced.Trusted = rpctrace.TraceContext{}, false
	followOn := trustedCommand(commands.UPDATE_STARTD_AD)
	followOn.FollowOn = true
	ctx := context.Background()
	for name, cmd := range map[string]cedarserver.TracedCommand{"untraced": untraced, "follow-on": followOn} {
		if n := testing.AllocsPerRun(1000, func() { _, _ = h(ctx, cmd) }); n != 0 {
			t.Errorf("%s command: %v allocations, want 0", name, n)
		}
	}
}

// TestHookOffDoesNothing checks that with tracing off the hook declines even a trusted
// command.
func TestHookOffDoesNothing(t *testing.T) {
	rec := tracingtest.Install(t)
	tracing.SetEnabled(false)
	if _, _, finish := call(Hook(testConfig()), trustedCommand(commands.UPDATE_STARTD_AD)); finish != nil {
		t.Error("hook spanned a command with tracing off")
	}
	if n := len(rec.Started()); n != 0 {
		t.Errorf("started %d spans with tracing off", n)
	}
}

// TestOutgoingTraceContext checks the client-side conversion: the span on ctx, with
// its flags, and nothing with tracing off or no span.
func TestOutgoingTraceContext(t *testing.T) {
	tracingtest.Install(t)
	ctx, span := tracing.Start(context.Background(), "test.client", trace.SpanKindClient)
	defer span.End()
	got, ok := OutgoingTraceContext(ctx)
	sc := span.SpanContext()
	if !ok || got.TraceID != [16]byte(sc.TraceID()) || got.SpanID != [8]byte(sc.SpanID()) || !got.Sampled() {
		t.Errorf("OutgoingTraceContext = %x, %v; want the span %v, sampled", got, ok, sc)
	}
	if _, ok := OutgoingTraceContext(context.Background()); ok {
		t.Error("a context with no span reported one")
	}
	tracing.SetEnabled(false)
	if _, ok := OutgoingTraceContext(ctx); ok {
		t.Error("tracing off reported a span")
	}
}
