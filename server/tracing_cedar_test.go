package server

import (
	"context"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/htcondor/cedar/client"
	"github.com/htcondor/cedar/commands"
	"github.com/htcondor/cedar/message"
	"github.com/htcondor/cedar/security"
	cedarserver "github.com/htcondor/cedar/server"
	htcondor "github.com/htcondor/golang-htcondor"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/bbockelm/golang-collector/store"
	"github.com/bbockelm/golang-collector/tracing"
	"github.com/bbockelm/golang-collector/tracing/cedarhook"
	"github.com/bbockelm/golang-collector/tracing/tracingtest"
)

// These tests send traced commands over real CEDAR connections, authenticated with FS
// and encrypted with AES, to a collector whose server has the cedarhook hook, and check
// the spans on both sides of each hop.

// Values that appear only in the ads, the constraints and the ad names below; no span
// may contain any of them.
const (
	cedarSecretValue   = "zz-cedar-ad-value"
	cedarConstraintVal = "zz-cedar-constraint"
	cedarAdName        = "zz-slot1@zz-host.example"
	cedarPvtSecret     = "zz-claim-id-secret"
)

// fsSec is a policy that requires FS authentication and AES encryption, so cedar
// trusts a trace context the peer sends (TracedCommand.Trusted).
func fsSec() *security.SecurityConfig {
	return &security.SecurityConfig{
		AuthMethods:    []security.AuthMethod{security.AuthFS},
		Authentication: security.SecurityRequired,
		CryptoMethods:  []security.CryptoMethod{security.CryptoAES},
		Encryption:     security.SecurityRequired,
		Integrity:      security.SecurityRequired,
		SessionCache:   security.NewSessionCache(),
	}
}

// fsAuthOnlySec authenticates with FS but never encrypts: cedar does not trust a
// context over it, since it could have been rewritten on the way.
func fsAuthOnlySec() *security.SecurityConfig {
	s := fsSec()
	s.CryptoMethods = nil
	s.Encryption = security.SecurityNever
	s.Integrity = security.SecurityNever
	return s
}

// tracingClientSec is sec for a client that sends the trace context on its ctx.
func tracingClientSec(sec *security.SecurityConfig) *security.SecurityConfig {
	sec.TraceContext = cedarhook.OutgoingTraceContext
	return sec
}

var (
	fsIdentityOnce sync.Once
	fsIdentityName string
	fsIdentityErr  error
)

// fsIdentity is the identity this process authenticates as over FS, as a server
// reports it: what COLLECTOR_OTEL_TRUSTED_PEERS would name.
func fsIdentity(t *testing.T) string {
	t.Helper()
	fsIdentityOnce.Do(func() {
		const probeCmd = 60977
		srv := cedarserver.New(fsSec())
		srv.Handle(probeCmd, func(context.Context, *cedarserver.Conn) error { return nil })
		addr, stop := serve(t, srv)
		defer stop()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		sec := fsSec()
		sec.Command = probeCmd
		cl, err := client.ConnectAndAuthenticate(ctx, addr, sec)
		if err != nil {
			fsIdentityErr = err
			return
		}
		fsIdentityName = cl.GetSecurityNegotiation().User
		_ = cl.Close()
	})
	if fsIdentityErr != nil || fsIdentityName == "" {
		t.Skipf("FS authentication is unavailable here: %v", fsIdentityErr)
	}
	return fsIdentityName
}

// serve accepts connections for srv on a localhost port until stop, which waits for
// every connection's handler to return (and so for its spans to end).
func serve(t *testing.T, srv *cedarserver.Server) (string, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				_ = srv.ServeConn(ctx, conn)
			}()
		}
	}()
	// stop lets the connections the clients already closed finish on their own -- an
	// update's sender does not wait for the handler, and cancelling first would abort a
	// handler that had not yet read its ad -- and cancels the rest after a grace period.
	var once sync.Once
	return ln.Addr().String(), func() {
		once.Do(func() {
			_ = ln.Close()
			done := make(chan struct{})
			go func() { wg.Wait(); close(done) }()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
			}
			cancel()
			<-done
		})
	}
}

// hookConfig is the hook the collector daemon builds, trusting peers.
func hookConfig(peers ...string) cedarhook.Config {
	return cedarhook.Config{
		TrustedPeers:   peers,
		MaxUpdateSpans: -1,
		Traced:         IsCollectorCommand,
		Capped:         IsUpdateCommand,
		Name:           CommandName,
	}
}

// startTracedCollector serves the collector protocol over st with sec and the hook
// built from hc (no hook if hc is nil).
func startTracedCollector(t *testing.T, st store.Backend, sec *security.SecurityConfig, fwd *Forwarder, hc *cedarhook.Config) (string, func()) {
	t.Helper()
	srv := New(st, sec, fwd)
	if hc != nil {
		srv.TraceCommand = cedarhook.Hook(*hc)
	}
	return serve(t, srv)
}

// bufferedStore is an in-memory store behind a buffer that holds updates until a read
// or Close flushes them, as COLLECTOR_STORE=embedded and db do.
func bufferedStore(t *testing.T) *store.BufferedBackend {
	t.Helper()
	b, err := store.NewBufferedBackend(store.New(), 0, 1000, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	return b
}

// updateSignal is a BufferedBackend that reports each update it has taken. An
// UPDATE_*_AD is not acknowledged, so a test waits on it before querying; a query
// would flush the buffer, and with it the flush the test means to observe.
type updateSignal struct {
	*store.BufferedBackend
	updated chan struct{}
}

func signalUpdates(b *store.BufferedBackend) *updateSignal {
	return &updateSignal{BufferedBackend: b, updated: make(chan struct{}, 16)}
}

func (u *updateSignal) UpdateOldText(ctx context.Context, t store.AdType, text string) error {
	err := u.BufferedBackend.UpdateOldText(ctx, t, text)
	u.updated <- struct{}{}
	return err
}

// wait blocks until the backend has taken n more updates.
func (u *updateSignal) wait(t *testing.T, n int) {
	t.Helper()
	timeout := time.After(10 * time.Second)
	for range n {
		select {
		case <-u.updated:
		case <-timeout:
			t.Fatal("timed out waiting for the collector to store an update")
		}
	}
}

// clientSpan starts the caller's span, the root of the trace a traced command joins.
func clientSpan(ctx context.Context) (context.Context, trace.Span) {
	return tracing.Start(ctx, "test.client", trace.SpanKindClient)
}

// only returns the one ended span called name, failing the test if there is not
// exactly one.
func only(t *testing.T, rec *tracetest.SpanRecorder, name string) sdktrace.ReadOnlySpan {
	t.Helper()
	spans := tracingtest.Named(rec, name)
	if len(spans) != 1 {
		t.Fatalf("got %d %s spans, want 1", len(spans), name)
	}
	return spans[0]
}

// childOf fails the test unless child's parent is parent.
func childOf(t *testing.T, child, parent sdktrace.ReadOnlySpan) {
	t.Helper()
	if child.Parent().SpanID() != parent.SpanContext().SpanID() || child.SpanContext().TraceID() != parent.SpanContext().TraceID() {
		t.Errorf("%s (parent %v) is not a child of %s (%v)", child.Name(), child.Parent().SpanID(), parent.Name(), parent.SpanContext().SpanID())
	}
}

// assertPrivate checks that no span records an ad, a constraint, the peer's identity
// or its address: the attributes the design says never go into a span.
func assertPrivate(t *testing.T, rec *tracetest.SpanRecorder, user string) {
	t.Helper()
	secrets := []string{cedarSecretValue, cedarConstraintVal, cedarAdName, "zz-host.example", cedarPvtSecret, "127.0.0.1", "192.0.2."}
	if user != "" {
		secrets = append(secrets, user)
		if name, _, ok := strings.Cut(user, "@"); ok && len(name) > 2 {
			secrets = append(secrets, name)
		}
	}
	tracingtest.AssertNoValueContains(t, rec, secrets...)
}

func cedarStartdAd(t *testing.T, name string) *classad.ClassAd {
	return mustAd(t, `[MyType="Machine"; Name="`+name+`"; Cpus=8; Note="`+cedarSecretValue+`"; MyAddress="<192.0.2.1:9618>"]`)
}

// TestTracedUpdateSpans sends a traced UPDATE_STARTD_AD (public and private ad) and
// checks the span tree: the caller's span, the cedar.server span the hook starts as its
// child, the collector.update span under that, and the flush that applies the buffered
// ad, a root that links to the update. A second update over the cached session is
// recorded as resumed.
func TestTracedUpdateSpans(t *testing.T) {
	user := fsIdentity(t)
	rec := tracingtest.Install(t)
	b := bufferedStore(t)
	hc := hookConfig(user)
	addr, stop := startTracedCollector(t, b, fsSec(), nil, &hc)
	defer stop()

	clientSec := tracingClientSec(fsSec())
	col := htcondor.NewCollector(addr)
	ctx, cancel := context.WithTimeout(htcondor.WithSecurityConfig(context.Background(), clientSec), 10*time.Second)
	defer cancel()
	for i := range 2 {
		cctx, cspan := clientSpan(ctx)
		err := col.Advertise(cctx, cedarStartdAd(t, cedarAdName), &htcondor.AdvertiseOptions{
			Command:   commands.UPDATE_STARTD_AD,
			PrivateAd: mustAd(t, `[MyType="Machine"; Name="`+cedarAdName+`"; ClaimId="`+cedarPvtSecret+`"]`),
		})
		cspan.End()
		if err != nil {
			t.Fatalf("advertise %d: %v", i, err)
		}
	}
	stop() // every handler has returned, so every server span has ended

	clients := tracingtest.Named(rec, "test.client")
	servers := tracingtest.Named(rec, cedarhook.SpanName)
	updates := tracingtest.Named(rec, spanUpdate)
	if len(clients) != 2 || len(servers) != 2 || len(updates) != 2 {
		t.Fatalf("got %d client, %d %s and %d %s spans; want 2 of each", len(clients), len(servers), cedarhook.SpanName, len(updates), spanUpdate)
	}
	for i := range 2 {
		c := clients[i]
		var srv, upd sdktrace.ReadOnlySpan
		for _, s := range servers {
			if s.Parent().SpanID() == c.SpanContext().SpanID() {
				srv = s
			}
		}
		if srv == nil {
			t.Fatalf("no %s span is a child of client span %d", cedarhook.SpanName, i)
		}
		if !srv.Parent().IsRemote() || srv.SpanKind() != trace.SpanKindServer {
			t.Errorf("%s: parent remote %v, kind %v; want a server span under the caller's remote span", srv.Name(), srv.Parent().IsRemote(), srv.SpanKind())
		}
		tracingtest.AssertAttrs(t, srv, map[string]any{
			"condor.command":             "UPDATE_STARTD_AD",
			"condor.cedar.auth_method":   "FS",
			"condor.cedar.authenticated": true,
			"condor.cedar.encrypted":     true,
			"condor.cedar.resumed":       i == 1,
			"condor.cedar.keep_alive":    true,
		})
		if v, _ := tracingtest.Attr(srv, "condor.cedar.bytes_received"); v.AsInt64() <= 0 {
			t.Errorf("condor.cedar.bytes_received = %d, want > 0", v.AsInt64())
		}
		for _, u := range updates {
			if u.Parent().SpanID() == srv.SpanContext().SpanID() {
				upd = u
			}
		}
		if upd == nil {
			t.Fatalf("no %s span is a child of %s %d", spanUpdate, cedarhook.SpanName, i)
		}
		childOf(t, upd, srv)
		if upd.SpanKind() != trace.SpanKindInternal {
			t.Errorf("%s kind = %v, want internal", spanUpdate, upd.SpanKind())
		}
		tracingtest.AssertAttrs(t, upd, map[string]any{
			"condor.command":         "UPDATE_STARTD_AD",
			"condor.ad_type":         "Startd",
			"condor.update.buffered": true,
		})
		if mustInt(t, upd, "condor.update.bytes") <= 0 || mustInt(t, upd, "condor.update.pvt_bytes") <= 0 {
			t.Errorf("%s: public %d, private %d bytes; want both > 0", spanUpdate, mustInt(t, upd, "condor.update.bytes"), mustInt(t, upd, "condor.update.pvt_bytes"))
		}
		if _, ok := tracingtest.Attr(upd, tracing.AttrErrorType); ok {
			t.Errorf("%s has error.type for a stored ad", spanUpdate)
		}
	}

	// The buffered ads are applied by a flush: a root of its own, linked to the
	// update whose ad it carried (the newest wins on dedup, and both updates were the
	// same ad).
	if n, err := b.Len(context.Background(), store.StartdAd); err != nil || n != 1 {
		t.Fatalf("Len = %d, %v; want 1", n, err)
	}
	flush := only(t, rec, "collector.store.flush")
	if flush.Parent().IsValid() {
		t.Error("the background flush has a parent; it should link to the update instead")
	}
	newest := updates[0]
	if updates[1].StartTime().After(newest.StartTime()) {
		newest = updates[1]
	}
	if len(flush.Links()) != 1 || !tracingtest.Linked(flush, newest.SpanContext()) {
		t.Errorf("flush links %v, want one link to the newest update span %v", flush.Links(), newest.SpanContext())
	}
	assertPrivate(t, rec, user)
}

// mustInt returns span's integer attribute key, failing the test if it is missing.
func mustInt(t *testing.T, span sdktrace.ReadOnlySpan, key string) int64 {
	t.Helper()
	v, ok := tracingtest.Attr(span, attribute.Key(key))
	if !ok {
		t.Errorf("span %s: attribute %s missing", span.Name(), key)
	}
	return v.AsInt64()
}

// runTracedQuery sends one query over a connection made with sec under ctx and
// returns how many ads came back.
func runTracedQuery(t *testing.T, ctx context.Context, addr string, sec *security.SecurityConfig, cmd int, queryAd *classad.ClassAd) int {
	t.Helper()
	sec.Command = cmd
	cl, err := client.ConnectAndAuthenticate(ctx, addr, sec)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer func() { _ = cl.Close() }()
	m := message.NewMessageForStream(cl.GetStream())
	if err := m.PutClassAd(ctx, queryAd); err != nil {
		t.Fatal(err)
	}
	if err := m.FinishMessage(ctx); err != nil {
		t.Fatal(err)
	}
	rm := message.NewMessageFromStream(cl.GetStream())
	n := 0
	for {
		more, err := rm.GetInt(ctx)
		if err != nil {
			t.Fatalf("read marker: %v", err)
		}
		if more == 0 {
			return n
		}
		if _, err := rm.GetClassAd(ctx); err != nil {
			t.Fatalf("read ad: %v", err)
		}
		n++
	}
}

// TestTracedQueryNestsUnderServerSpan checks that a traced query's collector.query span
// is an internal child of the hook's cedar.server span, and that the read-triggered
// flush is the query's child.
func TestTracedQueryNestsUnderServerSpan(t *testing.T) {
	user := fsIdentity(t)
	b := signalUpdates(bufferedStore(t))
	hc := hookConfig(user)
	addr, stop := startTracedCollector(t, b, fsSec(), nil, &hc)
	defer stop()
	ctx, cancel := context.WithTimeout(htcondor.WithSecurityConfig(context.Background(), fsSec()), 10*time.Second)
	defer cancel()
	if err := htcondor.NewCollector(addr).Advertise(ctx, cedarStartdAd(t, cedarAdName), &htcondor.AdvertiseOptions{Command: commands.UPDATE_STARTD_AD}); err != nil {
		t.Fatal(err)
	}
	b.wait(t, 1)

	rec := tracingtest.Install(t)
	cctx, cspan := clientSpan(ctx)
	q := mustAd(t, `[MyType="Query"; TargetType="Machine"; Requirements = Note =!= "`+cedarConstraintVal+`"]`)
	if n := runTracedQuery(t, cctx, addr, tracingClientSec(fsSec()), commands.QUERY_STARTD_ADS, q); n != 1 {
		t.Fatalf("query returned %d ads, want 1", n)
	}
	cspan.End()
	stop()

	srv := only(t, rec, cedarhook.SpanName)
	if srv.Parent().SpanID() != cspan.SpanContext().SpanID() {
		t.Error("the cedar.server span is not the caller's child")
	}
	query := only(t, rec, spanQuery)
	childOf(t, query, srv)
	if query.SpanKind() != trace.SpanKindInternal {
		t.Errorf("%s kind = %v, want internal under the cedar server span", spanQuery, query.SpanKind())
	}
	flush := only(t, rec, "collector.store.flush")
	childOf(t, flush, query)
	assertPrivate(t, rec, user)
}

// TestTracedAckUpdate checks UPDATE_STARTD_AD_WITH_ACK: its collector.update span is
// not buffered, and the synchronous store work (here, the flush of an ad buffered
// before it) is its plain child rather than a link.
func TestTracedAckUpdate(t *testing.T) {
	user := fsIdentity(t)
	b := signalUpdates(bufferedStore(t))
	hc := hookConfig(user)
	addr, stop := startTracedCollector(t, b, fsSec(), nil, &hc)
	defer stop()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	col := htcondor.NewCollector(addr)
	// An untraced, buffered ad, which the ack path flushes before its own write.
	if err := col.Advertise(htcondor.WithSecurityConfig(ctx, fsSec()), cedarStartdAd(t, "zz-other@zz-host.example"), &htcondor.AdvertiseOptions{Command: commands.UPDATE_STARTD_AD}); err != nil {
		t.Fatal(err)
	}
	b.wait(t, 1)

	rec := tracingtest.Install(t)
	cctx, cspan := clientSpan(htcondor.WithSecurityConfig(ctx, tracingClientSec(fsSec())))
	err := col.Advertise(cctx, cedarStartdAd(t, cedarAdName), &htcondor.AdvertiseOptions{Command: commands.UPDATE_STARTD_AD_WITH_ACK, WithAck: true})
	cspan.End()
	if err != nil {
		t.Fatal(err)
	}
	stop()

	srv := only(t, rec, cedarhook.SpanName)
	upd := only(t, rec, spanUpdate)
	childOf(t, upd, srv)
	tracingtest.AssertAttrs(t, upd, map[string]any{
		"condor.command":         "UPDATE_STARTD_AD_WITH_ACK",
		"condor.ad_type":         "Startd",
		"condor.update.buffered": false,
	})
	flush := only(t, rec, "collector.store.flush")
	childOf(t, flush, upd)
	assertPrivate(t, rec, user)
}

// TestTracedInvalidate checks collector.invalidate for an invalidation by key and one
// by constraint: how it named its ads and how many it removed, never the constraint.
func TestTracedInvalidate(t *testing.T) {
	user := fsIdentity(t)
	st := store.New()
	hc := hookConfig(user)
	addr, stop := startTracedCollector(t, st, fsSec(), nil, &hc)
	defer stop()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	col := htcondor.NewCollector(addr)
	for _, name := range []string{cedarAdName, "zz-slot2@zz-host.example", "zz-slot3@zz-host.example"} {
		if err := col.Advertise(htcondor.WithSecurityConfig(ctx, fsSec()), cedarStartdAd(t, name), &htcondor.AdvertiseOptions{Command: commands.UPDATE_STARTD_AD}); err != nil {
			t.Fatal(err)
		}
	}
	waitUntil(t, "the updates to be stored", func() bool { return mustLen(t, st, store.StartdAd) == 3 })

	rec := tracingtest.Install(t)
	sec := tracingClientSec(fsSec())
	// An invalidation is not acknowledged either: wait for each to apply, or the
	// constraint can remove all three before the key removes its one.
	for _, inv := range []struct {
		ad   string
		left int
	}{
		{`[MyType="Query"; TargetType="Machine"; Name="` + cedarAdName + `"; MyAddress="<192.0.2.1:9618>"]`, 2},
		{`[MyType="Query"; TargetType="Machine"; Requirements = Note == "` + cedarSecretValue + `" && Name =!= "` + cedarConstraintVal + `"]`, 0},
	} {
		cctx, cspan := clientSpan(ctx)
		sendInvalidate(t, cctx, addr, sec, commands.INVALIDATE_STARTD_ADS, mustAd(t, inv.ad))
		cspan.End()
		waitUntil(t, "the invalidation to apply", func() bool { return mustLen(t, st, store.StartdAd) == inv.left })
	}
	stop()
	if n := mustLen(t, st, store.StartdAd); n != 0 {
		t.Fatalf("%d ads left after the invalidations, want 0", n)
	}

	servers := tracingtest.Named(rec, cedarhook.SpanName)
	invs := tracingtest.Named(rec, spanInvalidate)
	if len(servers) != 2 || len(invs) != 2 {
		t.Fatalf("got %d %s and %d %s spans, want 2 of each", len(servers), cedarhook.SpanName, len(invs), spanInvalidate)
	}
	byKind := map[string]int64{}
	for _, inv := range invs {
		parented := false
		for _, s := range servers {
			if inv.Parent().SpanID() == s.SpanContext().SpanID() {
				parented = true
			}
		}
		if !parented {
			t.Errorf("%s is not a child of a %s span", spanInvalidate, cedarhook.SpanName)
		}
		tracingtest.AssertAttrs(t, inv, map[string]any{"condor.command": "INVALIDATE_STARTD_ADS", "condor.ad_type": "Startd"})
		by, _ := tracingtest.Attr(inv, tracing.AttrInvalidateBy)
		removed, _ := tracingtest.Attr(inv, tracing.AttrInvalidateRemoved)
		byKind[by.AsString()] = removed.AsInt64()
	}
	if byKind["key"] != 1 || byKind["constraint"] != 2 {
		t.Errorf("removed by kind = %v, want key:1 constraint:2", byKind)
	}
	assertPrivate(t, rec, user)
}

// sendInvalidate sends one INVALIDATE_* command with ad over a connection made with sec
// under ctx. The handler keeps the connection for a follow-on command; closing ends it.
func sendInvalidate(t *testing.T, ctx context.Context, addr string, sec *security.SecurityConfig, cmd int, ad *classad.ClassAd) {
	t.Helper()
	sec.Command = cmd
	cl, err := client.ConnectAndAuthenticate(ctx, addr, sec)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer func() { _ = cl.Close() }()
	m := message.NewMessageForStream(cl.GetStream())
	if err := m.PutClassAd(ctx, ad); err != nil {
		t.Fatal(err)
	}
	if err := m.FinishMessage(ctx); err != nil {
		t.Fatal(err)
	}
}

// TestUntrustedContextDoesNotParent checks that a context from a peer cedar does not
// trust -- unauthenticated, or authenticated but unencrypted -- or from an
// authenticated peer the collector does not list, parents nothing: no cedar.server
// span, no collector.update span (updates are never locally rooted), and a query is a
// root of the collector's own, in a different trace.
func TestUntrustedContextDoesNotParent(t *testing.T) {
	user := fsIdentity(t)
	cases := []struct {
		name   string
		server *security.SecurityConfig
		client func() *security.SecurityConfig
		peers  []string
		reason string // the decline the context arrived and was refused for
	}{
		{"unauthenticated", plaintextSec(), plaintextSec, []string{user}, cedarhook.ReasonUntrusted},
		{"unencrypted", fsAuthOnlySec(), fsAuthOnlySec, []string{user}, cedarhook.ReasonUntrusted},
		{"peer not trusted", fsSec(), fsSec, []string{"someone-else@example.org"}, cedarhook.ReasonPeer},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hc := hookConfig(tc.peers...)
			st := store.New()
			addr, stop := startTracedCollector(t, st, tc.server, nil, &hc)
			defer stop()
			rec := tracingtest.Install(t)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			before := declinedCount(t, tc.reason)

			cctx, cspan := clientSpan(htcondor.WithSecurityConfig(ctx, tracingClientSec(tc.client())))
			if err := htcondor.NewCollector(addr).Advertise(cctx, cedarStartdAd(t, cedarAdName), &htcondor.AdvertiseOptions{Command: commands.UPDATE_STARTD_AD}); err != nil {
				t.Fatal(err)
			}
			waitUntil(t, "the update to be stored", func() bool { return mustLen(t, st, store.StartdAd) == 1 })
			n := runTracedQuery(t, cctx, addr, tracingClientSec(tc.client()), commands.QUERY_STARTD_ADS, mustAd(t, `[MyType="Query"; TargetType="Machine"]`))
			cspan.End()
			stop()
			if n != 1 {
				t.Fatalf("query returned %d ads, want 1", n)
			}
			// The context did arrive, twice (the update and the query), and was
			// refused for the expected reason: the test is not passing because the
			// client sent nothing.
			if got := declinedCount(t, tc.reason) - before; got != 2 {
				t.Errorf("condor_collector_trace_declined_total{reason=%q} rose by %v, want 2", tc.reason, got)
			}

			if s := tracingtest.Named(rec, cedarhook.SpanName); len(s) != 0 {
				t.Errorf("an untrusted context produced %d %s spans", len(s), cedarhook.SpanName)
			}
			if s := tracingtest.Named(rec, spanUpdate); len(s) != 0 {
				t.Errorf("an untrusted context produced %d %s spans", len(s), spanUpdate)
			}
			query := only(t, rec, spanQuery)
			if query.SpanContext().TraceID() == cspan.SpanContext().TraceID() || query.Parent().IsValid() {
				t.Error("the query span joined the untrusted caller's trace")
			}
			if query.SpanKind() != trace.SpanKindServer {
				t.Errorf("locally rooted %s kind = %v, want server", spanQuery, query.SpanKind())
			}
			assertPrivate(t, rec, user)
		})
	}
}

// TestTracedForwardPropagates checks forwarding: a traced update to a collector with a
// view host is forwarded under a collector.forward client span, a child of the update
// span, and the context rides in the forward's handshake, so the view host's
// cedar.server span is the forward's child, in the same trace.
func TestTracedForwardPropagates(t *testing.T) {
	user := fsIdentity(t)
	rec := tracingtest.Install(t)
	viewSt := store.New()
	hc := hookConfig(user)
	viewAddr, stopView := startTracedCollector(t, viewSt, fsSec(), nil, &hc)
	defer stopView()
	fwd := NewForwarder([]string{viewAddr}, fsSec())
	primaryAddr, stopPrimary := startTracedCollector(t, store.New(), fsSec(), fwd, &hc)
	defer stopPrimary()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cctx, cspan := clientSpan(htcondor.WithSecurityConfig(ctx, tracingClientSec(fsSec())))
	err := htcondor.NewCollector(primaryAddr).Advertise(cctx, cedarStartdAd(t, cedarAdName), &htcondor.AdvertiseOptions{Command: commands.UPDATE_STARTD_AD})
	cspan.End()
	if err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the view host to store the forwarded ad", func() bool { return mustLen(t, viewSt, store.StartdAd) == 1 })
	waitUntil(t, "the forward span to end", func() bool { return len(tracingtest.Named(rec, spanForward)) == 1 })
	stopPrimary()
	stopView()

	traceID := cspan.SpanContext().TraceID()
	var primarySrv, viewSrv sdktrace.ReadOnlySpan
	for _, s := range tracingtest.Named(rec, cedarhook.SpanName) {
		switch {
		case s.Parent().SpanID() == cspan.SpanContext().SpanID():
			primarySrv = s
		default:
			viewSrv = s
		}
	}
	if primarySrv == nil || viewSrv == nil {
		t.Fatalf("want a %s span on the primary and on the view host", cedarhook.SpanName)
	}
	var primaryUpd, viewUpd sdktrace.ReadOnlySpan
	for _, u := range tracingtest.Named(rec, spanUpdate) {
		switch u.Parent().SpanID() {
		case primarySrv.SpanContext().SpanID():
			primaryUpd = u
		case viewSrv.SpanContext().SpanID():
			viewUpd = u
		}
	}
	if primaryUpd == nil || viewUpd == nil {
		t.Fatalf("want a %s span under each %s span", spanUpdate, cedarhook.SpanName)
	}
	forward := only(t, rec, spanForward)
	childOf(t, forward, primaryUpd)
	if forward.SpanKind() != trace.SpanKindClient {
		t.Errorf("%s kind = %v, want client", spanForward, forward.SpanKind())
	}
	tracingtest.AssertAttrs(t, forward, map[string]any{"condor.command": "UPDATE_STARTD_AD"})
	if _, ok := tracingtest.Attr(forward, tracing.AttrForwardWaitMS); !ok {
		t.Errorf("%s has no %s", spanForward, tracing.AttrForwardWaitMS)
	}
	// The hop: the view host's server span is the forward's remote child.
	childOf(t, viewSrv, forward)
	if !viewSrv.Parent().IsRemote() {
		t.Error("the view host's server span does not have a remote parent")
	}
	for _, s := range rec.Ended() {
		if s.SpanContext().TraceID() != traceID && s.Name() != "collector.store.flush" {
			t.Errorf("span %s is in trace %v, not the caller's %v", s.Name(), s.SpanContext().TraceID(), traceID)
		}
	}
	assertPrivate(t, rec, user)
}

// TestUntracedForwardSendsNoContext checks that an untraced update is forwarded with
// no span and no trace context.
func TestUntracedForwardSendsNoContext(t *testing.T) {
	user := fsIdentity(t)
	rec := tracingtest.Install(t)
	viewSt := store.New()
	hc := hookConfig(user)
	viewAddr, stopView := startTracedCollector(t, viewSt, fsSec(), nil, &hc)
	defer stopView()
	primaryAddr, stopPrimary := startTracedCollector(t, store.New(), fsSec(), NewForwarder([]string{viewAddr}, fsSec()), &hc)
	defer stopPrimary()
	ctx, cancel := context.WithTimeout(htcondor.WithSecurityConfig(context.Background(), fsSec()), 10*time.Second)
	defer cancel()
	if err := htcondor.NewCollector(primaryAddr).Advertise(ctx, cedarStartdAd(t, cedarAdName), &htcondor.AdvertiseOptions{Command: commands.UPDATE_STARTD_AD}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the view host to store the forwarded ad", func() bool { return mustLen(t, viewSt, store.StartdAd) == 1 })
	stopPrimary()
	stopView()
	if n := len(rec.Ended()); n != 0 {
		t.Errorf("an untraced update and its forward recorded %d spans", n)
	}
}

// TestForwardDropEvent checks that an ad a full view-host queue drops is recorded as an
// event on the update's span.
func TestForwardDropEvent(t *testing.T) {
	rec := tracingtest.Install(t)
	f := &Forwarder{hosts: []*viewHost{{addr: "full", ch: make(chan forwardItem)}}} // no worker: always full
	ctx, span := tracing.Start(context.Background(), spanUpdate, trace.SpanKindInternal)
	f.forward(ctx, commands.UPDATE_STARTD_AD, cedarStartdAd(t, cedarAdName))
	span.End()
	s := only(t, rec, spanUpdate)
	if len(s.Events()) != 1 || s.Events()[0].Name != eventForwardDropped {
		t.Errorf("events = %v, want one %s", s.Events(), eventForwardDropped)
	}
	assertPrivate(t, rec, "")
}

// TestTracedWatchEndsServerSpanAtSubscribe checks that a traced WatchAds records a
// collector.watch.subscribe span under the cedar.server span, and that the server span
// ends once the subscription is set up (Conn.FinishTrace), not when it ends.
func TestTracedWatchEndsServerSpanAtSubscribe(t *testing.T) {
	user := fsIdentity(t)
	rec := tracingtest.Install(t)
	hc := hookConfig(user)
	addr, stop := startTracedCollector(t, store.New(), fsSec(), nil, &hc)
	defer stop()
	ctx, cancel := context.WithCancel(htcondor.WithSecurityConfig(context.Background(), tracingClientSec(fsSec())))
	defer cancel()
	cctx, cspan := clientSpan(ctx)
	events, err := htcondor.NewCollector(addr).WatchAds(cctx, "StartdAd", "", nil)
	cspan.End()
	if err != nil {
		t.Fatalf("WatchAds: %v", err)
	}
	select {
	case <-events:
	case <-time.After(5 * time.Second):
		t.Fatal("no watch event")
	}
	waitUntil(t, "the cedar.server span to end while the watch is open", func() bool {
		return len(tracingtest.Named(rec, cedarhook.SpanName)) == 1
	})
	srv := only(t, rec, cedarhook.SpanName)
	sub := only(t, rec, spanWatchSubscribe)
	childOf(t, sub, srv)
	tracingtest.AssertAttrs(t, srv, map[string]any{"condor.command": "WatchAds"})
	tracingtest.AssertAttrs(t, sub, map[string]any{"condor.command": "WatchAds", "condor.ad_type": "Startd"})
	cancel()
	stop()
	assertPrivate(t, rec, user)
}

// waitUntil polls cond until it holds, failing the test after 10 seconds.
func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestUpdateSpanSitesAllocateNothingUntraced checks that the span sites the update
// and invalidate handlers run on every command cost no allocation when tracing is off,
// nor when it is on and the command is untraced (no sampled span on ctx): the hot
// update path pays a nil check and an atomic load.
func TestUpdateSpanSitesAllocateNothingUntraced(t *testing.T) {
	tracingtest.Install(t)
	ad := cedarStartdAd(t, cedarAdName)
	var nilFwd *Forwarder
	run := func() {
		ctx := context.Background()
		ctx, span := startUpdateSpan(ctx, commands.UPDATE_STARTD_AD, store.StartdAd)
		if span.IsRecording() {
			span.SetAttributes(tracing.AttrUpdateBuffered.Bool(false))
		}
		finishUpdate(span, "Name = \"x\"", 0, time.Millisecond, nil)
		nilFwd.forward(ctx, commands.UPDATE_STARTD_AD, ad)
		span.End()
		ictx, ispan := startInvalidateSpan(ctx, commands.INVALIDATE_STARTD_ADS, store.StartdAd, true)
		if ref := tracing.RefFromContext(ictx); ref.IsValid() { // as store.BufferedBackend does
			tracing.Annotate(ictx, tracing.AttrInvalidateDeferred.Bool(true))
		}
		ispan.End()
	}
	for _, on := range []bool{true, false} {
		tracing.SetEnabled(on)
		if n := testing.AllocsPerRun(1000, run); n != 0 {
			t.Errorf("tracing on=%v, untraced command: %v allocations, want 0", on, n)
		}
	}
}

// declinedCount is condor_collector_trace_declined_total{reason} now.
func declinedCount(t *testing.T, reason string) float64 {
	t.Helper()
	mfs, err := store.MetricsRegistry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, mf := range mfs {
		if mf.GetName() != "condor_collector_trace_declined_total" {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "reason" && l.GetValue() == reason {
					return m.GetCounter().GetValue()
				}
			}
		}
	}
	return 0
}
