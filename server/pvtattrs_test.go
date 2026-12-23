package server

import (
	"context"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/dbrpc"
	"github.com/htcondor/cedar/commands"
	"github.com/htcondor/cedar/security"
	cedarserver "github.com/htcondor/cedar/server"

	"github.com/bbockelm/golang-collector/store"
)

// materializedBackend hides every optional capability of the backend it wraps,
// so queries take relay's materialized path.
type materializedBackend struct{ store.Backend }

// pvtCollector is a collector server whose Authorizer grants the levels in
// levels (the same set to every peer; the tests run plaintext, so every peer is
// unauthenticated@unmapped).
type pvtCollector struct {
	addr   string
	cs     *cedarserver.Server
	levels atomic.Pointer[map[string]bool]
}

func (p *pvtCollector) grant(levels ...string) {
	m := make(map[string]bool, len(levels))
	for _, l := range levels {
		m[l] = true
	}
	p.levels.Store(&m)
}

// startPvtCollector serves st with an Authorizer driven by grant.
func startPvtCollector(t *testing.T, st store.Backend) *pvtCollector {
	t.Helper()
	p := &pvtCollector{}
	p.grant()
	p.cs = New(st, plaintextSec(), nil)
	p.cs.Authorizer = func(perm, _, _ string) bool { return (*p.levels.Load())[perm] }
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
			go func() { defer wg.Done(); _ = p.cs.ServeConn(ctx, conn) }()
		}
	}()
	t.Cleanup(func() { cancel(); _ = ln.Close(); wg.Wait() })
	p.addr = ln.Addr().String()
	return p
}

// pvtBackends returns each backend shape whose read path the redaction decision
// must reach: the in-memory store (source-side redaction pushdown when redacting,
// the raw paths when not), the buffered wrapper over it (pushdown by delegation),
// the embedded database, the remote database (wire-row streaming, redaction at
// the source), and a backend with no fast path (materialized ads).
func pvtBackends(t *testing.T) map[string]store.Backend {
	t.Helper()
	dbb, err := store.NewDBBackend(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dbb.Close() })
	buffered, err := store.NewBufferedBackend(store.New(), 0, 100, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = buffered.Close() })
	return map[string]store.Backend{
		"memory":       store.New(),
		"buffered":     buffered,
		"db":           dbb,
		"remote-db":    remoteDBBackend(t),
		"materialized": materializedBackend{store.New()},
	}
}

// remoteDBBackend is a buffered RPC backend over an in-process database server
// that serves private attributes (as the StartdPvt table needs).
func remoteDBBackend(t *testing.T) store.Backend {
	t.Helper()
	cat, err := db.OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := dbrpc.NewServerCatalog(cat)
	dial := func(context.Context) (dbrpc.MsgConn, error) {
		sc, cc := net.Pipe()
		go func() { _ = srv.ServeConnOpts(dbrpc.NewStreamConn(sc), dbrpc.ServeOptions{IncludePrivate: true}) }()
		return dbrpc.NewStreamConn(cc), nil
	}
	rpc := store.NewRPCBackend(context.Background(), dial, store.RetryPolicy{
		Initial: time.Millisecond, Max: 10 * time.Millisecond, Multiplier: 2, MaxElapsed: time.Second,
	})
	buf, err := store.NewBufferedBackend(rpc, 0, 100, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = buf.Close(); srv.Close(); _ = cat.Close() })
	return buf
}

// storePvtFixture stores a submitter ad carrying the schedd's Capability and a
// slot ad carrying a ClaimId, both in public tables.
func storePvtFixture(t *testing.T, st store.Backend) {
	t.Helper()
	ctx := context.Background()
	if err := st.Update(ctx, store.SubmitterAd, mustAd(t,
		`[MyType="Submitter"; Name="alice@ap"; ScheddName="ap"; MyAddress="<1.2.3.4:7>"; IdleJobs=1; Capability="CAP-SUBMITTER"]`)); err != nil {
		t.Fatal(err)
	}
	if err := st.Update(ctx, store.StartdAd, mustAd(t,
		`[MyType="Machine"; Name="slot1@h"; MyAddress="<1.2.3.4:5>"; Cpus=8; ClaimId="CLAIM-SLOT"]`)); err != nil {
		t.Fatal(err)
	}
}

// pvtQuery is one query form a client may send.
type pvtQuery struct {
	name string
	cmd  int
	ad   string // query ad, without SendPrivateAttributes
}

// pvtQueries are the single- and multi-table forms, each with and without a
// projection naming the private attribute.
var pvtQueries = []pvtQuery{
	{"single", commands.QUERY_SUBMITTOR_ADS, `[MyType="Query"; TargetType="Submitter"; Requirements=true]`},
	{"single-projected", commands.QUERY_SUBMITTOR_ADS, `[MyType="Query"; TargetType="Submitter"; Requirements=true; Projection="Name IdleJobs Capability"]`},
	{"startd", commands.QUERY_STARTD_ADS, `[MyType="Query"; TargetType="Machine"; Requirements=true]`},
	{"multi", commands.QUERY_MULTIPLE_ADS, `[MyType="Query"; TargetType="Submitter,Machine"]`},
	{"multi-projected", commands.QUERY_MULTIPLE_ADS, `[MyType="Query"; TargetType="Submitter,Machine"; SubmitterProjection="MyType Name IdleJobs Capability"; MachineProjection="MyType Name Cpus ClaimId"]`},
	{"multi-pvt", commands.QUERY_MULTIPLE_PVT_ADS, `[MyType="Query"; TargetType="Submitter,Machine"]`},
	{"multi-pvt-projected", commands.QUERY_MULTIPLE_PVT_ADS, `[MyType="Query"; TargetType="Submitter,Machine"; SubmitterProjection="MyType Name IdleJobs Capability"; MachineProjection="MyType Name Cpus ClaimId"]`},
}

// withSendPrivate returns the query ad text with SendPrivateAttributes set.
func withSendPrivate(ad string) string {
	return strings.TrimSuffix(ad, "]") + "; SendPrivateAttributes=true]"
}

// checkPrivateAttrs asserts each returned ad carries its private attribute
// exactly when want, and its public attributes always.
func checkPrivateAttrs(t *testing.T, label string, ads []*classad.ClassAd, want bool) {
	t.Helper()
	if len(ads) == 0 {
		t.Fatalf("%s: no ads returned", label)
	}
	for _, ad := range ads {
		mt, _ := ad.EvaluateAttrString("MyType")
		attr, val, public := "Capability", "CAP-SUBMITTER", "IdleJobs"
		if mt == "Machine" {
			attr, val, public = "ClaimId", "CLAIM-SLOT", "Cpus"
		}
		if _, ok := ad.EvaluateAttrInt(public); !ok {
			t.Errorf("%s: %s ad lost its public %s", label, mt, public)
		}
		got, ok := ad.EvaluateAttrString(attr)
		switch {
		case want && got != val:
			t.Errorf("%s: %s ad %s = %q (present %t), want %q", label, mt, attr, got, ok, val)
		case !want && ok:
			t.Errorf("%s: %s ad carries %s; want it filtered", label, mt, attr)
		}
	}
}

// TestPrivateAttrsServedToAuthorizedPeers: a query that sets
// SendPrivateAttributes gets the private attributes of public-table ads exactly
// when the peer holds NEGOTIATOR or ADMINISTRATOR, on every backend's read path,
// single- and multi-table, projected or not. A peer that does not ask never gets
// them.
func TestPrivateAttrsServedToAuthorizedPeers(t *testing.T) {
	read, neg, admin := "READ", "NEGOTIATOR", "ADMINISTRATOR"
	peers := []struct {
		name   string
		levels []string
		ask    bool
		want   bool
	}{
		{"read-asks", []string{read}, true, false},
		{"negotiator-asks", []string{read, neg}, true, true},
		{"negotiator-does-not-ask", []string{read, neg}, false, false},
		{"administrator-asks", []string{read, admin}, true, true},
		{"administrator-does-not-ask", []string{read, admin}, false, false},
	}
	for bname, st := range pvtBackends(t) {
		t.Run(bname, func(t *testing.T) {
			storePvtFixture(t, st)
			p := startPvtCollector(t, st)
			for _, peer := range peers {
				p.grant(peer.levels...)
				for _, q := range pvtQueries {
					if q.cmd == commands.QUERY_MULTIPLE_PVT_ADS && !p.has(neg) {
						continue // dispatched at NEGOTIATOR only
					}
					text := q.ad
					if peer.ask {
						text = withSendPrivate(text)
					}
					label := peer.name + "/" + q.name
					var ads []*classad.ClassAd
					waitFor(5*time.Second, func() bool {
						ads = runQuery(t, p.addr, q.cmd, mustAd(t, text))
						return len(ads) > 0
					})
					checkPrivateAttrs(t, label, ads, peer.want)
				}
			}
		})
	}
}

func (p *pvtCollector) has(level string) bool { return (*p.levels.Load())[level] }

// TestPrivateAttrsNeedAnAuthorizer: a server with no Authorizer sends no
// private attributes, whoever asks.
func TestPrivateAttrsNeedAnAuthorizer(t *testing.T) {
	st, addr, stop := startCollector(t)
	defer stop()
	storePvtFixture(t, st)
	for _, q := range pvtQueries {
		checkPrivateAttrs(t, q.name, runQuery(t, addr, q.cmd, mustAd(t, withSendPrivate(q.ad))), false)
	}
}

// TestPrivateAttrsNeedTheLevelsSecurity: a peer authorized at NEGOTIATOR whose
// session does not meet NEGOTIATOR's security policy (here: encryption
// required, on a plaintext READ session) gets filtered ads, as the C++
// collector's Verify refuses it (SecMan::IsAuthenticationSufficient).
func TestPrivateAttrsNeedTheLevelsSecurity(t *testing.T) {
	st := store.New()
	storePvtFixture(t, st)
	p := startPvtCollector(t, st)
	p.grant("READ", "NEGOTIATOR")
	encrypted := plaintextSec()
	encrypted.Encryption = security.SecurityRequired
	p.cs.Handle(commands.DC_NOP_NEGOTIATOR, func(context.Context, *cedarserver.Conn) error { return nil }, "NEGOTIATOR")
	p.cs.SecurityConfigForCommand = func(cmd int) *security.SecurityConfig {
		if perms := p.cs.CommandPerms(cmd); len(perms) > 0 && perms[0] == "NEGOTIATOR" {
			return encrypted
		}
		return nil
	}
	q := pvtQueries[0]
	checkPrivateAttrs(t, "plaintext session", runQuery(t, p.addr, q.cmd, mustAd(t, withSendPrivate(q.ad))), false)
}

// TestSendPrivateAttrsDecision covers the checks sendPrivateAttrs makes of a
// connection: the session's authorization bounding set, the level's security
// policy and the Authorizer.
func TestSendPrivateAttrsDecision(t *testing.T) {
	cs := cedarserver.New(plaintextSec())
	allow := map[string]bool{"NEGOTIATOR": true}
	cs.Authorizer = func(perm, _, user string) bool { return allow[perm] && user == "neg@pool" }
	conn := func(limits []string, encrypted bool) *cedarserver.Conn {
		return &cedarserver.Conn{RemoteAddr: "127.0.0.1:1", Negotiation: &security.SecurityNegotiation{
			User: "neg@pool", Authentication: true, Encryption: encrypted, AuthorizationLimits: limits,
		}}
	}
	cases := []struct {
		name string
		srv  *cedarserver.Server
		c    *cedarserver.Conn
		want bool
	}{
		{"authorized", cs, conn(nil, true), true},
		{"bounding set holds NEGOTIATOR", cs, conn([]string{"NEGOTIATOR"}, true), true},
		{"bounding set excludes NEGOTIATOR", cs, conn([]string{"READ"}, true), false},
		{"unauthenticated session", cs, &cedarserver.Conn{RemoteAddr: "127.0.0.1:1", Negotiation: &security.SecurityNegotiation{User: "neg@pool"}}, false},
		{"raw command", cs, &cedarserver.Conn{RemoteAddr: "127.0.0.1:1"}, false},
		{"no authorizer", cedarserver.New(plaintextSec()), conn(nil, true), false},
	}
	for _, tc := range cases {
		if got := sendPrivateAttrs(tc.srv, tc.c); got != tc.want {
			t.Errorf("%s: sendPrivateAttrs = %t, want %t", tc.name, got, tc.want)
		}
	}

	// The level's policy requires encryption: an unencrypted session is refused.
	strict := plaintextSec()
	strict.Encryption = security.SecurityRequired
	cs.SecurityConfigForCommand = func(int) *security.SecurityConfig { return strict }
	if sendPrivateAttrs(cs, conn(nil, false)) {
		t.Error("unencrypted session under a policy requiring encryption: private attributes sent")
	}
	if !sendPrivateAttrs(cs, conn(nil, true)) {
		t.Error("encrypted session under a policy requiring encryption: private attributes filtered")
	}
}

// TestWantsPrivateAttrs: only a true SendPrivateAttributes asks.
func TestWantsPrivateAttrs(t *testing.T) {
	for ad, want := range map[string]bool{
		`[MyType="Query"]`: false,
		`[MyType="Query"; SendPrivateAttributes=false]`:     false,
		`[MyType="Query"; SendPrivateAttributes="true"]`:    false,
		`[MyType="Query"; SendPrivateAttributes=true]`:      true,
		`[MyType="Query"; SendPrivateAttributes=1 == 1]`:    true,
		`[MyType="Query"; SendPrivateAttributes=nosuchx]`:   false,
		`[MyType="Query"; SendPrivateAttributes=error]`:     false,
		`[MyType="Query"; SendPrivateAttributes=undefined]`: false,
	} {
		if got := wantsPrivateAttrs(mustAd(t, ad)); got != want {
			t.Errorf("wantsPrivateAttrs(%s) = %t, want %t", ad, got, want)
		}
	}
}
