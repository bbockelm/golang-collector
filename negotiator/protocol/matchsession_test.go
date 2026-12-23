package protocol

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"

	"github.com/htcondor/cedar/security"

	"github.com/bbockelm/golang-collector/negotiator/negtest"
)

// capabilityOnlySchedd starts a loopback schedd that admits nobody by
// authentication (it offers only TOKEN, which the negotiator's
// negtest.ClientSecurity does not), so a NEGOTIATE gets through only on a
// session the schedd minted. Its sessions live in a cache of its own, apart
// from the negotiator's.
func capabilityOnlySchedd(ctx context.Context, t *testing.T, rounds [][]negtest.Group) *negtest.LoopbackSchedd {
	t.Helper()
	sec := negtest.ServerSecurity()
	sec.AuthMethods = []security.AuthMethod{security.AuthToken}
	sec.Authentication = security.SecurityRequired
	sec.SessionCache = security.NewSessionCache()
	sched, err := negtest.Start(ctx, rounds, negtest.WithServerSecurity(sec))
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	return sched
}

func submitterAdWithCapability(sched *negtest.LoopbackSchedd, capability string) *classad.ClassAd {
	ad := classad.New()
	_ = ad.Set("Name", "alice@pool")
	_ = ad.Set("MyAddress", "<"+sched.Addr()+">")
	if capability != "" {
		_ = ad.Set("Capability", capability)
	}
	return ad
}

func oneGroup(cluster int) []negtest.Group {
	return []negtest.Group{{RepCluster: cluster, RepProc: 0, AutoClusterID: cluster, Members: []negtest.Job{negtest.J(cluster, 0)}}}
}

// runRound drives Begin + FetchRequests + one match + End.
func runRound(ctx context.Context, t *testing.T, f *Factory, sched *negtest.LoopbackSchedd, ad *classad.ClassAd) {
	t.Helper()
	s := f.Session("alice@pool", "schedd@pool", sched.Addr(), ad)
	if err := s.Begin(ctx, hdr("alice", "")); err != nil {
		t.Fatalf("Begin: %v", err)
	}
	reqs, err := s.FetchRequests(ctx, 10)
	if err != nil {
		t.Fatalf("FetchRequests: %v", err)
	}
	if len(reqs) != 1 {
		t.Fatalf("got %d requests, want 1", len(reqs))
	}
	sendMatches(ctx, t, s, reqs[0], "claim", 1)
	if err := s.End(ctx); err != nil {
		t.Fatalf("End: %v", err)
	}
}

// TestNegotiateOnCapabilitySession: a schedd that authenticates nobody admits
// the negotiator on the session its submitter ad's Capability carries, as
// negotiator-side@matchsession, and the socket stays warm for the next round.
func TestNegotiateOnCapabilitySession(t *testing.T) {
	ctx := testCtx(t)
	sched := capabilityOnlySchedd(ctx, t, [][]negtest.Group{oneGroup(10), oneGroup(20)})
	capability, err := sched.MintNegotiatorCapability(time.Hour)
	if err != nil {
		t.Fatal(err)
	}

	f := NewFactory(negtest.ClientSecurity())
	t.Cleanup(f.CloseAll)
	ad := submitterAdWithCapability(sched, capability)
	runRound(ctx, t, f, sched, ad)
	runRound(ctx, t, f, sched, ad)

	if err := sched.WaitRounds(ctx, 2); err != nil {
		t.Fatal(err)
	}
	for i, l := range sched.Logs() {
		if l.User != security.NegotiatorSideMatchSessionFQU {
			t.Errorf("round %d served to %q, want %q", i, l.User, security.NegotiatorSideMatchSessionFQU)
		}
		if len(l.Matches) != 1 {
			t.Errorf("round %d matches = %d, want 1", i, len(l.Matches))
		}
	}
	if got := sched.Conns(); got != 1 {
		t.Errorf("conns = %d, want 1 (second round on the warm socket)", got)
	}
}

// TestCapabilitySessionSkipped: without a Capability, or with
// SEC_ENABLE_MATCH_PASSWORD_AUTHENTICATION off, the negotiator authenticates,
// which this schedd refuses.
func TestCapabilitySessionSkipped(t *testing.T) {
	ctx := testCtx(t)
	sched := capabilityOnlySchedd(ctx, t, nil)
	capability, err := sched.MintNegotiatorCapability(time.Hour)
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name string
		f    *Factory
		ad   *classad.ClassAd
	}{
		{"no capability", NewFactory(negtest.ClientSecurity()), submitterAdWithCapability(sched, "")},
		{"no submitter ad", NewFactory(negtest.ClientSecurity()), nil},
		{"knob off", NewFactory(negtest.ClientSecurity(), KnobOptions(func(k string) (string, bool) {
			if k == "SEC_ENABLE_MATCH_PASSWORD_AUTHENTICATION" {
				return "false", true
			}
			return "", false
		})...), submitterAdWithCapability(sched, capability)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			defer tc.f.CloseAll()
			s := tc.f.Session("alice@pool", "schedd@pool", sched.Addr(), tc.ad)
			err := s.Begin(ctx, hdr("alice", ""))
			if err == nil {
				_, err = s.FetchRequests(ctx, 10)
			}
			if err == nil {
				t.Fatal("negotiated with a schedd that authenticates nobody; want the dial refused")
			}
			if strings.Contains(err.Error(), "match session") {
				t.Errorf("error names a match session, but none should have been used: %v", err)
			}
			_ = s.Close()
		})
	}
	if n := len(sched.Logs()); n != 0 {
		t.Errorf("schedd served %d rounds, want 0", n)
	}
}

// TestUnknownCapabilityFailsWithoutSecret: a capability the schedd does not
// know (here: minted by another schedd) fails the dial, with no fallback to
// authentication, and the error carries the public claim id only.
func TestUnknownCapabilityFailsWithoutSecret(t *testing.T) {
	ctx := testCtx(t)
	sched := capabilityOnlySchedd(ctx, t, nil)
	other := capabilityOnlySchedd(ctx, t, nil)
	capability, err := other.MintNegotiatorCapability(time.Hour)
	if err != nil {
		t.Fatal(err)
	}

	f := NewFactory(negtest.ClientSecurity())
	t.Cleanup(f.CloseAll)
	s := f.Session("alice@pool", "schedd@pool", sched.Addr(), submitterAdWithCapability(sched, capability))
	err = s.Begin(ctx, hdr("alice", ""))
	if err == nil {
		_, err = s.FetchRequests(ctx, 10)
	}
	_ = s.Close()
	if err == nil {
		t.Fatal("negotiated on a session the schedd never minted")
	}
	if !strings.Contains(err.Error(), "match session "+publicClaimID(capability)) {
		t.Errorf("error does not name the match session it tried: %v", err)
	}
	secret := capability[strings.LastIndex(capability, "]")+1:]
	if strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), "Encryption") {
		t.Errorf("error leaks the capability: %v", err)
	}
	if n := len(sched.Logs()); n != 0 {
		t.Errorf("schedd served %d rounds, want 0", n)
	}
}

// TestCapabilityFromRestartedScheddRedials: a capability with a new sequence
// number from the same schedd process keeps the warm socket; one from a new
// process (new startup time) drops it and dials on the new session.
func TestCapabilityFromRestartedScheddRedials(t *testing.T) {
	ctx := testCtx(t)
	sched := capabilityOnlySchedd(ctx, t, [][]negtest.Group{oneGroup(10), oneGroup(20), oneGroup(30)})
	f := NewFactory(negtest.ClientSecurity())
	t.Cleanup(f.CloseAll)

	mint := func() string {
		c, err := sched.MintNegotiatorCapability(time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}

	runRound(ctx, t, f, sched, submitterAdWithCapability(sched, mint()))
	runRound(ctx, t, f, sched, submitterAdWithCapability(sched, mint()))
	if got := sched.Conns(); got != 1 {
		t.Fatalf("conns after a same-process capability = %d, want 1 (warm reuse)", got)
	}

	sched.NewIncarnation()
	runRound(ctx, t, f, sched, submitterAdWithCapability(sched, mint()))
	if got := sched.Conns(); got != 2 {
		t.Fatalf("conns after a restarted schedd's capability = %d, want 2 (fresh dial)", got)
	}
	if err := sched.WaitRounds(ctx, 3); err != nil {
		t.Fatal(err)
	}
	if u := sched.Logs()[2].User; u != security.NegotiatorSideMatchSessionFQU {
		t.Errorf("round after restart served to %q, want %q", u, security.NegotiatorSideMatchSessionFQU)
	}
}

func TestClaimIDParts(t *testing.T) {
	const capability = `<127.0.0.1:9618?addrs=127.0.0.1-9618>#1700000000#7#[Encryption="YES";ValidCommands="416";]0123abcd`
	if got, want := publicClaimID(capability), "<127.0.0.1:9618?addrs=127.0.0.1-9618>#1700000000#7#..."; got != want {
		t.Errorf("publicClaimID = %q, want %q", got, want)
	}
	if got, want := capIncarnation(capability), "<127.0.0.1:9618?addrs=127.0.0.1-9618>#1700000000"; got != want {
		t.Errorf("capIncarnation = %q, want %q", got, want)
	}
	if capIncarnation("") != "" || publicClaimID("") != "" {
		t.Error("empty capability has no parts")
	}
}
