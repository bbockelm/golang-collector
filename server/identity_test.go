package server

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/htcondor/cedar/commands"
	"github.com/htcondor/cedar/security"
	htcondor "github.com/htcondor/golang-htcondor"
)

// An ad stored from an authenticated session carries the session's identity and
// method, whatever the sender put in those attributes.
func TestUpdateStampsAuthenticatedIdentity(t *testing.T) {
	want := fsIdentity(t)
	_, addr, stop := startCollectorSec(t, fsSec(), nil)
	defer stop()
	ctx, cancel := context.WithTimeout(htcondor.WithSecurityConfig(context.Background(), fsSec()), 10*time.Second)
	defer cancel()

	col := htcondor.NewCollector(addr)
	for _, tc := range []struct {
		name string
		opts *htcondor.AdvertiseOptions
	}{
		{"plain@host", &htcondor.AdvertiseOptions{Command: commands.UPDATE_STARTD_AD}},
		{"ack@host", &htcondor.AdvertiseOptions{Command: commands.UPDATE_STARTD_AD_WITH_ACK, WithAck: true}},
	} {
		ad := mustAd(t, `[MyType="Machine"; Name="`+tc.name+`"; MyAddress="<1.2.3.4:5>"; authenticatedidentity="forged@example.org"; AuthenticationMethod="PASSWORD"]`)
		if err := col.Advertise(ctx, ad, tc.opts); err != nil {
			t.Fatalf("advertise %s: %v", tc.name, err)
		}
		got := queryOne(ctx, t, col, tc.name)
		if id, _ := got.EvaluateAttrString("AuthenticatedIdentity"); id != want {
			t.Errorf("%s: AuthenticatedIdentity = %q, want %q", tc.name, id, want)
		}
		if m, _ := got.EvaluateAttrString("AuthenticationMethod"); m != string(security.AuthFS) {
			t.Errorf("%s: AuthenticationMethod = %q, want %q", tc.name, m, security.AuthFS)
		}
		if n := strings.Count(strings.ToLower(got.String()), "authenticatedidentity"); n != 1 {
			t.Errorf("%s: ad has AuthenticatedIdentity %d times: %s", tc.name, n, got)
		}
	}
}

// An ad from a session that did not authenticate has neither attribute, even when
// its sender set them.
func TestUpdateDropsUnauthenticatedIdentity(t *testing.T) {
	_, addr, stop := startCollector(t)
	defer stop()
	ctx, cancel := context.WithTimeout(htcondor.WithSecurityConfig(context.Background(), plaintextSec()), 8*time.Second)
	defer cancel()

	col := htcondor.NewCollector(addr)
	ad := mustAd(t, `[MyType="Machine"; Name="anon@host"; MyAddress="<1.2.3.4:5>"; AuthenticatedIdentity="forged@example.org"; AuthenticationMethod="FS"; Cpus=8]`)
	if err := col.Advertise(ctx, ad, &htcondor.AdvertiseOptions{Command: commands.UPDATE_STARTD_AD}); err != nil {
		t.Fatalf("advertise: %v", err)
	}
	got := queryOne(ctx, t, col, "anon@host")
	for _, attr := range []string{"AuthenticatedIdentity", "AuthenticationMethod"} {
		if _, ok := got.Lookup(attr); ok {
			t.Errorf("%s survived an unauthenticated update: %s", attr, got)
		}
	}
	if cpus, _ := got.EvaluateAttrInt("Cpus"); cpus != 8 {
		t.Errorf("Cpus = %d, want 8 (the rest of the ad must be kept)", cpus)
	}
}

func TestStampIdentity(t *testing.T) {
	neg := &security.SecurityNegotiation{User: `a"b\c@d`, Authentication: true, NegotiatedAuth: security.AuthMethod("IDTOKENS")}
	in := "Name = \"x\"\n  authenticatedIDENTITY = \"y\"\nAuthenticationMethod=\"z\"\nMyType = \"Machine\"\nTargetType = \"\"\n"
	got := stampIdentity(in, neg)
	want := "AuthenticatedIdentity = \"a\\\"b\\\\c@d\"\nAuthenticationMethod = \"IDTOKENS\"\nName = \"x\"\nMyType = \"Machine\"\nTargetType = \"\"\n"
	if got != want {
		t.Errorf("stampIdentity:\n got %q\nwant %q", got, want)
	}
	plain := "Name = \"x\"\nMyType = \"Machine\"\n"
	if got := stampIdentity(plain, nil); got != plain {
		t.Errorf("unauthenticated ad without the attributes changed: %q", got)
	}
	unauth := &security.SecurityNegotiation{User: "u@d", Authentication: false}
	if got := stampIdentity(in, unauth); strings.Contains(strings.ToLower(got), "authenticat") {
		t.Errorf("unauthenticated session kept or got an identity: %q", got)
	}
}

// queryOne returns the one Machine ad named name.
func queryOne(ctx context.Context, t *testing.T, col *htcondor.Collector, name string) *classad.ClassAd {
	t.Helper()
	got, err := col.QueryAds(ctx, "Machine", `Name == "`+name+`"`)
	if err != nil {
		t.Fatalf("query %s: %v", name, err)
	}
	if len(got) != 1 {
		t.Fatalf("query %s: got %d ads, want 1", name, len(got))
	}
	return got[0]
}
