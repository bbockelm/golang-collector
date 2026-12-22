package main

import (
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/htcondor/cedar/addresses"
	"github.com/htcondor/cedar/ccb"
	"github.com/htcondor/cedar/commands"
	"github.com/htcondor/cedar/security"
	htcondor "github.com/htcondor/golang-htcondor"
	"github.com/htcondor/golang-htcondor/config"
	"github.com/htcondor/golang-htcondor/daemon"
	"github.com/htcondor/golang-htcondor/logging"

	"github.com/bbockelm/golang-collector/store"
)

// fleetCMConfig is the central manager policy of a pool whose machines are
// behind NAT and reach the collector through its CCB, whose access points
// flock in, and whose negotiator runs next to the collector: tokens signed
// with a named key, a wildcard identity for the machines, and every ALLOW list
// replaced. ENABLE_CCB_SERVER is deliberately absent: the collector serves CCB
// by default.
const fleetCMConfig = `
CONDOR_HOST = fleet-cm.example.org
TRUST_DOMAIN = fleet-cm.example.org
COLLECTOR_HOST = $(FULL_HOSTNAME)
SEC_TOKEN_ISSUER_KEY = fleet-cm
SEC_DEFAULT_AUTHENTICATION = REQUIRED
SEC_DEFAULT_AUTHENTICATION_METHODS = FS, IDTOKENS
SEC_READ_AUTHENTICATION = REQUIRED
SEC_CLIENT_AUTHENTICATION_METHODS = FS, IDTOKENS
SEC_DEFAULT_ENCRYPTION = REQUIRED
SEC_DEFAULT_INTEGRITY = REQUIRED
FLEET_MACHINES = fleet-machine-*@fleet-cm.example.org
FLEET_ACCESS_POINTS = ap1@fleet-cm.example.org
FLEET_CM_LOCAL = condor@$(UID_DOMAIN) root@$(UID_DOMAIN)
ALLOW_READ = $(FLEET_MACHINES) $(FLEET_ACCESS_POINTS) $(FLEET_CM_LOCAL)
ALLOW_WRITE = $(FLEET_CM_LOCAL)
ALLOW_DAEMON = $(FLEET_CM_LOCAL)
ALLOW_NEGOTIATOR = $(FLEET_CM_LOCAL)
ALLOW_ADMINISTRATOR = $(FLEET_CM_LOCAL)
ALLOW_ADVERTISE_STARTD = $(FLEET_MACHINES)
ALLOW_ADVERTISE_SCHEDD = $(FLEET_ACCESS_POINTS)
ALLOW_ADVERTISE_MASTER = $(FLEET_CM_LOCAL)
`

const fleetCMTrustDomain = "fleet-cm.example.org"

// fleetCM is a collector built by run's own steps from fleetCMConfig.
type fleetCM struct {
	addr   string
	keyDir string
	uidDom string
	st     store.Backend
}

func startFleetCM(t *testing.T) *fleetCM {
	t.Helper()
	keyDir := t.TempDir()
	// The named signing key the pool's tokens are issued under; there is no
	// POOL key.
	if err := security.GenerateSigningKey(filepath.Join(keyDir, "fleet-cm")); err != nil {
		t.Fatal(err)
	}
	text := fleetCMConfig + "\nSEC_PASSWORD_DIRECTORY = " + keyDir + "\nCONDOR_VIEW_HOST =\n"
	cfg, err := config.NewFromReaderWithOptions(strings.NewReader(text), config.ConfigOptions{Subsystem: "COLLECTOR"})
	if err != nil {
		t.Fatal(err)
	}
	uidDom, _ := cfg.Get("UID_DOMAIN")
	if uidDom == "" {
		t.Fatal("UID_DOMAIN has no value")
	}
	condorConfig := filepath.Join(t.TempDir(), "condor_config")
	if err := os.WriteFile(condorConfig, []byte(text), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CONDOR_CONFIG", condorConfig)
	dlog, err := logging.New(&logging.Config{OutputPath: filepath.Join(t.TempDir(), "CollectorLog")})
	if err != nil {
		t.Fatal(err)
	}
	d, err := daemon.New(daemon.Options{Subsys: "COLLECTOR", Config: cfg, Logger: dlog})
	if err != nil {
		t.Fatal(err)
	}
	az, err := d.NewAuthz(authzOptions())
	if err != nil {
		t.Fatal(err)
	}
	sec, err := d.ServerSecurityConfig(commands.DC_NOP, "READ")
	if err != nil {
		t.Fatal(err)
	}
	c, err := newDaemonCollector(d, sec, nil, az, d.Slog())
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ctx, cancel := context.WithCancel(context.Background())
	if err := maybeStartEmbeddedCCB(ctx, d, cfg, sec, c.Server(), addr); err != nil {
		cancel()
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = az.Serve(c.Server(), d.Slog())(ctx, ln)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
		_ = c.Close()
	})
	return &fleetCM{addr: addr, keyDir: keyDir, uidDom: uidDom, st: c.Store()}
}

// as authenticates as identity with an IDTOKEN signed by key (kid) and issued
// by iss, encrypting and checking integrity as the pool requires.
func (f *fleetCM) as(t *testing.T, key, identity, iss string) *security.SecurityConfig {
	t.Helper()
	now := time.Now().Unix()
	tok, err := security.GenerateJWT(f.keyDir, key, identity, iss, now, now+3600, nil)
	if err != nil {
		t.Fatal(err)
	}
	return &security.SecurityConfig{
		AuthMethods:    []security.AuthMethod{security.AuthToken},
		Authentication: security.SecurityRequired,
		CryptoMethods:  []security.CryptoMethod{security.CryptoAES},
		Encryption:     security.SecurityRequired,
		Integrity:      security.SecurityRequired,
		Token:          tok,
		TrustDomain:    iss,
		SessionCache:   security.NewSessionCache(),
	}
}

func (f *fleetCM) member(t *testing.T, identity string) *security.SecurityConfig {
	t.Helper()
	return f.as(t, "fleet-cm", identity, fleetCMTrustDomain)
}

func (f *fleetCM) advertise(t *testing.T, sec *security.SecurityConfig, cmd int, ad string) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(htcondor.WithSecurityConfig(context.Background(), sec), 10*time.Second)
	defer cancel()
	opts := &htcondor.AdvertiseOptions{Command: commands.CommandType(cmd), WithAck: cmd == commands.UPDATE_STARTD_AD_WITH_ACK}
	if cmd == commands.UPDATE_STARTD_AD || cmd == commands.UPDATE_STARTD_AD_WITH_ACK {
		pub := mustParse(t, ad)
		name, _ := pub.EvaluateAttrString("Name")
		myAddr, _ := pub.EvaluateAttrString("MyAddress")
		opts.PrivateAd = mustParse(t, `[MyType="Machine"; Name="`+name+`"; MyAddress="`+myAddr+`"; Capability="CAP-`+name+`"]`)
		return htcondor.NewCollector(f.addr).Advertise(ctx, pub, opts)
	}
	return htcondor.NewCollector(f.addr).Advertise(ctx, mustParse(t, ad), opts)
}

func (f *fleetCM) query(t *testing.T, sec *security.SecurityConfig, cmd int) ([]string, error) {
	t.Helper()
	ac := &authzCollector{addr: f.addr}
	ads, err := ac.query(t, sec, cmd)
	var names []string
	for _, ad := range ads {
		n, _ := ad.EvaluateAttrString("Name")
		names = append(names, n)
	}
	return names, err
}

func (f *fleetCM) waitStored(t *testing.T, at store.AdType, name string) {
	t.Helper()
	ac := &authzCollector{st: f.st}
	ac.waitStored(t, at, name)
}

// TestFleetCMPolicy runs the collector under fleetCMConfig and checks each
// party of the pool gets exactly the commands it needs: machines (a wildcard
// identity) advertise and register with the CCB, access points advertise
// schedd and submitter ads and request CCB connections, the local negotiator
// reads private ads and publishes negotiator and accounting ads, and nobody
// else is let in.
func TestFleetCMPolicy(t *testing.T) {
	f := startFleetCM(t)
	machine := f.member(t, "fleet-machine-host1@"+fleetCMTrustDomain)
	ap := f.member(t, "ap1@"+fleetCMTrustDomain)
	negotiator := f.member(t, "condor@"+f.uidDom)

	// A machine advertises its slot (public + private ad; as in the C++
	// collector, only UPDATE_STARTD_AD stores the private ad).
	if err := f.advertise(t, machine, commands.UPDATE_STARTD_AD, `[MyType="Machine"; Name="slot1@host1"; MyAddress="<10.0.0.5:9618>"]`); err != nil {
		t.Fatalf("machine UPDATE_STARTD_AD: %v", err)
	}
	f.waitStored(t, store.StartdAd, "slot1@host1")
	// ... and may not publish a schedd.
	expectDenied(t, f.advertise(t, f.member(t, "fleet-machine-host1@"+fleetCMTrustDomain), commands.UPDATE_SCHEDD_AD, `[MyType="Scheduler"; Name="fake-schedd"; MyAddress="<10.0.0.5:9618>"]`))

	// The access point publishes its schedd and submitter ads, and may not
	// publish a machine.
	if err := f.advertise(t, ap, commands.UPDATE_SCHEDD_AD, `[MyType="Scheduler"; Name="ap1.example.org"; MyAddress="<192.0.2.1:9618>"]`); err != nil {
		t.Fatalf("access point UPDATE_SCHEDD_AD: %v", err)
	}
	if err := f.advertise(t, ap, commands.UPDATE_SUBMITTOR_AD, `[MyType="Submitter"; Name="alice@ap1.example.org"; ScheddName="ap1.example.org"; IdleJobs=1; RunningJobs=0]`); err != nil {
		t.Fatalf("access point UPDATE_SUBMITTOR_AD: %v", err)
	}
	if err := f.advertise(t, f.member(t, "ap1@"+fleetCMTrustDomain), commands.UPDATE_STARTD_AD_WITH_ACK, `[MyType="Machine"; Name="slot1@fake"; MyAddress="<192.0.2.1:9618>"]`); err == nil {
		t.Error("access point UPDATE_STARTD_AD_WITH_ACK was acknowledged")
	}
	f.waitStored(t, store.ScheddAd, "ap1.example.org")
	f.waitStored(t, store.SubmitterAd, "alice@ap1.example.org")

	// The local negotiator (condor@$(UID_DOMAIN)) reads the claim ids and
	// publishes its own ad and the accounting ads.
	f.waitStored(t, store.StartdPvtAd, "slot1@host1")
	pvt, err := f.query(t, negotiator, commands.QUERY_STARTD_PVT_ADS)
	if err != nil {
		t.Fatalf("negotiator QUERY_STARTD_PVT_ADS: %v", err)
	}
	if len(pvt) != 1 || pvt[0] != "slot1@host1" {
		t.Errorf("negotiator QUERY_STARTD_PVT_ADS = %v, want [slot1@host1]", pvt)
	}
	if err := f.advertise(t, negotiator, commands.UPDATE_NEGOTIATOR_AD, `[MyType="Negotiator"; Name="fleet-cm"; MyAddress="<127.0.0.1:9618>"]`); err != nil {
		t.Fatalf("negotiator UPDATE_NEGOTIATOR_AD: %v", err)
	}
	if err := f.advertise(t, negotiator, commands.UPDATE_ACCOUNTING_AD, `[MyType="Accounting"; Name="alice@ap1.example.org"; Priority=0.5]`); err != nil {
		t.Fatalf("negotiator UPDATE_ACCOUNTING_AD: %v", err)
	}
	f.waitStored(t, store.NegotiatorAd, "fleet-cm")
	f.waitStored(t, store.AccountingAd, "alice@ap1.example.org")

	// Machines and access points read the public pool (condor_status) but
	// not the claim ids.
	for who, sec := range map[string]*security.SecurityConfig{
		"machine":      f.member(t, "fleet-machine-host1@"+fleetCMTrustDomain),
		"access point": f.member(t, "ap1@"+fleetCMTrustDomain),
	} {
		names, err := f.query(t, sec, commands.QUERY_STARTD_ADS)
		if err != nil || len(names) != 1 {
			t.Errorf("%s QUERY_STARTD_ADS = %v, %v; want the one slot", who, names, err)
		}
		if names, err := f.query(t, sec, commands.QUERY_STARTD_PVT_ADS); err == nil {
			t.Errorf("%s QUERY_STARTD_PVT_ADS returned %v, want a refusal", who, names)
		}
	}

	// Outsiders: another name in the trust domain, a machine-looking name
	// from another domain, a token under a key the pool does not hold, and
	// an unauthenticated peer.
	for who, sec := range map[string]*security.SecurityConfig{
		"stranger in the trust domain": f.member(t, "someone@"+fleetCMTrustDomain),
		"machine name, other domain":   f.member(t, "fleet-machine-host1@elsewhere.example.org"),
	} {
		if names, err := f.query(t, sec, commands.QUERY_STARTD_ADS); err == nil {
			t.Errorf("%s QUERY_STARTD_ADS returned %v, want a refusal", who, names)
		}
		if err := f.advertise(t, sec, commands.UPDATE_STARTD_AD_WITH_ACK, `[MyType="Machine"; Name="slot1@intruder"; MyAddress="<10.0.0.9:9618>"]`); err == nil {
			t.Errorf("%s UPDATE_STARTD_AD_WITH_ACK was acknowledged", who)
		}
	}
	if err := security.GenerateSigningKey(filepath.Join(f.keyDir, "other")); err != nil {
		t.Fatal(err)
	}
	foreign := f.as(t, "other", "fleet-machine-host2@"+fleetCMTrustDomain, fleetCMTrustDomain)
	if err := os.Remove(filepath.Join(f.keyDir, "other")); err != nil {
		t.Fatal(err)
	}
	if names, err := f.query(t, foreign, commands.QUERY_STARTD_ADS); err == nil {
		t.Errorf("token signed by a key the pool does not hold: QUERY_STARTD_ADS returned %v, want a refusal", names)
	}
	anon := &security.SecurityConfig{
		AuthMethods:    []security.AuthMethod{},
		Authentication: security.SecurityNever,
		Encryption:     security.SecurityNever,
		Integrity:      security.SecurityNever,
		SessionCache:   security.NewSessionCache(),
	}
	if names, err := f.query(t, anon, commands.QUERY_STARTD_ADS); err == nil {
		t.Errorf("unauthenticated QUERY_STARTD_ADS returned %v, want a refusal", names)
	}
	ac := &authzCollector{st: f.st}
	if ac.adNames(t, store.StartdAd)["slot1@intruder"] {
		t.Error("an outsider's startd ad was stored")
	}
	if ac.adNames(t, store.ScheddAd)["fake-schedd"] {
		t.Error("a machine's schedd ad was stored")
	}
}

// TestFleetCMServesCCBByDefault: with no ENABLE_CCB_SERVER in the config, a
// machine whose identity is only in ALLOW_ADVERTISE_STARTD (not ALLOW_DAEMON)
// registers with the collector's CCB, and an access point (ALLOW_READ)
// reaches it through a CCB_REQUEST.
func TestFleetCMServesCCBByDefault(t *testing.T) {
	f := startFleetCM(t)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	lis := ccb.NewListener(ccb.ListenerConfig{
		BrokerAddr: f.addr,
		Security:   f.member(t, "fleet-machine-host1@"+fleetCMTrustDomain),
		Name:       "fleet-machine-host1",
		Handler: func(conn net.Conn, _ ccb.InboundMeta) {
			defer func() { _ = conn.Close() }()
			_, _ = io.Copy(conn, conn)
		},
	})
	go func() { _ = lis.Run(ctx) }()
	contact := ""
	for deadline := time.Now().Add(10 * time.Second); contact == "" && time.Now().Before(deadline); {
		if contact = lis.Contact(); contact == "" {
			time.Sleep(10 * time.Millisecond)
		}
	}
	if contact == "" {
		t.Fatal("machine did not register with the collector's CCB (is it on by default?)")
	}
	broker, ccbid, ok := addresses.SplitCCBContact(contact)
	if !ok {
		t.Fatalf("bad CCB contact %q", contact)
	}
	if !strings.Contains(broker, f.addr) {
		t.Errorf("CCB contact broker %q does not name the collector %s", broker, f.addr)
	}

	conn, err := ccb.Dial(ctx, []addresses.CCBContact{{BrokerAddr: broker, CCBID: ccbid, Raw: contact}}, ccb.DialOptions{
		Security:   f.member(t, "ap1@"+fleetCMTrustDomain),
		TargetDesc: "fleet-machine-host1",
		Timeout:    8 * time.Second,
	})
	if err != nil {
		t.Fatalf("access point CCB_REQUEST: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := conn.Write([]byte("ping")); err != nil {
		t.Fatalf("write through the CCB: %v", err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	buf := make([]byte, 4)
	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatalf("read through the CCB: %v", err)
	}
	if string(buf) != "ping" {
		t.Errorf("echo through the CCB = %q, want ping", buf)
	}

	// An identity outside ALLOW_READ cannot ask for one.
	if c, err := ccb.Dial(ctx, []addresses.CCBContact{{BrokerAddr: broker, CCBID: ccbid, Raw: contact}}, ccb.DialOptions{
		Security:   f.member(t, "someone@"+fleetCMTrustDomain),
		TargetDesc: "fleet-machine-host1",
		Timeout:    3 * time.Second,
	}); err == nil {
		_ = c.Close()
		t.Error("CCB_REQUEST from an identity outside ALLOW_READ succeeded")
	}
}

// TestCCBServerOnByDefault: ENABLE_CCB_SERVER defaults to true, as in the C++
// collector, and an explicit false turns it off.
func TestCCBServerOnByDefault(t *testing.T) {
	cfg := config.NewEmpty()
	if !ccbServerEnabled(cfg) {
		t.Error("ENABLE_CCB_SERVER unset: CCB server off, want on")
	}
	cfg.Set("ENABLE_CCB_SERVER", "false")
	if ccbServerEnabled(cfg) {
		t.Error("ENABLE_CCB_SERVER = false: CCB server on, want off")
	}
}
