package collector

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	cedarversion "github.com/htcondor/cedar/version"
	htcondor "github.com/htcondor/golang-htcondor"

	"github.com/bbockelm/golang-collector/store"
)

func TestSelfAdName(t *testing.T) {
	for _, tc := range []struct {
		collectorName, localName, fqdn, want string
	}{
		{"My Pool - cm.example.org", "", "cm.example.org", "My Pool - cm.example.org@cm.example.org"},
		{"pool@elsewhere", "", "cm.example.org", "pool@elsewhere"},
		{"", "COLLECTOR2", "cm.example.org", "COLLECTOR2"},
		{"", "", "cm.example.org", "cm.example.org"},
	} {
		if got := SelfAdName(tc.collectorName, tc.localName, tc.fqdn); got != tc.want {
			t.Errorf("SelfAdName(%q, %q, %q) = %q, want %q", tc.collectorName, tc.localName, tc.fqdn, got, tc.want)
		}
	}
}

func mustUpdate(t *testing.T, st store.Backend, at store.AdType, text string) {
	t.Helper()
	ad, err := classad.Parse(text)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Update(context.Background(), at, ad); err != nil {
		t.Fatal(err)
	}
}

// seedPool stores two complete submitter ads and one without IdleJobs, and the
// slots of a pool: two claimed (vanilla and parallel jobs), one unclaimed, one
// owner, one with no State, and a startd daemon ad, which is not a slot.
func seedPool(t *testing.T, st store.Backend) {
	t.Helper()
	mustUpdate(t, st, store.SubmitterAd, `[MyType="Submitter"; Name="alice@pool"; ScheddName="ap1"; MyAddress="<10.0.0.1:9618>"; RunningJobs=2; IdleJobs=5]`)
	mustUpdate(t, st, store.SubmitterAd, `[MyType="Submitter"; Name="bob@pool"; ScheddName="ap1"; MyAddress="<10.0.0.1:9618>"; RunningJobs=1; IdleJobs=0]`)
	mustUpdate(t, st, store.SubmitterAd, `[MyType="Submitter"; Name="carol@pool"; ScheddName="ap1"; MyAddress="<10.0.0.1:9618>"; RunningJobs=7]`)
	mustUpdate(t, st, store.StartdAd, `[MyType="Machine"; Name="slot1@ep1"; MyAddress="<10.0.0.2:9618>"; State="Claimed"; JobUniverse=5]`)
	mustUpdate(t, st, store.StartdAd, `[MyType="Machine"; Name="slot2@ep1"; MyAddress="<10.0.0.2:9618>"; State="Claimed"; JobUniverse=11]`)
	mustUpdate(t, st, store.StartdAd, `[MyType="Machine"; Name="slot3@ep1"; MyAddress="<10.0.0.2:9618>"; State="Unclaimed"]`)
	mustUpdate(t, st, store.StartdAd, `[MyType="Machine"; Name="slot1@ep2"; MyAddress="<10.0.0.3:9618>"; State="Owner"]`)
	mustUpdate(t, st, store.StartdAd, `[MyType="Machine"; Name="slot2@ep2"; MyAddress="<10.0.0.3:9618>"]`)
	mustUpdate(t, st, store.StartdAd, `[MyType="StartD"; Name="ep1"; MyAddress="<10.0.0.2:9618>"; State="Claimed"]`)
}

func wantInt(t *testing.T, ad *classad.ClassAd, attr string, want int64) {
	t.Helper()
	got, ok := ad.EvaluateAttrInt(attr)
	if !ok {
		t.Errorf("%s missing", attr)
		return
	}
	if got != want {
		t.Errorf("%s = %d, want %d", attr, got, want)
	}
}

func wantString(t *testing.T, ad *classad.ClassAd, attr, want string) {
	t.Helper()
	got, ok := ad.EvaluateAttrString(attr)
	if !ok {
		t.Errorf("%s missing", attr)
		return
	}
	if got != want {
		t.Errorf("%s = %q, want %q", attr, got, want)
	}
}

func TestSelfAdContents(t *testing.T) {
	st := store.New()
	seedPool(t, st)
	s := &selfAd{cfg: SelfAdConfig{
		Name:        "My Pool - cm@cm.example.org",
		Interval:    900 * time.Second,
		CondorAdmin: "root@cm.example.org",
		Fill: func(ad *classad.ClassAd) {
			// What daemon.Daemon.PublishAd sets that the collector overrides
			// (Name) or reuses (MyAddress).
			ad.InsertAttrString("Name", "collector@cm.example.org")
			ad.InsertAttrString("MyAddress", "<192.0.2.1:9618?sock=collector>")
			ad.InsertAttrString("Machine", "cm.example.org")
			ad.InsertAttr("DaemonStartTime", int64(1700000000))
		},
	}}
	ad, err := s.build(context.Background(), st)
	if err != nil {
		t.Fatal(err)
	}

	wantString(t, ad, "MyType", "Collector")
	wantString(t, ad, "Name", "My Pool - cm@cm.example.org")
	wantString(t, ad, "Machine", "cm.example.org")
	wantString(t, ad, "MyAddress", "<192.0.2.1:9618?sock=collector>")
	wantString(t, ad, "CollectorIpAddr", "<192.0.2.1:9618?sock=collector>")
	wantString(t, ad, "CondorAdmin", "root@cm.example.org")
	wantInt(t, ad, "UpdateInterval", 24*900)
	wantInt(t, ad, "DaemonStartTime", 1700000000)
	wantInt(t, ad, "UpdateSequenceNumber", 1)
	if _, ok := ad.EvaluateAttrInt("MyCurrentTime"); !ok {
		t.Error("MyCurrentTime missing")
	}

	// A C++ client decides what it may ask of a daemon from CondorVersion.
	cv, _ := ad.EvaluateAttrString("CondorVersion")
	if _, ok := cedarversion.Parse(cv); !ok {
		t.Errorf("CondorVersion %q does not parse as an HTCondor version", cv)
	}
	if cp, _ := ad.EvaluateAttrString("CondorPlatform"); cp == "" {
		t.Error("CondorPlatform missing")
	}

	// Submitters: carol has no IdleJobs, so counts only toward SubmitterAds.
	wantInt(t, ad, "SubmitterAds", 3)
	wantInt(t, ad, "RunningJobs", 3)
	wantInt(t, ad, "IdleJobs", 5)
	// Slots: five slot ads, four with a State; the StartD daemon ad is not one.
	wantInt(t, ad, "MachineAds", 5)
	wantInt(t, ad, "HostsTotal", 4)
	wantInt(t, ad, "HostsClaimed", 2)
	wantInt(t, ad, "HostsUnclaimed", 1)
	wantInt(t, ad, "HostsOwner", 1)

	for _, p := range []string{"CurrentJobsRunning", "MaxJobsRunning"} {
		wantInt(t, ad, p+"Vanilla", 1)
		wantInt(t, ad, p+"Parallel", 1)
		wantInt(t, ad, p+"Scheduler", 0)
		wantInt(t, ad, p+"Unknown", 0)
		wantInt(t, ad, p+"VM", 0)
		wantInt(t, ad, p+"All", 2)
	}
}

// TestSelfAdAddress: an explicit Address is published bracketed as both
// CollectorIpAddr and MyAddress, and the version defaults stand without Fill.
func TestSelfAdAddress(t *testing.T) {
	s := &selfAd{cfg: SelfAdConfig{Name: "cm", Address: "127.0.0.1:9618", Machine: "cm.example.org"}}
	ad, err := s.build(context.Background(), store.New())
	if err != nil {
		t.Fatal(err)
	}
	wantString(t, ad, "CollectorIpAddr", "<127.0.0.1:9618>")
	wantString(t, ad, "MyAddress", "<127.0.0.1:9618>")
	wantString(t, ad, "Machine", "cm.example.org")
	if _, ok := ad.Lookup("UpdateInterval"); ok {
		t.Error("UpdateInterval published with no refresh interval")
	}
	if _, ok := ad.Lookup("CondorAdmin"); ok {
		t.Error("CondorAdmin published with none configured")
	}
	if cv, _ := ad.EvaluateAttrString("CondorVersion"); cv == "" {
		t.Error("CondorVersion missing")
	}
	wantInt(t, ad, "HostsTotal", 0)
	wantInt(t, ad, "CurrentJobsRunningAll", 0)
}

func getSelfAd(t *testing.T, st store.Backend, name string) (*classad.ClassAd, bool) {
	t.Helper()
	key := classad.New()
	key.InsertAttrString("Name", name)
	return st.Get(context.Background(), store.CollectorAd, key)
}

// waitSelfAd polls until the stored self ad satisfies ok.
func waitSelfAd(t *testing.T, st store.Backend, name string, ok func(*classad.ClassAd) bool) *classad.ClassAd {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		ad, found := getSelfAd(t, st, name)
		if found && ok(ad) {
			return ad
		}
		if time.Now().After(deadline) {
			t.Fatalf("collector ad %q never reached the expected state (found=%v)", name, found)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestSelfAdRefresh runs the publisher under StartBackground: the ad is stored
// at once, follows the pool on each refresh with a rising UpdateSequenceNumber,
// keeps MaxJobsRunning* as high-water marks, and is withdrawn on stop.
func TestSelfAdRefresh(t *testing.T) {
	const name = "cm@cm.example.org"
	c, err := New(Config{
		Security: plaintextSec(),
		SelfAd:   &SelfAdConfig{Name: name, Interval: 20 * time.Millisecond},
	})
	if err != nil {
		t.Fatal(err)
	}
	st := c.Store()
	stop := c.StartBackground(context.Background())
	stopped := false
	defer func() {
		if !stopped {
			stop()
		}
	}()

	first := waitSelfAd(t, st, name, func(*classad.ClassAd) bool { return true })
	seq1, _ := first.EvaluateAttrInt("UpdateSequenceNumber")

	mustUpdate(t, st, store.StartdAd, `[MyType="Machine"; Name="slot1@ep1"; MyAddress="<10.0.0.2:9618>"; State="Claimed"; JobUniverse=5]`)
	ad := waitSelfAd(t, st, name, func(ad *classad.ClassAd) bool {
		n, _ := ad.EvaluateAttrInt("HostsClaimed")
		return n == 1
	})
	if seq, _ := ad.EvaluateAttrInt("UpdateSequenceNumber"); seq <= seq1 {
		t.Errorf("UpdateSequenceNumber %d after refresh, want > %d", seq, seq1)
	}
	wantInt(t, ad, "CurrentJobsRunningVanilla", 1)

	// The job ends: the current count drops, the high-water mark stays.
	mustUpdate(t, st, store.StartdAd, `[MyType="Machine"; Name="slot1@ep1"; MyAddress="<10.0.0.2:9618>"; State="Unclaimed"]`)
	ad = waitSelfAd(t, st, name, func(ad *classad.ClassAd) bool {
		n, _ := ad.EvaluateAttrInt("HostsUnclaimed")
		return n == 1
	})
	wantInt(t, ad, "CurrentJobsRunningVanilla", 0)
	wantInt(t, ad, "MaxJobsRunningVanilla", 1)
	wantInt(t, ad, "MaxJobsRunningAll", 1)

	stop()
	stopped = true
	if _, found := getSelfAd(t, st, name); found {
		t.Error("collector ad still stored after StartBackground's stop")
	}
}

// TestSelfAdOnce: with no refresh interval the ad is published once.
func TestSelfAdOnce(t *testing.T) {
	c, err := New(Config{Security: plaintextSec(), SelfAd: &SelfAdConfig{Name: "cm"}})
	if err != nil {
		t.Fatal(err)
	}
	stop := c.StartBackground(context.Background())
	defer stop()
	waitSelfAd(t, c.Store(), "cm", func(*classad.ClassAd) bool { return true })
}

func TestSelfAdNameRequired(t *testing.T) {
	if _, err := New(Config{Security: plaintextSec(), SelfAd: &SelfAdConfig{}}); err == nil {
		t.Error("New accepted a SelfAd with no Name")
	}
}

// TestSelfAdQueryCollectorAds: a QUERY_COLLECTOR_ADS client sees the
// collector's own ad, as `condor_status -collector` does.
func TestSelfAdQueryCollectorAds(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	c, err := New(Config{Security: plaintextSec(), SelfAd: &SelfAdConfig{Name: "cm@cm.example.org", Address: addr, Interval: time.Hour}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = c.Serve(ctx, ln) }()
	stop := c.StartBackground(ctx)
	defer stop()

	qctx := htcondor.WithSecurityConfig(context.Background(), plaintextSec())
	col := htcondor.NewCollector(addr)
	var ads []*classad.ClassAd
	deadline := time.Now().Add(5 * time.Second)
	for {
		ads, err = col.QueryAdsWithProjection(qctx, "Collector", "", nil)
		if err != nil {
			t.Fatalf("query: %v", err)
		}
		if len(ads) > 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if len(ads) != 1 {
		t.Fatalf("QUERY_COLLECTOR_ADS returned %d ads, want 1", len(ads))
	}
	wantString(t, ads[0], "MyType", "Collector")
	wantString(t, ads[0], "Name", "cm@cm.example.org")
	wantString(t, ads[0], "CollectorIpAddr", "<"+addr+">")
	wantInt(t, ads[0], "UpdateInterval", 24*3600)
	if _, ok := ads[0].EvaluateAttrInt("LastHeardFrom"); !ok {
		t.Error("LastHeardFrom missing: the ad did not go through the store's update path")
	}
}
