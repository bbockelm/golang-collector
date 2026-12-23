package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/htcondor/cedar/commands"
	cedarversion "github.com/htcondor/cedar/version"
	"github.com/htcondor/golang-htcondor/config"
	"github.com/htcondor/golang-htcondor/daemon"
	"github.com/htcondor/golang-htcondor/logging"

	"github.com/bbockelm/golang-collector/store"
)

// TestSelfAdConfig: the collector's own ad takes its Name, admin and refresh
// interval from the configuration the C++ collector reads.
func TestSelfAdConfig(t *testing.T) {
	cfg := config.NewEmpty()
	cfg.Set("FULL_HOSTNAME", "cm.example.org")
	cfg.Set("COLLECTOR_NAME", "Fleet CM")
	cfg.Set("CONDOR_ADMIN", "admin@example.org")
	cfg.Set("COLLECTOR_UPDATE_INTERVAL", "300")
	sc := selfAdConfig(cfg)
	if sc.Name != "Fleet CM@cm.example.org" {
		t.Errorf("Name = %q, want %q", sc.Name, "Fleet CM@cm.example.org")
	}
	if sc.Machine != "cm.example.org" {
		t.Errorf("Machine = %q", sc.Machine)
	}
	if sc.CondorAdmin != "admin@example.org" {
		t.Errorf("CondorAdmin = %q", sc.CondorAdmin)
	}
	if sc.Interval != 300*time.Second {
		t.Errorf("Interval = %v, want 5m", sc.Interval)
	}

	// COLLECTOR_NAME's default, as in C++, is "My Pool - $(CONDOR_HOST)".
	cfg = config.NewEmpty()
	cfg.Set("FULL_HOSTNAME", "cm.example.org")
	cfg.Set("CONDOR_HOST", "cm.example.org")
	sc = selfAdConfig(cfg)
	if want := "My Pool - cm.example.org@cm.example.org"; sc.Name != want {
		t.Errorf("Name with no COLLECTOR_NAME = %q, want %q", sc.Name, want)
	}
	if sc.Interval != 900*time.Second {
		t.Errorf("default Interval = %v, want 15m", sc.Interval)
	}
}

// TestDaemonCollectorPublishesSelfAd: the collector run builds publishes its own
// Collector ad, carrying the DaemonCore attributes (version, start time,
// MonitorSelf*, COLLECTOR_ATTRS), and withdraws it when stopped.
func TestDaemonCollectorPublishesSelfAd(t *testing.T) {
	cfg := config.NewEmpty()
	for k, v := range map[string]string{
		"CONDOR_VIEW_HOST":  "",
		"ENABLE_CCB_SERVER": "false",
		"FULL_HOSTNAME":     "cm.example.org",
		"COLLECTOR_NAME":    "Fleet CM",
		"COLLECTOR_ATTRS":   "FleetName",
		"FleetName":         `"chtc"`,
		"ALLOW_READ":        "*",
	} {
		cfg.Set(k, v)
	}
	condorConfig := filepath.Join(t.TempDir(), "condor_config")
	if err := os.WriteFile(condorConfig, nil, 0o644); err != nil {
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
	opts := authzOptions()
	opts.Subsys = "COLLECTOR"
	az, err := daemon.NewAuthz(cfg, opts)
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
	defer func() { _ = c.Close() }()
	stop := c.StartBackground(context.Background())
	stopped := false
	defer func() {
		if !stopped {
			stop()
		}
	}()

	const name = "Fleet CM@cm.example.org"
	key := classad.New()
	key.InsertAttrString("Name", name)
	var ad *classad.ClassAd
	for deadline := time.Now().Add(5 * time.Second); ; {
		var ok bool
		if ad, ok = c.Store().Get(context.Background(), store.CollectorAd, key); ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the collector's own ad was never stored")
		}
		time.Sleep(10 * time.Millisecond)
	}

	if v, _ := ad.EvaluateAttrString("MyType"); v != "Collector" {
		t.Errorf("MyType = %q", v)
	}
	if v, _ := ad.EvaluateAttrString("Machine"); v != "cm.example.org" {
		t.Errorf("Machine = %q", v)
	}
	if v, _ := ad.EvaluateAttrString("FleetName"); v != "chtc" {
		t.Errorf("FleetName (COLLECTOR_ATTRS) = %q, want chtc", v)
	}
	cv, _ := ad.EvaluateAttrString("CondorVersion")
	if _, ok := cedarversion.Parse(cv); !ok {
		t.Errorf("CondorVersion %q does not parse as an HTCondor version", cv)
	}
	for _, attr := range []string{"DaemonStartTime", "MonitorSelfTime", "UpdateInterval", "HostsTotal", "RunningJobs"} {
		if _, ok := ad.EvaluateAttrInt(attr); !ok {
			t.Errorf("%s missing", attr)
		}
	}

	stop()
	stopped = true
	if _, ok := c.Store().Get(context.Background(), store.CollectorAd, key); ok {
		t.Error("the collector's own ad is still stored after shutdown")
	}
}
