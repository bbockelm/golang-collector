package main

import (
	"path/filepath"
	"testing"

	"github.com/htcondor/cedar/commands"
	"github.com/htcondor/cedar/watch"
	"github.com/htcondor/golang-htcondor/config"
	"github.com/htcondor/golang-htcondor/logging"

	"github.com/bbockelm/golang-collector/negotiator/cycle"
	"github.com/bbockelm/golang-collector/tracing/cedarhook"
)

// TestTraceHookConfigDefaults checks the knobs' defaults: nobody trusted, the
// shipped update cap, every collector command traced and nothing else, and only
// updates and invalidations capped.
func TestTraceHookConfigDefaults(t *testing.T) {
	hc, err := traceHookConfig(config.NewEmpty())
	if err != nil {
		t.Fatal(err)
	}
	if len(hc.TrustedPeers) != 0 {
		t.Errorf("TrustedPeers = %v, want none", hc.TrustedPeers)
	}
	if hc.MaxUpdateSpans != cedarhook.DefaultMaxUpdateSpans {
		t.Errorf("MaxUpdateSpans = %d, want %d", hc.MaxUpdateSpans, cedarhook.DefaultMaxUpdateSpans)
	}
	for cmd, want := range map[int]bool{
		commands.UPDATE_STARTD_AD: true, commands.QUERY_STARTD_ADS: true, commands.INVALIDATE_SCHEDD_ADS: true,
		watch.WatchAds: true, commands.DC_NOP: false, commands.CCB_REGISTER: false,
	} {
		if got := hc.Traced(cmd); got != want {
			t.Errorf("Traced(%d) = %v, want %v", cmd, got, want)
		}
	}
	for cmd, want := range map[int]bool{
		commands.UPDATE_STARTD_AD: true, commands.UPDATE_STARTD_AD_WITH_ACK: true, commands.INVALIDATE_STARTD_ADS: true,
		commands.QUERY_STARTD_ADS: false, commands.QUERY_MULTIPLE_ADS: false, watch.WatchAds: false,
	} {
		if got := hc.Capped(cmd); got != want {
			t.Errorf("Capped(%d) = %v, want %v", cmd, got, want)
		}
	}
	if got := hc.Name(commands.UPDATE_SCHEDD_AD); got != "UPDATE_SCHEDD_AD" {
		t.Errorf("Name(UPDATE_SCHEDD_AD) = %q", got)
	}
}

// TestTraceHookConfigKnobs checks each knob's parsing, and that a bad value is an
// error (which startTracing logs, leaving tracing off).
func TestTraceHookConfigKnobs(t *testing.T) {
	cfg := config.NewEmpty()
	cfg.Set("COLLECTOR_OTEL_TRUSTED_PEERS", "schedd@pool.example, condor@Pool.Example")
	cfg.Set("COLLECTOR_OTEL_MAX_UPDATE_SPANS", "0")
	cfg.Set("COLLECTOR_OTEL_UNTRACED_COMMANDS", "update_startd_ad INVALIDATE_STARTD_ADS,WatchAds")
	hc, err := traceHookConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(hc.TrustedPeers) != 2 || hc.TrustedPeers[1] != "condor@Pool.Example" {
		t.Errorf("TrustedPeers = %q", hc.TrustedPeers)
	}
	if hc.MaxUpdateSpans != 0 {
		t.Errorf("MaxUpdateSpans = %d, want 0", hc.MaxUpdateSpans)
	}
	for cmd, want := range map[int]bool{
		commands.UPDATE_STARTD_AD: false, commands.INVALIDATE_STARTD_ADS: false, watch.WatchAds: false,
		commands.UPDATE_SCHEDD_AD: true,
	} {
		if got := hc.Traced(cmd); got != want {
			t.Errorf("Traced(%d) = %v, want %v", cmd, got, want)
		}
	}

	for knob, bad := range map[string]string{
		"COLLECTOR_OTEL_MAX_UPDATE_SPANS":  "lots",
		"COLLECTOR_OTEL_UNTRACED_COMMANDS": "UPDATE_STARTD_AD DC_NOP",
	} {
		cfg := config.NewEmpty()
		cfg.Set(knob, bad)
		if _, err := traceHookConfig(cfg); err == nil {
			t.Errorf("%s=%q: no error", knob, bad)
		}
	}
}

// TestStartTracingOffInstallsNoHook checks that with tracing off -- no endpoint, or a
// hook knob it cannot use -- startTracing returns no hook, so the CEDAR server's
// TraceCommand stays nil and cedar does nothing per command.
func TestStartTracingOffInstallsNoHook(t *testing.T) {
	log, err := logging.New(&logging.Config{OutputPath: filepath.Join(t.TempDir(), "CollectorLog")})
	if err != nil {
		t.Fatal(err)
	}
	stop, hook := startTracing(config.NewEmpty(), log)
	stop()
	if hook != nil {
		t.Error("tracing off (no endpoint) returned a hook")
	}
	cfg := config.NewEmpty()
	cfg.Set("COLLECTOR_OTEL_ENDPOINT", "http://127.0.0.1:1")
	cfg.Set("COLLECTOR_OTEL_MAX_UPDATE_SPANS", "lots")
	stop, hook = startTracing(cfg, log)
	stop()
	if hook != nil {
		t.Error("an unusable hook knob returned a hook")
	}
}

// TestTracingConfigEmbeddedNegotiator checks that with NEGOTIATOR_EMBEDDED the
// collector's exporter samples the negotiator's cycle roots at
// NEGOTIATOR_OTEL_SAMPLE_RATIO (default every cycle), and its own roots at
// COLLECTOR_OTEL_SAMPLE_RATIO.
func TestTracingConfigEmbeddedNegotiator(t *testing.T) {
	cfg := config.NewEmpty()
	cfg.Set("COLLECTOR_OTEL_ENDPOINT", "http://otel.example:4318")
	tc, _, err := tracingConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if tc.SampleRatio != 0 || tc.RootSampleRatios != nil {
		t.Errorf("no embedded negotiator: ratio %v, roots %v", tc.SampleRatio, tc.RootSampleRatios)
	}
	cfg.Set("NEGOTIATOR_EMBEDDED", "true")
	tc, _, err = tracingConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if got := tc.RootSampleRatios[cycle.SpanCycle]; got != cycle.DefaultTraceSampleRatio {
		t.Errorf("cycle ratio = %v, want %v", got, cycle.DefaultTraceSampleRatio)
	}
	cfg.Set("NEGOTIATOR_OTEL_SAMPLE_RATIO", "0.2")
	if tc, _, _ := tracingConfig(cfg); tc.RootSampleRatios[cycle.SpanCycle] != 0.2 {
		t.Errorf("cycle ratio = %v, want 0.2", tc.RootSampleRatios[cycle.SpanCycle])
	}
	cfg.Set("NEGOTIATOR_OTEL_SAMPLE_RATIO", "2")
	if _, _, err := tracingConfig(cfg); err == nil {
		t.Error("a bad cycle ratio was accepted")
	}
}
