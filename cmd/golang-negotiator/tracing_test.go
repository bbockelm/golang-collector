package main

import (
	"path/filepath"
	"testing"

	"github.com/htcondor/golang-htcondor/config"
	"github.com/htcondor/golang-htcondor/logging"

	"github.com/bbockelm/golang-collector/negotiator/cycle"
	"github.com/bbockelm/golang-collector/tracing"
)

// TestTracingConfig checks the NEGOTIATOR_OTEL_* knobs: off by default, every cycle
// traced once an endpoint is set, the ratio and service name, and a bad ratio as an
// error (which startTracing logs, leaving tracing off).
func TestTracingConfig(t *testing.T) {
	if tc, _, err := tracingConfig(config.NewEmpty()); err != nil || tc.Endpoint != "" {
		t.Errorf("no endpoint: %+v, %v; want tracing off", tc, err)
	}
	cfg := config.NewEmpty()
	cfg.Set("NEGOTIATOR_OTEL_ENDPOINT", "http://otel.example:4318")
	tc, _, err := tracingConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if tc.SampleRatio != cycle.DefaultTraceSampleRatio || tc.ServiceName != serviceName {
		t.Errorf("got ratio %v, service %q", tc.SampleRatio, tc.ServiceName)
	}
	cfg.Set("NEGOTIATOR_OTEL_SAMPLE_RATIO", "0.5")
	if tc, _, _ := tracingConfig(cfg); tc.SampleRatio != 0.5 {
		t.Errorf("SampleRatio = %v, want 0.5", tc.SampleRatio)
	}
	cfg.Set("NEGOTIATOR_OTEL_SAMPLE_RATIO", "lots")
	if _, _, err := tracingConfig(cfg); err == nil {
		t.Error("a bad ratio was accepted")
	}
}

// TestStartTracingOff checks that without a usable configuration startTracing
// leaves tracing off.
func TestStartTracingOff(t *testing.T) {
	log, err := logging.New(&logging.Config{OutputPath: filepath.Join(t.TempDir(), "NegotiatorLog")})
	if err != nil {
		t.Fatal(err)
	}
	for _, knobs := range []map[string]string{
		{},
		{"NEGOTIATOR_OTEL_ENDPOINT": "http://127.0.0.1:1", "NEGOTIATOR_OTEL_SAMPLE_RATIO": "lots"},
		{"NEGOTIATOR_OTEL_ENDPOINT": "http://127.0.0.1:1", "NEGOTIATOR_OTEL_TOKEN_FILE": filepath.Join(t.TempDir(), "missing")},
	} {
		cfg := config.NewEmpty()
		for k, v := range knobs {
			cfg.Set(k, v)
		}
		stop, on := startTracing(cfg, log)
		stop()
		if on || tracing.Enabled() {
			t.Errorf("%v: tracing started", knobs)
		}
	}
}
