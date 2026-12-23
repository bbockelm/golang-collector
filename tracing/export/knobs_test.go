package export

import (
	"context"
	"testing"

	"github.com/htcondor/golang-htcondor/config"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// TestFromKnobs checks the <SUBSYS>_OTEL_* knobs: off without an endpoint, the
// subsystem's default ratio when its ratio is unset, and an error for a bad value.
func TestFromKnobs(t *testing.T) {
	cfg := config.NewEmpty()
	if tc, tok, err := FromKnobs(cfg, "NEGOTIATOR", 1); err != nil || tc.Endpoint != "" || tok != "" {
		t.Errorf("no endpoint: got %+v, %q, %v; want tracing off", tc, tok, err)
	}

	cfg.Set("NEGOTIATOR_OTEL_ENDPOINT", "http://otel.example:4318")
	cfg.Set("NEGOTIATOR_OTEL_TOKEN_FILE", "/etc/condor/otel.token")
	cfg.Set("COLLECTOR_OTEL_SAMPLE_RATIO", "0.25") // another subsystem's: ignored
	cfg.Set("FULL_HOSTNAME", "cm.example")
	tc, tok, err := FromKnobs(cfg, "NEGOTIATOR", 1)
	if err != nil {
		t.Fatal(err)
	}
	if tc.Endpoint != "http://otel.example:4318" || tc.SampleRatio != 1 || tc.HostName != "cm.example" || tok != "/etc/condor/otel.token" {
		t.Errorf("got %+v, token file %q", tc, tok)
	}
	cfg.Set("NEGOTIATOR_OTEL_SAMPLE_RATIO", "0.1")
	if tc, _, _ := FromKnobs(cfg, "NEGOTIATOR", 1); tc.SampleRatio != 0.1 {
		t.Errorf("SampleRatio = %v, want 0.1", tc.SampleRatio)
	}

	for knob, bad := range map[string]string{
		"NEGOTIATOR_OTEL_ENDPOINT":     "otel.example:4318",
		"NEGOTIATOR_OTEL_SAMPLE_RATIO": "2",
	} {
		cfg := config.NewEmpty()
		cfg.Set("NEGOTIATOR_OTEL_ENDPOINT", "http://otel.example:4318")
		cfg.Set(knob, bad)
		if _, _, err := FromKnobs(cfg, "NEGOTIATOR", 1); err == nil {
			t.Errorf("%s=%q: no error", knob, bad)
		}
	}
	for _, bad := range []string{"-0.1", "1.5", "NaN", "half"} {
		cfg := config.NewEmpty()
		cfg.Set("R", bad)
		if _, err := RatioKnob(cfg, "R", 0); err == nil {
			t.Errorf("RatioKnob(%q): no error", bad)
		}
	}
}

// TestSamplerWithRoots checks that a root named in roots is sampled at its own
// ratio, other roots at the base ratio, and that a parent's decision still wins.
func TestSamplerWithRoots(t *testing.T) {
	s := SamplerWithRoots(0, map[string]float64{"negotiator.cycle": 1})
	decide := func(ctx context.Context, name string) bool {
		res := s.ShouldSample(sdktrace.SamplingParameters{ParentContext: ctx, TraceID: trace.TraceID{1, 2, 3}, Name: name})
		return res.Decision == sdktrace.RecordAndSample
	}
	if !decide(context.Background(), "negotiator.cycle") {
		t.Error("a named root at ratio 1 was not recorded")
	}
	if decide(context.Background(), "collector.query") {
		t.Error("an unnamed root at base ratio 0 was recorded")
	}
	unsampled := trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{0xee, 1}, SpanID: trace.SpanID{0xff, 1},
	}))
	if decide(unsampled, "negotiator.cycle") {
		t.Error("a named span under an unsampled parent was recorded")
	}
	if _, err := Start(context.Background(), Config{Endpoint: "http://127.0.0.1:1", RootSampleRatios: map[string]float64{"x": 2}}); err == nil {
		t.Error("Start accepted a root ratio of 2")
	}
}
