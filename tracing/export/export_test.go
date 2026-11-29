package export

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

func TestResolveEndpoint(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"http://otel.example:4318", "http://otel.example:4318/v1/traces"},
		{"http://otel.example:4318/", "http://otel.example:4318/v1/traces"},
		{"https://gw.example/otlp", "https://gw.example/otlp/v1/traces"},
		{"https://gw.example/v1/traces", "https://gw.example/v1/traces"},
		{"  http://otel.example:4318  ", "http://otel.example:4318/v1/traces"},
	} {
		got, err := ResolveEndpoint(tc.in)
		if err != nil || got != tc.want {
			t.Errorf("ResolveEndpoint(%q) = %q, %v; want %q", tc.in, got, err, tc.want)
		}
	}
	for _, bad := range []string{"", "otel.example:4318", "ftp://otel.example", "http://", "/v1/traces"} {
		if got, err := ResolveEndpoint(bad); err == nil {
			t.Errorf("ResolveEndpoint(%q) = %q, want an error", bad, got)
		}
	}
}

// sampled reports whether s records a span with the given parent (nil: a new root).
func sampled(s sdktrace.Sampler, parent *trace.SpanContext) bool {
	ctx := context.Background()
	if parent != nil {
		ctx = trace.ContextWithRemoteSpanContext(ctx, *parent)
	}
	tid := trace.TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	if parent != nil {
		tid = parent.TraceID()
	}
	res := s.ShouldSample(sdktrace.SamplingParameters{ParentContext: ctx, TraceID: tid, Name: "x"})
	return res.Decision == sdktrace.RecordAndSample
}

func TestSampler(t *testing.T) {
	remote := func(flags trace.TraceFlags) *trace.SpanContext {
		sc := trace.NewSpanContext(trace.SpanContextConfig{
			TraceID:    trace.TraceID{0xaa, 1},
			SpanID:     trace.SpanID{0xbb, 1},
			TraceFlags: flags,
			Remote:     true,
		})
		return &sc
	}
	for _, ratio := range []float64{0, 0.5, 1} {
		s := Sampler(ratio)
		if !sampled(s, remote(trace.FlagsSampled)) {
			t.Errorf("ratio %v: a sampled remote parent was not followed", ratio)
		}
		if sampled(s, remote(0)) {
			t.Errorf("ratio %v: an unsampled remote parent was recorded", ratio)
		}
	}
	if sampled(Sampler(0), nil) {
		t.Error("ratio 0 rooted a new trace")
	}
	if !sampled(Sampler(1), nil) {
		t.Error("ratio 1 did not root a new trace")
	}
}

// TestSamplerLinkedRoot checks the link rule: a new root that links to a sampled span
// (a store flush carrying a traced update) is recorded at any ratio; one whose links are
// unsampled is left to the ratio; and a link never overrides an unsampled parent.
func TestSamplerLinkedRoot(t *testing.T) {
	link := func(flags trace.TraceFlags) trace.Link {
		return trace.Link{SpanContext: trace.NewSpanContext(trace.SpanContextConfig{
			TraceID: trace.TraceID{0xcc, 1}, SpanID: trace.SpanID{0xdd, 1}, TraceFlags: flags,
		})}
	}
	decide := func(s sdktrace.Sampler, parent context.Context, links ...trace.Link) bool {
		res := s.ShouldSample(sdktrace.SamplingParameters{
			ParentContext: parent, TraceID: trace.TraceID{1, 2, 3}, Name: "collector.store.flush", Links: links,
		})
		return res.Decision == sdktrace.RecordAndSample
	}
	root := context.Background()
	if !decide(Sampler(0), root, link(0), link(trace.FlagsSampled)) {
		t.Error("ratio 0: a root linking to a sampled span was not recorded")
	}
	if decide(Sampler(0), root, link(0)) {
		t.Error("ratio 0: a root linking only to unsampled spans was recorded")
	}
	unsampledParent := trace.ContextWithSpanContext(root, trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{0xee, 1}, SpanID: trace.SpanID{0xff, 1},
	}))
	if decide(Sampler(1), unsampledParent, link(trace.FlagsSampled)) {
		t.Error("a link overrode an unsampled parent")
	}
	if d := Sampler(0).Description(); !strings.Contains(d, "LinkedRoot") {
		t.Errorf("Description() = %q, want it to name the link rule", d)
	}
}

func TestStartRejectsBadConfig(t *testing.T) {
	for _, cfg := range []Config{
		{},
		{Endpoint: "not a url"},
		{Endpoint: "http://otel.example:4318", SampleRatio: -0.1},
		{Endpoint: "http://otel.example:4318", SampleRatio: 1.5},
	} {
		if p, err := Start(context.Background(), cfg); err == nil {
			_ = p.Shutdown(context.Background())
			t.Errorf("Start(%+v) succeeded, want an error", cfg)
		}
	}
}

// writeToken writes content to a fresh file with mode perm and returns its path.
func writeToken(t *testing.T, content string, perm os.FileMode) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(p, []byte(content), perm); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(p, perm); err != nil {
		t.Fatal(err)
	}
	return p
}

// TestReadTokenFile runs as an unprivileged user, so the file must be owned by the test's
// own uid (requiredOwner). The token values are placeholders.
func TestReadTokenFile(t *testing.T) {
	if os.Getuid() == 0 || os.Geteuid() == 0 {
		t.Skip("owner rules differ under root; covered by TestRequiredOwner")
	}
	if tok, err := ReadTokenFile(writeToken(t, "  placeholder-token\n", 0o600)); err != nil || tok != "placeholder-token" {
		t.Errorf("0600 token = %q, %v; want placeholder-token", tok, err)
	}
	for name, tc := range map[string]struct {
		content string
		perm    os.FileMode
		want    string
	}{
		"group readable": {"placeholder-token", 0o640, "group or other"},
		"world readable": {"placeholder-token", 0o644, "group or other"},
		"empty":          {" \n", 0o600, "empty"},
		"inner space":    {"placeholder token", 0o600, "whitespace"},
	} {
		_, err := ReadTokenFile(writeToken(t, tc.content, tc.perm))
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want one mentioning %q", name, err, tc.want)
		}
		if err != nil && strings.Contains(err.Error(), "placeholder") {
			t.Errorf("%s: error quotes the file's contents: %v", name, err)
		}
	}
	if _, err := ReadTokenFile(filepath.Join(t.TempDir(), "missing")); err == nil {
		t.Error("a missing token file was accepted")
	}
}

func TestRequiredOwner(t *testing.T) {
	for _, tc := range []struct{ ruid, euid, want int }{
		{0, 0, 0},    // root
		{0, 1000, 0}, // under condor_master: effective uid lowered, real uid root
		{1000, 0, 0}, // setuid
		{1000, 1000, 1000},
	} {
		if got := requiredOwner(tc.ruid, tc.euid); got != tc.want {
			t.Errorf("requiredOwner(%d, %d) = %d, want %d", tc.ruid, tc.euid, got, tc.want)
		}
	}
}
