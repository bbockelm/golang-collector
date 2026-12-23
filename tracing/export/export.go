// Package export installs the collector's OpenTelemetry TracerProvider: an OTLP/HTTP
// exporter behind a batch processor, and a sampler that follows a caller's sampling
// decision and roots new traces only at a configured ratio.
//
// The knobs match htcondordb's and the HTTP API server's: an endpoint (empty is off), a
// sample ratio for traces the collector starts itself, and an optional bearer-token file
// read as root (ReadTokenFile).
package export

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"github.com/bbockelm/golang-collector/tracing"
)

// ServiceName is the service.name resource attribute of every span the collector exports.
const ServiceName = "htc-collector"

// tracesPath is the OTLP/HTTP traces path, appended to a base endpoint URL.
const tracesPath = "/v1/traces"

// Config configures the exporter. Start is only called when Endpoint is set.
type Config struct {
	// Endpoint is the OTLP/HTTP base URL of a collector, e.g. http://otel-collector:4318.
	// Spans are posted to <Endpoint>/v1/traces; a URL that already ends in /v1/traces is
	// used as given.
	Endpoint string
	// SampleRatio is the fraction of traces the collector starts itself that are
	// recorded, in [0,1]. A request that arrives with a trace context follows its
	// caller's decision instead. 0, the default, never starts a trace.
	SampleRatio float64
	// RootSampleRatios overrides SampleRatio for root spans by name: the embedded
	// negotiator's cycles, which are roots, are sampled at their own ratio.
	RootSampleRatios map[string]float64
	// ServiceName overrides the service.name resource attribute; empty is ServiceName.
	ServiceName string
	// ServiceVersion is the service.version resource attribute; empty omits it.
	ServiceVersion string
	// HostName is the host.name resource attribute; empty takes os.Hostname.
	HostName string
	// Token, when set, is sent as "Authorization: Bearer <Token>" on every export. Read
	// it with ReadTokenFile.
	Token string
	// OnError, when set, receives the SDK's errors (a failed export, a full queue) in
	// place of OpenTelemetry's default handler, which writes to stderr.
	OnError func(error)
}

// Provider is a running TracerProvider exporting to an OTLP/HTTP collector.
type Provider struct {
	tp *sdktrace.TracerProvider
	// TracesURL is the URL spans are posted to.
	TracesURL string
}

// ResolveEndpoint resolves a configured endpoint to the URL spans are posted to. It
// refuses anything but an absolute http or https URL with a host.
func ResolveEndpoint(endpoint string) (string, error) {
	u, err := url.Parse(strings.TrimSpace(endpoint))
	if err != nil {
		return "", fmt.Errorf("tracing: endpoint %q: %w", endpoint, err)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return "", fmt.Errorf("tracing: endpoint %q: want an http:// or https:// URL with a host", endpoint)
	}
	if !strings.HasSuffix(u.Path, tracesPath) {
		u.Path = strings.TrimSuffix(u.Path, "/") + tracesPath
	}
	return u.String(), nil
}

// Sampler is the collector's sampler: a span whose parent was sampled is recorded and
// one whose parent was not is dropped, whether the parent is remote or local; a new
// root that links to a sampled span is recorded; any other new root is recorded with
// probability ratio. With ratio 0 it is ParentBased(NeverSample), htcondordb's
// sampler, plus the link rule: the collector records only what a caller chose to
// trace.
//
// The link rule is for collector.store.flush. A background flush is a root, and it
// links to the traced updates whose ads it carries. Without the rule a flush carrying
// a traced update would be dropped at ratio 0, and the update's storage write would be
// missing from every trace. Only the collector's own spans carry links, and only to
// spans it recorded under a trusted caller's trace, so the rule cannot be driven from
// outside; a flush runs at most once per COLLECTOR_BATCH_WINDOW_MS, which bounds what
// it adds.
func Sampler(ratio float64) sdktrace.Sampler {
	return SamplerWithRoots(ratio, nil)
}

// SamplerWithRoots is Sampler with a ratio of its own for each root span named in
// roots. A root that links to a sampled span is still always recorded.
func SamplerWithRoots(ratio float64, roots map[string]float64) sdktrace.Sampler {
	lr := linkedRoot{base: ratioSampler(ratio)}
	if len(roots) > 0 {
		lr.named = make(map[string]sdktrace.Sampler, len(roots))
		for name, r := range roots {
			lr.named[name] = ratioSampler(r)
		}
	}
	return sdktrace.ParentBased(lr)
}

func ratioSampler(ratio float64) sdktrace.Sampler {
	switch {
	case ratio <= 0:
		return sdktrace.NeverSample()
	case ratio >= 1:
		return sdktrace.AlwaysSample()
	}
	return sdktrace.TraceIDRatioBased(ratio)
}

// linkedRoot is the root sampler under ParentBased: it records a root that links to a
// sampled span, leaves a root named in named to that sampler, and every other root
// to base.
type linkedRoot struct {
	base  sdktrace.Sampler
	named map[string]sdktrace.Sampler
}

func (s linkedRoot) ShouldSample(p sdktrace.SamplingParameters) sdktrace.SamplingResult {
	for _, l := range p.Links {
		if l.SpanContext.IsSampled() {
			return sdktrace.SamplingResult{
				Decision:   sdktrace.RecordAndSample,
				Tracestate: trace.SpanContextFromContext(p.ParentContext).TraceState(),
			}
		}
	}
	if n, ok := s.named[p.Name]; ok {
		return n.ShouldSample(p)
	}
	return s.base.ShouldSample(p)
}

func (s linkedRoot) Description() string {
	return "LinkedRoot{" + s.base.Description() + "}"
}

// Start builds a TracerProvider that batches spans to cfg.Endpoint, installs it as the
// process's global provider and enables the collector's span sites
// (tracing.SetEnabled). The caller must Shutdown the returned Provider on exit, which
// flushes what is still batched.
func Start(ctx context.Context, cfg Config) (*Provider, error) {
	if strings.TrimSpace(cfg.Endpoint) == "" {
		return nil, errors.New("tracing: no endpoint")
	}
	if !validRatio(cfg.SampleRatio) {
		return nil, fmt.Errorf("tracing: sample ratio %v is outside [0,1]", cfg.SampleRatio)
	}
	for name, r := range cfg.RootSampleRatios {
		if !validRatio(r) {
			return nil, fmt.Errorf("tracing: sample ratio %v for %s is outside [0,1]", r, name)
		}
	}
	tracesURL, err := ResolveEndpoint(cfg.Endpoint)
	if err != nil {
		return nil, err
	}
	expOpts := []otlptracehttp.Option{otlptracehttp.WithEndpointURL(tracesURL)}
	if cfg.Token != "" {
		expOpts = append(expOpts, otlptracehttp.WithHeaders(map[string]string{"Authorization": "Bearer " + cfg.Token}))
	}
	exp, err := otlptracehttp.New(ctx, expOpts...)
	if err != nil {
		return nil, fmt.Errorf("tracing: OTLP exporter: %w", err)
	}
	res, err := resource.Merge(resource.Default(), resource.NewSchemaless(resourceAttrs(cfg)...))
	if err != nil {
		_ = exp.Shutdown(ctx)
		return nil, fmt.Errorf("tracing: resource: %w", err)
	}
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exp),
		sdktrace.WithResource(res),
		sdktrace.WithSampler(SamplerWithRoots(cfg.SampleRatio, cfg.RootSampleRatios)),
	)
	if cfg.OnError != nil {
		otel.SetErrorHandler(otel.ErrorHandlerFunc(cfg.OnError))
	}
	otel.SetTracerProvider(tp)
	// TraceContext only: baggage is arbitrary caller-supplied data, and nothing here
	// reads it.
	otel.SetTextMapPropagator(propagation.TraceContext{})
	tracing.SetEnabled(true)
	return &Provider{tp: tp, TracesURL: tracesURL}, nil
}

func validRatio(r float64) bool { return r >= 0 && r <= 1 }

// resourceAttrs is the resource the collector's spans are reported under.
func resourceAttrs(cfg Config) []attribute.KeyValue {
	name := cfg.ServiceName
	if name == "" {
		name = ServiceName
	}
	attrs := []attribute.KeyValue{attribute.String("service.name", name)}
	if cfg.ServiceVersion != "" {
		attrs = append(attrs, attribute.String("service.version", cfg.ServiceVersion))
	}
	host := cfg.HostName
	if host == "" {
		host, _ = os.Hostname()
	}
	if host != "" {
		attrs = append(attrs, attribute.String("host.name", host))
	}
	return attrs
}

// Shutdown disables the collector's span sites, flushes batched spans and stops the
// exporter. ctx bounds how long it waits.
func (p *Provider) Shutdown(ctx context.Context) error {
	tracing.SetEnabled(false)
	return p.tp.Shutdown(ctx)
}
