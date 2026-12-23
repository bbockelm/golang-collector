package main

import (
	"github.com/htcondor/golang-htcondor/config"
	"github.com/htcondor/golang-htcondor/logging"

	"github.com/bbockelm/golang-collector/negotiator/cycle"
	"github.com/bbockelm/golang-collector/tracing/export"
)

// serviceName is the service.name the negotiator's spans are exported under.
const serviceName = "htc-negotiator"

// tracingConfig reads the tracing knobs (export.FromKnobs):
//
//	NEGOTIATOR_OTEL_ENDPOINT      OTLP/HTTP base URL; empty (the default) is tracing off
//	NEGOTIATOR_OTEL_SAMPLE_RATIO  fraction of negotiation cycles traced, 0 to 1
//	                              (default cycle.DefaultTraceSampleRatio)
//	NEGOTIATOR_OTEL_TOKEN_FILE    file holding a bearer token for the endpoint, read as root
//
// The cycles are the only traces the negotiator starts, so the ratio is the
// exporter's. NEGOTIATOR_OTEL_MAX_CYCLE_SPANS is the cycle's (cycle.ConfigFromKnobs).
// A zero Config (empty Endpoint) means tracing is off. The token file is not read here.
func tracingConfig(cfg *config.Config) (export.Config, string, error) {
	out, tokenFile, err := export.FromKnobs(cfg, "NEGOTIATOR", cycle.DefaultTraceSampleRatio)
	if err != nil || out.Endpoint == "" {
		return export.Config{}, "", err
	}
	out.ServiceName = serviceName
	if version != "" && version != "dev" {
		out.ServiceVersion = version
	}
	return out, tokenFile, nil
}

// startTracing starts an OTLP/HTTP exporter when NEGOTIATOR_OTEL_ENDPOINT is set,
// and returns a function that flushes and stops it and whether tracing is on. Unset,
// or a configuration it cannot use, installs nothing: a bad value is logged and the
// negotiator runs untraced.
func startTracing(cfg *config.Config, log *logging.Logger) (stop func(), on bool) {
	tc, tokenFile, err := tracingConfig(cfg)
	if err != nil {
		log.Error(logging.DestinationGeneral, "tracing disabled: configuration unusable", "err", err.Error())
		return func() {}, false
	}
	if tc.Endpoint == "" {
		return func() {}, false
	}
	p, stop := export.Launch(tc, tokenFile, "NEGOTIATOR", log)
	return stop, p != nil
}
