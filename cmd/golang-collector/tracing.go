package main

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/htcondor/golang-htcondor/config"
	"github.com/htcondor/golang-htcondor/logging"

	"github.com/bbockelm/golang-collector/tracing/export"
)

// tracingShutdownTimeout bounds the flush of batched spans on exit, so an unreachable
// trace collector cannot hold up a shutdown.
const tracingShutdownTimeout = 5 * time.Second

// tracingConfig reads the tracing knobs:
//
//	COLLECTOR_OTEL_ENDPOINT      OTLP/HTTP base URL; empty (the default) is tracing off
//	COLLECTOR_OTEL_SAMPLE_RATIO  fraction of traces the collector starts itself that are
//	                             recorded, 0 to 1 (default 0: only what a caller traced)
//	COLLECTOR_OTEL_TOKEN_FILE    file holding a bearer token for the endpoint, read as root
//
// A zero Config (empty Endpoint) means tracing is off. The token file is not read here.
func tracingConfig(cfg *config.Config) (export.Config, string, error) {
	out := export.Config{Endpoint: configString(cfg, "COLLECTOR_OTEL_ENDPOINT")}
	if out.Endpoint == "" {
		return export.Config{}, "", nil
	}
	if _, err := export.ResolveEndpoint(out.Endpoint); err != nil {
		return export.Config{}, "", fmt.Errorf("COLLECTOR_OTEL_ENDPOINT: %w", err)
	}
	if raw := configString(cfg, "COLLECTOR_OTEL_SAMPLE_RATIO"); raw != "" {
		ratio, err := strconv.ParseFloat(raw, 64)
		if err != nil || math.IsNaN(ratio) || ratio < 0 || ratio > 1 {
			return export.Config{}, "", fmt.Errorf("COLLECTOR_OTEL_SAMPLE_RATIO=%q: must be a number from 0 to 1", raw)
		}
		out.SampleRatio = ratio
	}
	if version != "" && version != "dev" {
		out.ServiceVersion = version
	}
	out.HostName = configString(cfg, "FULL_HOSTNAME")
	return out, configString(cfg, "COLLECTOR_OTEL_TOKEN_FILE"), nil
}

// startTracing starts an OTLP/HTTP exporter when COLLECTOR_OTEL_ENDPOINT is set and
// returns a function that flushes and stops it. Unset, or a configuration it cannot
// use, installs nothing and returns a no-op: tracing is observability, so a bad value
// is logged and the collector runs untraced rather than refusing to start.
//
// COLLECTOR_OTEL_TOKEN_FILE is read once here (a new token takes a restart). A file that
// fails export.ReadTokenFile's checks leaves tracing off rather than exporting without
// the credential the trace collector expects.
func startTracing(cfg *config.Config, log *logging.Logger) (stop func()) {
	stop = func() {}
	tc, tokenFile, err := tracingConfig(cfg)
	if err != nil {
		log.Error(logging.DestinationGeneral, "tracing disabled: configuration unusable", "err", err.Error())
		return stop
	}
	if tc.Endpoint == "" {
		return stop
	}
	if tokenFile != "" {
		tok, err := export.ReadTokenFile(tokenFile)
		if err != nil {
			// err names the path and the problem; it never carries the file's contents.
			log.Error(logging.DestinationGeneral, "tracing disabled: COLLECTOR_OTEL_TOKEN_FILE unusable",
				"file", tokenFile, "err", err.Error())
			return stop
		}
		tc.Token = tok
	}
	tc.OnError = func(err error) {
		log.Warn(logging.DestinationGeneral, "tracing export error", "err", err.Error())
	}
	p, err := export.Start(context.Background(), tc)
	if err != nil {
		log.Error(logging.DestinationGeneral, "tracing disabled: exporter did not start", "err", err.Error())
		return stop
	}
	log.Info(logging.DestinationGeneral, "OpenTelemetry tracing enabled",
		"export", p.TracesURL, "sample_ratio", tc.SampleRatio, "bearer_token", tc.Token != "")
	if tc.Token != "" && strings.HasPrefix(p.TracesURL, "http://") {
		log.Warn(logging.DestinationGeneral, "COLLECTOR_OTEL_TOKEN_FILE is set but the endpoint is http://: the bearer token is sent unencrypted",
			"export", p.TracesURL)
	}
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), tracingShutdownTimeout)
		defer cancel()
		if err := p.Shutdown(ctx); err != nil {
			log.Warn(logging.DestinationGeneral, "tracing shutdown", "err", err.Error())
		}
	}
}
