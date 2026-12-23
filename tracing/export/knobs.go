package export

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/htcondor/golang-htcondor/config"
	"github.com/htcondor/golang-htcondor/logging"
)

// ShutdownTimeout bounds the flush of batched spans on exit, so an unreachable trace
// collector cannot hold up a daemon's shutdown.
const ShutdownTimeout = 5 * time.Second

// FromKnobs reads a daemon's tracing knobs, named for its subsystem:
//
//	<SUBSYS>_OTEL_ENDPOINT      OTLP/HTTP base URL; empty (the default) is tracing off
//	<SUBSYS>_OTEL_SAMPLE_RATIO  fraction of the traces the daemon starts itself that are
//	                            recorded, 0 to 1 (default defaultRatio)
//	<SUBSYS>_OTEL_TOKEN_FILE    file holding a bearer token for the endpoint
//
// It returns the exporter configuration and the token file, which it does not read
// (Launch does). A zero Config (empty Endpoint) means tracing is off. host.name is
// FULL_HOSTNAME.
func FromKnobs(cfg *config.Config, subsys string, defaultRatio float64) (Config, string, error) {
	prefix := subsys + "_OTEL_"
	out := Config{Endpoint: knob(cfg, prefix+"ENDPOINT")}
	if out.Endpoint == "" {
		return Config{}, "", nil
	}
	if _, err := ResolveEndpoint(out.Endpoint); err != nil {
		return Config{}, "", fmt.Errorf("%sENDPOINT: %w", prefix, err)
	}
	ratio, err := RatioKnob(cfg, prefix+"SAMPLE_RATIO", defaultRatio)
	if err != nil {
		return Config{}, "", err
	}
	out.SampleRatio = ratio
	out.HostName = knob(cfg, "FULL_HOSTNAME")
	return out, knob(cfg, prefix+"TOKEN_FILE"), nil
}

// RatioKnob reads a sample-ratio knob: a number from 0 to 1, def when unset.
func RatioKnob(cfg *config.Config, name string, def float64) (float64, error) {
	raw := knob(cfg, name)
	if raw == "" {
		return def, nil
	}
	ratio, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(ratio) || ratio < 0 || ratio > 1 {
		return 0, fmt.Errorf("%s=%q: must be a number from 0 to 1", name, raw)
	}
	return ratio, nil
}

// Launch starts the exporter tc describes, reading its bearer token from tokenFile
// when one is named, and logs the outcome. subsys names the knobs in its messages.
// kv are extra key-value pairs for the "tracing enabled" message.
//
// It returns the running Provider and a function that flushes and stops it. When the
// exporter does not start (an unusable token file, an exporter error), it logs why
// and returns nil and a no-op: tracing is observability, so the daemon runs untraced
// rather than refusing to start. A token file that fails ReadTokenFile's checks leaves
// tracing off rather than exporting without the credential the trace collector
// expects. The token is read once (a new token takes a restart).
func Launch(tc Config, tokenFile, subsys string, log *logging.Logger, kv ...any) (*Provider, func()) {
	noop := func() {}
	if tokenFile != "" {
		tok, err := ReadTokenFile(tokenFile)
		if err != nil {
			// err names the path and the problem; it never carries the file's contents.
			log.Error(logging.DestinationGeneral, "tracing disabled: "+subsys+"_OTEL_TOKEN_FILE unusable",
				"file", tokenFile, "err", err.Error())
			return nil, noop
		}
		tc.Token = tok
	}
	tc.OnError = func(err error) {
		log.Warn(logging.DestinationGeneral, "tracing export error", "err", err.Error())
	}
	p, err := Start(context.Background(), tc)
	if err != nil {
		log.Error(logging.DestinationGeneral, "tracing disabled: exporter did not start", "err", err.Error())
		return nil, noop
	}
	log.Info(logging.DestinationGeneral, "OpenTelemetry tracing enabled",
		append([]any{"export", p.TracesURL, "sample_ratio", tc.SampleRatio, "bearer_token", tc.Token != ""}, kv...)...)
	if tc.Token != "" && strings.HasPrefix(p.TracesURL, "http://") {
		log.Warn(logging.DestinationGeneral, subsys+"_OTEL_TOKEN_FILE is set but the endpoint is http://: the bearer token is sent unencrypted",
			"export", p.TracesURL)
	}
	return p, func() {
		ctx, cancel := context.WithTimeout(context.Background(), ShutdownTimeout)
		defer cancel()
		if err := p.Shutdown(ctx); err != nil {
			log.Warn(logging.DestinationGeneral, "tracing shutdown", "err", err.Error())
		}
	}
}

// knob reads a string knob, trimmed ("" when unset).
func knob(cfg *config.Config, key string) string {
	v, _ := cfg.Get(key)
	return strings.TrimSpace(v)
}
