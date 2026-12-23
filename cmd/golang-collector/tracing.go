package main

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	cedarserver "github.com/htcondor/cedar/server"
	"github.com/htcondor/golang-htcondor/config"
	"github.com/htcondor/golang-htcondor/logging"

	"github.com/bbockelm/golang-collector/negotiator/cycle"
	"github.com/bbockelm/golang-collector/server"
	"github.com/bbockelm/golang-collector/tracing/cedarhook"
	"github.com/bbockelm/golang-collector/tracing/export"
)

// traceHook is the type of cedarserver.Server.TraceCommand.
type traceHook = func(context.Context, cedarserver.TracedCommand) (context.Context, func(cedarserver.TraceResult))

// traceHookConfig reads the knobs that decide which callers' trace contexts the
// collector honours (see tracing/cedarhook):
//
//	COLLECTOR_OTEL_TRUSTED_PEERS      identities whose context is honoured, comma or
//	                                  space separated; empty (the default) honours none
//	COLLECTOR_OTEL_MAX_UPDATE_SPANS   per-second cap on traced update and invalidation
//	                                  commands (default 100; 0 traces none; negative
//	                                  is no cap)
//	COLLECTOR_OTEL_UNTRACED_COMMANDS  collector command names whose context is ignored
func traceHookConfig(cfg *config.Config) (cedarhook.Config, error) {
	out := cedarhook.Config{
		TrustedPeers:   splitList(configString(cfg, "COLLECTOR_OTEL_TRUSTED_PEERS")),
		MaxUpdateSpans: cedarhook.DefaultMaxUpdateSpans,
		Capped:         server.IsUpdateCommand,
		Name:           server.CommandName,
	}
	if raw := configString(cfg, "COLLECTOR_OTEL_MAX_UPDATE_SPANS"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil {
			return cedarhook.Config{}, fmt.Errorf("COLLECTOR_OTEL_MAX_UPDATE_SPANS=%q: must be an integer", raw)
		}
		out.MaxUpdateSpans = n
	}
	untraced := map[int]bool{}
	for _, name := range splitList(configString(cfg, "COLLECTOR_OTEL_UNTRACED_COMMANDS")) {
		cmd, ok := server.CommandByName(name)
		if !ok {
			return cedarhook.Config{}, fmt.Errorf("COLLECTOR_OTEL_UNTRACED_COMMANDS: %q is not a collector command", name)
		}
		untraced[cmd] = true
	}
	out.Traced = func(cmd int) bool { return server.IsCollectorCommand(cmd) && !untraced[cmd] }
	return out, nil
}

// splitList splits an HTCondor list knob on commas and whitespace.
func splitList(raw string) []string {
	return strings.FieldsFunc(raw, func(r rune) bool { return r == ',' || r == ' ' || r == '\t' })
}

// tracingConfig reads the tracing knobs (export.FromKnobs):
//
//	COLLECTOR_OTEL_ENDPOINT      OTLP/HTTP base URL; empty (the default) is tracing off
//	COLLECTOR_OTEL_SAMPLE_RATIO  fraction of traces the collector starts itself that are
//	                             recorded, 0 to 1 (default 0: only what a caller traced)
//	COLLECTOR_OTEL_TOKEN_FILE    file holding a bearer token for the endpoint, read as root
//
// With NEGOTIATOR_EMBEDDED, the embedded negotiator's cycles are sampled at
// NEGOTIATOR_OTEL_SAMPLE_RATIO (default cycle.DefaultTraceSampleRatio) instead.
//
// A zero Config (empty Endpoint) means tracing is off. The token file is not read here.
func tracingConfig(cfg *config.Config) (export.Config, string, error) {
	out, tokenFile, err := export.FromKnobs(cfg, "COLLECTOR", 0)
	if err != nil || out.Endpoint == "" {
		return export.Config{}, "", err
	}
	if configBool(cfg, "NEGOTIATOR_EMBEDDED", false) {
		ratio, err := export.RatioKnob(cfg, "NEGOTIATOR_OTEL_SAMPLE_RATIO", cycle.DefaultTraceSampleRatio)
		if err != nil {
			return export.Config{}, "", err
		}
		out.RootSampleRatios = map[string]float64{cycle.SpanCycle: ratio}
	}
	if version != "" && version != "dev" {
		out.ServiceVersion = version
	}
	return out, tokenFile, nil
}

// startTracing starts an OTLP/HTTP exporter when COLLECTOR_OTEL_ENDPOINT is set and
// returns a function that flushes and stops it. Unset, or a configuration it cannot
// use, installs nothing and returns a no-op: tracing is observability, so a bad value
// is logged and the collector runs untraced rather than refusing to start (see
// export.Launch, which also covers COLLECTOR_OTEL_TOKEN_FILE).
//
// hook is the CEDAR server's TraceCommand when tracing started, else nil: with tracing
// off the server has no hook, and cedar does nothing per command.
func startTracing(cfg *config.Config, log *logging.Logger) (stop func(), hook traceHook) {
	stop = func() {}
	tc, tokenFile, err := tracingConfig(cfg)
	if err != nil {
		log.Error(logging.DestinationGeneral, "tracing disabled: configuration unusable", "err", err.Error())
		return stop, nil
	}
	if tc.Endpoint == "" {
		return stop, nil
	}
	hc, err := traceHookConfig(cfg)
	if err != nil {
		log.Error(logging.DestinationGeneral, "tracing disabled: configuration unusable", "err", err.Error())
		return stop, nil
	}
	p, stop := export.Launch(tc, tokenFile, "COLLECTOR", log,
		"trusted_peers", strings.Join(hc.TrustedPeers, ","), "max_update_spans", hc.MaxUpdateSpans)
	if p == nil {
		return stop, nil
	}
	if len(hc.TrustedPeers) == 0 {
		log.Warn(logging.DestinationGeneral,
			"tracing is enabled but COLLECTOR_OTEL_TRUSTED_PEERS is empty: no caller's trace context is honoured, so only traces the collector roots itself (COLLECTOR_OTEL_SAMPLE_RATIO) are recorded")
	}
	return stop, cedarhook.Hook(hc)
}
