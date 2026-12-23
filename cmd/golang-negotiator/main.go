// Command golang-negotiator runs an HTCondor condor_negotiator as a Go daemon:
// on every negotiation cycle it queries a collector for the pool's machine,
// submitter, and startd-private ads, runs the fair-share pie spin, and hands
// matches (with their claim ids) to the schedds over the NEGOTIATE protocol.
// It serves the condor_userprio command surface (GET_PRIORITY/SET_*) and
// RESCHEDULE, loads its policy from the HTCondor configuration, and runs under
// condor_master (shared-port endpoint, DC_SET_READY / DC_CHILDALIVE) like any
// other HTCondor daemon — mirroring cmd/golang-collector's structure.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/htcondor/cedar/commands"
	"github.com/htcondor/cedar/security"
	cedarserver "github.com/htcondor/cedar/server"
	htcondor "github.com/htcondor/golang-htcondor"
	"github.com/htcondor/golang-htcondor/authz"
	"github.com/htcondor/golang-htcondor/config"
	"github.com/htcondor/golang-htcondor/daemon"
	"github.com/htcondor/golang-htcondor/logging"

	"github.com/bbockelm/golang-collector/internal/acctstore"
	"github.com/bbockelm/golang-collector/negotiator"
	"github.com/bbockelm/golang-collector/negotiator/accountant"
	"github.com/bbockelm/golang-collector/negotiator/cycle"
	"github.com/bbockelm/golang-collector/negotiator/protocol"
	"github.com/bbockelm/golang-collector/negotiator/source"
	"github.com/bbockelm/golang-collector/tracing/cedarhook"
)

// version is stamped at build time via `-ldflags "-X main.version=..."` (see the
// Makefile); it is "dev" for a plain `go build`.
var version = "dev"

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "golang-negotiator:", err)
		os.Exit(1)
	}
}

func run() error {
	listen := flag.String("listen", ":0", "fallback TCP listen address when not inheriting a shared-port endpoint (the negotiator has no well-known port; peers find it via the collector)")
	showVersion := flag.Bool("version", false, "print version and exit")
	// condor_master appends these standard DaemonCore flags when it launches a
	// daemon not in its built-in list; accept them so flag.Parse does not reject
	// our launch. -local-name additionally scopes config lookups.
	localName := flag.String("local-name", "", "HTCondor subsystem local-name; passed by condor_master")
	_ = flag.String("sock", "", "HTCondor shared-port endpoint name; accepted for compatibility (fd inherited via CONDOR_INHERIT)")
	importLog := flag.String("import", "", "path to a C++ negotiator Accountantnew.log to import ONCE into the accountant store (overrides ACCOUNTANT_IMPORT_LOG); imported only when the store has no Customer records")
	flag.Parse()

	if *showVersion {
		fmt.Println("htc-negotiator", version)
		return nil
	}

	cfg, err := config.NewWithOptions(config.ConfigOptions{Subsystem: "NEGOTIATOR", LocalName: *localName})
	if err != nil {
		return fmt.Errorf("loading config: %w", err)
	}

	// Bootstrap logging and condor_master integration (drops privileges to the
	// condor user when started as root).
	d, err := daemon.New(daemon.Options{Subsys: "NEGOTIATOR", Config: cfg})
	if err != nil {
		return err
	}
	log := d.Logger()
	// Route cedar's security/server slog output into NegotiatorLog.
	slog.SetDefault(d.Slog())

	// Optional OpenTelemetry tracing (NEGOTIATOR_OTEL_ENDPOINT; off by default).
	// Started after the privilege drop: its token file is read as root by
	// re-raising, never as the condor account. Deferred first, so it runs last and
	// exports the final cycle's spans.
	stopTracing, traced := startTracing(cfg, log)
	defer stopTracing()

	// Command-socket listener: the shared-port endpoint inherited from
	// condor_master if present, otherwise a plain TCP bind.
	ln, err := d.Listener(func() (net.Listener, error) {
		return net.Listen("tcp", *listen)
	})
	if err != nil {
		log.Error(logging.DestinationGeneral, "listener setup failed", "err", err.Error())
		return err
	}
	defer func() { _ = ln.Close() }()

	// Our command socket's server: security, authorization and the DC_*
	// commands. Built after Listener, so behind a shared port each security
	// policy names our sock id.
	srv, az, err := newCommandServer(d)
	if err != nil {
		return err
	}

	// Publish our command address (NEGOTIATOR_ADDRESS_FILE, default
	// $(LOG)/.negotiator_address) so condor_userprio and friends can find us
	// without a collector round trip.
	if path := writeAddressFile(d, cfg, ln); path != "" {
		defer func() { _ = os.Remove(path) }()
	}

	// The pool view: CEDAR queries against the collector, like the C++
	// negotiator. The startd-private-ad query (claim ids) needs NEGOTIATOR
	// authorization at the collector.
	collectorHost, err := resolveCollectorAddr(cfg)
	if err != nil {
		return err
	}
	querySec, err := htcondor.GetSecurityConfig(d.Config(), commands.QUERY_STARTD_ADS, "CLIENT")
	if err != nil {
		return fmt.Errorf("building collector client security config: %w", err)
	}
	// With tracing on, the collector queries' and the NEGOTIATE sessions'
	// handshakes carry the cycle's span; a Go collector or schedd joins the
	// trace, and a C++ one ignores the attribute.
	if traced {
		querySec.TraceContext = cedarhook.OutgoingTraceContext
	}
	src, err := source.NewRemote(source.Config{
		SlotConstraint:      configString(cfg, "NEGOTIATOR_SLOT_CONSTRAINT"),
		SubmitterConstraint: configString(cfg, "NEGOTIATOR_SUBMITTER_CONSTRAINT"),
		SlotWeightExpr:      configString(cfg, "SLOT_WEIGHT"),
		CollectorAddr:       collectorHost,
		Security:            querySec,
		Logger:              d.Slog(),
	})
	if err != nil {
		return err
	}
	// STARTD_AD_REEVAL_EXPR: let a startd suppress a stale / lower-sequence machine
	// ad it re-advertised (per-ad WantAdRevaluate opt-in); a zero-cost passthrough on
	// pools that don't use the feature.
	adSrc := source.NewReevalSource(src, configString(cfg, "STARTD_AD_REEVAL_EXPR"))

	// Accountant state: ACCOUNTANT_STORE (embedded collection under
	// ACCOUNTANT_DB_PATH, or a table in an HTCondorDB), with one-shot imports of
	// an earlier Go negotiator's ACCOUNTANT_DATABASE_FILE and of a C++
	// Accountantnew.log (the -import flag, else ACCOUNTANT_IMPORT_LOG). Both
	// imports apply only while the store has no Customer records.
	acctStore, err := acctstore.Open(cfg, d.Slog())
	if err != nil {
		return err
	}
	acctCfg := accountant.ConfigFromKnobs(cfg.Get)
	acctStore.Apply(&acctCfg)
	acctCfg.Logger = d.Slog()
	if v := strings.TrimSpace(*importLog); v != "" {
		acctCfg.ImportFrom = v
	}
	if acctCfg.ImportFrom != "" {
		log.Info(logging.DestinationGeneral, "accountant one-shot C++ log import configured (applied once, only when the store has no Customer records)",
			"import_from", acctCfg.ImportFrom, "store", acctStore.Where)
	}

	// Client security for the NEGOTIATE sessions toward schedds. Encryption is
	// REQUIRED: the claim ids in PERMISSION_AND_AD are secrets the C++ schedd
	// reads with get_secret, which is a plain string on an encrypted channel.
	sessionSec, err := htcondor.GetSecurityConfig(d.Config(), commands.NEGOTIATE, "CLIENT")
	if err != nil {
		if acctCfg.Backend != nil {
			_ = acctCfg.Backend.Close()
		}
		return fmt.Errorf("building schedd client security config: %w", err)
	}
	sessionSec.Encryption = security.SecurityRequired
	if traced {
		sessionSec.TraceContext = cedarhook.OutgoingTraceContext
	}

	cycleCfg := cycle.ConfigFromKnobs(cfg.Get)
	cycleCfg.Logger = d.Slog()
	sfOpts := append(protocol.KnobOptions(cfg.Get),
		protocol.WithNegotiatorName(cycleCfg.NegotiatorName), protocol.WithLogger(d.Slog()))
	sf := protocol.NewFactory(sessionSec, sfOpts...)
	defer sf.CloseAll()

	// startNegotiation wires the cycle and the negotiator around a loaded
	// accountant, registers the userprio and RESCHEDULE commands, and starts the
	// cycle timer. It returns the function that stops them.
	startNegotiation := func(ctx context.Context, acct *accountant.Accountant) (func(), error) {
		cyc, err := cycle.New(src, acct, sf, cycleCfg)
		if err != nil {
			return nil, err
		}
		negCfg := negotiator.Config{
			Source:         adSrc,
			Accountant:     acct,
			Cycle:          cyc,
			NegotiatorName: cycleCfg.NegotiatorName,
			AdvertisedAddr: negotiatorAddr(d, ln),
			Authorizer:     az.Authorize,
			Logger:         d.Slog(),
		}
		negCfg.ApplyKnobs(cfg.Get)
		neg, err := negotiator.New(negCfg)
		if err != nil {
			return nil, err
		}
		neg.RegisterOn(srv)

		// The negotiation-cycle timer (first cycle immediately) and the
		// NegotiatorAd publisher.
		stop := neg.StartBackground(ctx)

		// NEGOTIATOR_WAKE_ON_NEW_SUBMITTER: start a cycle early when a submitter
		// newly has idle jobs, as a schedd's RESCHEDULE would (flocking schedds
		// send none to a negotiator that does not authorize them at DAEMON). It
		// needs the collector's WatchAds command, which htc-collector serves; a
		// C++ collector does not (it logs each attempt as an UNREGISTERED
		// COMMAND), so the watcher logs that once and retries at most every 15
		// minutes.
		if cfg.GetBool("NEGOTIATOR_WAKE_ON_NEW_SUBMITTER", true) {
			dw, err := source.NewDemandWatcher(src.SubmitterWatch(), source.DemandConfig{
				SubmitterConstraint: configString(cfg, "NEGOTIATOR_SUBMITTER_CONSTRAINT"),
				Wake:                neg.Wake,
				MaxBackoff:          15 * time.Minute,
				Logger:              d.Slog(),
			})
			if err != nil {
				stop()
				return nil, err
			}
			go dw.Run(ctx)
		}
		return stop, nil
	}

	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)

	// An embedded store opens here, so a damaged one stops the daemon. A
	// database store loads in the background, retrying until the table loads:
	// the daemon serves its DC_* commands meanwhile, and negotiation (and the
	// userprio commands) start once the accountant has its state.
	var acct *accountant.Accountant
	if !acctStore.Remote() {
		if acct, err = accountant.New(acctCfg); err != nil {
			return err
		}
	}
	negDone := make(chan struct{})
	go func() {
		defer close(negDone)
		a := acct
		if a == nil {
			var err error
			if a, err = accountant.NewContext(ctx, acctCfg); err != nil {
				if ctx.Err() == nil {
					cancel(err)
				}
				return
			}
		}
		defer func() { _ = a.Close() }()
		stop, err := startNegotiation(ctx, a)
		if err != nil {
			cancel(err)
			return
		}
		<-ctx.Done()
		stop()
	}()
	defer func() {
		cancel(nil)
		<-negDone
	}()

	log.Info(logging.DestinationGeneral, "golang-negotiator starting",
		"listen", ln.Addr().String(), "collector", collectorHost,
		"accountant_store", acctStore.Kind, "accountant_at", acctStore.Where, "accountant_encrypted", acctStore.Encrypted, "under_master", d.UnderMaster())

	err = d.Serve(ctx, ln, az.Serve(srv, d.Slog()))
	if cause := context.Cause(ctx); cause != nil && !errors.Is(cause, context.Canceled) {
		return cause
	}
	return err
}

// newCommandServer builds the command server for the negotiator's own socket
// (userprio + RESCHEDULE, registered by the caller, and the DC_* commands).
// Each command negotiates under the SEC_<level>_* policy of the level it is
// registered at, as in the C++ negotiator, rebuilt on reconfig, and is authorized by the
// ALLOW_<level>/DENY_<level> policy (getters READ, setters ADMINISTRATOR,
// SET_PRIORITYFACTOR WRITE, RESCHEDULE DAEMON, like the C++ negotiator's
// Register_Command levels) with the holes DaemonCore punches for
// condor_master's sessions, rebuilt on reconfig. Serve it with the returned
// Authz's Serve, which logs each denial. Call it after d.Listener.
func newCommandServer(d *daemon.Daemon) (*cedarserver.Server, *daemon.Authz, error) {
	// READ's policy for a command registered at no level.
	sec, err := d.ServerSecurityConfig(commands.DC_NOP, string(authz.PermRead))
	if err != nil {
		return nil, nil, fmt.Errorf("building security config: %w", err)
	}
	srv := cedarserver.New(sec)
	if err := d.InstallSecurityLevels(srv); err != nil {
		return nil, nil, fmt.Errorf("building security config: %w", err)
	}

	az, err := d.NewAuthz(daemon.AuthzOptions{})
	if err != nil {
		return nil, nil, fmt.Errorf("building authorization policy: %w", err)
	}
	srv.Authorizer = az.Authorize

	// DC_NOP / DC_CONFIG_VAL / etc. so condor_who, condor_ping and condor_config_val work.
	d.RegisterDefaultCommands(srv)
	return srv, az, nil
}

// negotiatorAddr is this negotiator's externally reachable command address: the
// shared-port sinful when running under condor_master, otherwise the plain
// listen address.
func negotiatorAddr(d *daemon.Daemon, ln net.Listener) string {
	if sinful, ok := d.AdvertisedSinful(); ok {
		return sinful
	}
	return ln.Addr().String()
}

// writeAddressFile publishes the negotiator's command address to
// NEGOTIATOR_ADDRESS_FILE (default $(LOG)/.negotiator_address) as a sinful
// string. Returns the path written (for cleanup), or "" if none.
func writeAddressFile(d *daemon.Daemon, cfg *config.Config, ln net.Listener) string {
	path, ok := cfg.Get("NEGOTIATOR_ADDRESS_FILE")
	if !ok || path == "" {
		logDir, ok := cfg.Get("LOG")
		if !ok || logDir == "" {
			return ""
		}
		path = filepath.Join(logDir, ".negotiator_address")
	}
	if err := os.WriteFile(path, []byte("<"+negotiatorAddr(d, ln)+">\n"), 0o644); err != nil {
		slog.Warn("could not write negotiator address file", "path", path, "err", err)
		return ""
	}
	return path
}

// firstConfigured returns the first non-empty knob among keys, trimmed.
// resolveCollectorAddr locates the collector to query. It prefers the
// collector's address file (COLLECTOR_ADDRESS_FILE, default
// $(LOG)/.collector_address) -- the canonical mechanism for a co-located daemon
// and the only source of the exact sinful when the collector runs on a
// shared-port / ephemeral port (COLLECTOR_HOST then has no usable port). It
// falls back to COLLECTOR_HOST / CONDOR_HOST for a remote central manager on
// the well-known port.
func resolveCollectorAddr(cfg *config.Config) (string, error) {
	addrFile := configString(cfg, "COLLECTOR_ADDRESS_FILE")
	if addrFile == "" {
		if logDir, ok := cfg.Get("LOG"); ok && logDir != "" {
			addrFile = filepath.Join(logDir, ".collector_address")
		}
	}
	if addrFile != "" {
		if data, err := os.ReadFile(addrFile); err == nil {
			// The first non-empty line is the sinful (version banner follows).
			for _, line := range strings.Split(string(data), "\n") {
				if line = strings.TrimSpace(line); line != "" {
					return line, nil
				}
			}
		}
	}
	if host := firstConfigured(cfg, "COLLECTOR_HOST", "CONDOR_HOST"); host != "" {
		return host, nil
	}
	return "", fmt.Errorf("cannot locate the collector: set COLLECTOR_HOST or COLLECTOR_ADDRESS_FILE")
}

func firstConfigured(cfg *config.Config, keys ...string) string {
	for _, key := range keys {
		if v, ok := cfg.Get(key); ok && strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

// configString reads a string knob, trimmed ("" when unset).
func configString(cfg *config.Config, key string) string {
	v, _ := cfg.Get(key)
	return strings.TrimSpace(v)
}
