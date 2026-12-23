// Command golang-collector runs an HTCondor condor_collector as a Go daemon: it
// receives daemon ClassAd updates, answers queries, invalidates and expires
// ads, all backed by the classad collections engine. It loads its policy from
// the HTCondor configuration and runs under condor_master (shared-port endpoint,
// DC_SET_READY / DC_CHILDALIVE) like any other HTCondor daemon.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/PelicanPlatform/classad/dbrpc"
	ccbserver "github.com/bbockelm/golang-ccb"
	"github.com/htcondor/cedar/ccb"
	cedarclient "github.com/htcondor/cedar/client"
	"github.com/htcondor/cedar/commands"
	"github.com/htcondor/cedar/security"
	cedarserver "github.com/htcondor/cedar/server"
	cedarversion "github.com/htcondor/cedar/version"
	htcondor "github.com/htcondor/golang-htcondor"
	"github.com/htcondor/golang-htcondor/authz"
	"github.com/htcondor/golang-htcondor/config"
	"github.com/htcondor/golang-htcondor/daemon"
	"github.com/htcondor/golang-htcondor/logging"

	collector "github.com/bbockelm/golang-collector"
	"github.com/bbockelm/golang-collector/metrics"
	"github.com/bbockelm/golang-collector/negotiator"
	"github.com/bbockelm/golang-collector/negotiator/accountant"
	"github.com/bbockelm/golang-collector/negotiator/cycle"
	"github.com/bbockelm/golang-collector/negotiator/protocol"
	"github.com/bbockelm/golang-collector/negotiator/source"
	"github.com/bbockelm/golang-collector/server"
	"github.com/bbockelm/golang-collector/store"
	"github.com/bbockelm/golang-collector/tracing"
	"github.com/bbockelm/golang-collector/tracing/cedarhook"
)

// version is stamped at build time via `-ldflags "-X main.version=..."` (see the
// Makefile); it is "dev" for a plain `go build`.
var version = "dev"

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "golang-collector:", err)
		os.Exit(1)
	}
}

func run() error {
	listen := flag.String("listen", ":9618", "fallback TCP listen address when not inheriting a shared-port endpoint")
	showVersion := flag.Bool("version", false, "print version and exit")
	installTo := flag.String("install", "", "copy this executable to the given path (mode 0755) and exit; an init container uses it to place htc-collector in a pod whose image does not carry it")
	debug := flag.Bool("debug", false, "enable verbose debug logging on every destination (including the cedar security handshake); overrides COLLECTOR_DEBUG")
	// condor_master appends these standard DaemonCore flags when it launches a
	// daemon not in its built-in list; accept them so flag.Parse does not reject
	// our launch. -local-name additionally scopes config lookups.
	localName := flag.String("local-name", "", "HTCondor subsystem local-name; passed by condor_master")
	_ = flag.String("sock", "", "HTCondor shared-port endpoint name; accepted for compatibility (fd inherited via CONDOR_INHERIT)")
	metricsAddr := flag.String("metrics", "", "if set (e.g. \":9720\"), serve Prometheus metrics at /metrics on this address; overrides COLLECTOR_METRICS_ADDRESS")
	flag.Parse()

	if *showVersion {
		fmt.Println("htc-collector", version)
		return nil
	}
	if *installTo != "" {
		return installSelf(*installTo)
	}

	cfg, err := config.NewWithOptions(config.ConfigOptions{Subsystem: "COLLECTOR", LocalName: *localName})
	if err != nil {
		return fmt.Errorf("loading config: %w", err)
	}

	if *debug {
		// Turn every log destination up to debug -- including the cedar destination,
		// which otherwise defaults to Warn and hides the security handshake. Set both
		// the bare and (if scoped) local-name-prefixed knob so it wins regardless of
		// how the daemon resolves COLLECTOR_DEBUG.
		const allDebug = "general:debug collector:debug security:debug cedar:debug metrics:debug http:debug schedd:debug mcp:debug"
		cfg.Set("COLLECTOR_DEBUG", allDebug)
		if *localName != "" {
			cfg.Set(strings.ToUpper(*localName)+".COLLECTOR_DEBUG", allDebug)
		}
	}

	// Bootstrap logging and condor_master integration (drops privileges to the
	// condor user when started as root).
	d, err := daemon.New(daemon.Options{Subsys: "COLLECTOR", LocalName: *localName, Config: cfg})
	if err != nil {
		return err
	}
	log := d.Logger()
	// Route cedar's security/server slog output into CollectorLog.
	slog.SetDefault(d.Slog())

	// Optional OpenTelemetry tracing (COLLECTOR_OTEL_ENDPOINT; off by default). Started
	// after the privilege drop: its token file is read as root by re-raising, never as
	// the condor account. Deferred before the collector's Close, so it exports the spans of
	// the store's final flush.
	stopTracing, traceHook := startTracing(cfg, log)
	defer stopTracing()

	// The collector core -- store, protocol handlers, CONDOR_VIEW_HOST forwarding,
	// and background dictionary retraining + ad expiry -- exactly as the embeddable
	// collector library provides it. This daemon wraps it with the condor_master
	// glue: config, logging, the command socket, the address file, DC_* commands,
	// metrics, and the embedded CCB.
	backend, err := buildBackend(cfg, log)
	if err != nil {
		return err
	}
	// ALLOW_<level>/DENY_<level> authorization for every command on the
	// command socket (collector protocol, DC_* defaults, embedded CCB and
	// negotiator), with the holes DaemonCore punches for condor_master's
	// sessions, rebuilt on reconfig like the C++ daemons' IpVerify.
	az, err := d.NewAuthz(authzOptions())
	if err != nil {
		return fmt.Errorf("building authorization policy: %w", err)
	}

	// Command-socket listener: the shared-port endpoint inherited from
	// condor_master if present, otherwise a plain TCP bind on the collector's
	// well-known port (from COLLECTOR_HOST), falling back to -listen.
	listenAddr := collectorListenAddr(d.Config(), *listen)
	ln, err := d.Listener(func() (net.Listener, error) {
		return net.Listen("tcp", listenAddr)
	})
	if err != nil {
		log.Error(logging.DestinationGeneral, "listener setup failed", "listen_addr", listenAddr, "err", err.Error())
		return err
	}
	defer func() { _ = ln.Close() }()

	// Server-side security policy for a command registered at no level: READ's,
	// the permissive baseline. Built after Listener, so behind a shared port it
	// names our sock id.
	sec, err := d.ServerSecurityConfig(commands.DC_NOP, string(authz.PermRead))
	if err != nil {
		return fmt.Errorf("building security config: %w", err)
	}
	c, err := newDaemonCollector(d, sec, backend, az, d.Slog())
	if err != nil {
		return err
	}
	// Final expiry sweep + backend flush/close at shutdown (runs after the
	// background loops stop, since it is deferred first).
	defer func() { _ = c.Close() }()
	st, srv := c.Store(), c.Server()
	// Join callers' traces sent over CEDAR (nil, and free, when tracing is off).
	srv.TraceCommand = traceHook
	// DC_NOP / DC_CONFIG_VAL / etc. so condor_who, condor_ping and condor_config_val work.
	d.RegisterDefaultCommands(srv)

	// Publish our command address so the rest of the pool (and tools like
	// condor_status) can find us, exactly like the C++ collector's
	// COLLECTOR_ADDRESS_FILE.
	if path := writeAddressFile(d, cfg, ln); path != "" {
		defer func() { _ = os.Remove(path) }()
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Embedded CCB server (ENABLE_CCB_SERVER, on by default as in the C++
	// collector), sharing this collector's command socket: NAT'd daemons register
	// here and public clients reach them by connection reversal brokered through us.
	if err := maybeStartEmbeddedCCB(ctx, d, cfg, sec, srv, collectorAddr(d, ln)); err != nil {
		return err
	}

	// Optional embedded negotiator (NEGOTIATOR_EMBEDDED), reading this
	// collector's ad store directly and serving the userprio/RESCHEDULE
	// protocol on the same command socket.
	if err := maybeStartEmbeddedNegotiator(ctx, d, cfg, srv, st, collectorAddr(d, ln), az.Authorize); err != nil {
		return err
	}

	// Debugging aids for chasing stalls (see docs). The slow-op threshold controls the
	// "slow update/flush" WARNs; SIGUSR1 dumps every goroutine's stack to the log
	// on demand (no HTTP surface); pprof is served only when explicitly enabled.
	if ms := configInt(cfg, "COLLECTOR_SLOW_OP_MS", 2000); ms >= 0 {
		store.SlowOpThreshold = time.Duration(ms) * time.Millisecond
	}
	installGoroutineDumpSignal(log)

	// Optional Prometheus metrics endpoint reporting the compressed storage
	// footprint per ad type (plus Go/process metrics), so a pool can be sized from
	// live numbers rather than a profiler.
	if addr := metricsListenAddr(cfg, *metricsAddr); addr != "" {
		startMetrics(ctx, addr, st, log, configBool(cfg, "COLLECTOR_DEBUG_PPROF", false))
	}

	// Background maintenance -- dictionary retraining (COLLECTOR_DICT_RETRAIN_INTERVAL,
	// COLLECTOR_DICT_SAMPLE_SIZE), ad expiry and the collector's own Collector ad (both
	// COLLECTOR_UPDATE_INTERVAL) -- on the intervals passed to collector.New above.
	// Stopping it withdraws the collector's own ad.
	defer c.StartBackground(ctx)()

	log.Info(logging.DestinationGeneral, "golang-collector starting",
		"listen", ln.Addr().String(), "under_master", d.UnderMaster())

	return d.Serve(ctx, ln, az.Serve(srv, d.Slog()))
}

// installSelf copies the running executable to dest with mode 0755, replacing
// any file there atomically (a temporary file in dest's directory, then a
// rename). The release image has no shell or cp, so this is how an init
// container copies htc-collector into a volume another container runs it from.
func installSelf(dest string) error {
	src, err := os.Executable()
	if err != nil {
		return fmt.Errorf("locating this executable: %w", err)
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	tmp, err := os.CreateTemp(filepath.Dir(dest), ".htc-collector-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	if _, err := io.Copy(tmp, in); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("copying %s to %s: %w", src, dest, err)
	}
	if err := tmp.Chmod(0o755); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), dest); err != nil {
		return err
	}
	fmt.Println("installed htc-collector", version, "at", dest)
	return nil
}

// authzOptions configures the collector's ALLOW_/DENY_ policy: DaemonCore's
// holes for condor_master's sessions (the default), and the collector
// commands' names for denial logs.
func authzOptions() daemon.AuthzOptions {
	return daemon.AuthzOptions{CommandNames: server.CommandNames()}
}

// newDaemonCollector builds the collector this daemon serves: newCollector,
// with every command registered at a level negotiating under that level's
// SEC_<level>_* policy, rebuilt on reconfig, as in the C++ collector
// (daemon.Daemon.InstallSecurityLevels): QUERY_*_ADS under READ's (monitoring
// is public, so condor_status works without daemon credentials),
// UPDATE_STARTD_AD under ADVERTISE_STARTD's, falling back to DAEMON's, and
// DC_RECONFIG under ADMINISTRATOR's. sec is the policy of a command registered
// at no level. Call it after d.Listener.
func newDaemonCollector(d *daemon.Daemon, sec *security.SecurityConfig, backend store.Backend, az *daemon.Authz, logger *slog.Logger) (*collector.Collector, error) {
	cc := collectorConfig(d.Config(), sec, backend, az, logger)
	// The collector's own Collector ad, carrying the attributes every DaemonCore
	// ad does (version, platform, address, start time, MonitorSelf*,
	// COLLECTOR_ATTRS).
	cc.SelfAd = selfAdConfig(d.Config())
	cc.SelfAd.Fill = d.PublishAd
	c, err := collector.New(cc)
	if err != nil {
		return nil, err
	}
	if err := d.InstallSecurityLevels(c.Server()); err != nil {
		return nil, fmt.Errorf("building security config: %w", err)
	}
	return c, nil
}

// newCollector builds the collector core: the store, protocol handlers,
// CONDOR_VIEW_HOST forwarding and background maintenance settings, under the
// security policy sec and with the ALLOW_/DENY_ authorization policy (az)
// enforced on every command its server dispatches.
func newCollector(cfg *config.Config, sec *security.SecurityConfig, backend store.Backend, az *daemon.Authz, logger *slog.Logger) (*collector.Collector, error) {
	return collector.New(collectorConfig(cfg, sec, backend, az, logger))
}

// collectorConfig is the collector core's configuration from the HTCondor
// configuration (see newCollector).
func collectorConfig(cfg *config.Config, sec *security.SecurityConfig, backend store.Backend, az *daemon.Authz, logger *slog.Logger) collector.Config {
	return collector.Config{
		Security:            sec,
		Backend:             backend, // nil selects the default in-memory store
		ViewHosts:           viewHosts(cfg),
		DictRetrainInterval: configSeconds(cfg, "COLLECTOR_DICT_RETRAIN_INTERVAL", 15*time.Minute),
		DictSampleSize:      configInt(cfg, "COLLECTOR_DICT_SAMPLE_SIZE", 4000),
		ExpireInterval:      configSeconds(cfg, "COLLECTOR_UPDATE_INTERVAL", 900*time.Second),
		Authorizer:          az.Authorize,
		Logger:              logger,
	}
}

// selfAdConfig configures the collector's own Collector ad as the C++
// collector's init_classad does: Name from COLLECTOR_NAME, the local name or
// the full hostname (collector.SelfAdName), CondorAdmin from CONDOR_ADMIN, and
// a refresh every COLLECTOR_UPDATE_INTERVAL (default 900s).
func selfAdConfig(cfg *config.Config) *collector.SelfAdConfig {
	fqdn := configString(cfg, "FULL_HOSTNAME")
	if fqdn == "" {
		fqdn, _ = os.Hostname()
	}
	return &collector.SelfAdConfig{
		Name:        collector.SelfAdName(configString(cfg, "COLLECTOR_NAME"), cfg.Options().LocalName, fqdn),
		Interval:    configSeconds(cfg, "COLLECTOR_UPDATE_INTERVAL", 900*time.Second),
		Machine:     fqdn,
		CondorAdmin: configString(cfg, "CONDOR_ADMIN"),
	}
}

// viewHosts returns the CONDOR_VIEW_HOST collector addresses to forward to,
// comma/space separated, with any entry equal to our own COLLECTOR_HOST dropped
// (a self-reference would forward every ad back to ourselves in a loop).
func viewHosts(cfg *config.Config) []string {
	raw, ok := cfg.Get("CONDOR_VIEW_HOST")
	if !ok || strings.TrimSpace(raw) == "" {
		return nil
	}
	self, _ := cfg.Get("COLLECTOR_HOST")
	self = strings.TrimSpace(self)
	var hosts []string
	for _, h := range strings.FieldsFunc(raw, func(r rune) bool { return r == ',' || r == ' ' || r == '\t' }) {
		if h != "" && h != self {
			hosts = append(hosts, h)
		}
	}
	return hosts
}

// writeAddressFile publishes the collector's command address to
// COLLECTOR_ADDRESS_FILE (default $(LOG)/.collector_address) as a sinful string:
// the shared-port sinful when running under condor_master, otherwise the plain
// listen address. Returns the path written (for cleanup), or "" if none.
func writeAddressFile(d *daemon.Daemon, cfg *config.Config, ln net.Listener) string {
	path, ok := cfg.Get("COLLECTOR_ADDRESS_FILE")
	if !ok || path == "" {
		logDir, ok := cfg.Get("LOG")
		if !ok || logDir == "" {
			return ""
		}
		path = filepath.Join(logDir, ".collector_address")
	}
	if err := os.WriteFile(path, []byte("<"+collectorAddr(d, ln)+">\n"), 0o644); err != nil {
		slog.Warn("could not write collector address file", "path", path, "err", err)
		return ""
	}
	return path
}

// collectorAddr is this collector's externally reachable command address: the
// shared-port sinful when running under condor_master, otherwise the plain listen
// address.
func collectorAddr(d *daemon.Daemon, ln net.Listener) string {
	if sinful, ok := d.AdvertisedSinful(); ok {
		return sinful
	}
	return ln.Addr().String()
}

// ccbStreamingVersion is the CondorVersion the collector advertises in the
// security handshake while it runs the embedded CCB: the minimum at which a
// cedar requester sends a CCB broker streaming (private-to-private)
// CCB_REQUESTs, ccb.StreamingMinVersion, which is at or above the C++
// CCBClient's (ccb_client.cpp CCB_STREAMING_VERSION_*). It is derived from
// cedar's constant so it cannot fall below that gate.
var ccbStreamingVersion = fmt.Sprintf(
	"$CondorVersion: %s 2026-10-11 BuildID: golang-collector GitSHA: dev $",
	ccb.StreamingMinVersion,
)

// ccbServerEnabled reports ENABLE_CCB_SERVER, which defaults to true as in the
// C++ collector (collector.cpp: param_boolean("ENABLE_CCB_SERVER", true)).
func ccbServerEnabled(cfg *config.Config) bool {
	return configBool(cfg, "ENABLE_CCB_SERVER", true)
}

// maybeStartEmbeddedCCB starts an embedded CCB server on the collector's own
// command socket unless ENABLE_CCB_SERVER is false, mirroring the C++ collector. It
// registers the CCB handlers onto srv (so CCB commands arrive on the shared port)
// and starts CCB background maintenance under ctx. pubAddr is the collector's
// reachable address, used to build the "<addr>#<id>" CCB contact strings. The
// CCB commands are authorized by srv's Authorizer, like the collector's own.
// sec is srv's base security policy; call this before srv serves.
func maybeStartEmbeddedCCB(ctx context.Context, d *daemon.Daemon, cfg *config.Config, sec *security.SecurityConfig, srv *cedarserver.Server, pubAddr string) error {
	if !ccbServerEnabled(cfg) {
		return nil
	}
	// Without a version of its own, cedar advertises one older than the
	// streaming minimum, and a requester then makes no streaming request to
	// this broker. The per-level policies take the base policy's version
	// (daemon.InstallSecurityLevels), so this covers CCB_REGISTER and
	// CCB_REQUEST alike.
	if v, ok := cedarversion.Parse(sec.RemoteVersion); !ok || !v.AtLeast(ccb.StreamingMinVersion) {
		sec.RemoteVersion = ccbStreamingVersion
	}
	ccbSrv, err := ccbserver.New(ccbserver.Config{
		PublicAddress: pubAddr,
		Security:      sec,
		Logger:        d.Slog(),
	})
	if err != nil {
		return fmt.Errorf("embedded CCB server: %w", err)
	}
	ccbSrv.RegisterOn(srv)
	ccbSrv.StartBackground(ctx)
	slog.Info("embedded CCB server enabled", "public_address", pubAddr)
	return nil
}

// maybeStartEmbeddedNegotiator starts an embedded negotiator when
// NEGOTIATOR_EMBEDDED is set (default false), following the embedded-CCB
// pattern: it reads the pool directly from this collector's store (no
// self-queries), registers the userprio + RESCHEDULE handlers onto srv (so
// they arrive on the shared command socket), and runs the cycle timer +
// NegotiatorAd publisher in the background. pubAddr is the collector's
// reachable address, advertised as the negotiator's own.
//
// The accountant state lives in ACCOUNTANT_DATABASE_FILE, defaulting to
// $(SPOOL)/GoAccountant.log — the Go-native transaction-log format, NOT the
// C++ Accountantnew.log ClassAdLog (whose importer is deferred; design doc
// 3.4). Point the knob at a fresh path when migrating from a C++ negotiator.
//
// authorize is the collector's ALLOW_/DENY_ policy, which srv already applies
// to every command it dispatches; the negotiator's handlers check it too.
func maybeStartEmbeddedNegotiator(ctx context.Context, d *daemon.Daemon, cfg *config.Config, srv *cedarserver.Server, st store.Backend, pubAddr string, authorize func(perm, peerAddr, user string) bool) error {
	if !configBool(cfg, "NEGOTIATOR_EMBEDDED", false) {
		return nil
	}

	src, err := source.NewEmbedded(st, source.Config{
		SlotConstraint:      configString(cfg, "NEGOTIATOR_SLOT_CONSTRAINT"),
		SubmitterConstraint: configString(cfg, "NEGOTIATOR_SUBMITTER_CONSTRAINT"),
		SlotWeightExpr:      configString(cfg, "SLOT_WEIGHT"),
		Logger:              d.Slog(),
	})
	if err != nil {
		return fmt.Errorf("embedded negotiator: %w", err)
	}
	// STARTD_AD_REEVAL_EXPR: honor a startd's WantAdRevaluate request to keep a
	// stale/lower-sequence machine ad; passthrough when unused.
	adSrc := source.NewReevalSource(src, configString(cfg, "STARTD_AD_REEVAL_EXPR"))

	acctCfg := accountant.ConfigFromKnobs(cfg.Get)
	acctCfg.LogFile = accountantLogFile(cfg)
	acct, err := accountant.New(acctCfg)
	if err != nil {
		return fmt.Errorf("embedded negotiator: %w", err)
	}

	// Client security for the NEGOTIATE sessions toward schedds. Encryption is
	// REQUIRED: the claim ids in PERMISSION_AND_AD are secrets the C++ schedd
	// reads with get_secret, which is a plain string on an encrypted channel.
	sessionSec, err := htcondor.GetSecurityConfig(cfg, commands.NEGOTIATE, "CLIENT")
	if err != nil {
		return fmt.Errorf("embedded negotiator: schedd security config: %w", err)
	}
	sessionSec.Encryption = security.SecurityRequired
	// With tracing on, each NEGOTIATE handshake carries its round's span, which a
	// Go schedd joins and a C++ schedd ignores.
	if tracing.Enabled() {
		sessionSec.TraceContext = cedarhook.OutgoingTraceContext
	}

	cycleCfg := cycle.ConfigFromKnobs(cfg.Get)
	cycleCfg.Logger = d.Slog()
	sfOpts := append(protocol.KnobOptions(cfg.Get),
		protocol.WithNegotiatorName(cycleCfg.NegotiatorName), protocol.WithLogger(d.Slog()))
	sf := protocol.NewFactory(sessionSec, sfOpts...)
	cyc, err := cycle.New(src, acct, sf, cycleCfg)
	if err != nil {
		return fmt.Errorf("embedded negotiator: %w", err)
	}

	negCfg := negotiator.Config{
		Source:         adSrc,
		Accountant:     acct,
		Cycle:          cyc,
		NegotiatorName: cycleCfg.NegotiatorName,
		AdvertisedAddr: pubAddr,
		Authorizer:     authorize,
		Logger:         d.Slog(),
	}
	negCfg.ApplyKnobs(cfg.Get)
	neg, err := negotiator.New(negCfg)
	if err != nil {
		return fmt.Errorf("embedded negotiator: %w", err)
	}
	neg.RegisterOn(srv)
	neg.StartBackground(ctx)

	// NEGOTIATOR_WAKE_ON_NEW_SUBMITTER: start a cycle early when a submitter
	// newly has idle jobs, as a schedd's RESCHEDULE would (flocking schedds
	// send none to a negotiator that does not authorize them at DAEMON).
	wakeOnNew := configBool(cfg, "NEGOTIATOR_WAKE_ON_NEW_SUBMITTER", true)
	if wakeOnNew {
		dw, err := source.NewDemandWatcher(source.EmbeddedSubmitterWatch(st), source.DemandConfig{
			SubmitterConstraint: configString(cfg, "NEGOTIATOR_SUBMITTER_CONSTRAINT"),
			Wake:                neg.Wake,
			Logger:              d.Slog(),
		})
		if err != nil {
			return fmt.Errorf("embedded negotiator: %w", err)
		}
		go dw.Run(ctx)
	}
	slog.Info("embedded negotiator enabled", "advertised_address", pubAddr,
		"accountant_db", acctCfg.LogFile, "wake_on_new_submitter", wakeOnNew)
	return nil
}

// accountantLogFile resolves the accountant state file: ACCOUNTANT_DATABASE_FILE
// if the configuration sets it, else $(SPOOL)/GoAccountant.log, else "" (memory-only, with a warning).
// GoAccountant.log is the Go-native format — deliberately NOT Accountantnew.log,
// so a C++ negotiator's ClassAdLog is never clobbered or misparsed.
func accountantLogFile(cfg *config.Config) string {
	// HTCondor's param table defaults ACCOUNTANT_DATABASE_FILE to
	// $(SPOOL)/Accountantnew.log, the C++ negotiator's file, so only a value the
	// configuration sets counts.
	if v, ok := cfg.Get("ACCOUNTANT_DATABASE_FILE"); ok && strings.TrimSpace(v) != "" && !cfg.IsDefault("ACCOUNTANT_DATABASE_FILE") {
		return strings.TrimSpace(v)
	}
	if spool, ok := cfg.Get("SPOOL"); ok && strings.TrimSpace(spool) != "" {
		return filepath.Join(strings.TrimSpace(spool), "GoAccountant.log")
	}
	slog.Warn("no ACCOUNTANT_DATABASE_FILE or SPOOL configured; accountant state is memory-only")
	return ""
}

// configString reads a string knob, trimmed ("" when unset).
func configString(cfg *config.Config, key string) string {
	v, _ := cfg.Get(key)
	return strings.TrimSpace(v)
}

// configBool reads an HTCondor boolean knob (true/t/yes/1, case-insensitive).
func configBool(cfg *config.Config, key string, def bool) bool {
	v, ok := cfg.Get(key)
	if !ok {
		return def
	}
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "true", "t", "yes", "y", "1":
		return true
	case "false", "f", "no", "n", "0":
		return false
	}
	return def
}

// metricsListenAddr resolves the Prometheus metrics listen address: the -metrics
// flag if set, else the COLLECTOR_METRICS_ADDRESS config knob, else "" (disabled).
func metricsListenAddr(cfg *config.Config, flagAddr string) string {
	if flagAddr != "" {
		return flagAddr
	}
	if v, ok := cfg.Get("COLLECTOR_METRICS_ADDRESS"); ok {
		return strings.TrimSpace(v)
	}
	return ""
}

// startMetrics serves the collector's Prometheus metrics at /metrics on addr
// until ctx is cancelled. Bind failures are logged, not fatal -- metrics are
// observability, not core function.
func startMetrics(ctx context.Context, addr string, st store.Backend, log *logging.Logger, pprofOn bool) {
	// The operational metrics (update/batch/backoff timings, counts) are always
	// served -- they matter most for the remote-database backend, which is
	// precisely the one with no store.Statser. The per-ad-type storage gauges are
	// added only when the backend exposes them.
	statser, _ := store.As[store.Statser](st) // nil for a backend without stats; Handler tolerates it
	dbd := dbDiagnoser(st)                    // non-nil only for the remote-database backend
	mux := http.NewServeMux()
	mux.Handle("/metrics", metrics.Handler(statser, dbd))
	if pprofOn {
		// Opt-in only (COLLECTOR_DEBUG_PPROF): the profiler/goroutine surface is a
		// debugging tool, not something to leave exposed by default. Mounted on this
		// same private mux so it shares the endpoint's binding.
		mux.HandleFunc("/debug/pprof/", pprof.Index)
		mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
		log.Info(logging.DestinationGeneral, "pprof debug endpoints enabled", "addr", addr, "path", "/debug/pprof/")
	}
	srv := &http.Server{Addr: addr, Handler: mux}
	go func() {
		log.Info(logging.DestinationGeneral, "metrics endpoint listening", "addr", addr, "path", "/metrics")
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error(logging.DestinationGeneral, "metrics endpoint stopped", "err", err.Error())
		}
	}()
	go func() {
		<-ctx.Done()
		_ = srv.Close()
	}()
}

// installGoroutineDumpSignal makes SIGUSR1 dump every goroutine's stack to the log.
// It is the on-demand alternative to always-listening pprof: send the daemon SIGUSR1
// during a stall and the blocked handler's stack (which lock/syscall/channel it is
// parked on) lands in the collector log -- no HTTP surface, no restart, always
// available. The dump is one log record so it stays greppable.
func installGoroutineDumpSignal(log *logging.Logger) {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, syscall.SIGUSR1)
	go func() {
		for range ch {
			buf := make([]byte, 1<<20)
			for {
				n := runtime.Stack(buf, true) // true = all goroutines
				if n < len(buf) {
					buf = buf[:n]
					break
				}
				buf = make([]byte, 2*len(buf)) // grew past the buffer; retry larger
			}
			log.Info(logging.DestinationGeneral, "SIGUSR1: goroutine stack dump", "goroutines", runtime.NumGoroutine(), "stacks", string(buf))
		}
	}()
}

// dbDiagnoser finds a metrics.DBDiagnoser (the remote database's per-table diagnostics
// source) in st, unwrapping the BufferedBackend that fronts the RPCBackend. Returns nil
// for a local backend, so the collector's /metrics adds the remote-database metrics
// only when there is a remote database behind it.
func dbDiagnoser(st store.Backend) metrics.DBDiagnoser {
	d, _ := store.As[metrics.DBDiagnoser](st)
	return d
}

// buildBackend selects the collector's ad-store backend from COLLECTOR_STORE:
// "memory" (default) keeps ads in memory (fastest, lost on restart); "embedded"
// persists them in a local database under COLLECTOR_DB_PATH (encrypted at rest by
// default), so the collector resumes with its pool after a restart; "db" stores
// them in an external database daemon over CEDAR (COLLECTOR_DB_HOST). Returns nil
// for the in-memory default, which collector.New maps to store.New(). The
// persistent backends are wrapped with COLLECTOR_BATCH_WINDOW_MS update batching.
func buildBackend(cfg *config.Config, log *logging.Logger) (store.Backend, error) {
	base, err := buildBaseBackend(cfg, log)
	if err != nil {
		return nil, err
	}
	// The in-memory default gets the same guard. It has no disk and no network to stall
	// on today, which is exactly why it is worth guarding: the protection should not
	// depend on that staying true as the storage engine underneath it changes. Buffering
	// also makes its ingest path cheaper, because the store write moves off the receiving
	// goroutine (~1.0us to accept an ad rather than ~3.4us).
	if base == nil {
		base = store.New()
	}
	// Ad-update batching: COLLECTOR_BATCH_WINDOW_MS buffers non-ack updates for
	// that many milliseconds (deduplicated by ad) and commits them in one
	// transaction -- fewer round trips to a remote database, rapid re-advertises
	// collapsed, and startup storms coalesced. On by default (100ms) for the
	// persistent backends; set to 0 to disable. Reads flush the buffer first, so
	// the window bounds only write-visibility latency (well under the C++
	// collector's update cadence), and ACK updates bypass it (store.DurableUpdate).
	wms := configInt(cfg, "COLLECTOR_BATCH_WINDOW_MS", 100)
	if wms <= 0 {
		// The buffer is also the deep update queue, so turning batching off gives up the
		// guarantee that ingest never waits on storage: a stalled backend will again block
		// the command socket, and with it whoever is advertising to us.
		log.Warn(logging.DestinationGeneral, "ad-update stall guard disabled; ad updates will block on the backend, so a storage stall will stall the daemons advertising to this collector", "knob", "COLLECTOR_BATCH_WINDOW_MS")
		return base, nil
	}
	maxBuf := configInt(cfg, "COLLECTOR_BATCH_MAX_ADS", 2048)
	qp := queuePolicy(cfg)
	buffered, err := store.NewBufferedBackendPolicy(base, time.Duration(wms)*time.Millisecond, maxBuf, qp,
		func(e error) { log.Warn(logging.DestinationGeneral, "ad-update batch flush failed", "err", e.Error()) })
	if err != nil {
		log.Info(logging.DestinationGeneral, "ad-update batching unavailable for this backend; continuing unbuffered", "err", err.Error())
		return base, nil
	}
	log.Info(logging.DestinationGeneral, "ad-update stall guard enabled", "window_ms", wms, "max_ads", maxBuf,
		"batching", !qp.DirectUntilStalled, "queue_stall_ms", qp.StallThreshold.Milliseconds(),
		"queue_max_ads", qp.MaxAds, "queue_max_bytes", qp.MaxBytes, "queue_clear", qp.StallClear)
	return buffered, nil
}

// queuePolicy reads the deep-update-queue knobs. The queue is what keeps a storage
// problem here from propagating back to whoever is advertising to us -- above all a
// primary collector forwarding to this one as its CONDOR_VIEW_HOST, which writes to us
// synchronously and would otherwise block its own pool. It stays dormant until the
// backend actually stalls:
//
//	COLLECTOR_QUEUE_STALL_MS     a backend flush at least this slow engages the queue
//	                             (default 1000; 0 keeps it engaged permanently)
//	COLLECTOR_QUEUE_CLEAR_S      stall-free seconds before it disengages (default 300)
//	COLLECTOR_QUEUE_MAX_ADS      queued-ad cap, coalesced per ad (default 200000; 0 = no cap)
//	COLLECTOR_QUEUE_MAX_MB       queued-ad memory cap, the one worth tuning (default 256)
//	COLLECTOR_QUEUE_MAX_INVALIDATES  deferred-invalidation cap (default 4096)
//	COLLECTOR_FLUSH_TIMEOUT_S    bound on one backend flush (default 300; 0 = none)
func queuePolicy(cfg *config.Config) store.QueuePolicy {
	d := store.DefaultQueuePolicy
	return store.QueuePolicy{
		StallThreshold: time.Duration(configIntZero(cfg, "COLLECTOR_QUEUE_STALL_MS", int(d.StallThreshold.Milliseconds()))) * time.Millisecond,
		StallClear:     time.Duration(configInt(cfg, "COLLECTOR_QUEUE_CLEAR_S", int(d.StallClear.Seconds()))) * time.Second,
		MaxAds:         unbounded(configIntZero(cfg, "COLLECTOR_QUEUE_MAX_ADS", d.MaxAds)),
		MaxBytes:       int64(unbounded(configIntZero(cfg, "COLLECTOR_QUEUE_MAX_MB", int(d.MaxBytes>>20)))) << 20,
		MaxInvalidates: unbounded(configIntZero(cfg, "COLLECTOR_QUEUE_MAX_INVALIDATES", d.MaxInvalidates)),
		FlushTimeout:   time.Duration(unbounded(configIntZero(cfg, "COLLECTOR_FLUSH_TIMEOUT_S", int(d.FlushTimeout.Seconds())))) * time.Second,
		// COLLECTOR_INGEST_DIRECT restores the pre-guard behavior: apply each ad update on
		// the receiving goroutine while the backend is healthy. Off by default because it
		// cannot protect a producer that is already inside the backend when it stalls --
		// every daemon that advertises within COLLECTOR_QUEUE_STALL_MS of the onset blocks
		// with it. It is an escape hatch, not a tuning knob.
		DirectUntilStalled: configBool(cfg, "COLLECTOR_INGEST_DIRECT", false),
	}
}

// embeddedDBKeys returns the pool signing keys that encrypt the embedded ad
// database at rest. Encryption is on by default (COLLECTOR_DB_ENCRYPTION); the keys
// come from SEC_PASSWORD_DIRECTORY, read as root -- the same source and mechanism
// the session cache uses. When encryption is required but no keys are available it
// is a fatal misconfiguration (rather than a silent fall back to plaintext); set
// COLLECTOR_DB_ENCRYPTION=false to store ads unencrypted (e.g. for testing). It
// returns nil keys when encryption is disabled, opening the database in plaintext.
func embeddedDBKeys(cfg *config.Config) ([]store.KEK, error) {
	if !configBool(cfg, "COLLECTOR_DB_ENCRYPTION", true) {
		return nil, nil
	}
	raw, err := htcondor.LoadSigningKeys(cfg)
	if err != nil {
		return nil, fmt.Errorf("collector: embedded ad store encryption: loading pool signing keys: %w", err)
	}
	if len(raw) == 0 {
		return nil, fmt.Errorf("collector: embedded ad store encryption is enabled but no pool signing keys are available (set SEC_PASSWORD_DIRECTORY, or COLLECTOR_DB_ENCRYPTION=false to store ads unencrypted)")
	}
	keys := make([]store.KEK, 0, len(raw))
	for id, material := range raw {
		keys = append(keys, store.KEK{ID: id, Material: material})
	}
	return keys, nil
}

// buildBaseBackend selects the underlying ad-store backend from COLLECTOR_STORE:
// "memory" (in-memory, the default), "embedded" (a local database file), or "db"
// (an external database daemon reached over CEDAR).
func buildBaseBackend(cfg *config.Config, log *logging.Logger) (store.Backend, error) {
	kind, _ := cfg.Get("COLLECTOR_STORE")
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case "", "memory", "mem":
		return nil, nil
	case "embedded", "local":
		path := collectorDBPath(cfg)
		keys, err := embeddedDBKeys(cfg)
		if err != nil {
			return nil, err
		}
		log.Info(logging.DestinationGeneral, "collector ad store: embedded database", "path", path, "encrypted", len(keys) > 0)
		b, err := store.NewDBBackendEncrypted(path, keys)
		if err != nil {
			return nil, fmt.Errorf("collector: embedded ad store: %w", err)
		}
		return b, nil
	case "db", "database", "remote":
		resolve, source, err := dbAddrResolver(cfg)
		if err != nil {
			return nil, err
		}
		// Surface a startup misconfiguration up front rather than as an endless reconnect
		// loop, but tolerate a transient absence (the database may not have started yet --
		// withRetry backs off and the resolver re-reads on the next dial).
		if addr, rerr := resolve(); rerr != nil {
			log.Warn(logging.DestinationGeneral, "collector ad store: database address not resolvable yet; will retry on connect",
				"source", source, "err", rerr.Error())
		} else {
			log.Info(logging.DestinationGeneral, "collector ad store: resolved database address", "source", source, "address", addr)
		}
		policy := dbRetryPolicy(cfg)
		readConns := configInt(cfg, "COLLECTOR_DB_READ_CONNS", store.DefaultReadConns)
		writeConns := configInt(cfg, "COLLECTOR_DB_WRITE_CONNS", store.DefaultWriteConns)
		log.Info(logging.DestinationGeneral, "collector ad store: external database over CEDAR",
			"source", source, "retry_max_elapsed", policy.MaxElapsed.String(), "read_conns", readConns, "write_conns", writeConns)
		return store.NewRPCBackendPool(context.Background(), dbrpcDial(cfg, resolve), policy, readConns, writeConns), nil
	default:
		return nil, fmt.Errorf("collector: unknown COLLECTOR_STORE %q (want \"memory\", \"embedded\", or \"db\")", kind)
	}
}

// dbSessionCommand is htcondordb's DBSession CEDAR command (command.DBSession =
// TRANSFERD_BASE 74000): the multiplexed dbrpc session. Defined locally to avoid
// a dependency on the htcondordb daemon module for one protocol constant.
const dbSessionCommand = 74000

// dbrpcDial returns a dial that opens a fresh authenticated CEDAR DBSession to the
// remote database at addr and wraps its stream as a dbrpc MsgConn. The collector
// authenticates (PREFERRED) so it maps to a privileged identity that can write
// and read private ads -- it applies per-client redaction itself. The returned
// MsgConn's Close also closes the CEDAR connection.
// dbrpcDial returns a dial function for the RPC backend. resolve yields the database's
// current address and is called on EVERY (re)connect, so a database restart -- which
// changes its shared-port address -- is picked up on the next reconnect without a
// collector restart or reconfigure (see dbAddrResolver).
func dbrpcDial(cfg *config.Config, resolve func() (string, error)) func(context.Context) (dbrpc.MsgConn, error) {
	return func(ctx context.Context) (dbrpc.MsgConn, error) {
		addr, err := resolve()
		if err != nil {
			return nil, fmt.Errorf("connect to ad database: %w", err)
		}
		sec, err := htcondor.GetSecurityConfig(cfg, dbSessionCommand, "CLIENT")
		if err != nil {
			return nil, fmt.Errorf("building db-session security config: %w", err)
		}
		sec.Command = dbSessionCommand
		if sec.Authentication == security.SecurityOptional {
			sec.Authentication = security.SecurityPreferred
		}
		connCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		cl, err := cedarclient.ConnectAndAuthenticate(connCtx, addr, sec)
		if err != nil {
			return nil, fmt.Errorf("connecting to remote database %s: %w", addr, err)
		}
		return &closingMsgConn{MsgConn: dbrpc.NewCedarConn(ctx, cl.GetStream()), also: cl.Close}, nil
	}
}

// dbAddrResolver builds the address resolver for the remote-database backend, plus a
// human-readable description for the startup log. Precedence:
//   - COLLECTOR_DB_HOST, if set, is a STATIC override (the address never changes).
//   - Otherwise the address is read from htcondordb's address file on every dial, so a
//     restarted database (new shared-port address) is reconnected automatically. The path
//     is COLLECTOR_DB_ADDRESS_FILE, else htcondordb's own address file (dbAddressFilePath),
//     matching how htcondordb-cli locates the daemon.
//
// The file is re-read per dial; the path is resolved once here.
func dbAddrResolver(cfg *config.Config) (func() (string, error), string, error) {
	if host, ok := cfg.Get("COLLECTOR_DB_HOST"); ok && strings.TrimSpace(host) != "" {
		h := strings.TrimSpace(host)
		return func() (string, error) { return h, nil }, "COLLECTOR_DB_HOST", nil
	}
	path := dbAddressFilePath(cfg)
	if path == "" {
		return nil, "", fmt.Errorf("collector: the external database backend needs COLLECTOR_DB_HOST " +
			"or a resolvable address file (set COLLECTOR_DB_ADDRESS_FILE, or LOG so $(LOG)/.htcondordb_address can be found)")
	}
	// FileAddressResolver re-reads path on every dial (see the reconnect note above);
	// the first-non-empty-line / bracket-tolerant parsing lives in golang-htcondor.
	return htcondor.FileAddressResolver(path), "address file " + path, nil
}

// dbAddressFilePath resolves the path to htcondordb's address file. COLLECTOR_DB_ADDRESS_FILE
// is the collector-specific override; otherwise it defers to htcondordb's own convention via
// htcondor.AddressFilePath -- HTCONDORDB_ADDRESS_FILE if the operator set it, else
// $(LOG)/.htcondordb_address. Empty when none of those resolve.
func dbAddressFilePath(cfg *config.Config) string {
	if p, ok := cfg.Get("COLLECTOR_DB_ADDRESS_FILE"); ok && strings.TrimSpace(p) != "" {
		return strings.TrimSpace(p)
	}
	return htcondor.AddressFilePath(cfg, "HTCONDORDB")
}

// closingMsgConn augments a dbrpc MsgConn's Close to also tear down the CEDAR
// connection the stream rides on.
type closingMsgConn struct {
	dbrpc.MsgConn
	also func() error
}

func (c *closingMsgConn) Close() error {
	err := c.MsgConn.Close()
	if c.also != nil {
		_ = c.also()
	}
	return err
}

// collectorDBPath is the on-disk directory for the embedded database store:
// COLLECTOR_DB_PATH if set, else $(LOCAL_DIR)/collector-db.
func collectorDBPath(cfg *config.Config) string {
	if p, ok := cfg.Get("COLLECTOR_DB_PATH"); ok && strings.TrimSpace(p) != "" {
		return p
	}
	if p, ok := cfg.Get("LOCAL_DIR"); ok && strings.TrimSpace(p) != "" {
		return filepath.Join(p, "collector-db")
	}
	return "collector-db"
}

// collectorListenAddr picks the fallback TCP bind address when not inheriting a
// shared-port endpoint: the port from COLLECTOR_HOST (the collector's well-known
// address, how the C++ collector learns its port), else CONDOR_HOST, else the
// -listen flag. Returns ":<port>" so it binds every interface.
func collectorListenAddr(cfg *config.Config, fallback string) string {
	for _, key := range []string{"COLLECTOR_HOST", "CONDOR_HOST"} {
		v, ok := cfg.Get(key)
		if !ok {
			continue
		}
		// COLLECTOR_HOST may be "host:port", a "<host:port>" sinful, or bare host.
		v = strings.TrimPrefix(strings.TrimSuffix(strings.TrimSpace(v), ">"), "<")
		host, port, err := net.SplitHostPort(v)
		if err != nil || port == "" || port == "0" {
			continue
		}
		if host == "" {
			host = "127.0.0.1"
		}
		return net.JoinHostPort(host, port)
	}
	return fallback
}

func configSeconds(cfg *config.Config, key string, def time.Duration) time.Duration {
	if v, ok := cfg.Get(key); ok {
		if secs, err := strconv.Atoi(v); err == nil && secs > 0 {
			return time.Duration(secs) * time.Second
		}
	}
	return def
}

func configInt(cfg *config.Config, key string, def int) int {
	if v, ok := cfg.Get(key); ok {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return def
}

// unbounded translates an operator's 0 ("no cap", "no timeout") into the negative
// value QueuePolicy uses for it, since 0 there means "take the default".
func unbounded(n int) int {
	if n == 0 {
		return -1
	}
	return n
}

// configIntZero is configInt for knobs where 0 is a meaningful setting ("no cap",
// "no timeout", "always on") rather than "unset" -- configInt rejects it as invalid.
// A negative value is still rejected.
func configIntZero(cfg *config.Config, key string, def int) int {
	if v, ok := cfg.Get(key); ok {
		if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil && n >= 0 {
			return n
		}
	}
	return def
}

func configFloat(cfg *config.Config, key string, def float64) float64 {
	if v, ok := cfg.Get(key); ok {
		if f, err := strconv.ParseFloat(strings.TrimSpace(v), 64); err == nil && f > 0 {
			return f
		}
	}
	return def
}

// dbRetryPolicy builds the external-database retry/backoff policy from config. The
// budget (COLLECTOR_DB_RETRY_MAX_ELAPSED) is a duration in seconds -- how long one
// operation rides out an outage before giving up (drop + log for a buffered write);
// the backoff shape is sub-second and expressed in milliseconds.
func dbRetryPolicy(cfg *config.Config) store.RetryPolicy {
	p := store.DefaultRetryPolicy
	p.MaxElapsed = configSeconds(cfg, "COLLECTOR_DB_RETRY_MAX_ELAPSED", p.MaxElapsed)
	p.Initial = time.Duration(configInt(cfg, "COLLECTOR_DB_RETRY_INITIAL_MS", int(p.Initial/time.Millisecond))) * time.Millisecond
	p.Max = time.Duration(configInt(cfg, "COLLECTOR_DB_RETRY_MAX_MS", int(p.Max/time.Millisecond))) * time.Millisecond
	p.Multiplier = configFloat(cfg, "COLLECTOR_DB_RETRY_MULTIPLIER", p.Multiplier)
	p.Jitter = configFloat(cfg, "COLLECTOR_DB_RETRY_JITTER", p.Jitter)
	return p
}
