package integration

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bbockelm/golang-collector/negotiator/negtest"
)

// This file is the C++-vs-Go negotiator REPLAY harness. Unlike
// negotiator_differential_test.go (real pools, real jobs, ±1 tolerance), it
// feeds both negotiators the identical fixed pool and compares their match
// DECISIONS exactly, with no startds, schedds or jobs:
//
//   - Ad source: a real C++ condor_collector per side (not the Go collector, so
//     a Go collector bug cannot mask a negotiator difference), loaded with the
//     fixture's machine ads (condor_advertise -fake-private-ad attaches a
//     private ad with a ClaimId to each) and submitter ads, all with a long
//     ClassAdLifetime.
//   - Schedd: an in-process negtest.ReplaySchedd that the submitter ads'
//     ScheddIpAddr points at. It serves each submitter's request list over
//     NEGOTIATE, tracks idle counts across the cycle's rounds like the real
//     schedd, and records every PERMISSION_AND_AD and rejection.
//   - Accountant: both negotiators start from the same Accountantnew.log,
//     which gives every submitter a distinct PriorityFactor (C++ reads it as
//     ACCOUNTANT_DATABASE_FILE; Go imports it via ACCOUNTANT_IMPORT_LOG).
//   - One cycle: each negotiator runs its startup cycle (both fire the
//     negotiation timer at 0) with NEGOTIATOR_INTERVAL far in the future, and
//     is stopped once its log says the cycle finished and the schedd is quiet.
//
// The fixtures are tie-free by construction (see negtest/replay.go): distinct
// effective priorities order the submitters, and a unique SlotID per slot makes
// the default NEGOTIATOR_POST_JOB_RANK distinct for every candidate. So the
// C++ unstable sorts have no equal keys to permute and the comparison is exact:
// per submitter, the multiset of "request -> slot name".
//
// Security (both sides, and the replay schedd): FS authentication on
// localhost, AES encryption, ALLOW_* = * -- the simplest policy both the C++
// daemons and the Go cedar stack accept for every hop (advertise, the
// private-ad query at NEGOTIATOR level, NEGOTIATE to the schedd).
//
// Everything skips (never fails) unless condor_collector, condor_negotiator
// and condor_advertise are on PATH.

// replayBaseKnobs pins both negotiators to the same policy. Scenarios append
// their own knobs.
const replayBaseKnobs = `
NEGOTIATOR_INTERVAL = 3600
NEGOTIATOR_MIN_INTERVAL = 0
NEGOTIATOR_CYCLE_DELAY = 0
NEGOTIATOR_UPDATE_INTERVAL = 3600
DEFAULT_PRIO_FACTOR = 1000
PRIORITY_HALFLIFE = 86400
NEGOTIATOR_DEBUG = D_FULLDEBUG D_MATCH
`

// replayScenario is one configuration of the replay.
type replayScenario struct {
	name  string
	knobs string
	gen   negtest.ReplayGenParams
	seeds []int64
	// knownDivergence, if set, skips the scenario with this reason.
	knownDivergence string
}

func TestNegotiatorReplay(t *testing.T) {
	requireReplayTools(t)
	goBin := buildReplayGoNegotiator(t)

	scenarios := []replayScenario{
		{
			name:  "static_nopreempt",
			knobs: "NEGOTIATOR_CONSIDER_PREEMPTION = FALSE\n",
			gen:   negtest.ReplayGenParams{Slots: 40, Submitters: 4, RRLDepth: 8, AutoClusters: 4},
			seeds: []int64{1, 2, 3, 4, 5, 6},
		},
	}

	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			if sc.knownDivergence != "" {
				t.Skip("known divergence: " + sc.knownDivergence)
			}
			for _, seed := range sc.seeds {
				t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
					t.Parallel()
					gen := sc.gen
					gen.Seed = seed
					pool := negtest.GenerateReplayPool(gen)
					runReplayCompare(t, goBin, pool, sc.knobs)
				})
			}
		})
	}
}

// runReplayCompare runs one cycle of each negotiator over pool (in parallel,
// each with its own collector and schedd) and fails on any decision difference.
func runReplayCompare(t *testing.T, goBin string, pool *negtest.ReplayPool, knobs string) {
	t.Helper()
	var wg sync.WaitGroup
	var cpp, gon *negtest.ReplayOutcome
	var cppErr, goErr error
	wg.Add(2)
	go func() { defer wg.Done(); cpp, cppErr = runReplaySide(t, "cpp", "", pool, knobs) }()
	go func() { defer wg.Done(); gon, goErr = runReplaySide(t, "go", goBin, pool, knobs) }()
	wg.Wait()
	if cppErr != nil || goErr != nil {
		t.Fatalf("replay failed: cpp=%v go=%v", cppErr, goErr)
	}

	t.Logf("C++ outcome (%d matches):\n%s", cpp.TotalMatches(), negtest.FormatOutcome(cpp))
	t.Logf("Go outcome (%d matches):\n%s", gon.TotalMatches(), negtest.FormatOutcome(gon))
	if cpp.TotalMatches() == 0 {
		t.Fatalf("C++ negotiator made no matches; the fixture or harness is broken")
	}
	if len(cpp.Surplus) > 0 || len(gon.Surplus) > 0 {
		t.Errorf("surplus matches (more than a request's idle count): cpp=%v go=%v", cpp.Surplus, gon.Surplus)
	}
	if d := negtest.DiffMatches(cpp, gon); len(d) > 0 {
		t.Errorf("match decisions differ:\n  %s", strings.Join(d, "\n  "))
	}
	// Rejections are decisions too (which requests got REJECTED_WITH_REASON,
	// counted per NEGOTIATE round); the reason text is not compared.
	if d := negtest.DiffRejects(cpp, gon); len(d) > 0 {
		t.Errorf("rejections differ:\n  %s", strings.Join(d, "\n  "))
	}
}

// replaySide is one negotiator's isolated environment.
type replaySide struct {
	kind   string
	dir    string
	cfg    string
	negLog string
}

// runReplaySide brings up collector + replay schedd + negotiator of the given
// kind, runs one negotiation cycle, and returns the decisions the schedd saw.
// It reports harness failures via the returned error (it runs on a goroutine,
// so it must not call t.Fatal).
func runReplaySide(t *testing.T, kind, goBin string, pool *negtest.ReplayPool, knobs string) (*negtest.ReplayOutcome, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	dir, err := os.MkdirTemp("", "replay-"+kind+"-")
	if err != nil {
		return nil, err
	}
	// Keep the side's directory (configs, ads, daemon logs) when the test
	// fails, for diagnosis.
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("[%s] kept %s", kind, dir)
			return
		}
		_ = os.RemoveAll(dir)
	})
	s := &replaySide{kind: kind, dir: dir, negLog: filepath.Join(dir, "NegotiatorLog")}

	schedd, err := negtest.StartReplaySchedd(ctx, pool)
	if err != nil {
		return nil, fmt.Errorf("[%s] start replay schedd: %w", kind, err)
	}

	port, err := freeTCPPort()
	if err != nil {
		return nil, err
	}
	collectorAddr := fmt.Sprintf("127.0.0.1:%d", port)

	seed := filepath.Join(dir, "seed-Accountantnew.log")
	if err := os.WriteFile(seed, []byte(pool.AccountantSeedLog(time.Now().Unix())), 0o644); err != nil {
		return nil, err
	}
	acctKnobs := "ACCOUNTANT_DATABASE_FILE = " + seed + "\n"
	if kind == "go" {
		acctKnobs = "ACCOUNTANT_DATABASE_FILE = " + filepath.Join(dir, "GoAccountant.log") + "\nACCOUNTANT_IMPORT_LOG = " + seed + "\n"
	}

	s.cfg = filepath.Join(dir, "condor_config")
	cfg := fmt.Sprintf(`
CONDOR_HOST = 127.0.0.1
COLLECTOR_HOST = %[1]s
RELEASE_DIR = %[2]s
LOCAL_DIR = %[3]s
LOG = %[3]s
LOCK = %[3]s
RUN = %[3]s
SPOOL = %[3]s
EXECUTE = %[3]s
COLLECTOR_LOG = %[3]s/CollectorLog
COLLECTOR_ADDRESS_FILE = %[3]s/.collector_address
NEGOTIATOR_LOG = %[3]s/NegotiatorLog
NEGOTIATOR_ADDRESS_FILE = %[3]s/.negotiator_address
USE_SHARED_PORT = False
# Ignore the invoking user's ~/.condor/user_config.
USER_CONFIG_FILE =
NETWORK_INTERFACE = 127.0.0.1
CONDOR_VIEW_HOST =
UID_DOMAIN = replay
# The daemons run standalone, not under condor_master, so each would mint its
# own "family" session and reject the other's.
SEC_USE_FAMILY_SESSION = FALSE
SEC_DEFAULT_AUTHENTICATION = REQUIRED
SEC_DEFAULT_AUTHENTICATION_METHODS = FS
SEC_CLIENT_AUTHENTICATION_METHODS = FS
SEC_DEFAULT_ENCRYPTION = REQUIRED
SEC_DEFAULT_CRYPTO_METHODS = AES
ALLOW_READ = *
ALLOW_WRITE = *
ALLOW_ADVERTISE = *
ALLOW_ADVERTISE_STARTD = *
ALLOW_ADVERTISE_SCHEDD = *
ALLOW_DAEMON = *
ALLOW_NEGOTIATOR = *
ALLOW_ADMINISTRATOR = *
COLLECTOR_DEBUG = D_FULLDEBUG
%[4]s
%[5]s
%[6]s
`, collectorAddr, releaseDir(t), dir, replayBaseKnobs, knobs, acctKnobs)
	if err := os.WriteFile(s.cfg, []byte(cfg), 0o644); err != nil {
		return nil, err
	}

	// 1. The collector.
	collector, err := exec.LookPath("condor_collector")
	if err != nil {
		return nil, err
	}
	stopCollector, err := s.startDaemon(collector, "collector", "-f", "-p", fmt.Sprintf("%d", port))
	if err != nil {
		return nil, err
	}
	defer stopCollector()
	if err := waitListening(ctx, collectorAddr); err != nil {
		return nil, fmt.Errorf("[%s] collector never listened: %w (logs in %s)", kind, err, dir)
	}

	// 2. The ads.
	slotsFile := filepath.Join(dir, "slots.ads")
	subsFile := filepath.Join(dir, "submitters.ads")
	if err := os.WriteFile(slotsFile, []byte(pool.SlotAdsText()), 0o644); err != nil {
		return nil, err
	}
	if err := os.WriteFile(subsFile, []byte(pool.SubmitterAdsText("replay-schedd@localhost", schedd.Addr())), 0o644); err != nil {
		return nil, err
	}
	if out, err := s.tool(ctx, "condor_advertise", "-multiple", "-fake-private-ad", "UPDATE_STARTD_AD", slotsFile); err != nil {
		return nil, fmt.Errorf("[%s] advertise slots: %v\n%s", kind, err, out)
	}
	if out, err := s.tool(ctx, "condor_advertise", "-multiple", "UPDATE_SUBMITTOR_AD", subsFile); err != nil {
		return nil, fmt.Errorf("[%s] advertise submitters: %v\n%s", kind, err, out)
	}
	if err := s.waitAdCount(ctx, "-slots", len(pool.Slots)); err != nil {
		return nil, fmt.Errorf("[%s] %w", kind, err)
	}
	if err := s.waitAdCount(ctx, "-submitters", len(pool.Submitters)); err != nil {
		return nil, fmt.Errorf("[%s] %w", kind, err)
	}

	// 3. The negotiator: its first cycle starts as soon as it is up.
	var stopNeg func()
	if kind == "go" {
		stopNeg, err = s.startDaemon(goBin, "negotiator", "-listen", "127.0.0.1:0")
	} else {
		neg, lerr := exec.LookPath("condor_negotiator")
		if lerr != nil {
			return nil, lerr
		}
		stopNeg, err = s.startDaemon(neg, "negotiator", "-f")
	}
	if err != nil {
		return nil, err
	}
	defer stopNeg()

	done := "Finished Negotiation Cycle"
	failed := "Aborting negotiation cycle"
	if kind == "go" {
		done = "negotiation cycle complete"
		failed = "negotiation cycle failed"
	}
	if err := waitLogLine(ctx, s.negLog, done, failed); err != nil {
		return nil, fmt.Errorf("[%s] negotiation cycle: %w (logs in %s)", kind, err, dir)
	}
	if err := schedd.WaitQuiet(ctx, 300*time.Millisecond); err != nil {
		return nil, fmt.Errorf("[%s] schedd never quiesced (%d sessions): %w (logs in %s)", kind, schedd.Sessions(), err, dir)
	}
	if errs := schedd.Errors(); len(errs) > 0 {
		return nil, fmt.Errorf("[%s] replay schedd protocol errors (logs in %s):\n  %s", kind, dir, strings.Join(errs, "\n  "))
	}
	return schedd.Outcome(), nil
}

// startDaemon runs bin with args under this side's config, stdio to a file.
// The returned stop function interrupts it and waits (killing after 5s).
func (s *replaySide) startDaemon(bin, name string, args ...string) (func(), error) {
	cmd := exec.Command(bin, args...)
	cmd.Env = append(os.Environ(), "CONDOR_CONFIG="+s.cfg)
	logf, err := os.Create(filepath.Join(s.dir, name+"-stdio.log"))
	if err != nil {
		return nil, err
	}
	cmd.Stdout, cmd.Stderr = logf, logf
	if err := cmd.Start(); err != nil {
		_ = logf.Close()
		return nil, fmt.Errorf("[%s] starting %s: %w", s.kind, name, err)
	}
	return func() {
		_ = cmd.Process.Signal(os.Interrupt)
		done := make(chan struct{})
		go func() { _, _ = cmd.Process.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			_ = cmd.Process.Kill()
			<-done
		}
		_ = logf.Close()
	}, nil
}

// tool runs an HTCondor command-line tool under this side's config.
func (s *replaySide) tool(ctx context.Context, name string, args ...string) (string, error) {
	path, err := exec.LookPath(name)
	if err != nil {
		return "", err
	}
	tctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(tctx, path, args...)
	cmd.Env = append(os.Environ(), "CONDOR_CONFIG="+s.cfg)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// waitAdCount polls condor_status until the collector holds want ads of the
// given type.
func (s *replaySide) waitAdCount(ctx context.Context, typeFlag string, want int) error {
	var last string
	for {
		out, err := s.tool(ctx, "condor_status", typeFlag, "-af", "Name")
		if err == nil {
			got := 0
			for _, line := range strings.Split(out, "\n") {
				if strings.TrimSpace(line) != "" {
					got++
				}
			}
			if got == want {
				return nil
			}
			last = fmt.Sprintf("have %d, want %d", got, want)
		} else {
			last = fmt.Sprintf("%v: %s", err, out)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("collector never held the %s ads (%s)", typeFlag, last)
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// waitLogLine polls a log file until it contains want (success) or failNeedle
// (if non-empty; failure).
func waitLogLine(ctx context.Context, path, want, failNeedle string) error {
	for {
		data, _ := os.ReadFile(path)
		if strings.Contains(string(data), want) {
			return nil
		}
		if failNeedle != "" && strings.Contains(string(data), failNeedle) {
			return fmt.Errorf("log reports %q", failNeedle)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("no %q in %s: %w", want, path, ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func waitListening(ctx context.Context, addr string) error {
	for {
		c, err := net.DialTimeout("tcp", addr, time.Second)
		if err == nil {
			_ = c.Close()
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func freeTCPPort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer func() { _ = l.Close() }()
	return l.Addr().(*net.TCPAddr).Port, nil
}

// requireReplayTools skips unless the C++ daemons and tools the replay needs
// are on PATH.
func requireReplayTools(t *testing.T) {
	t.Helper()
	for _, tool := range []string{"condor_collector", "condor_negotiator", "condor_advertise", "condor_status"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s not found in PATH, skipping negotiator replay test", tool)
		}
	}
}

// buildReplayGoNegotiator builds cmd/golang-negotiator for the Go side.
func buildReplayGoNegotiator(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "golang-negotiator")
	build := exec.Command("go", "build", "-buildvcs=false", "-o", bin, "../cmd/golang-negotiator")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("building golang-negotiator: %v\n%s", err, out)
	}
	return bin
}
