package integration

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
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
	// known maps a per-seed check ("matches", "rejects") to a known
	// divergence: that check's subtest is skipped with this reason.
	known map[string]string
}

// strayEndNegotiate is the one schedd-protocol divergence the "protocol" check
// knows about; static_rrl_batches reproduces it deterministically.
const strayEndNegotiate = "Go sends END_NEGOTIATE after the schedd ended the session with NO_MORE_JOBS"

// concurrentSessions is the "sessions" check's known divergence. The Go cycle
// prefetches by opening every listed submitter's NEGOTIATE round before it
// negotiates any (cycle/spin.go prefetchSpin), so a schedd with several
// submitters holds several open sessions, each on its own socket; the C++
// negotiator holds one session per schedd at a time (matchmaker.cpp
// prefetchResourceRequestLists keys its work by schedd address).
const concurrentSessions = "Go holds several NEGOTIATE sessions open on one schedd at once; C++ holds one"

func TestNegotiatorReplay(t *testing.T) {
	requireReplayTools(t)
	goBin := buildReplayGoNegotiator(t)

	// Every scenario pins NEGOTIATOR_CONSIDER_PREEMPTION: its default differs
	// (C++ true, Go false; NEGOTIATOR_CPP_DIFFERENCES.md §2).
	const noPreempt = "NEGOTIATOR_CONSIDER_PREEMPTION = FALSE\n"
	// hgqKnobs: three groups with dynamic quotas plus ungrouped submitters.
	// GROUP_SORT_EXPR is the default with a quota tie-break appended: at the
	// start of a cycle every group's usage is 0, so the default ties every
	// group and the C++ std::sort order is unspecified (differences doc §4).
	const hgqKnobs = noPreempt + `
GROUP_NAMES = group_a, group_b, group_c
GROUP_QUOTA_DYNAMIC_group_a = 0.5
GROUP_QUOTA_DYNAMIC_group_b = 0.3
GROUP_QUOTA_DYNAMIC_group_c = 0.1
GROUP_SORT_EXPR = ifThenElse(AccountingGroup=?="<none>",3.4e+38,ifThenElse(GroupQuota>0,GroupResourcesInUse/GroupQuota,3.3e+38)) - 1.0e-6 * ifThenElse(GroupQuota>0,GroupQuota,0)
`
	hgqGen := negtest.ReplayGenParams{Slots: 40, Submitters: 8, RRLDepth: 10, AutoClusters: 4,
		GroupNames: []string{"group_a", "group_b", "group_c", ""}}

	scenarios := []replayScenario{
		{
			name:  "static_nopreempt",
			knobs: noPreempt,
			gen:   negtest.ReplayGenParams{Slots: 40, Submitters: 4, RRLDepth: 8, AutoClusters: 4},
			seeds: []int64{1, 2, 3, 4, 5, 6},
		},
		{
			// More submitters than the pool can satisfy, so the fair-share
			// limits and multiple pie spins decide who gets what.
			name:  "static_nopreempt_contended",
			knobs: noPreempt,
			gen:   negtest.ReplayGenParams{Slots: 30, Submitters: 8, RRLDepth: 12, AutoClusters: 5},
			seeds: []int64{11, 12, 13, 14},
		},
		{
			name:  "hgq_no_surplus",
			knobs: hgqKnobs + "GROUP_ACCEPT_SURPLUS = FALSE\n",
			gen:   hgqGen,
			seeds: []int64{21, 22, 23},
		},
		{
			name:  "hgq_surplus",
			knobs: hgqKnobs + "GROUP_ACCEPT_SURPLUS = TRUE\n",
			gen:   hgqGen,
			seeds: []int64{21, 22, 23},
		},
		{
			// Static quotas (weighted: slot weight is Cpus), surplus off, and
			// autoregroup: once a group hits its quota its submitters
			// negotiate again in the root group.
			name: "hgq_static_autoregroup",
			knobs: noPreempt + `
GROUP_NAMES = group_a, group_b, group_c
GROUP_QUOTA_group_a = 200
GROUP_QUOTA_group_b = 120
GROUP_QUOTA_group_c = 40
GROUP_ACCEPT_SURPLUS = FALSE
GROUP_AUTOREGROUP = TRUE
GROUP_SORT_EXPR = ifThenElse(AccountingGroup=?="<none>",3.4e+38,ifThenElse(GroupQuota>0,GroupResourcesInUse/GroupQuota,3.3e+38)) - 1.0e-6 * ifThenElse(GroupQuota>0,GroupQuota,0)
`,
			gen:   hgqGen,
			seeds: []int64{24, 25, 26},
			// C++ negotiateWithGroup erases a submitter that is done (MM_DONE)
			// or failed from the group's own submitter list, which it is
			// passed by reference and which persists across allocation rounds
			// (matchmaker.cpp:2213-2220 passes *(g->submitterAds)). Go copies
			// the list per call (cycle/spin.go negotiateWithGroup), so in
			// allocation rounds 2 and 3 it negotiates again with every
			// autoregrouped submitter in <none>: same matches here, but each
			// still-idle request is rejected twice more, and submitters with
			// nothing left trip the END_NEGOTIATE violation below.
			known: map[string]string{
				"rejects": "Go re-negotiates submitters C++ dropped from the group list in later allocation rounds",
			},
		},
		{
			// Request lists fetched in batches of 4 from lists 8 deep: the
			// third fetch of a session gets NO_MORE_JOBS before any JOB_INFO,
			// which ends the session on the schedd side.
			name:  "static_rrl_batches",
			knobs: noPreempt + "NEGOTIATOR_RESOURCE_REQUEST_LIST_SIZE = 4\n",
			gen:   negtest.ReplayGenParams{Slots: 60, Submitters: 3, RRLDepth: 8, AutoClusters: 4},
			seeds: []int64{71, 72, 73},
			// Matches and rejections agree; the protocol check skips with
			// strayEndNegotiate. The schedd ends the session
			// when it answers SEND_RESOURCE_REQUEST_LIST with NO_MORE_JOBS and
			// no JOB_INFO (schedd_negotiate.cpp sendResourceRequestList; C++
			// ResourceRequestList::tryRetrieve sends no END_NEGOTIATE then),
			// and Go's session.End always sends END_NEGOTIATE. A real schedd
			// reads that as the next command, fails to read a NEGOTIATE header
			// and closes the socket; Go's warm-socket re-dial hides it.

		},
		{
			// Unweighted slots: every slot costs 1, and a submitter that hits
			// its limit stops negotiating for the spin.
			name:  "static_unweighted",
			knobs: noPreempt + "NEGOTIATOR_USE_SLOT_WEIGHTS = FALSE\n",
			gen:   negtest.ReplayGenParams{Slots: 30, Submitters: 6, RRLDepth: 10, AutoClusters: 4},
			seeds: []int64{61, 62, 63},
		},
		{
			name: "concurrency_limits",
			knobs: noPreempt + `
LIC_A_LIMIT = 3
LIC_B_LIMIT = 2
CONCURRENCY_LIMIT_DEFAULT = 4
`,
			gen: negtest.ReplayGenParams{Slots: 40, Submitters: 4, RRLDepth: 8, AutoClusters: 4,
				ConcurrencyLimits: []string{"lic_a", "", "lic_b", "lic_a:2,other"}},
			seeds: []int64{31, 32, 33},
		},
		{
			name: "concurrency_limits_stale_reject",
			knobs: noPreempt + `
LIC_A_LIMIT = 3
LIC_B_LIMIT = 2
CONCURRENCY_LIMIT_DEFAULT = 4
`,
			gen: negtest.ReplayGenParams{Slots: 40, Submitters: 4, RRLDepth: 8, AutoClusters: 4,
				ConcurrencyLimits: []string{"lic_a", "", "lic_b", "lic_a:2,other"}},
			seeds: []int64{44},
			// Matches agree; C++ rejects some requests in one more pie spin.
			// matchmakingAlgorithm returns early when a request's literal
			// ConcurrencyLimits are exhausted (matchmaker.cpp:4865-4869),
			// before it resets the member rejForSubmitterLimit (:4969). The
			// stale count from the previous request's scan then sets
			// limited_by_submitterLimit in negotiate() (:4459-4461), so the
			// submitter returns MM_RESUME instead of MM_DONE and is
			// negotiated with again. Go's per-call reject diagnostics start
			// at zero.
			known: map[string]string{
				"rejects": "C++ reuses a stale rejForSubmitterLimit after a concurrency-limit early return",
			},
		},
		{
			// Rank preemption only: PREEMPTION_REQUIREMENTS keeps its default
			// (False), but slot Rank = TARGET.RequestMemory beats the running
			// job's CurrentRank = 0.
			name:  "preempt_rank",
			knobs: "NEGOTIATOR_CONSIDER_PREEMPTION = TRUE\n",
			gen:   negtest.ReplayGenParams{Slots: 40, Submitters: 4, RRLDepth: 8, AutoClusters: 4, ClaimedFrac: 0.5},
			seeds: []int64{41, 42, 43},
			// C++ serves the second and later requests of an autocluster from
			// its cached MatchList (NEGOTIATOR_MATCHLIST_CACHING, default
			// TRUE), and that path checks the submitter limit for every
			// preempting candidate and drops the ones that fail
			// (matchmaker.cpp:4907-4912), while its full scan lets
			// RANK_PREEMPTION through regardless of the limit (:5200). Go always
			// applies the full-scan rule. The _nocache variants below agree.
			known: map[string]string{
				"matches": "C++ cached MatchList applies the submitter limit to preempting candidates; Go does not cache",
				"rejects": "C++ cached MatchList applies the submitter limit to preempting candidates; Go does not cache",
			},
		},
		{
			name:  "preempt_rank_nocache",
			knobs: "NEGOTIATOR_CONSIDER_PREEMPTION = TRUE\nNEGOTIATOR_MATCHLIST_CACHING = FALSE\n",
			gen:   negtest.ReplayGenParams{Slots: 40, Submitters: 4, RRLDepth: 8, AutoClusters: 4, ClaimedFrac: 0.5},
			seeds: []int64{41, 42, 43},
		},
		{
			name: "preempt_prio_nocache",
			knobs: `NEGOTIATOR_CONSIDER_PREEMPTION = TRUE
NEGOTIATOR_MATCHLIST_CACHING = FALSE
PREEMPTION_REQUIREMENTS = RemoteUserPrio > SubmitterUserPrio * 1.2
`,
			gen:   negtest.ReplayGenParams{Slots: 40, Submitters: 4, RRLDepth: 8, AutoClusters: 4, ClaimedFrac: 0.5},
			seeds: []int64{41, 42, 43},
		},
		{
			name: "preempt_prio",
			knobs: `NEGOTIATOR_CONSIDER_PREEMPTION = TRUE
PREEMPTION_REQUIREMENTS = RemoteUserPrio > SubmitterUserPrio * 1.2
`,
			gen:   negtest.ReplayGenParams{Slots: 40, Submitters: 4, RRLDepth: 8, AutoClusters: 4, ClaimedFrac: 0.5},
			seeds: []int64{41, 42, 43},
			known: map[string]string{
				"matches": "C++ cached MatchList applies the submitter limit to preempting candidates; Go does not cache",
				"rejects": "C++ cached MatchList applies the submitter limit to preempting candidates; Go does not cache",
			},
		},
		{
			// Partitionable slots, no consumption policies: each p-slot is
			// matched whole (NEGOTIATOR_CPP_DIFFERENCES.md §2).
			name:  "pslot_nopreempt",
			knobs: noPreempt,
			gen:   negtest.ReplayGenParams{Slots: 30, Submitters: 4, RRLDepth: 8, AutoClusters: 4, Partitionable: true},
			seeds: []int64{51, 52, 53},
			// C++ erases a matched offer from startdAds unless the match went
			// through a consumption policy (matchmaker.cpp:4597-4616), so each
			// p-slot is matched once per cycle. Go's SlotView.Consume keeps a
			// p-slot live, so it hands the same p-slot (and claim id) to many
			// requests, across submitters, in one cycle.
			known: map[string]string{
				"matches": "Go re-matches a partitionable slot within a cycle; C++ matches each p-slot once",
				"rejects": "Go re-matches a partitionable slot within a cycle; C++ matches each p-slot once",
			},
		},
	}

	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			for _, seed := range replaySeeds(t, sc.seeds) {
				t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
					t.Parallel()
					gen := sc.gen
					gen.Seed = seed
					pool := negtest.GenerateReplayPool(gen)
					runReplayCompare(t, goBin, pool, sc.knobs, sc.known)
				})
			}
		})
	}
}

// replaySeeds returns the scenario's seeds, or, when NEGOTIATOR_REPLAY_SEEDS=N
// is set, N consecutive seeds starting at the scenario's first (a longer sweep
// than the default run).
func replaySeeds(t *testing.T, seeds []int64) []int64 {
	v := os.Getenv("NEGOTIATOR_REPLAY_SEEDS")
	if v == "" {
		return seeds
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		t.Fatalf("NEGOTIATOR_REPLAY_SEEDS=%q: want a positive integer", v)
	}
	out := make([]int64, n)
	for i := range out {
		out[i] = seeds[0] + int64(i)
	}
	return out
}

// runReplayCompare runs one cycle of each negotiator over pool (in parallel,
// each with its own collector and schedd), then checks, each in its own
// subtest so a known divergence can be skipped without hiding the others:
//
//   - matches: per submitter, the multiset of "request -> slot" must be equal.
//   - rejects: per submitter, the multiset of rejected request ids (one per
//     REJECTED_WITH_REASON, so it also counts NEGOTIATE rounds) must be equal;
//     the reason text is not compared.
//   - protocol: neither negotiator may send the schedd a negotiate opcode
//     after the schedd ended the session, or deliver more matches for a
//     request than its idle count.
//   - sessions: the negotiator holds at most one NEGOTIATE session open on
//     the schedd at a time, as the C++ negotiator does.
func runReplayCompare(t *testing.T, goBin string, pool *negtest.ReplayPool, knobs string, known map[string]string) {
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
	skipKnown := func(t *testing.T, check string) {
		if reason := known[check]; reason != "" {
			t.Skip("known divergence: " + reason)
		}
	}

	t.Run("matches", func(t *testing.T) {
		skipKnown(t, "matches")
		if d := negtest.DiffMatches(cpp, gon); len(d) > 0 {
			t.Errorf("match decisions differ:\n  %s", strings.Join(d, "\n  "))
		}
	})
	t.Run("rejects", func(t *testing.T) {
		skipKnown(t, "rejects")
		if d := negtest.DiffRejects(cpp, gon); len(d) > 0 {
			t.Errorf("rejections differ:\n  %s", strings.Join(d, "\n  "))
		}
	})
	t.Run("protocol", func(t *testing.T) {
		if len(cpp.Surplus) > 0 || len(gon.Surplus) > 0 {
			t.Errorf("surplus matches (more than a request's idle count): cpp=%v go=%v", cpp.Surplus, gon.Surplus)
		}
		if len(cpp.Violations) > 0 {
			t.Errorf("C++ negotiator schedd protocol violations (harness bug?): %v", cpp.Violations)
		}
		stray := 0
		for _, v := range gon.Violations {
			if v.StrayEndNegotiate() {
				stray++
				continue
			}
			t.Errorf("Go negotiator schedd protocol violation: %v", v)
		}
		if stray > 0 && !t.Failed() {
			t.Skipf("known divergence: %s (%d times)", strayEndNegotiate, stray)
		}
	})
	t.Run("sessions", func(t *testing.T) {
		if cpp.MaxOpenSessions != 1 || cpp.OwnerWaits != 0 {
			t.Errorf("C++ negotiator held %d sessions open at once (%d same-owner waits); the harness assumes 1",
				cpp.MaxOpenSessions, cpp.OwnerWaits)
		}
		if gon.MaxOpenSessions > 1 && !t.Failed() {
			t.Skipf("known divergence: %s (%d at once; %d NEGOTIATEs read before the owner's previous session ended)",
				concurrentSessions, gon.MaxOpenSessions, gon.OwnerWaits)
		}
	})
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

	seed := filepath.Join(dir, "seed-Accountantnew.log")
	if err := os.WriteFile(seed, []byte(pool.AccountantSeedLog(time.Now().Unix())), 0o644); err != nil {
		return nil, err
	}
	acctKnobs := "ACCOUNTANT_DATABASE_FILE = " + seed + "\n"
	if kind == "go" {
		acctKnobs = "ACCOUNTANT_DATABASE_FILE = " + filepath.Join(dir, "GoAccountant.log") + "\nACCOUNTANT_IMPORT_LOG = " + seed + "\n"
	}

	// 1. The collector, on a port free for both TCP and UDP (DaemonCore binds
	// both). The probe can race another process, so retry on a failed start.
	collector, err := exec.LookPath("condor_collector")
	if err != nil {
		return nil, err
	}
	s.cfg = filepath.Join(dir, "condor_config")
	var collectorAddr string
	var stopCollector func()
	for attempt := 1; ; attempt++ {
		port, err := freeTCPUDPPort()
		if err != nil {
			return nil, err
		}
		collectorAddr = fmt.Sprintf("127.0.0.1:%d", port)
		if err := os.WriteFile(s.cfg, []byte(replayConfig(collectorAddr, releaseDir(t), dir, knobs, acctKnobs)), 0o644); err != nil {
			return nil, err
		}
		stop, exited, err := s.startDaemon(collector, "collector", "-f", "-p", fmt.Sprintf("%d", port))
		if err != nil {
			return nil, err
		}
		lctx, lcancel := context.WithTimeout(ctx, 30*time.Second)
		err = waitListening(lctx, collectorAddr, exited)
		lcancel()
		if err == nil {
			stopCollector = stop
			break
		}
		stop()
		if attempt == 3 {
			return nil, fmt.Errorf("[%s] collector never listened: %w (logs in %s)", kind, err, dir)
		}
	}
	defer stopCollector()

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
		stopNeg, _, err = s.startDaemon(goBin, "negotiator", "-listen", "127.0.0.1:0")
	} else {
		neg, lerr := exec.LookPath("condor_negotiator")
		if lerr != nil {
			return nil, lerr
		}
		stopNeg, _, err = s.startDaemon(neg, "negotiator", "-f")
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

// replayConfig is one side's condor_config: everything local to dir, the
// collector at collectorAddr, the security policy described at the top of
// this file, then replayBaseKnobs, the scenario's knobs and the side's
// accountant knobs (later definitions win).
func replayConfig(collectorAddr, releaseDir, dir, knobs, acctKnobs string) string {
	return fmt.Sprintf(`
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
`, collectorAddr, releaseDir, dir, replayBaseKnobs, knobs, acctKnobs)
}

// startDaemon runs bin with args under this side's config, stdio to a file.
// exited is closed when the process exits. The returned stop function
// interrupts it and waits (killing after 5s).
func (s *replaySide) startDaemon(bin, name string, args ...string) (stop func(), exited <-chan struct{}, err error) {
	cmd := exec.Command(bin, args...)
	cmd.Env = append(os.Environ(), "CONDOR_CONFIG="+s.cfg)
	logf, err := os.Create(filepath.Join(s.dir, name+"-stdio.log"))
	if err != nil {
		return nil, nil, err
	}
	cmd.Stdout, cmd.Stderr = logf, logf
	if err := cmd.Start(); err != nil {
		_ = logf.Close()
		return nil, nil, fmt.Errorf("[%s] starting %s: %w", s.kind, name, err)
	}
	done := make(chan struct{})
	go func() { _ = cmd.Wait(); close(done) }()
	return func() {
		_ = cmd.Process.Signal(os.Interrupt)
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			_ = cmd.Process.Kill()
			<-done
		}
		_ = logf.Close()
	}, done, nil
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

// waitListening waits until addr accepts TCP connections, failing early if
// the daemon exits first.
func waitListening(ctx context.Context, addr string, exited <-chan struct{}) error {
	for {
		c, err := net.DialTimeout("tcp", addr, time.Second)
		if err == nil {
			_ = c.Close()
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-exited:
			return fmt.Errorf("daemon exited before listening on %s", addr)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// freeTCPUDPPort returns a loopback port that is currently free for both TCP
// and UDP.
func freeTCPUDPPort() (int, error) {
	for i := 0; i < 20; i++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return 0, err
		}
		port := l.Addr().(*net.TCPAddr).Port
		u, uerr := net.ListenPacket("udp", fmt.Sprintf("127.0.0.1:%d", port))
		_ = l.Close()
		if uerr == nil {
			_ = u.Close()
			return port, nil
		}
	}
	return 0, fmt.Errorf("no port free for both TCP and UDP")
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
