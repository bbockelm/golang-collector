package cycle

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"

	"github.com/bbockelm/golang-collector/negotiator/negtest"
	"github.com/bbockelm/golang-collector/negotiator/protocol"
)

// TestOneSessionPerSchedd runs contended cycles (several pie spins) with every
// submitter on one ReplaySchedd, which tracks idle counts across rounds the
// way the real schedd does. The negotiator must hold at most one NEGOTIATE
// session open on the schedd at a time, so no NEGOTIATE ever waits for an
// earlier session of its owner, no match lands on a request with no idle job
// left, and compat and fast mode deliver the same decisions. Run with and
// without NEGOTIATOR_PREFETCH_REQUESTS.
func TestOneSessionPerSchedd(t *testing.T) {
	pool := negtest.GenerateReplayPool(negtest.ReplayGenParams{
		Seed: 11, Slots: 30, Submitters: 8, RRLDepth: 12, AutoClusters: 5,
	})
	for _, prefetch := range []bool{true, false} {
		t.Run(fmt.Sprintf("prefetch=%v", prefetch), func(t *testing.T) {
			var outcomes []*negtest.ReplayOutcome
			for _, compat := range []bool{true, false} {
				o, sessions := runOnReplaySchedd(t, pool, compat, prefetch)
				t.Logf("compat=%v: %d sessions\n%s", compat, sessions, negtest.FormatOutcome(o))
				if o.TotalMatches() == 0 {
					t.Fatalf("compat=%v: no matches; the fixture is broken", compat)
				}
				if o.MaxOpenSessions != 1 || o.OwnerWaits != 0 {
					t.Errorf("compat=%v: %d sessions open at once, %d NEGOTIATEs waited for the owner's earlier session; want 1, 0",
						compat, o.MaxOpenSessions, o.OwnerWaits)
				}
				if len(o.Surplus) > 0 || len(o.Violations) > 0 {
					t.Errorf("compat=%v: surplus %v, violations %v", compat, o.Surplus, o.Violations)
				}
				outcomes = append(outcomes, o)
			}
			if !reflect.DeepEqual(outcomes[0].Matches, outcomes[1].Matches) {
				t.Errorf("compat and fast matches differ:\n  %s", strings.Join(negtest.DiffMatches(outcomes[0], outcomes[1]), "\n  "))
			}
			if !reflect.DeepEqual(outcomes[0].Rejects, outcomes[1].Rejects) {
				t.Errorf("compat and fast rejects differ:\n  %s", strings.Join(negtest.DiffRejects(outcomes[0], outcomes[1]), "\n  "))
			}
		})
	}
}

// runOnReplaySchedd runs one cycle over pool against a fresh ReplaySchedd and
// returns what the schedd recorded and how many sessions it served.
func runOnReplaySchedd(t *testing.T, pool *negtest.ReplayPool, compat, prefetch bool) (*negtest.ReplayOutcome, int) {
	t.Helper()
	ctx := testCtx(t)
	sched, err := negtest.StartReplaySchedd(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	var slots, pvts []*classad.ClassAd
	for _, s := range pool.Slots {
		name, _ := s.EvaluateAttrString("Name")
		slots = append(slots, s)
		pvts = append(pvts, pvtAd(name, claimForSlot(name)))
	}
	acct := newAccountant(t)
	var subs []*classad.ClassAd
	for _, s := range pool.Submitters {
		if err := acct.SetPriorityFactor(s.Name, s.PrioFactor); err != nil {
			t.Fatal(err)
		}
		subs = append(subs, pool.SubmitterAd(s, "replay-schedd", sched.Addr()))
	}
	sf := protocol.NewFactory(negtest.ReplayServerSecurity())
	t.Cleanup(sf.CloseAll)
	cfg := DefaultConfig()
	cfg.CompatMode = compat
	cfg.DisablePrefetch = !prefetch
	cfg.ConsiderPreemption = false
	cyc, err := New(newFixedSource(t, slots, subs, pvts), acct, sf, cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stats, err := cyc.Run(ctx)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if stats.PieSpins < 2 {
		t.Fatalf("one pie spin; the fixture should need several")
	}
	if err := sched.WaitQuiet(ctx, 50*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if errs := sched.Errors(); len(errs) > 0 {
		t.Fatalf("schedd errors: %v", errs)
	}
	return sched.Outcome(), sched.Sessions()
}

// TestScheddSocketShared runs two cycles with three submitters on one loopback
// schedd. Every round reaches the schedd over one socket (the session cache
// is keyed by schedd address), one session at a time, and each submitter's
// matches arrive in the delivery session that follows its prefetch session.
func TestScheddSocketShared(t *testing.T) {
	for _, compat := range []bool{true, false} {
		t.Run(fmt.Sprintf("compat=%v", compat), func(t *testing.T) {
			ctx := testCtx(t)
			var slots, pvts []*classad.ClassAd
			for i := 0; i < 12; i++ {
				name := fmt.Sprintf("slot%02d@ep", i)
				slots = append(slots, machineAd(t, name, 1))
				pvts = append(pvts, pvtAd(name, claimForSlot(name)))
			}
			names := []string{"u0@pool", "u1@pool", "u2@pool"}
			// Rounds are served in prefetch order, one per submitter per cycle.
			var rounds [][]negtest.Group
			for c := 0; c < 2; c++ {
				for s := range names {
					rounds = append(rounds, []negtest.Group{group(t, 10*s+c+1, 10*s+1, 3, 1, "")})
				}
			}
			sched := startSchedd(t, ctx, rounds)
			acct := newAccountant(t)
			var subs []*classad.ClassAd
			// Equal priorities and room for every job: one pie spin a cycle.
			for _, n := range names {
				if err := acct.SetPriority(n, 1); err != nil {
					t.Fatal(err)
				}
				subs = append(subs, submitterAd(n, "schedd0", sched.Addr(), 3))
			}
			cf := newCountingFactory(newFactory())
			cfg := DefaultConfig()
			cfg.CompatMode = compat
			cfg.ConsiderPreemption = false
			cyc, err := New(newFixedSource(t, slots, subs, pvts), acct, cf, cfg)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			for c := 0; c < 2; c++ {
				if _, err := cyc.Run(ctx); err != nil {
					t.Fatalf("Run %d: %v", c, err)
				}
			}
			waitSched(t, ctx, cf, sched)

			if got := cf.roundsFor(sched.Addr()); got != 2*len(rounds) {
				t.Errorf("sessions = %d, want %d (a prefetch and a delivery session per round)", got, 2*len(rounds))
			}
			if got := sched.MaxOpenSessions(); got != 1 {
				t.Errorf("MaxOpenSessions = %d, want 1", got)
			}
			if got := sched.Conns(); got != 1 {
				t.Errorf("connections = %d, want 1", got)
			}
			logs := sched.Logs()
			if len(logs) != len(rounds) {
				t.Fatalf("rounds served = %d, want %d", len(logs), len(rounds))
			}
			for i, rl := range logs {
				if want := names[i%len(names)]; rl.Owner != want {
					t.Errorf("round %d owner = %s, want %s", i, rl.Owner, want)
				}
				for _, m := range rl.Matches {
					if m.AssignedCluster < 0 {
						t.Errorf("round %d (%s): match for %d.%d not assigned to a job", i, rl.Owner, m.RepCluster, m.RepProc)
					}
				}
			}
			if got := totalMatches(sched); got != 18 {
				t.Errorf("matches = %d, want 18", got)
			}
		})
	}
}
