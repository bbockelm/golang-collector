package negtest

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"

	"github.com/bbockelm/golang-collector/negotiator"
	"github.com/bbockelm/golang-collector/negotiator/accountant"
	"github.com/bbockelm/golang-collector/negotiator/protocol"
)

// TestGenerateReplayPoolTieFree checks the properties the replay comparison
// relies on: deterministic output, a unique SlotID per slot, and a distinct
// priority factor per submitter.
func TestGenerateReplayPoolTieFree(t *testing.T) {
	p := ReplayGenParams{Seed: 3, Slots: 30, Submitters: 5, RRLDepth: 6, AutoClusters: 3}
	a, b := GenerateReplayPool(p), GenerateReplayPool(p)
	if a.SlotAdsText() != b.SlotAdsText() || a.SubmitterAdsText("s", "<127.0.0.1:1>") != b.SubmitterAdsText("s", "<127.0.0.1:1>") {
		t.Fatal("same params produced different pools")
	}
	ids := map[int64]bool{}
	for _, s := range a.Slots {
		id, ok := s.EvaluateAttrInt("SlotID")
		if !ok || ids[id] {
			t.Fatalf("SlotID missing or duplicated: %d", id)
		}
		ids[id] = true
	}
	factors := map[float64]bool{}
	for _, s := range a.Submitters {
		if factors[s.PrioFactor] {
			t.Fatalf("duplicate priority factor %g", s.PrioFactor)
		}
		factors[s.PrioFactor] = true
	}
}

// TestAccountantSeedLogImports checks the seed journal parses with the Go
// importer (the C++ negotiator reading it is covered by the replay itself).
func TestAccountantSeedLogImports(t *testing.T) {
	pool := GenerateReplayPool(ReplayGenParams{Seed: 1, Submitters: 3})
	path := filepath.Join(t.TempDir(), "Accountantnew.log")
	if err := os.WriteFile(path, []byte(pool.AccountantSeedLog(1700000000)), 0o644); err != nil {
		t.Fatal(err)
	}
	ads, err := accountant.ImportAccountantLog(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range pool.Submitters {
		ad := ads["Customer."+s.Name]
		if ad == nil {
			t.Fatalf("no Customer record for %s in:\n%s", s.Name, pool.AccountantSeedLog(1700000000))
		}
		if got := ad.Attrs["PriorityFactor"]; got != s.PrioFactor {
			t.Errorf("%s PriorityFactor = %v, want %g", s.Name, got, s.PrioFactor)
		}
	}
	if ads["Accountant."] == nil {
		t.Error("no Accountant. record")
	}
}

func TestMultisetDiff(t *testing.T) {
	onlyA, onlyB := multisetDiff([]string{"x", "x", "y"}, []string{"x", "z"})
	if !reflect.DeepEqual(onlyA, []string{"x", "y"}) || !reflect.DeepEqual(onlyB, []string{"z"}) {
		t.Fatalf("got onlyA=%v onlyB=%v", onlyA, onlyB)
	}
}

// TestReplayScheddConsumesIdleJobs drives the replay schedd with the Go
// NEGOTIATE client: a match consumes one idle job of its group (the next
// session offers the group with a smaller count, or not at all), a match
// beyond the group's count is recorded as surplus, and a rejection is recorded
// against its request.
func TestReplayScheddConsumesIdleJobs(t *testing.T) {
	pool := GenerateReplayPool(ReplayGenParams{Seed: 1, Submitters: 1, RRLDepth: 3})
	sub := pool.Submitters[0]
	// Make the first group two jobs deep so a partial consume is visible, and
	// the second one job deep so one match uses it up.
	sub.Requests[0].Count = 2
	sub.Requests[1].Count = 1
	pool.Submitters[0] = sub
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s, err := StartReplaySchedd(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	sec := ReplayServerSecurity()
	sf := protocol.NewFactory(sec)
	defer sf.CloseAll()
	addr := strings.Trim(s.Addr(), "<>")

	round := func(fn func(sess negotiator.ScheddSession, reqs []*negotiator.Request)) {
		t.Helper()
		sess := sf.Session(sub.Name, "replay-schedd", addr, nil)
		if err := sess.Begin(ctx, &negotiator.NegotiateHeader{Owner: sub.Name}); err != nil {
			t.Fatalf("begin: %v", err)
		}
		reqs, err := sess.FetchRequests(ctx, 10)
		if err != nil {
			t.Fatalf("fetch: %v", err)
		}
		fn(sess, reqs)
		if err := sess.End(ctx); err != nil {
			t.Fatalf("end: %v", err)
		}
	}
	match := func(sess negotiator.ScheddSession, r *negotiator.Request, slot string) {
		t.Helper()
		ad := classad.New()
		ad.InsertAttrString("Name", slot)
		if err := sess.SendMatch(ctx, &negotiator.MatchResult{Request: r, SlotAd: ad, ClaimID: "claim"}); err != nil {
			t.Fatalf("send match: %v", err)
		}
	}

	round(func(sess negotiator.ScheddSession, reqs []*negotiator.Request) {
		if len(reqs) != 3 || reqs[0].Count != 2 {
			t.Fatalf("first session offered %d requests (first count %d), want 3 (2)", len(reqs), reqs[0].Count)
		}
		match(sess, reqs[0], "slotA")
		match(sess, reqs[1], "slotB")
		if err := sess.Reject(ctx, reqs[2], "no match found"); err != nil {
			t.Fatal(err)
		}
	})
	round(func(sess negotiator.ScheddSession, reqs []*negotiator.Request) {
		// Group 0 has one idle job left; group 1 was fully consumed.
		if len(reqs) != 2 || reqs[0].Cluster != sub.Requests[0].Cluster || reqs[0].Count != 1 || reqs[1].Cluster != sub.Requests[2].Cluster {
			t.Fatalf("second session offered %+v", reqs)
		}
		match(sess, reqs[0], "slotC")
		match(sess, reqs[0], "slotD") // beyond the group's count
	})
	if err := s.WaitQuiet(ctx, 50*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if errs := s.Errors(); len(errs) > 0 {
		t.Fatalf("schedd errors: %v", errs)
	}
	o := s.Outcome()
	r0, r1, r2 := sub.Requests[0].ID(), sub.Requests[1].ID(), sub.Requests[2].ID()
	want := []string{r0 + " -> slotA", r0 + " -> slotC", r0 + " -> slotD", r1 + " -> slotB"}
	sort.Strings(want)
	if !reflect.DeepEqual(o.Matches[sub.Name], want) {
		t.Errorf("matches = %v, want %v", o.Matches[sub.Name], want)
	}
	if !reflect.DeepEqual(o.Rejects[sub.Name], []string{r2}) {
		t.Errorf("rejects = %v, want [%s]", o.Rejects[sub.Name], r2)
	}
	if len(o.Surplus) != 1 || !strings.Contains(o.Surplus[0], "slotD") {
		t.Errorf("surplus = %v, want the slotD match", o.Surplus)
	}
}
