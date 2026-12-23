package cycle

import (
	"testing"

	"github.com/PelicanPlatform/classad/classad"

	"github.com/bbockelm/golang-collector/negotiator/negtest"
)

// trimTestSlot builds a slot ad for the trimUnmatchableClaimed table.
func trimTestSlot(state string, pslot bool, wantMatching *bool, workingCM string) *classad.ClassAd {
	ad := classad.New()
	ad.InsertAttrString("Name", "slot@ep")
	ad.InsertAttrString("State", state)
	if pslot {
		ad.InsertAttrBool("PartitionableSlot", true)
	}
	if wantMatching != nil {
		ad.InsertAttrBool("WantMatching", *wantMatching)
	}
	if workingCM != "" {
		ad.InsertAttrString("WorkingCM", workingCM)
	}
	return ad
}

func TestTrimUnmatchableClaimed(t *testing.T) {
	no, yes := false, true
	const cm = "cm.example.org"
	cases := []struct {
		name           string
		state          string
		pslot          bool
		wantMatching   *bool
		workingCM      string
		matchWorkingCM bool
		keep           bool
	}{
		{"unclaimed static", "Unclaimed", false, nil, "", false, true},
		{"claimed static", "Claimed", false, nil, "", false, true},
		{"claimed static WantMatching true", "Claimed", false, &yes, "", false, true},
		{"claimed static WantMatching false (OCU)", "Claimed", false, &no, "", false, false},
		{"claimed pslot WantMatching false", "Claimed", true, &no, "", true, false},
		{"unclaimed WantMatching false", "Unclaimed", false, &no, "", false, true},
		{"preempting WantMatching false", "Preempting", false, &no, "", false, true},
		{"claimed pslot", "Claimed", true, nil, "", false, true},
		{"claimed pslot WorkingCM", "Claimed", true, nil, cm, false, false},
		{"claimed pslot WorkingCM, MATCH_WORKING_CM_SLOTS", "Claimed", true, nil, cm, true, true},
		{"claimed static WorkingCM", "Claimed", false, nil, cm, false, true},
		{"unclaimed pslot WorkingCM", "Unclaimed", true, nil, cm, false, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ad := trimTestSlot(tc.state, tc.pslot, tc.wantMatching, tc.workingCM)
			out := trimUnmatchableClaimed([]*classad.ClassAd{ad}, tc.matchWorkingCM)
			if got := len(out) == 1; got != tc.keep {
				t.Fatalf("kept = %v, want %v", got, tc.keep)
			}
		})
	}
}

func TestMatchWorkingCMSlotsKnob(t *testing.T) {
	if ConfigFromKnobs(knobs(nil)).MatchWorkingCMSlots {
		t.Fatal("MATCH_WORKING_CM_SLOTS defaults to true, want false")
	}
	if !ConfigFromKnobs(knobs(map[string]string{"MATCH_WORKING_CM_SLOTS": "true"})).MatchWorkingCMSlots {
		t.Fatal("MATCH_WORKING_CM_SLOTS=true not read")
	}
}

func knobs(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) {
		v, ok := m[k]
		return v, ok
	}
}

// TestCycleSkipsOCUClaimForPreemption runs a cycle with preemption on: a
// better-priority submitter preempts a claimed slot, but not one whose ad says
// WantMatching = false.
func TestCycleSkipsOCUClaimForPreemption(t *testing.T) {
	for _, ocu := range []bool{false, true} {
		ctx := testCtx(t)
		acct := newAccountant(t)
		if err := acct.SetPriority("victim@pool", 50); err != nil {
			t.Fatal(err)
		}
		if err := acct.SetPriority("alice@pool", 1); err != nil {
			t.Fatal(err)
		}

		const name = "slot1@ep"
		slot := machineAd(t, name, 1)
		slot.InsertAttrString("State", "Claimed")
		slot.InsertAttrString("RemoteUser", "victim@pool")
		slot.InsertAttrFloat("Rank", 0)
		slot.InsertAttrFloat("CurrentRank", 0)
		if ocu {
			slot.InsertAttrBool("OCU", true)
			slot.InsertAttrBool("WantMatching", false)
		}

		sched := startSchedd(t, ctx, [][]negtest.Group{{group(t, 1, 1, 1, 1, "")}})
		subs := []*classad.ClassAd{submitterAd("alice@pool", "schedd", sched.Addr(), 1)}
		src := newFixedSource(t, []*classad.ClassAd{slot}, subs, []*classad.ClassAd{pvtAd(name, claimForSlot(name))})
		cfg := DefaultConfig()
		cfg.CompatMode = true
		cfg.PreemptionRequirements = "TARGET.SubmitterUserPrio < MY.RemoteUserPrio"
		cf := newCountingFactory(newFactory())
		cyc, err := New(src, acct, cf, cfg)
		if err != nil {
			t.Fatal(err)
		}
		stats, err := cyc.Run(ctx)
		if err != nil {
			t.Fatal(err)
		}
		waitSched(t, ctx, cf, sched)

		wantMatches, wantCandidates := 1, 1
		if ocu {
			wantMatches, wantCandidates = 0, 0
		}
		if stats.CandidateSlots != wantCandidates {
			t.Errorf("ocu=%v: CandidateSlots = %d, want %d", ocu, stats.CandidateSlots, wantCandidates)
		}
		if got := totalMatches(sched); got != wantMatches {
			t.Errorf("ocu=%v: matches = %d, want %d (%v)", ocu, got, wantMatches, matchesByOwner(sched))
		}
	}
}
