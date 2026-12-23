package negtest

import (
	"fmt"
	"math/rand"
	"sort"
	"strings"

	"github.com/PelicanPlatform/classad/classad"
)

// This file holds the pool model for the C++-vs-Go negotiator replay harness
// (integration/negotiator_replay_test.go). A ReplayPool is a fixed set of
// machine ads plus, per submitter, a priority factor and a resource-request
// list. The harness advertises the SAME pool into a real condor_collector for
// each negotiator, serves the request lists from a ReplaySchedd, and compares
// the match decisions the two negotiators deliver.
//
// The generated pools are built so that neither negotiator ever has to break a
// tie on an equal sort key, which is where the C++ negotiator's unstable
// std::sort makes its choice unspecified (NEGOTIATOR_CPP_DIFFERENCES.md §4):
//
//   - Submitter order: every submitter gets a distinct PriorityFactor (seeded
//     into the accountant before the first cycle), so the effective priorities
//     are distinct and submitterLessThan never reaches its LastHeardFrom%1009
//     fallback.
//   - Candidate order: every slot gets a distinct SlotID. The default
//     NEGOTIATOR_POST_JOB_RANK ends in "- SlotID", so the (PreJobRank, Rank,
//     PostJobRank) tuple is distinct for every candidate and MatchList's
//     std::sort has no equal keys.
//
// With ties removed by construction the expected decisions are unique, so the
// comparison is exact: per submitter, the multiset of (request -> slot name).

// ReplayCondorVersion is stamped on the ads the harness advertises. The C++
// negotiator reads the schedd's version from the submitter ad to pick the
// NEGOTIATE protocol (8.3.0+ means resource-request lists) and Daemon::
// getInfoFromAd refuses an ad without one.
const ReplayCondorVersion = "$CondorVersion: 26.2.0 2026-10-29 BuildID: replay $"

// ReplayAdLifetime is the ClassAdLifetime stamped on every advertised ad, long
// enough that nothing expires mid-test.
const ReplayAdLifetime = 86400

// ReplayRequest is one resource-request group a submitter offers: the
// representative job id, its autocluster, the number of identical idle jobs
// behind it, and the job attributes the negotiator matches with.
type ReplayRequest struct {
	Cluster, Proc int
	AutoClusterID int
	Count         int
	// Ad holds the job attributes (Requirements, Rank, Request*, ...). The
	// schedd stamps Owner, ClusterId, ProcId, AutoClusterId and the request
	// count on a copy when it sends the request.
	Ad *classad.ClassAd
}

// ID is the representative job id as "cluster.proc".
func (r ReplayRequest) ID() string { return fmt.Sprintf("%d.%d", r.Cluster, r.Proc) }

// ReplaySubmitter is one submitter: its full accounting name (the submitter
// ad's Name, e.g. "user3@replay" or "group_a.user3@replay"), the priority
// factor seeded into both accountants, and its ordered request list.
type ReplaySubmitter struct {
	Name       string
	PrioFactor float64
	Requests   []ReplayRequest
	// ExtraAttrs are copied onto the submitter ad (e.g. RunningJobs for a pool
	// with claimed slots).
	ExtraAttrs map[string]int64
}

// ReplayPool is the fixture both negotiators see.
type ReplayPool struct {
	// Slots are the public machine ads, advertised with UPDATE_STARTD_AD. The
	// harness has condor_advertise attach a private ad carrying a ClaimId to
	// each one.
	Slots      []*classad.ClassAd
	Submitters []ReplaySubmitter
}

// ReplayGenParams configures GenerateReplayPool.
type ReplayGenParams struct {
	Seed       int64
	Slots      int
	Submitters int
	// RRLDepth is the number of request groups per submitter. Keep it below
	// NEGOTIATOR_RESOURCE_REQUEST_LIST_SIZE (default 200) so a prefetch sees
	// the whole list.
	RRLDepth     int
	AutoClusters int
	// Partitionable makes every slot a partitionable slot.
	Partitionable bool
	// GroupNames, if set, homes submitter i in GroupNames[i % len] (accounting
	// name "<group>.user<i>@replay"; "" leaves it in no group).
	GroupNames []string
	// ConcurrencyLimits, if set, gives every job of template i the limit
	// ConcurrencyLimits[i % len] ("" means no limit).
	ConcurrencyLimits []string
	// ClaimedFrac claims that fraction of the slots to existing submitters
	// (State=Claimed, RemoteUser/RemoteOwner set), for preemption scenarios.
	ClaimedFrac float64
	// WorkingCMFrac marks that fraction of the unclaimed slots Claimed/Idle
	// with WorkingCM set, as a partitionable slot claimed whole by a schedd
	// and reporting to another central manager advertises itself.
	WorkingCMFrac float64
}

// GenerateReplayPool builds a deterministic replay fixture from the synthetic
// pool generator (Generate), then makes it advertisable and tie-free: unique
// SlotIDs, distinct priority factors, ClassAdLifetime/CondorVersion on every
// ad. Same params => same pool.
func GenerateReplayPool(p ReplayGenParams) *ReplayPool {
	if p.Slots <= 0 {
		p.Slots = 40
	}
	if p.Submitters <= 0 {
		p.Submitters = 4
	}
	if p.RRLDepth <= 0 {
		p.RRLDepth = 8
	}
	if p.AutoClusters <= 0 {
		p.AutoClusters = 4
	}
	frac := 0.0
	if p.Partitionable {
		frac = 1.0
	}
	gen := Generate(GenParams{
		Slots:             p.Slots,
		PartitionableFrac: frac,
		Submitters:        p.Submitters,
		Schedds:           1,
		RRLDepth:          p.RRLDepth,
		AutoClusters:      p.AutoClusters,
		Seed:              p.Seed,
	})
	// A second RNG (offset seed) for the replay-specific choices, so the
	// underlying Generate stream is the same as for any other user of Seed.
	rng := rand.New(rand.NewSource(p.Seed*7919 + 17))

	pool := &ReplayPool{}
	for i, src := range gen.Slots() {
		ad := copyAd(src)
		ad.InsertAttr("SlotID", int64(i+1))
		ad.InsertAttr("ClassAdLifetime", ReplayAdLifetime)
		ad.InsertAttrString("CondorVersion", ReplayCondorVersion)
		ad.InsertAttrString("UidDomain", "replay")
		cpus, _ := ad.EvaluateAttrInt("Cpus")
		mem, _ := ad.EvaluateAttrInt("Memory")
		disk, _ := ad.EvaluateAttrInt("Disk")
		ad.InsertAttr("TotalCpus", cpus)
		ad.InsertAttr("TotalMemory", mem)
		ad.InsertAttr("TotalDisk", disk)
		ad.InsertAttr("TotalSlotCpus", cpus)
		ad.InsertAttr("TotalSlotMemory", mem)
		ad.InsertAttr("TotalSlotDisk", disk)
		if p.Partitionable {
			ad.InsertAttrString("SlotType", "Partitionable")
			ad.InsertAttrBool("PartitionableSlot", true)
		} else {
			ad.InsertAttrString("SlotType", "Static")
			ad.Delete("PartitionableSlot")
		}
		pool.Slots = append(pool.Slots, ad)
	}

	// Distinct priority factors: a shuffled ladder, so the submitter order is
	// not simply the name order.
	factors := make([]float64, len(gen.SubmitterNames))
	for i := range factors {
		factors[i] = float64(100 * (i + 1))
	}
	rng.Shuffle(len(factors), func(i, j int) { factors[i], factors[j] = factors[j], factors[i] })

	for i, genName := range gen.SubmitterNames {
		user := fmt.Sprintf("user%d@replay", i)
		name := user
		if len(p.GroupNames) > 0 {
			if g := p.GroupNames[i%len(p.GroupNames)]; g != "" {
				name = g + "." + user
			}
		}
		sub := ReplaySubmitter{Name: name, PrioFactor: factors[i]}
		for _, r := range gen.Requests[genName] {
			ad := copyAd(r.Ad)
			ad.Delete("Owner")
			if len(p.ConcurrencyLimits) > 0 {
				if lim := p.ConcurrencyLimits[r.AutoClusterID%len(p.ConcurrencyLimits)]; lim != "" {
					ad.InsertAttrString("ConcurrencyLimits", lim)
				}
			}
			sub.Requests = append(sub.Requests, ReplayRequest{
				Cluster:       r.Cluster,
				Proc:          r.Proc,
				AutoClusterID: r.AutoClusterID,
				Count:         r.Count,
				Ad:            ad,
			})
		}
		pool.Submitters = append(pool.Submitters, sub)
	}

	if p.ClaimedFrac > 0 {
		claimSlots(pool, rng, p.ClaimedFrac)
	}
	if p.WorkingCMFrac > 0 {
		workingCMSlots(pool, rng, p.WorkingCMFrac)
	}
	return pool
}

// workingCMSlots marks a fraction of the unclaimed slots Claimed/Idle with
// WorkingCM set.
func workingCMSlots(pool *ReplayPool, rng *rand.Rand, frac float64) {
	n := int(float64(len(pool.Slots)) * frac)
	for _, idx := range rng.Perm(len(pool.Slots)) {
		if n == 0 {
			return
		}
		ad := pool.Slots[idx]
		if state, _ := ad.EvaluateAttrString("State"); state == "Claimed" {
			continue
		}
		ad.InsertAttrString("State", "Claimed")
		ad.InsertAttrString("Activity", "Idle")
		ad.InsertAttrString("WorkingCM", "working-cm.replay:9618")
		ad.InsertAttr("EnteredCurrentState", 1000)
		n--
	}
}

// claimSlots marks a fraction of the slots Claimed/Busy by a random submitter
// (as a startd running that submitter's job advertises it) and bumps that
// submitter's RunningJobs.
func claimSlots(pool *ReplayPool, rng *rand.Rand, frac float64) {
	n := int(float64(len(pool.Slots)) * frac)
	perm := rng.Perm(len(pool.Slots))
	running := map[int]int64{}
	for _, idx := range perm[:n] {
		s := rng.Intn(len(pool.Submitters))
		running[s]++
		sub := pool.Submitters[s]
		ad := pool.Slots[idx]
		ad.InsertAttrString("State", "Claimed")
		ad.InsertAttrString("Activity", "Busy")
		ad.InsertAttrString("RemoteUser", sub.Name)
		ad.InsertAttrString("RemoteOwner", sub.Name)
		ad.InsertAttrString("AccountingGroup", sub.Name)
		ad.InsertAttr("RemoteAutoregroup", 0)
		ad.InsertAttr("CurrentRank", 0)
		ad.InsertAttr("TotalJobRunTime", int64(600+rng.Intn(3600)))
		ad.InsertAttr("EnteredCurrentState", 1000)
		ad.InsertAttrString("JobId", fmt.Sprintf("%d.0", 9000+idx))
	}
	for s, r := range running {
		if pool.Submitters[s].ExtraAttrs == nil {
			pool.Submitters[s].ExtraAttrs = map[string]int64{}
		}
		pool.Submitters[s].ExtraAttrs["RunningJobs"] = r
	}
}

// SlotAdsText renders the public slot ads as blank-line-separated old-syntax
// ads (condor_advertise -multiple input).
func (p *ReplayPool) SlotAdsText() string {
	var b strings.Builder
	for _, ad := range p.Slots {
		b.WriteString(ad.MarshalOld())
		b.WriteString("\n\n")
	}
	return b.String()
}

// SubmitterAdsText renders one submitter ad per submitter, homed on the schedd
// at scheddAddr (a sinful string, "<127.0.0.1:port>").
func (p *ReplayPool) SubmitterAdsText(scheddName, scheddAddr string) string {
	var b strings.Builder
	for _, s := range p.Submitters {
		b.WriteString(p.SubmitterAd(s, scheddName, scheddAddr).MarshalOld())
		b.WriteString("\n\n")
	}
	return b.String()
}

// SubmitterAd builds the submitter ad a real schedd would advertise for s.
func (p *ReplayPool) SubmitterAd(s ReplaySubmitter, scheddName, scheddAddr string) *classad.ClassAd {
	var idle, weightedIdle int64
	for _, r := range s.Requests {
		idle += int64(r.Count)
		cpus, ok := r.Ad.EvaluateAttrInt("RequestCpus")
		if !ok {
			cpus = 1
		}
		weightedIdle += int64(r.Count) * cpus
	}
	ad := classad.New()
	ad.InsertAttrString("MyType", "Submitter")
	ad.InsertAttrString("Name", s.Name)
	ad.InsertAttrString("ScheddName", scheddName)
	ad.InsertAttrString("ScheddIpAddr", scheddAddr)
	ad.InsertAttrString("MyAddress", scheddAddr)
	ad.InsertAttrString("Machine", "localhost")
	ad.InsertAttrString("SubmitterTag", "")
	ad.InsertAttrString("CondorVersion", ReplayCondorVersion)
	ad.InsertAttr("IdleJobs", idle)
	ad.InsertAttr("WeightedIdleJobs", weightedIdle)
	ad.InsertAttr("RunningJobs", 0)
	ad.InsertAttr("WeightedRunningJobs", 0)
	ad.InsertAttr("HeldJobs", 0)
	ad.InsertAttr("ClassAdLifetime", ReplayAdLifetime)
	for k, v := range s.ExtraAttrs {
		ad.InsertAttr(k, v)
		if k == "RunningJobs" {
			ad.InsertAttr("WeightedRunningJobs", v)
		}
	}
	return ad
}

// AccountantSeedLog renders a C++ Accountantnew.log (ClassAdLog journal) that
// sets each submitter's PriorityFactor. The C++ negotiator reads it as its
// ACCOUNTANT_DATABASE_FILE; the Go negotiator imports it once through
// ACCOUNTANT_IMPORT_LOG. now is the Accountant LastUpdateTime (unix seconds).
// Each record is "<op> <body>\n" as LogRecord::Write emits it: the header's
// trailing space is present even for the bodiless 105/106 records, and the C++
// reader (readword then ReadTail) misparses the next line without it.
func (p *ReplayPool) AccountantSeedLog(now int64) string {
	var b strings.Builder
	fmt.Fprintf(&b, "107 1 CreationTimestamp %d\n", now)
	b.WriteString("105 \n")
	b.WriteString("101 Accountant. * *\n")
	fmt.Fprintf(&b, "103 Accountant. LastUpdateTime %d\n", now)
	names := make([]string, 0, len(p.Submitters))
	byName := map[string]ReplaySubmitter{}
	for _, s := range p.Submitters {
		names = append(names, s.Name)
		byName[s.Name] = s
	}
	sort.Strings(names)
	for _, n := range names {
		key := "Customer." + n
		fmt.Fprintf(&b, "101 %s * *\n", key)
		fmt.Fprintf(&b, "103 %s PriorityFactor %f\n", key, byName[n].PrioFactor)
	}
	b.WriteString("106 \n")
	return b.String()
}

// copyAd shallow-copies an ad's attribute expressions into a fresh ad.
func copyAd(src *classad.ClassAd) *classad.ClassAd {
	ad := classad.New()
	for _, name := range src.GetAttributes() {
		if expr, ok := src.Lookup(name); ok {
			ad.InsertExpr(name, expr)
		}
	}
	return ad
}

// ReplayOutcome is one negotiator's recorded decisions for a pool.
type ReplayOutcome struct {
	// Matches maps a submitter name to its matches, each "cluster.proc -> slot",
	// sorted (a multiset: a request with Count > 1 may appear several times).
	Matches map[string][]string
	// Rejects maps a submitter name to its rejected request ids, sorted.
	Rejects map[string][]string
	// Surplus lists matches the schedd could not assign to an idle job (the
	// negotiator delivered more matches for a request than its count).
	Surplus []string
	// Violations lists negotiate opcodes that arrived after the schedd had
	// ended the session (see ReplaySchedd).
	Violations []ReplayViolation
	// MaxOpenSessions is the most NEGOTIATE sessions the negotiator held open
	// on the schedd at once; OwnerWaits counts NEGOTIATEs the schedd held
	// until an earlier session of the same owner ended (see ReplaySchedd).
	MaxOpenSessions int
	OwnerWaits      int
}

// TotalMatches is the number of matches across all submitters.
func (o *ReplayOutcome) TotalMatches() int {
	n := 0
	for _, m := range o.Matches {
		n += len(m)
	}
	return n
}

// DiffMatches compares two outcomes' match multisets per submitter and returns
// one human-readable line per difference (empty when they agree).
func DiffMatches(cpp, gon *ReplayOutcome) []string {
	return diffMultisets("match", cpp.Matches, gon.Matches)
}

// DiffRejects compares the per-submitter rejected request ids.
func DiffRejects(cpp, gon *ReplayOutcome) []string {
	return diffMultisets("reject", cpp.Rejects, gon.Rejects)
}

func diffMultisets(kind string, cpp, gon map[string][]string) []string {
	names := map[string]struct{}{}
	for n := range cpp {
		names[n] = struct{}{}
	}
	for n := range gon {
		names[n] = struct{}{}
	}
	ordered := make([]string, 0, len(names))
	for n := range names {
		ordered = append(ordered, n)
	}
	sort.Strings(ordered)
	var out []string
	for _, n := range ordered {
		onlyC, onlyG := multisetDiff(cpp[n], gon[n])
		for _, x := range onlyC {
			out = append(out, fmt.Sprintf("%s %s: %s only in C++", n, kind, x))
		}
		for _, x := range onlyG {
			out = append(out, fmt.Sprintf("%s %s: %s only in Go", n, kind, x))
		}
	}
	return out
}

// multisetDiff returns the elements of a not in b and of b not in a, counting
// multiplicity.
func multisetDiff(a, b []string) (onlyA, onlyB []string) {
	count := map[string]int{}
	for _, x := range a {
		count[x]++
	}
	for _, x := range b {
		count[x]--
	}
	keys := make([]string, 0, len(count))
	for k := range count {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		for c := count[k]; c > 0; c-- {
			onlyA = append(onlyA, k)
		}
		for c := count[k]; c < 0; c++ {
			onlyB = append(onlyB, k)
		}
	}
	return onlyA, onlyB
}
