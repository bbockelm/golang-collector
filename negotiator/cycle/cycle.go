// Package cycle implements the negotiator's cycle orchestrator (Phase 5 of
// docs/NEGOTIATOR_DESIGN.md): one Run executes a full negotiation cycle --
// snapshot, accounting, significant attributes, the pie-spin fair-share loop
// (flat or hierarchical-group-quota dispatch), and accounting-ad publication.
//
// C++ behavioral reference: src/condor_negotiator.V6/matchmaker.cpp
// negotiationTime() :1861-2177, negotiateWithGroup() :2434-2845 and
// negotiate() :4127-4513 (the loop skeletons ported in spin.go).
//
// Concurrency contract ("concurrency for speed, determinism for decisions",
// design doc section 2): the fast mode overlaps I/O only -- RRL prefetch runs
// in a bounded worker pool and PERMISSION_AND_AD delivery streams from
// per-submitter ordered goroutines -- while every matchmaking decision is
// made on the single serial spine in submitter-sorted order. Compat mode
// (Config.CompatMode) executes the identical decision sequence with all I/O
// inline; the determinism test asserts the delivered match lists are equal.
package cycle

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/collections/vm"

	"github.com/bbockelm/golang-collector/negotiator"
	"github.com/bbockelm/golang-collector/negotiator/accountant"
	"github.com/bbockelm/golang-collector/negotiator/matchmaker"
	"github.com/bbockelm/golang-collector/negotiator/protocol"
	"github.com/bbockelm/golang-collector/tracing"
)

// Cycle runs negotiation cycles. It implements negotiator.Cycle.
type Cycle struct {
	src  negotiator.AdSource
	acct negotiator.Accountant
	sf   negotiator.SessionFactory
	mm   negotiator.Matchmaker
	cfg  Config

	// jobConstraint is the compiled NEGOTIATOR_JOB_CONSTRAINT (nil = no
	// constraint). The C++ negotiator forwards the constraint to the schedd in
	// the NEGOTIATE header (ATTR_NEGOTIATOR_JOB_CONSTRAINT, matchmaker.cpp:4088)
	// and relies on the schedd to filter; the Go negotiator ALSO enforces it
	// locally against each returned request so an older/looser schedd cannot
	// slip through jobs the operator meant to exclude (nextRequest).
	jobConstraint *vm.Query

	// matchExprs are the NEGOTIATOR_MATCH_EXPRS injected into every match ad as
	// NegotiatorMatchExpr<name> (matchmaker.cpp:5268-5274). Ordered for
	// deterministic emission.
	matchExprs []protocol.MatchExpr

	now func() time.Time // injectable clock (tests)
}

var _ negotiator.Cycle = (*Cycle)(nil)

// New builds a Cycle over the four collaborator interfaces. The matchmaker is
// constructed internally from the rank-expression passthrough (serial when
// CompatMode).
func New(src negotiator.AdSource, acct negotiator.Accountant, sf negotiator.SessionFactory, cfg Config) (*Cycle, error) {
	if src == nil || acct == nil || sf == nil {
		return nil, fmt.Errorf("cycle: nil AdSource, Accountant, or SessionFactory")
	}
	cfg = cfg.withDefaults()
	mm, err := matchmaker.New(matchmaker.Config{
		PreJobRank:             cfg.PreJobRank,
		PostJobRank:            cfg.PostJobRank,
		Serial:                 cfg.CompatMode,
		DisableSlotWeights:     cfg.DisableSlotWeights,
		ConsiderPreemption:     cfg.ConsiderPreemption,
		PreemptionRequirements: cfg.PreemptionRequirements,
		PreemptionRank:         cfg.PreemptionRank,
	})
	if err != nil {
		return nil, fmt.Errorf("cycle: %w", err)
	}
	var jobConstraint *vm.Query
	if cfg.JobConstraint != "" {
		jobConstraint, err = vm.Parse(cfg.JobConstraint)
		if err != nil {
			return nil, fmt.Errorf("cycle: NEGOTIATOR_JOB_CONSTRAINT %q: %w", cfg.JobConstraint, err)
		}
	}
	return &Cycle{
		src:           src,
		acct:          acct,
		sf:            sf,
		mm:            mm,
		cfg:           cfg,
		jobConstraint: jobConstraint,
		matchExprs:    cfg.MatchExprs,
		now:           time.Now,
	}, nil
}

// runState is the per-cycle mutable state shared by the spin loops.
type runState struct {
	cycleStart time.Time
	view       *matchmaker.SlotView
	sigAttrs   string

	minSlotWeight  float64
	untrimmedTotal float64 // untrimmedSlotWeightTotal

	stats *negotiator.CycleStats

	// tr is the cycle's trace state; nil when the cycle is not traced.
	tr *cycleTrace

	// subs maps submitter ads to their cycle-lived state (sessions, budgets),
	// shared between the floor round and the main round.
	subs map[*classad.ClassAd]*subState

	// idleCounted dedups the NumIdleJobs stat by submitter name under
	// USE_GLOBAL_JOB_PRIOS: fanOutJobPrios yields one subState per job priority,
	// all carrying the same IdleJobs, and the C++ counts a submitter's idle jobs
	// once (matchmaker.cpp:2772-2774). Unused (nil) when the knob is off.
	idleCounted map[string]struct{}

	// limits is the per-cycle concurrency-limit usage view the matchmaker gate
	// reads and the commit path increments (roadmap #3).
	limits *concurrencyTracker

	// workers are the fast-mode I/O workers, one per schedd address (see
	// ioWorker). Spine-owned.
	workers map[string]*subWorker

	// Group context (nil tree = flat pool).
	tree        *negotiator.GroupNode
	nameMap     map[string]*negotiator.GroupNode
	autoregroup bool
}

// Run executes one negotiation cycle (design doc 4.1), as a negotiator.cycle span
// when tracing is on (see trace.go).
func (c *Cycle) Run(ctx context.Context) (*negotiator.CycleStats, error) {
	ctx, span, tr := startCycle(ctx, c.cfg)
	stats, err := c.run(ctx, tr)
	tr.finish(span, stats, err)
	return stats, err
}

func (c *Cycle) run(ctx context.Context, tr *cycleTrace) (*negotiator.CycleStats, error) {
	start := c.now()
	cpuStart := processCPUTime()
	stats := newStats(start)

	// Enforce the whole-cycle time budget through the context so even a
	// wedged peer cannot extend the cycle past MaxTimePerCycle.
	ctx, cancel := context.WithDeadline(ctx, start.Add(c.cfg.MaxTimePerCycle))
	defer cancel()

	// ---- Phase 1: obtain ads.
	sctx, span := tr.startPhase(ctx, SpanSnapshot)
	snap, err := c.src.Snapshot(sctx)
	tr.endSnapshot(span, snap, err)
	if err != nil {
		return stats, fmt.Errorf("cycle: snapshot: %w", err)
	}
	stats.Phase1Duration = c.now().Sub(start)
	stats.TotalSlots = len(snap.Slots)
	stats.Submitters = len(snap.Submitters)

	// ---- Phase 2: accounting.
	p2 := c.now()
	_, span = tr.startPhase(ctx, SpanUpdatePriorities)
	c.acct.UpdatePriorities(p2)
	span.End()
	_, span = tr.startPhase(ctx, SpanCheckMatches)
	c.acct.CheckMatches(snap.Slots, p2)
	tr.endCount(span, tracing.AttrNegSlots, len(snap.Slots))

	// Significant attributes (compute_significant_attrs, matchmaker.cpp:1994).
	_, span = tr.startPhase(ctx, SpanSignificantAttrs)
	sig := computeSignificantAttrs(snap.Slots, sigAttrInputs{
		Policy:         []string{c.cfg.PreemptionRequirements, c.cfg.PreemptionRank, c.cfg.PreJobRank, c.cfg.PostJobRank},
		JobConstraint:  c.cfg.JobConstraint,
		StartdJobAttrs: c.cfg.StartdJobAttrs,
	})
	tr.endSignificantAttrs(span, sig)
	stats.Phase2Duration = c.now().Sub(p2)

	// Pool sizes over the UNTRIMMED slot set (matchmaker.cpp:1978-2016).
	untrimmedTotal, minSlotWeight := c.sumSlotWeights(snap.Slots)
	weightedPoolsize := untrimmedTotal
	if c.cfg.DisableSlotWeights {
		weightedPoolsize = float64(len(snap.Slots))
	}
	effectivePoolsize := countEffectiveSlots(snap.Slots)

	// Trim (trimStartdAds_PreemptionLogic, matchmaker.cpp:2941-3010). Preemption
	// off: claimed/preempting non-pslot ads leave the candidate set. Preemption
	// on (with early preemption off, as here): keep claimed slots as preemption
	// candidates but drop ads still in retirement. Then drop claimed slots that
	// do not want matching (trimStartdAds_UnmatchableClaimedLogic).
	trimmed := trimSlots(snap.Slots, c.cfg.ConsiderPreemption)
	trimmed = trimUnmatchableClaimed(trimmed, c.cfg.MatchWorkingCMSlots)
	stats.TrimmedSlots = len(snap.Slots) - len(trimmed)
	stats.CandidateSlots = len(trimmed)

	// addRemoteUserPrios: stamp RemoteUserPrio and friends on the (trimmed) slot
	// ads so PREEMPTION_* expressions can reference them during matchmaking
	// (matchmaker.cpp:2046-2048, addRemoteUserPrios :5686). Only meaningful when
	// preemption is on and claimed slots survive the trim.
	if c.cfg.ConsiderPreemption {
		for _, s := range trimmed {
			c.addRemoteUserPrios(s)
		}
	}

	// USE_GLOBAL_JOB_PRIOS: fan each submitter out into one ad per job priority
	// (globaljobprio.go) before accounting and wrapping see it, so every downstream
	// pass negotiates the fanned-out rounds. Off, submitters is snap.Submitters
	// unchanged. Never mutate snap itself -- the source may cache/reuse it.
	submitters := snap.Submitters
	if c.cfg.WantGlobalJobPrio {
		submitters = fanOutJobPrios(submitters)
	}

	trimSnap := &negotiator.PoolSnapshot{
		Slots:      trimmed,
		Submitters: submitters,
		ClaimIDs:   snap.ClaimIDs,
		Taken:      snap.Taken,
	}

	st := &runState{
		cycleStart:     start,
		view:           matchmaker.NewSlotView(trimSnap),
		sigAttrs:       sig,
		minSlotWeight:  minSlotWeight,
		untrimmedTotal: untrimmedTotal,
		stats:          stats,
		subs:           make(map[*classad.ClassAd]*subState, len(submitters)),
		limits:         c.newConcurrencyTracker(),
		tr:             tr,
	}
	if c.cfg.WantGlobalJobPrio {
		st.idleCounted = make(map[string]struct{}, len(submitters))
	}
	defer c.drainWorkers(st)

	// ---- Dispatch: flat vs HGQ (matchmaker.cpp:2052-2123).
	tree, _, err := accountant.BuildGroupTree(c.cfg.Group)
	if err != nil {
		return stats, fmt.Errorf("cycle: group tree: %w", err)
	}
	groups := accountant.BreadthFirst(tree)
	tr.setGroups(groups)

	subs := c.wrapSubmitters(st, submitters)

	if len(groups) <= 1 {
		// Traditional flat pool: optional floor round, then the full round.
		if below := c.belowFloor(subs); len(below) > 0 {
			if _, err := c.negotiateWithGroup(ctx, st, roundInfo{isFloor: true, quota: math.Inf(1)}, below); err != nil {
				return stats, err
			}
		}
		if _, err := c.negotiateWithGroup(ctx, st, roundInfo{quota: math.Inf(1)}, subs); err != nil {
			return stats, err
		}
	} else {
		st.tree = tree
		st.nameMap = accountant.BuildNameMap(tree)
		st.autoregroup = tree.Autoregroup

		totalQuota := weightedPoolsize
		if c.cfg.DisableSlotWeights {
			totalQuota = float64(effectivePoolsize)
		}
		usage := c.acct.GetWeightedResourcesUsed
		_, span = tr.startPhase(ctx, SpanGroupQuota)
		accountant.PrepareForMatchmaking(tree, submitters, totalQuota, c.cfg.Group, usage)
		tr.endGroupQuota(span, len(submitters), totalQuota)

		gctx, gspan := tr.startGroups(ctx)
		cb := func(g *negotiator.GroupNode, allocation float64) error {
			if tr == nil {
				return c.negotiateGroup(ctx, st, tree, g, allocation)
			}
			began := time.Now()
			err := c.negotiateGroup(gctx, st, tree, g, allocation)
			tr.groupRound(time.Since(began))
			return err
		}
		// Persist per-group rr_time across cycles when the accountant supports
		// it (the concrete accountant does; a wrapping test stub may not).
		rrt, _ := c.acct.(accountant.RRTimeStore)
		err := accountant.NegotiateAllGroups(tree, totalQuota, c.cfg.Group, usage, rrt, cb)
		tr.endGroups(gspan, err)
		if err != nil {
			return stats, err
		}
	}

	// Flush async deliveries before publishing/stat-finalizing so the second
	// cycle's warm reuse (and the caller's view of the stats) is consistent.
	c.drainWorkers(st)

	// ---- Publish accounting ads.
	if !c.cfg.DisableAccountingAds {
		ads := c.acct.AccountingAds(c.cfg.NegotiatorName, c.now())
		pctx, span := tr.startPhase(ctx, SpanPublish)
		err := c.src.PublishAccountingAds(pctx, ads)
		tr.endPublish(span, len(ads), err)
		if err != nil && ctx.Err() == nil {
			return stats, fmt.Errorf("cycle: publishing accounting ads: %w", err)
		}
	}

	// Distinct-entity counts over the submitters actually wrapped for
	// negotiation (C++ active_submitters / active_schedds .size()).
	names := make(map[string]struct{}, len(st.subs))
	schedds := make(map[string]struct{}, len(st.subs))
	for _, sub := range st.subs {
		names[sub.name] = struct{}{}
		if sub.scheddName != "" {
			schedds[sub.scheddName] = struct{}{}
		}
	}
	stats.ActiveSubmitters = len(names)
	stats.NumSchedulers = len(schedds)

	stats.End = c.now()
	stats.CpuTime = processCPUTime() - cpuStart
	return stats, nil
}

// negotiateGroup negotiates one group's allocation for NegotiateAllGroups: a floor
// round for its submitters below their floors, then the group's pie.
//
// g.Submitters is the group's list for the whole cycle, as the C++ group
// callback in negotiationTime passes *(g->submitterAds) by reference: the pie
// round replaces it with the submitters it left in the list, so later
// round-robin passes and allocation rounds negotiate only with those, and
// NegotiateAllGroups skips a group whose list is empty (as
// hgq_negotiate_with_all_groups does). The floor round works on its own copy
// (findBelowFloorSubmitters) and leaves the list alone.
func (c *Cycle) negotiateGroup(ctx context.Context, st *runState, tree, g *negotiator.GroupNode, allocation float64) error {
	gsubs := c.wrapSubmitters(st, g.Submitters)
	// Autoregroup: the root negotiates with no group accounting name
	// (matchmaker.cpp:2084-2086).
	name := g.Name
	autoregroupRoot := false
	if st.autoregroup && g == tree {
		name = ""
		autoregroupRoot = true
	}
	ri := roundInfo{
		name:            name,
		node:            g,
		quota:           allocation,
		autoregroupRoot: autoregroupRoot,
	}
	if below := c.belowFloor(gsubs); len(below) > 0 {
		fri := ri
		fri.isFloor = true
		if _, err := c.negotiateWithGroup(ctx, st, fri, below); err != nil {
			return err
		}
	}
	left, err := c.negotiateWithGroup(ctx, st, ri, gsubs)
	ads := make([]*classad.ClassAd, len(left))
	for i, sub := range left {
		ads[i] = sub.ad
	}
	g.Submitters = ads
	return err
}

// wrapSubmitters returns the cycle-lived subState wrappers for ads, creating
// them on first sight (shared across floor/main rounds and HGQ callbacks).
// Ads missing Name/ScheddName/ScheddIpAddr are dropped, as in the C++
// per-submitter loop (matchmaker.cpp:2590-2599).
func (c *Cycle) wrapSubmitters(st *runState, ads []*classad.ClassAd) []*subState {
	out := make([]*subState, 0, len(ads))
	for _, ad := range ads {
		if sub, ok := st.subs[ad]; ok {
			out = append(out, sub)
			continue
		}
		name, ok1 := ad.EvaluateAttrString("Name")
		scheddName, ok2 := ad.EvaluateAttrString("ScheddName")
		scheddAddr, ok3 := ad.EvaluateAttrString("ScheddIpAddr")
		if !ok1 || !ok2 || !ok3 || name == "" || scheddAddr == "" {
			continue
		}
		sub := &subState{
			ad:         ad,
			name:       name,
			scheddName: scheddName,
			scheddAddr: scheddAddr,
			origIdx:    len(st.subs),
		}
		sub.tag, _ = ad.EvaluateAttrString("SubmitterTag")
		if v, ok := ad.EvaluateAttrInt("IdleJobs"); ok && v > 0 {
			sub.idleJobs = int(v)
		}
		// NumIdleJobs is counted once per submitter. Off, that is one ad per name
		// so the plain accumulation is exact; under USE_GLOBAL_JOB_PRIOS a
		// submitter is fanned out into many same-name subStates, so dedup by name
		// (matchmaker.cpp:2772-2774) instead of counting each fanned-out round.
		if st.idleCounted == nil {
			st.stats.IdleJobs += sub.idleJobs
		} else if _, counted := st.idleCounted[name]; !counted {
			st.idleCounted[name] = struct{}{}
			st.stats.IdleJobs += sub.idleJobs
		}
		sub.lastHeard, _ = ad.EvaluateAttrInt("LastHeardFrom")
		if c.cfg.WantGlobalJobPrio {
			// The fanned-out round's single JobPrio seeds its consolidation band;
			// a submitter ad without a JobPrioArray is negotiated once, unranged.
			jp, _ := ad.EvaluateAttrInt(attrJobPrio)
			sub.jobPrio = int(jp)
			sub.jobPrioMin = int(jp)
			sub.jobPrioMax = int(jp)
			_, sub.hasJobPrioArray = ad.Lookup(attrJobPrioArray)
		}
		st.subs[ad] = sub
		out = append(out, sub)
	}
	return out
}

// belowFloor selects the submitters with a configured floor they are below
// (findBelowFloorSubmitters, matchmaker.cpp:5778-5793).
func (c *Cycle) belowFloor(subs []*subState) []*subState {
	var out []*subState
	for _, sub := range subs {
		floor := c.acct.GetFloor(sub.name)
		usage := c.acct.GetWeightedResourcesUsed(sub.name)
		if floor > 0 && usage < floor {
			out = append(out, sub)
		}
	}
	return out
}

// drainWorkers stops every per-schedd I/O worker and waits for the queued I/O
// to finish.
func (c *Cycle) drainWorkers(st *runState) {
	st.stopWorkers()
}

// slotWeightOf mirrors Accountant::GetSlotWeight (Accountant.cpp:2082) with
// the matchmaker's Cpus fallback for ads that missed the AdSource fixup: the
// SlotWeight expression when it evaluates to a non-negative number, else
// Cpus, else 1.0. With slot weights disabled every slot costs 1.0.
func (c *Cycle) slotWeightOf(slot *classad.ClassAd) float64 {
	if c.cfg.DisableSlotWeights {
		return 1.0
	}
	if f, ok := evalNumber(slot, "SlotWeight"); ok && f >= 0 {
		return f
	}
	if f, ok := evalNumber(slot, "Cpus"); ok && f >= 0 {
		return f
	}
	return 1.0
}

// sumSlotWeights is the C++ sumSlotWeights (matchmaker.cpp:3062): the total
// and minimum slot weight over the (untrimmed) slot set.
func (c *Cycle) sumSlotWeights(slots []*classad.ClassAd) (total, min float64) {
	for _, s := range slots {
		w := c.slotWeightOf(s)
		total += w
		if min == 0 || w < min {
			min = w
		}
	}
	return total, min
}

// countEffectiveSlots is count_effective_slots (matchmaker.cpp:1821): a
// partitionable slot counts as its Cpus, everything else as 1.
func countEffectiveSlots(slots []*classad.ClassAd) int {
	sum := 0
	for _, s := range slots {
		if b, ok := s.EvaluateAttrBool("PartitionableSlot"); ok && b {
			if cpus, ok := s.EvaluateAttrInt("Cpus"); ok && cpus > 0 {
				sum += int(cpus)
				continue
			}
		}
		sum++
	}
	return sum
}

// trimSlots ports trimStartdAds_PreemptionLogic (matchmaker.cpp:2941-3010).
//
// With considerPreemption=false (ConsiderPreemption off): drop Claimed/Preempting
// non-partitionable slots -- they cannot be matched without preemption. Claimed
// pslots stay (they still accept jobs).
//
// With considerPreemption=true (and early preemption off, which is the only mode
// this port supports): keep claimed slots as preemption candidates, but drop ads
// still draining (RetirementTimeRemaining > 0), matching the C++
// ConsiderEarlyPreemption=false branch (matchmaker.cpp:2950-2976).
func trimSlots(slots []*classad.ClassAd, considerPreemption bool) []*classad.ClassAd {
	out := make([]*classad.ClassAd, 0, len(slots))
	for _, s := range slots {
		if considerPreemption {
			if rt, ok := s.EvaluateAttrInt("RetirementTimeRemaining"); ok && rt > 0 {
				continue
			}
			out = append(out, s)
			continue
		}
		state, _ := s.EvaluateAttrString("State")
		if state == "Claimed" || state == "Preempting" {
			if pslot, ok := s.EvaluateAttrBool("PartitionableSlot"); !ok || !pslot {
				continue
			}
		}
		out = append(out, s)
	}
	return out
}

// trimUnmatchableClaimed ports trimStartdAds_UnmatchableClaimedLogic: it drops
// Claimed slots whose ad has WantMatching = false (a slot holding an OCU claim,
// which only the holding schedd uses), and Claimed partitionable slots with
// WorkingCM set unless matchWorkingCM (MATCH_WORKING_CM_SLOTS). It filters
// slots in place.
func trimUnmatchableClaimed(slots []*classad.ClassAd, matchWorkingCM bool) []*classad.ClassAd {
	out := slots[:0]
	for _, s := range slots {
		if state, _ := s.EvaluateAttrString("State"); state == "Claimed" {
			if want, ok := s.EvaluateAttrBool("WantMatching"); ok && !want {
				continue
			}
			if !matchWorkingCM {
				if pslot, ok := s.EvaluateAttrBool("PartitionableSlot"); ok && pslot {
					if cm, _ := s.EvaluateAttrString("WorkingCM"); cm != "" {
						continue
					}
				}
			}
		}
		out = append(out, s)
	}
	return out
}

// addRemoteUserPrios stamps the preemption-context attributes the C++
// addRemoteUserPrios (matchmaker.cpp:5686-5730) inserts on each slot ad, so the
// PREEMPTION_* expressions can reference them (MY.RemoteUserPrio, etc.). The ad
// is a fresh snapshot copy, mutated in place.
//
// Faithful subset: RemoteUserPrio, RemoteUserFloor, RemoteUserResourcesInUse,
// and CurrentRank <- PreemptingRank. The C++ writes RemoteUserResourcesInUse as
// a lazy ResourcesInUseByUser(user) call and adds RemoteGroup* usage attrs for
// grouped users; the Go port has no such classad function, so it stamps the
// already-computed weighted usage as a literal (the default PREEMPTION_*
// expressions reference RemoteUserPrio / SubmitterUserPrio, not the group
// usage). The per-slot cross-slot loop (NEGOTIATOR_CROSS_SLOT_PRIOS, default
// off) is not ported.
func (c *Cycle) addRemoteUserPrios(ad *classad.ClassAd) {
	remoteUser := remoteUserOf(ad)
	if remoteUser != "" {
		ad.InsertAttrFloat("RemoteUserPrio", c.acct.GetPriority(remoteUser))
		ad.InsertAttrFloat("RemoteUserFloor", c.acct.GetFloor(remoteUser))
		ad.InsertAttrFloat("RemoteUserResourcesInUse", c.acct.GetWeightedResourcesUsed(remoteUser))
	}
	// A pending preempting claim already outranks the running job, so any new
	// preemption must beat the preempting rank (matchmaker.cpp:5719-5724).
	if pr, ok := evalNumber(ad, "PreemptingRank"); ok {
		ad.InsertAttrFloat("CurrentRank", pr)
	}
}

// remoteUserOf returns the accounting principal to preempt on a slot ad, using
// the C++ precedence (matchmaker.cpp:5700-5703): PreemptingAccountingGroup,
// PreemptingUser, AccountingGroup, RemoteUser. "" means unclaimed.
func remoteUserOf(ad *classad.ClassAd) string {
	for _, attr := range []string{
		"PreemptingAccountingGroup",
		"PreemptingUser",
		"AccountingGroup",
		"RemoteUser",
	} {
		if v, ok := ad.EvaluateAttrString(attr); ok && v != "" {
			return v
		}
	}
	return ""
}

// evalNumber evaluates attr to a float64, accepting integers and reals.
func evalNumber(ad *classad.ClassAd, attr string) (float64, bool) {
	v := ad.EvaluateAttr(attr)
	if v.IsReal() {
		f, err := v.RealValue()
		return f, err == nil
	}
	if v.IsInteger() {
		i, err := v.IntValue()
		return float64(i), err == nil
	}
	return 0, false
}
