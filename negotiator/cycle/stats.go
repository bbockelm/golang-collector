package cycle

import (
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/PelicanPlatform/classad/ast"
	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/parser"

	"github.com/bbockelm/golang-collector/negotiator"
)

// newStats initializes a CycleStats for a cycle starting now.
func newStats(now time.Time) *negotiator.CycleStats {
	return &negotiator.CycleStats{Start: now}
}

// alwaysSignificant is the attribute set every AutoClusterAttrs header
// includes, matching the schedd-side minimal set golang-ap folds into the RRL
// projection regardless (golang-ap internal/negotiate/negotiate.go
// alwaysSignificant): the C++ MinimalSigAttrs (Requirements, Rank,
// ConcurrencyLimits) plus the Request* resource asks.
var alwaysSignificant = []string{
	"Requirements", "Rank", "ConcurrencyLimits",
	"RequestCpus", "RequestMemory", "RequestDisk",
}

// bannedSignificant reproduces the C++ compute_significant_attrs ban list
// (matchmaker.cpp:1728-1757): attributes that are always erased from the
// external-reference union (volatile, per-negotiation, or known startd attrs
// that give false positives). Lower-cased for case-insensitive matching.
var bannedSignificant = map[string]bool{}

func init() {
	for _, a := range []string{
		"CurrentTime", "LastHeardFrom",
		"RemoteUser", "RemoteOwner", "RemoteUserFloor", "RemoteUserPrio",
		"RemoteUserResourcesInUse", "RemoteGroupResourcesInUse",
		"SubmittorPrio", "SubmitterUserPrio", "SubmitterUserResourcesInUse",
		"SubmitterGroupResourcesInUse",
		"TotalJobRunTime", "MachineLastMatchTime", "JobCurrentStartDate",
		"JobState",
		"Mips", "Kflops", "SlotID", "DSlotId", "PartitionableSlot",
		"DynamicSlot", "Offline",
	} {
		bannedSignificant[strings.ToLower(a)] = true
	}
}

// sigAttrInputs are the negotiator-side expressions and knobs that feed
// computeSignificantAttrs besides the slot ads themselves.
type sigAttrInputs struct {
	// Policy holds PREEMPTION_REQUIREMENTS, PREEMPTION_RANK,
	// NEGOTIATOR_PRE_JOB_RANK and NEGOTIATOR_POST_JOB_RANK. Each is evaluated
	// with MY = a sample slot ad and TARGET = the job.
	Policy []string
	// JobConstraint is NEGOTIATOR_JOB_CONSTRAINT, evaluated against the job
	// alone: every reference in it is a job attribute.
	JobConstraint string
	// StartdJobAttrs is the union of STARTD_JOB_ATTRS, STARTD_JOB_EXPRS and
	// SYSTEM_STARTD_JOB_ATTRS: job attributes a startd copies into its slot ad,
	// so a policy expression's unscoped reference to one is a slot attribute.
	StartdJobAttrs []string
}

// computeSignificantAttrs derives the AutoClusterAttrs string sent in every
// NEGOTIATE header, following compute_significant_attrs
// (matchmaker.cpp:1652-1786):
//
//   - the external (job-side) references of every non-list attribute of every
//     slot ad;
//   - the references of the policy expressions, resolved against a sample
//     slot ad in which each StartdJobAttrs name is defined;
//   - the references of the job constraint, resolved against an empty ad;
//   - the always-significant set;
//
// minus the C++ ban list and the Slot<N>_ cross-slot attributes. A reference
// to an attribute the slot ad defines is followed into that attribute's
// expression, as classad GetExternalReferences does, so a job attribute used
// in START (which Requirements references) is significant.
//
// The result is sorted and comma-joined so identical pools always produce an
// identical header (the C++ set iteration is sorted too).
func computeSignificantAttrs(slots []*classad.ClassAd, in sigAttrInputs) string {
	set := scanSlotRefs(slots)

	if len(slots) > 0 {
		defined := make(map[string]bool, len(in.StartdJobAttrs))
		for _, a := range in.StartdJobAttrs {
			defined[strings.ToLower(a)] = true
		}
		w := newRefWalker(slots[0], defined, set.add)
		for _, s := range in.Policy {
			w.walkText(s)
		}
	}
	newRefWalker(nil, nil, set.add).walkText(in.JobConstraint)

	for _, a := range alwaysSignificant {
		set.add(a)
	}

	out := make([]string, 0, len(set.seen))
	for _, spelling := range set.seen {
		out = append(out, spelling)
	}
	sort.Strings(out)
	return strings.Join(out, ",")
}

// sigSlotsPerWorker is the smallest slot range worth a goroutine in
// scanSlotRefs.
const sigSlotsPerWorker = 2048

// scanSlotRefs collects the external references of every non-list attribute
// of every slot ad. Large pools are split into contiguous ranges scanned in
// parallel; merging the ranges in order keeps each attribute's first-seen
// spelling, so the result is identical to a serial scan.
func scanSlotRefs(slots []*classad.ClassAd) *refSet {
	workers := min(runtime.GOMAXPROCS(0), len(slots)/sigSlotsPerWorker)
	if workers <= 1 {
		set := newRefSet()
		scanSlotRange(slots, set)
		return set
	}
	parts := make([]*refSet, workers)
	var wg sync.WaitGroup
	for i := range parts {
		lo, hi := i*len(slots)/workers, (i+1)*len(slots)/workers
		parts[i] = newRefSet()
		wg.Add(1)
		go func(part *refSet) {
			defer wg.Done()
			scanSlotRange(slots[lo:hi], part)
		}(parts[i])
	}
	wg.Wait()
	set := parts[0]
	for _, part := range parts[1:] {
		for lc, spelling := range part.seen {
			if _, ok := set.seen[lc]; !ok {
				set.seen[lc] = spelling
			}
		}
	}
	return set
}

func scanSlotRange(slots []*classad.ClassAd, set *refSet) {
	w := newRefWalker(nil, nil, set.add)
	for _, slot := range slots {
		ad := slot.AST()
		if ad == nil {
			continue
		}
		w.reset(slot, nil)
		for _, a := range ad.Attributes {
			switch a.Value.(type) {
			case *ast.IntegerLiteral, *ast.RealLiteral, *ast.StringLiteral,
				*ast.BooleanLiteral, *ast.UndefinedLiteral, *ast.ErrorLiteral:
				// No references.
			case *ast.ListLiteral:
				// Skipped at the top level so Child* and AvailableGPUs do not
				// pollute the set (matchmaker.cpp:1676-1680).
			default:
				w.walk(a.Value)
			}
		}
	}
}

// refSet is the significant-attribute set under construction: lower-cased
// name -> first-seen spelling, with the C++ bans applied on insert.
type refSet struct {
	seen  map[string]string
	tried map[string]bool // spellings already handled, to skip ToLower
}

func newRefSet() *refSet {
	return &refSet{seen: map[string]string{}, tried: map[string]bool{}}
}

func (s *refSet) add(ref string) {
	if ref == "" || s.tried[ref] {
		return
	}
	s.tried[ref] = true
	lc := strings.ToLower(ref)
	if bannedSignificant[lc] {
		return
	}
	// REMOVE_SIGNIFICANT_ATTRIBUTES_REGEX default "^Slot[0-9]*_": ban the
	// cross-slot Slot<N>_ attribute family.
	if isSlotPrefixed(lc) {
		return
	}
	if _, ok := s.seen[lc]; !ok {
		s.seen[lc] = ref
	}
}

// refWalker reports the external references of expressions evaluated with
// MY = ad (nil for an empty ad), the rule of classad _GetExternalReferences
// (classad.cpp, EVAL_OK and EVAL_UNDEF cases): TARGET.x is always external,
// and an unscoped, MY. or root-scoped reference is external when the ad does
// not define it.
//
// C++ also follows a reference to a defined attribute into its expression.
// computeSignificantAttrs walks every non-list attribute of every slot ad (and
// the policy expressions use slots[0]), so following a defined non-list
// attribute cannot add a reference; only list-valued attributes, which the
// top-level scan skips, are followed here.
type refWalker struct {
	ad *classad.ClassAd
	// defined holds lower-cased names treated as defined by a literal, the way
	// C++ assigns STARTD_JOB_ATTRS into the sample ad.
	defined map[string]bool
	// expanded holds lower-cased list attributes already walked; it also
	// breaks reference cycles.
	expanded map[string]bool
	add      func(string)
}

func newRefWalker(ad *classad.ClassAd, defined map[string]bool, add func(string)) *refWalker {
	return &refWalker{ad: ad, defined: defined, expanded: map[string]bool{}, add: add}
}

// reset points the walker at another ad, reusing its storage.
func (w *refWalker) reset(ad *classad.ClassAd, defined map[string]bool) {
	w.ad, w.defined = ad, defined
	clear(w.expanded)
}

func (w *refWalker) walkText(text string) {
	if strings.TrimSpace(text) == "" {
		return
	}
	expr, err := parser.ParseExpr(text)
	if err != nil {
		return
	}
	w.walk(expr)
}

// resolve handles a reference to an attribute relative to MY. norm is the
// lower-cased name.
func (w *refWalker) resolve(name, norm string) {
	if w.defined[norm] {
		return
	}
	if w.ad == nil {
		w.add(name)
		return
	}
	expr, ok := w.ad.Lookup(norm)
	if !ok {
		w.add(name)
		return
	}
	if list, isList := expr.AST().(*ast.ListLiteral); isList && !w.expanded[norm] {
		w.expanded[norm] = true
		w.walk(list)
	}
}

func (w *refWalker) walk(e ast.Expr) {
	switch v := e.(type) {
	case *ast.AttributeReference:
		switch v.Scope {
		case ast.TargetScope:
			w.add(v.Name)
		case ast.NoScope, ast.MyScope, ast.RootScope:
			norm := v.NormalizedName()
			if norm == "" {
				norm = strings.ToLower(v.Name)
			}
			w.resolve(v.Name, norm)
		}
	case *ast.ParenExpr:
		w.walk(v.Inner)
	case *ast.BinaryOp:
		w.walk(v.Left)
		w.walk(v.Right)
	case *ast.UnaryOp:
		w.walk(v.Expr)
	case *ast.ConditionalExpr:
		w.walk(v.Condition)
		w.walk(v.TrueExpr)
		w.walk(v.FalseExpr)
	case *ast.ElvisExpr:
		w.walk(v.Left)
		w.walk(v.Right)
	case *ast.FunctionCall:
		for _, a := range v.Args {
			w.walk(a)
		}
	case *ast.ListLiteral:
		for _, el := range v.Elements {
			w.walk(el)
		}
	case *ast.SelectExpr:
		w.walk(v.Record)
	case *ast.SubscriptExpr:
		w.walk(v.Container)
		w.walk(v.Index)
	}
}

// isSlotPrefixed reports whether a lower-cased attribute matches ^slot[0-9]*_.
func isSlotPrefixed(lc string) bool {
	if !strings.HasPrefix(lc, "slot") {
		return false
	}
	rest := lc[4:]
	i := 0
	for i < len(rest) && rest[i] >= '0' && rest[i] <= '9' {
		i++
	}
	return i < len(rest) && rest[i] == '_'
}
