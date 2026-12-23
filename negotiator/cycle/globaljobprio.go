package cycle

import (
	"math"
	"strings"

	"github.com/PelicanPlatform/classad/classad"
)

// USE_GLOBAL_JOB_PRIOS (matchmaker.cpp:817, gt#3218). A schedd running with the
// knob set advertises ATTR_JOB_PRIO_ARRAY -- the distinct job priorities it has
// idle jobs at, high-to-low -- on its submitter ad. The negotiator fans that one
// submitter ad out into one negotiation round per priority (fanOutJobPrios), each
// round carrying a single ATTR_JOB_PRIO; the submitter sort then uses job priority
// as a secondary key (sortSubmitters) so a high-priority round of one submitter
// negotiates before a low-priority round of another submitter at the same user
// priority. After the sort, adjacent rounds for the same (name, schedd) that did
// not interleave with another submitter are consolidated back into a single round
// spanning [JOBPRIO_MIN, JOBPRIO_MAX] (consolidateJobPrios) so the schedd is not
// re-contacted redundantly. The whole path is gated on Config.WantGlobalJobPrio;
// off, the submitter set is untouched.
const (
	attrJobPrio      = "JobPrio"
	attrJobPrioArray = "JobPrioArray"
)

// fanOutJobPrios expands each submitter ad into one ad per distinct job priority
// in its ATTR_JOB_PRIO_ARRAY (matchmaker.cpp:3455-3472). A submitter with no
// array (a schedd that does not, or cannot, play the game) yields a single ad
// stamped with the worst possible priority -- INT_MIN, as in the C++ -- which
// keeps it present but unranked by the secondary key and, lacking a JobPrioArray,
// excluded from consolidation and the JOBPRIO_MIN/MAX header. Input order is
// preserved (StringTokenIterator walks the array left to right); the returned ads
// are shallow copies sharing the original's immutable attribute expressions.
func fanOutJobPrios(ads []*classad.ClassAd) []*classad.ClassAd {
	out := make([]*classad.ClassAd, 0, len(ads))
	for _, ad := range ads {
		arr, present := ad.EvaluateAttrString(attrJobPrioArray)
		if !present {
			// Array absent: a single round at the worst priority (INT_MIN), so
			// the schedd still negotiates (matchmaker.cpp:3459-3463).
			cp := copyAd(ad)
			cp.InsertAttr(attrJobPrio, math.MinInt32)
			out = append(out, cp)
			continue
		}
		// Array present: one round per token, high-to-low as the schedd wrote it
		// (schedd.cpp:1268-1281). Empty tokens are skipped, matching the C++
		// StringTokenIterator, so a present-but-empty array yields no rounds and
		// drops the submitter -- exactly as the C++ does.
		for _, tok := range strings.Split(arr, ",") {
			tok = strings.TrimSpace(tok)
			if tok == "" {
				continue
			}
			cp := copyAd(ad)
			cp.InsertAttr(attrJobPrio, int64(atoiC(tok)))
			out = append(out, cp)
		}
	}
	return out
}

// atoiC mimics C atoi (the C++ fan-out parses each token with atoi): an optional
// leading sign and the leading run of digits, 0 when there are none. A malformed
// token thus becomes a JobPrio-0 round rather than being dropped, matching the
// C++ round set exactly.
func atoiC(s string) int {
	i, neg := 0, false
	if i < len(s) && (s[i] == '+' || s[i] == '-') {
		neg = s[i] == '-'
		i++
	}
	v := 0
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		v = v*10 + int(s[i]-'0')
		i++
	}
	if neg {
		return -v
	}
	return v
}

// consolidateJobPrios collapses each maximal run of adjacent subStates for the
// same (name, schedd address) in the already-sorted slice into a single round
// whose [jobPrioMin, jobPrioMax] spans the run, dropping the rest
// (consolidate_globaljobprio_submitter_ads, matchmaker.cpp:2353-2432). A run is
// adjacent only when no other submitter sorted between its rounds, so an
// interleaved high/low priority pattern survives as separate rounds while a
// contiguous block is merged. Submitters whose ad carried no JobPrioArray
// (hasJobPrioArray false) are never assigned a range and never consolidated. The
// input order is otherwise preserved; the survivor of each run keeps its sorted
// position. Each run's range starts over from its first round's own JobPrio, so a
// survivor whose run is shorter than in an earlier call (its other rounds already
// left the group's list) negotiates the narrower range, as in the C++.
func consolidateJobPrios(subs []*subState) []*subState {
	out := subs[:0:0]
	var prev *subState
	for _, sub := range subs {
		if !sub.hasJobPrioArray {
			out = append(out, sub)
			prev = nil
			continue
		}
		if prev != nil && prev.name == sub.name && prev.scheddAddr == sub.scheddAddr {
			// Extend the survivor's range by this round's JobPrio and drop it.
			if sub.jobPrio < prev.jobPrioMin {
				prev.jobPrioMin = sub.jobPrio
			}
			if sub.jobPrio > prev.jobPrioMax {
				prev.jobPrioMax = sub.jobPrio
			}
			continue
		}
		sub.jobPrioMin, sub.jobPrioMax = sub.jobPrio, sub.jobPrio
		out = append(out, sub)
		prev = sub
	}
	return out
}

// copyAd returns a new ClassAd carrying the same attributes as src. It is a
// shallow copy: the attribute expressions (immutable ASTs) are shared, so it is
// cheap, and a later InsertAttr on the copy replaces only the copy's map entry
// and never mutates src.
func copyAd(src *classad.ClassAd) *classad.ClassAd {
	dst := classad.New()
	for _, name := range src.GetAttributes() {
		if e, ok := src.Lookup(name); ok {
			dst.InsertExpr(name, e)
		}
	}
	return dst
}
