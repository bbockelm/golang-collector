package cycle

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/bbockelm/golang-collector/negotiator/negtest"
	"github.com/bbockelm/golang-collector/negotiator/protocol"
	"github.com/bbockelm/golang-collector/negotiator/source"
	"github.com/bbockelm/golang-collector/tracing"
	"github.com/bbockelm/golang-collector/tracing/cedarhook"
	"github.com/bbockelm/golang-collector/tracing/tracingtest"
)

// tracedFactory is a session factory whose NEGOTIATE handshakes carry the span on
// the context they open under, as the daemons configure it when tracing is on.
func tracedFactory() *protocol.Factory {
	sec := negtest.ClientSecurity()
	sec.TraceContext = cedarhook.OutgoingTraceContext
	return protocol.NewFactory(sec, protocol.WithNegotiatorName("negotiator@test"))
}

// spanTree indexes a recorder's ended spans by span id.
type spanTree struct {
	byID map[trace.SpanID]sdktrace.ReadOnlySpan
	all  []sdktrace.ReadOnlySpan
}

func treeOf(rec *tracetest.SpanRecorder) spanTree {
	t := spanTree{byID: map[trace.SpanID]sdktrace.ReadOnlySpan{}, all: rec.Ended()}
	for _, s := range t.all {
		t.byID[s.SpanContext().SpanID()] = s
	}
	return t
}

// parentName is the name of s's parent, or "" for a root.
func (t spanTree) parentName(s sdktrace.ReadOnlySpan) string {
	if !s.Parent().IsValid() {
		return ""
	}
	if p, ok := t.byID[s.Parent().SpanID()]; ok {
		return p.Name()
	}
	return "?"
}

func (t spanTree) named(name string) []sdktrace.ReadOnlySpan {
	var out []sdktrace.ReadOnlySpan
	for _, s := range t.all {
		if s.Name() == name {
			out = append(out, s)
		}
	}
	return out
}

// requireParents fails unless every span called name has a parent called parent.
func (t spanTree) requireParents(tb testing.TB, name, parent string) {
	tb.Helper()
	spans := t.named(name)
	if len(spans) == 0 {
		tb.Errorf("no %s span", name)
	}
	for _, s := range spans {
		if got := t.parentName(s); got != parent {
			tb.Errorf("%s's parent is %q, want %q", name, got, parent)
		}
	}
}

func attrKey(k string) attribute.Key { return attribute.Key(k) }

func intAttr(tb testing.TB, s sdktrace.ReadOnlySpan, key string) int64 {
	tb.Helper()
	v, ok := tracingtest.Attr(s, attrKey(key))
	if !ok {
		tb.Fatalf("span %s: attribute %s missing", s.Name(), key)
	}
	return v.AsInt64()
}

func strAttr(s sdktrace.ReadOnlySpan, key string) string {
	v, _ := tracingtest.Attr(s, attrKey(key))
	return v.AsString()
}

// TestCycleTraceTree runs a flat-pool cycle against two loopback schedds with
// tracing on, in both I/O modes, and checks the span tree, its counts, that each
// NEGOTIATE handshake carried its round's span to the schedd, and that no span
// names a submitter, a schedd, an address or a claim id.
func TestCycleTraceTree(t *testing.T) {
	for _, mode := range []struct {
		name       string
		compat     bool
		noPrefetch bool
	}{{"compat", true, false}, {"fast", false, false}, {"compat-no-prefetch", true, true}, {"fast-no-prefetch", false, true}} {
		t.Run(mode.name, func(t *testing.T) {
			ctx := testCtx(t)
			rec := tracingtest.Install(t)

			var ads []*classad.ClassAd
			for i := 1; i <= 10; i++ {
				name := fmt.Sprintf("slot%02d@ep", i)
				ads = append(ads, machineAd(t, name, 1), pvtAd(name, claimForSlot(name)))
			}
			// alice 7 and bob 2 of 10 slots by priority; bob's second group
			// asks for 4 cpus, which no slot has, so it is rejected.
			aliceSched := startSchedd(t, ctx, [][]negtest.Group{{
				group(t, 1, 100, 4, 1, ""),
				group(t, 2, 200, 4, 1, ""),
			}})
			bobSched := startSchedd(t, ctx, [][]negtest.Group{{
				group(t, 3, 300, 1, 4, ""),
				group(t, 4, 400, 4, 1, ""),
			}})
			ads = append(ads,
				submitterAd("alice@pool", "schedd_alice", aliceSched.Addr(), 8),
				submitterAd("bob@pool", "schedd_bob", bobSched.Addr(), 5),
			)
			acct := newAccountant(t)
			if err := acct.SetPriority("alice@pool", 1); err != nil {
				t.Fatal(err)
			}
			if err := acct.SetPriority("bob@pool", 3); err != nil {
				t.Fatal(err)
			}

			cf := newCountingFactory(tracedFactory())
			cfg := DefaultConfig()
			cfg.CompatMode = mode.compat
			cfg.DisablePrefetch = mode.noPrefetch
			cfg.ConsiderPreemption = false
			cfg.NegotiatorName = "negotiator@test"
			cyc, err := New(embeddedSource(t, seedStore(t, ads...)), acct, cf, cfg)
			if err != nil {
				t.Fatal(err)
			}
			stats, err := cyc.Run(ctx)
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
			waitSched(t, ctx, cf, aliceSched)
			waitSched(t, ctx, cf, bobSched)

			tree := treeOf(rec)
			roots := tree.named(SpanCycle)
			if len(roots) != 1 {
				t.Fatalf("%d cycle spans, want 1", len(roots))
			}
			root := roots[0]
			if root.Parent().IsValid() {
				t.Error("the cycle span has a parent")
			}
			// A submitter the spin skips gets no delivery round; its span still ends.
			if started, ended := len(rec.Started()), len(rec.Ended()); started != ended {
				t.Errorf("%d spans started, %d ended", started, ended)
			}
			wantMode := "fast"
			if mode.compat {
				wantMode = "compat"
			}
			tracingtest.AssertAttrs(t, root, map[string]any{
				"condor.negotiator.mode":                wantMode,
				"condor.negotiator.slots":               int64(10),
				"condor.negotiator.submitters":          int64(2),
				"condor.negotiator.submitters_active":   int64(2),
				"condor.negotiator.schedds":             int64(2),
				"condor.negotiator.matches":             int64(stats.Matches),
				"condor.negotiator.rejections":          int64(stats.Rejections),
				"condor.negotiator.requests_considered": int64(stats.JobsConsidered),
				"condor.negotiator.spins":               int64(stats.PieSpins),
				"condor.negotiator.groups":              int64(1),
				"condor.negotiator.spans_dropped":       int64(0),
			})
			if stats.Matches != 9 || stats.Rejections == 0 {
				t.Fatalf("stats: %d matches, %d rejections; want 9 and some", stats.Matches, stats.Rejections)
			}

			for _, s := range tree.all {
				if s.SpanContext().TraceID() != root.SpanContext().TraceID() {
					t.Errorf("span %s is in another trace", s.Name())
				}
			}
			tree.requireParents(t, SpanSnapshot, SpanCycle)
			tree.requireParents(t, source.SpanQuery, SpanSnapshot)
			tree.requireParents(t, SpanUpdatePriorities, SpanCycle)
			tree.requireParents(t, SpanCheckMatches, SpanCycle)
			tree.requireParents(t, SpanSignificantAttrs, SpanCycle)
			tree.requireParents(t, SpanRound, SpanCycle)
			tree.requireParents(t, SpanSpin, SpanRound)
			if mode.noPrefetch {
				if n := len(tree.named(SpanPrefetch)); n != 0 {
					t.Errorf("%d prefetch spans with prefetch off", n)
				}
			} else {
				tree.requireParents(t, SpanPrefetch, SpanSpin)
			}
			tree.requireParents(t, SpanNegotiate, SpanSpin)
			tree.requireParents(t, SpanPublish, SpanCycle)

			tables := map[string]bool{}
			for _, q := range tree.named(source.SpanQuery) {
				tables[strAttr(q, "condor.ad_type")] = true
			}
			for _, want := range []string{"Startd", "Submitter", "StartdPvt"} {
				if !tables[want] {
					t.Errorf("no snapshot query span for %s (have %v)", want, tables)
				}
			}
			snap := tree.named(SpanSnapshot)[0]
			tracingtest.AssertAttrs(t, snap, map[string]any{
				"condor.negotiator.slots":      int64(10),
				"condor.negotiator.submitters": int64(2),
				"condor.negotiator.claim_ids":  int64(10),
			})

			// The negotiate spans add up to the cycle, and each is one round
			// toward one submitter, told apart by index only.
			var matches, rejections, considered int64
			indexes := map[int64]bool{}
			for _, n := range tree.named(SpanNegotiate) {
				if n.SpanKind() != trace.SpanKindClient {
					t.Errorf("negotiate span kind %v, want client", n.SpanKind())
				}
				if strAttr(n, "condor.negotiator.result") == "" {
					t.Error("negotiate span without a result")
				}
				indexes[intAttr(t, n, "condor.negotiator.submitter_index")] = true
				if _, ok := tracingtest.Attr(n, attrKey("condor.negotiator.matches")); ok {
					matches += intAttr(t, n, "condor.negotiator.matches")
					rejections += intAttr(t, n, "condor.negotiator.rejections")
					considered += intAttr(t, n, "condor.negotiator.requests_considered")
				}
				if intAttr(t, n, "condor.negotiator.bytes_sent") <= 0 || intAttr(t, n, "condor.negotiator.bytes_received") <= 0 {
					t.Error("negotiate span without wire bytes")
				}
			}
			if matches != int64(stats.Matches) || rejections != int64(stats.Rejections) || considered != int64(stats.JobsConsidered) {
				t.Errorf("negotiate spans sum to %d matches, %d rejections, %d considered; cycle has %d, %d, %d",
					matches, rejections, considered, stats.Matches, stats.Rejections, stats.JobsConsidered)
			}
			if len(indexes) != 2 || !indexes[0] || !indexes[1] {
				t.Errorf("submitter indexes %v, want 0 and 1", indexes)
			}
			var spinMatches int64
			for _, s := range tree.named(SpanSpin) {
				spinMatches += intAttr(t, s, "condor.negotiator.matches")
			}
			if spinMatches != int64(stats.Matches) {
				t.Errorf("spin spans sum to %d matches, want %d", spinMatches, stats.Matches)
			}
			if got := intAttr(t, tree.named(SpanRound)[0], "condor.negotiator.matches"); got != int64(stats.Matches) {
				t.Errorf("round span: %d matches, want %d", got, stats.Matches)
			}

			// Every NEGOTIATE handshake carried its round's span. Only a fresh
			// dial has a handshake: a later spin's round on the warm socket
			// sends a bare command.
			negotiateIDs := map[trace.SpanID]bool{}
			for _, n := range tree.named(SpanNegotiate) {
				negotiateIDs[n.SpanContext().SpanID()] = true
			}
			got := append(aliceSched.TraceContexts(), bobSched.TraceContexts()...)
			if dials := aliceSched.Conns() + bobSched.Conns(); len(got) != dials || dials == 0 {
				t.Errorf("the schedds saw %d trace contexts for %d dials", len(got), dials)
			}
			for _, tc := range got {
				if trace.TraceID(tc.TraceID) != root.SpanContext().TraceID() || !negotiateIDs[trace.SpanID(tc.SpanID)] || !tc.Sampled() {
					t.Errorf("a schedd received trace context %s, not one of the cycle's negotiate spans", tc.TraceParent())
				}
			}

			secrets := []string{"alice", "bob", "schedd_", aliceSched.Addr(), bobSched.Addr(), "127.0.0.1", "192.168.0.1", "claim-", "slot0", "negotiator@test"}
			tracingtest.AssertNoValueContains(t, rec, secrets...)
		})
	}
}

// TestCycleTraceGroups runs a group-quota cycle traced and checks the group spans:
// the quota assignment, the allocation with its rounds under it, and each round's
// group as an index, never a name.
func TestCycleTraceGroups(t *testing.T) {
	ctx := testCtx(t)
	rec := tracingtest.Install(t)

	var ads []*classad.ClassAd
	for i := 1; i <= 6; i++ {
		name := fmt.Sprintf("g%d@ep", i)
		ads = append(ads, machineAd(t, name, 1), pvtAd(name, claimForSlot(name)))
	}
	sched := startSchedd(t, ctx, [][]negtest.Group{
		{group(t, 10, 100, 6, 1, "")},
		{group(t, 20, 200, 6, 1, "")},
	})
	ads = append(ads,
		submitterAd("physicsgrp.alice@pool", "schedd1", sched.Addr(), 6),
		submitterAd("chemistrygrp.bob@pool", "schedd1", sched.Addr(), 6),
	)
	cf := newCountingFactory(tracedFactory())
	cfg := DefaultConfig()
	cfg.CompatMode = true
	cfg.Group.GroupNames = []string{"physicsgrp", "chemistrygrp"}
	cfg.Group.GroupQuota = map[string]float64{"physicsgrp": 2, "chemistrygrp": 4}
	cyc, err := New(embeddedSource(t, seedStore(t, ads...)), newAccountant(t), cf, cfg)
	if err != nil {
		t.Fatal(err)
	}
	stats, err := cyc.Run(ctx)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	waitSched(t, ctx, cf, sched)

	tree := treeOf(rec)
	tree.requireParents(t, SpanGroupQuota, SpanCycle)
	tree.requireParents(t, SpanGroups, SpanCycle)
	tree.requireParents(t, SpanRound, SpanGroups)
	root := tree.named(SpanCycle)[0]
	tracingtest.AssertAttrs(t, root, map[string]any{
		"condor.negotiator.groups":  int64(3),
		"condor.negotiator.matches": int64(6),
	})
	tracingtest.AssertAttrs(t, tree.named(SpanGroupQuota)[0], map[string]any{
		"condor.negotiator.groups":     int64(3),
		"condor.negotiator.submitters": int64(2),
	})
	groups := tree.named(SpanGroups)[0]
	if n := intAttr(t, groups, "condor.negotiator.group_rounds"); n < 2 {
		t.Errorf("group_rounds = %d, want at least 2", n)
	}
	if _, ok := tracingtest.Attr(groups, attrKey("condor.negotiator.alloc_ms")); !ok {
		t.Error("groups span has no alloc_ms")
	}
	seen := map[int64]int64{}
	for _, r := range tree.named(SpanRound) {
		i := intAttr(t, r, "condor.negotiator.group_index")
		if i < 1 || i > 2 {
			t.Errorf("round group_index %d, want a child group (1 or 2)", i)
		}
		if _, ok := tracingtest.Attr(r, attrKey("condor.negotiator.quota")); !ok {
			t.Error("group round has no quota")
		}
		seen[i] += intAttr(t, r, "condor.negotiator.matches")
	}
	if seen[1]+seen[2] != int64(stats.Matches) {
		t.Errorf("round matches by group %v, want %d in all", seen, stats.Matches)
	}
	tracingtest.AssertNoValueContains(t, rec, "physicsgrp", "chemistrygrp", "alice", "bob", "schedd1", sched.Addr(), "claim-")
}

// TestCycleTraceCap checks NEGOTIATOR_OTEL_MAX_CYCLE_SPANS: past the cap the
// round, spin, prefetch and negotiate spans are not started and are counted as
// dropped, while the phase spans and the cycle's totals are complete.
func TestCycleTraceCap(t *testing.T) {
	for _, tc := range []struct {
		max       int
		wantSpans int
	}{{max: 2, wantSpans: 2}, {max: -1, wantSpans: 0}} {
		t.Run(fmt.Sprint(tc.max), func(t *testing.T) {
			ctx := testCtx(t)
			rec := tracingtest.Install(t)

			var ads []*classad.ClassAd
			for i := 1; i <= 4; i++ {
				name := fmt.Sprintf("c%d@ep", i)
				ads = append(ads, machineAd(t, name, 1), pvtAd(name, claimForSlot(name)))
			}
			sched := startSchedd(t, ctx, [][]negtest.Group{{group(t, 1, 100, 4, 1, "")}})
			ads = append(ads, submitterAd("carol@pool", "schedd_c", sched.Addr(), 4))
			cf := newCountingFactory(tracedFactory())
			cfg := DefaultConfig()
			cfg.CompatMode = true
			cfg.TraceMaxSpans = tc.max
			cyc, err := New(embeddedSource(t, seedStore(t, ads...)), newAccountant(t), cf, cfg)
			if err != nil {
				t.Fatal(err)
			}
			stats, err := cyc.Run(ctx)
			if err != nil {
				t.Fatal(err)
			}
			waitSched(t, ctx, cf, sched)

			tree := treeOf(rec)
			counted := 0
			for _, name := range []string{SpanRound, SpanSpin, SpanPrefetch, SpanNegotiate} {
				counted += len(tree.named(name))
			}
			if counted != tc.wantSpans {
				t.Errorf("%d capped spans recorded, want %d", counted, tc.wantSpans)
			}
			root := tree.named(SpanCycle)[0]
			if intAttr(t, root, "condor.negotiator.spans_dropped") == 0 {
				t.Error("spans_dropped = 0 past the cap")
			}
			if got := intAttr(t, root, "condor.negotiator.matches"); got != 4 || stats.Matches != 4 {
				t.Errorf("matches = %d (stats %d), want 4", got, stats.Matches)
			}
			if got := intAttr(t, root, "condor.negotiator.requests_fetched"); got != 1 {
				t.Errorf("requests_fetched = %d, want 1", got)
			}
			for _, name := range []string{SpanSnapshot, SpanCheckMatches, SpanPublish} {
				if len(tree.named(name)) != 1 {
					t.Errorf("phase span %s missing past the cap", name)
				}
			}
			// The schedd still got a trace context: the spin's or, past the cap,
			// the cycle's.
			for _, got := range sched.TraceContexts() {
				if trace.TraceID(got.TraceID) != root.SpanContext().TraceID() {
					t.Errorf("schedd got trace %s, not the cycle's", got.TraceParent())
				}
			}
		})
	}
}

// TestCycleUntracedWhenOff checks that with tracing off a cycle records nothing
// and its NEGOTIATE handshakes carry no trace context.
func TestCycleUntracedWhenOff(t *testing.T) {
	ctx := testCtx(t)
	rec := tracingtest.Install(t)
	tracing.SetEnabled(false)

	var ads []*classad.ClassAd
	for i := 1; i <= 2; i++ {
		name := fmt.Sprintf("o%d@ep", i)
		ads = append(ads, machineAd(t, name, 1), pvtAd(name, claimForSlot(name)))
	}
	sched := startSchedd(t, ctx, [][]negtest.Group{{group(t, 1, 100, 2, 1, "")}})
	ads = append(ads, submitterAd("dave@pool", "schedd_d", sched.Addr(), 2))
	cf := newCountingFactory(tracedFactory())
	cyc, err := New(embeddedSource(t, seedStore(t, ads...)), newAccountant(t), cf, DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cyc.Run(ctx); err != nil {
		t.Fatal(err)
	}
	waitSched(t, ctx, cf, sched)
	if n := len(rec.Ended()); n != 0 {
		t.Errorf("tracing off recorded %d spans", n)
	}
	if got := sched.TraceContexts(); len(got) != 0 {
		t.Errorf("tracing off sent %d trace contexts", len(got))
	}
}

// TestTraceSitesUntracedAllocateNothing checks that every trace site a cycle runs
// costs no allocation when the cycle is not traced (a nil *cycleTrace and
// *subTrace).
func TestTraceSitesUntracedAllocateNothing(t *testing.T) {
	ctx := context.Background()
	var tr *cycleTrace
	var str *subTrace
	stats := newStats(time.Now())
	sub := &subState{}
	allocs := testing.AllocsPerRun(100, func() {
		cctx, span, ct := startCycle(ctx, DefaultConfig())
		_, s := ct.startPhase(cctx, SpanSnapshot)
		ct.endSnapshot(s, nil, nil)
		ct.endCount(s, attrKey("x"), 1)
		ct.endSignificantAttrs(s, "a,b")
		ct.setGroups(nil)
		ct.endGroupQuota(s, 1, 1)
		_, g := ct.startGroups(cctx)
		ct.groupRound(0)
		ct.endGroups(g, nil)
		_, sp, before := ct.startSpin(cctx, 1, 1, 1, 1, stats)
		ct.noteSkip()
		ct.noteNegotiated()
		p := ct.startPrefetch(cctx)
		ct.endPrefetch(p, nil)
		_ = ct.startNegotiate(cctx, sub).context(cctx)
		str.note(resultDone)
		_ = str.fetchContext(cctx)
		ct.endSpin(sp, before, 0, stats)
		ct.endPublish(s, 0, nil)
		tr.finish(span, stats, nil)
	})
	if allocs != 0 {
		t.Errorf("untraced trace sites allocate %v times per cycle, want 0", allocs)
	}
}

// TestNoSpanEndsTwice guards the tree's bookkeeping: every span a traced cycle
// starts is ended exactly once (a span ended twice would show here as a
// duplicate id).
func TestNoSpanEndsTwice(t *testing.T) {
	ctx := testCtx(t)
	rec := tracingtest.Install(t)
	var ads []*classad.ClassAd
	for i := 1; i <= 3; i++ {
		name := fmt.Sprintf("d%d@ep", i)
		ads = append(ads, machineAd(t, name, 1), pvtAd(name, claimForSlot(name)))
	}
	sched := startSchedd(t, ctx, [][]negtest.Group{{group(t, 1, 100, 6, 1, "")}})
	ads = append(ads, submitterAd("erin@pool", "schedd_e", sched.Addr(), 6))
	cf := newCountingFactory(tracedFactory())
	cfg := DefaultConfig()
	cyc, err := New(embeddedSource(t, seedStore(t, ads...)), newAccountant(t), cf, cfg)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 { // the second cycle reuses the warm socket
		if _, err := cyc.Run(ctx); err != nil {
			t.Fatal(err)
		}
	}
	waitSched(t, ctx, cf, sched)
	seen := map[trace.SpanID]string{}
	for _, s := range rec.Ended() {
		id := s.SpanContext().SpanID()
		if prev, dup := seen[id]; dup {
			t.Errorf("span %s (%s) ended twice", s.Name(), prev)
		}
		seen[id] = s.Name()
	}
	if n := len(treeOf(rec).named(SpanCycle)); n != 2 {
		t.Errorf("%d cycle spans for 2 cycles", n)
	}
	// Only a fresh dial's handshake carries a trace context; a round on a warm
	// socket sends a bare command.
	if got, dials := len(sched.TraceContexts()), sched.Conns(); got != dials {
		t.Errorf("%d trace contexts for %d dials", got, dials)
	}
}
