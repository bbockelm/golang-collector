package cycle

import (
	"context"
	"errors"
	"math"
	"strings"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/bbockelm/golang-collector/negotiator"
	"github.com/bbockelm/golang-collector/tracing"
)

// Span names. A traced cycle is one negotiator.cycle root with this tree under it:
//
//	negotiator.cycle
//	├─ negotiator.snapshot                  (the source's negotiator.snapshot.query spans under it)
//	├─ negotiator.accountant.update_priorities
//	├─ negotiator.accountant.check_matches
//	├─ negotiator.significant_attrs
//	├─ negotiator.group_quota               (group quotas only)
//	├─ negotiator.groups                    (group quotas only; the rounds under it)
//	├─ negotiator.round                     (one per pie or floor round)
//	│  └─ negotiator.spin
//	│     ├─ negotiator.prefetch
//	│     └─ negotiator.negotiate           (one per submitter: its prefetch and delivery rounds)
//	└─ negotiator.publish_accounting
//
// Rounds, spins, prefetches and negotiate spans count against the cycle's cap
// (Config.TraceMaxSpans); past it they are not started, and the counts they would
// have carried are still in their parents' totals.
const (
	SpanCycle            = "negotiator.cycle"
	SpanSnapshot         = "negotiator.snapshot"
	SpanUpdatePriorities = "negotiator.accountant.update_priorities"
	SpanCheckMatches     = "negotiator.accountant.check_matches"
	SpanSignificantAttrs = "negotiator.significant_attrs"
	SpanGroupQuota       = "negotiator.group_quota"
	SpanGroups           = "negotiator.groups"
	SpanRound            = "negotiator.round"
	SpanSpin             = "negotiator.spin"
	SpanPrefetch         = "negotiator.prefetch"
	SpanNegotiate        = "negotiator.negotiate"
	SpanPublish          = "negotiator.publish_accounting"
)

// DefaultTraceMaxSpans is NEGOTIATOR_OTEL_MAX_CYCLE_SPANS's default.
const DefaultTraceMaxSpans = 1000

// DefaultTraceSampleRatio is NEGOTIATOR_OTEL_SAMPLE_RATIO's default: with an
// endpoint set, every cycle is traced. A cycle runs about once a
// NEGOTIATOR_INTERVAL, and its spans are capped (DefaultTraceMaxSpans).
const DefaultTraceSampleRatio = 1.0

// Values of a negotiate span's condor.negotiator.result.
const (
	resultDone           = "done"                // the submitter is satisfied or out of requests
	resultResume         = "resume"              // a limit or the spin deadline stopped it; next spin resumes it
	resultError          = "error"               // the session failed
	resultBeginFailed    = "begin_failed"        // the round could not be opened, or its first fetch failed
	resultNoIdle         = "skip_no_idle"        // no idle jobs
	resultSubmitterTime  = "skip_submitter_time" // NEGOTIATOR_MAX_TIME_PER_SUBMITTER used up
	resultCycleTime      = "skip_cycle_time"     // NEGOTIATOR_MAX_TIME_PER_CYCLE used up
	resultUnderWeight    = "skip_under_weight"   // limit or pie below the smallest slot weight
	resultCeiling        = "skip_ceiling"        // at its ceiling
	resultGroupQuotaMet  = "group_quota_met"     // the group's quota filled before its turn
	resultCycleCancelled = "cycle_deadline"      // the cycle's deadline or cancellation
)

// errSessionFailed marks a negotiate span whose session failed with no error of its
// own to classify (its prefetch never opened it).
var errSessionFailed = errors.New("negotiate session failed")

// cycleTrace is a traced cycle's span state. A Run whose root span is not recording
// has none: every method is a no-op on a nil *cycleTrace, so an untraced cycle pays
// a nil check per span site and allocates nothing.
//
// The spine owns every field but remaining and dropped, which the fast mode's
// concurrent prefetch also touches.
type cycleTrace struct {
	remaining atomic.Int64 // spans left under the cap
	dropped   atomic.Int64 // spans not started for the cap

	compat     bool
	groups     int
	groupIndex map[*negotiator.GroupNode]int

	// Totals over the cycle and over the current spin, from the submitter rounds.
	total, spin roundTotals

	// The group allocation: when it started, and the time its group rounds took.
	allocStart  time.Time
	allocRounds int
	inRounds    time.Duration
}

// roundTotals sums submitter rounds' work.
type roundTotals struct {
	fetched    int
	fetch      time.Duration
	match      time.Duration
	negotiated int
	skipped    int
}

func (t *roundTotals) add(s *subTrace) {
	t.fetched += s.fetched
	t.fetch += s.fetch
	t.match += s.match
}

// newCycleTrace is the trace state of a cycle whose root span records.
func newCycleTrace(cfg Config) *cycleTrace {
	t := &cycleTrace{compat: cfg.CompatMode}
	max := cfg.TraceMaxSpans
	switch {
	case max == 0:
		max = DefaultTraceMaxSpans
	case max < 0:
		max = 0
	}
	t.remaining.Store(int64(max))
	return t
}

// startCycle starts the cycle's root span. The trace state is nil unless it records.
func startCycle(ctx context.Context, cfg Config) (context.Context, trace.Span, *cycleTrace) {
	ctx, span := tracing.Start(ctx, SpanCycle, trace.SpanKindInternal)
	if !span.IsRecording() {
		return ctx, span, nil
	}
	return ctx, span, newCycleTrace(cfg)
}

// finish records the cycle's stats on its root span and ends it.
func (t *cycleTrace) finish(span trace.Span, stats *negotiator.CycleStats, err error) {
	if t == nil {
		span.End()
		return
	}
	mode := "fast"
	if t.compat {
		mode = "compat"
	}
	span.SetAttributes(
		tracing.AttrNegMode.String(mode),
		tracing.AttrNegGroups.Int(t.groups),
		tracing.AttrNegRequestsFetched.Int(t.total.fetched),
		tracing.AttrNegFetchMS.Float64(ms(t.total.fetch)),
		tracing.AttrNegMatchMS.Float64(ms(t.total.match)),
		tracing.AttrNegSpansDropped.Int64(t.dropped.Load()),
	)
	if stats != nil {
		span.SetAttributes(
			tracing.AttrNegSlots.Int(stats.TotalSlots),
			tracing.AttrNegSlotsTrimmed.Int(stats.TrimmedSlots),
			tracing.AttrNegSlotsAvailable.Int(stats.CandidateSlots),
			tracing.AttrNegSubmitters.Int(stats.Submitters),
			tracing.AttrNegSubmittersActive.Int(stats.ActiveSubmitters),
			tracing.AttrNegSchedds.Int(stats.NumSchedulers),
			tracing.AttrNegIdleJobs.Int(stats.IdleJobs),
			tracing.AttrNegRequestsConsidered.Int(stats.JobsConsidered),
			tracing.AttrNegMatches.Int(stats.Matches),
			tracing.AttrNegRejections.Int(stats.Rejections),
			tracing.AttrNegPies.Int(stats.Pies),
			tracing.AttrNegSpins.Int(stats.PieSpins),
			tracing.AttrNegSubmittersFailed.Int(stats.SubmittersFailed),
			tracing.AttrNegSubmittersOutOfTime.Int(stats.SubmittersOutOfTime),
			tracing.AttrNegScheddsOutOfTime.Int(stats.ScheddsOutOfTime),
			tracing.AttrNegSortMS.Float64(ms(stats.Phase3Duration)),
			tracing.AttrNegPrefetchMS.Float64(ms(stats.PrefetchDuration)),
			tracing.AttrNegMatchmakingMS.Float64(ms(stats.Phase4Duration)),
		)
		if stats.CpuTime > 0 {
			span.SetAttributes(tracing.AttrNegCPUMS.Float64(ms(stats.CpuTime)))
		}
	}
	tracing.SetError(span, err)
	span.End()
}

// startPhase starts one of the cycle's phase spans, which the cap does not count.
func (t *cycleTrace) startPhase(ctx context.Context, name string) (context.Context, trace.Span) {
	if t == nil {
		return ctx, tracing.NoSpan()
	}
	return tracing.StartChild(ctx, name, trace.SpanKindInternal)
}

// startCounted starts a span the cap counts, or none past the cap.
func (t *cycleTrace) startCounted(ctx context.Context, name string, kind trace.SpanKind) (context.Context, trace.Span) {
	if t.remaining.Add(-1) < 0 {
		t.dropped.Add(1)
		return ctx, tracing.NoSpan()
	}
	return tracing.StartChild(ctx, name, kind)
}

// endSnapshot records what the snapshot gathered and ends its span.
func (t *cycleTrace) endSnapshot(span trace.Span, snap *negotiator.PoolSnapshot, err error) {
	if t == nil {
		return
	}
	if snap != nil {
		span.SetAttributes(
			tracing.AttrNegSlots.Int(len(snap.Slots)),
			tracing.AttrNegSubmitters.Int(len(snap.Submitters)),
			tracing.AttrNegClaimIDs.Int(len(snap.ClaimIDs)),
		)
	}
	tracing.SetError(span, err)
	span.End()
}

// endCount sets key to n on span and ends it.
func (t *cycleTrace) endCount(span trace.Span, key attribute.Key, n int) {
	if t == nil {
		return
	}
	span.SetAttributes(key.Int(n))
	span.End()
}

// endSignificantAttrs records how many significant attributes sig lists and ends span.
func (t *cycleTrace) endSignificantAttrs(span trace.Span, sig string) {
	if t == nil {
		return
	}
	n := 0
	if sig != "" {
		n = strings.Count(sig, ",") + 1
	}
	t.endCount(span, tracing.AttrNegSignificantAttrs, n)
}

// setGroups records the group tree the cycle negotiates, in breadth-first order.
func (t *cycleTrace) setGroups(groups []*negotiator.GroupNode) {
	if t == nil {
		return
	}
	t.groups = len(groups)
	if len(groups) <= 1 {
		return
	}
	t.groupIndex = make(map[*negotiator.GroupNode]int, len(groups))
	for i, g := range groups {
		t.groupIndex[g] = i
	}
}

// endGroupQuota records the group quota assignment and ends its span.
func (t *cycleTrace) endGroupQuota(span trace.Span, submitters int, totalQuota float64) {
	if t == nil {
		return
	}
	span.SetAttributes(
		tracing.AttrNegGroups.Int(t.groups),
		tracing.AttrNegSubmitters.Int(submitters),
		tracing.AttrNegQuota.Float64(totalQuota),
	)
	span.End()
}

// startGroups starts the group allocation's span.
func (t *cycleTrace) startGroups(ctx context.Context) (context.Context, trace.Span) {
	if t == nil {
		return ctx, tracing.NoSpan()
	}
	t.allocStart = time.Now()
	return tracing.StartChild(ctx, SpanGroups, trace.SpanKindInternal)
}

// groupRound records one group negotiation of the allocation, which took d.
func (t *cycleTrace) groupRound(d time.Duration) {
	if t == nil {
		return
	}
	t.allocRounds++
	t.inRounds += d
}

// endGroups records the allocation's rounds and its own time, and ends its span.
func (t *cycleTrace) endGroups(span trace.Span, err error) {
	if t == nil {
		return
	}
	alloc := time.Since(t.allocStart) - t.inRounds
	span.SetAttributes(
		tracing.AttrNegGroups.Int(t.groups),
		tracing.AttrNegGroupRounds.Int(t.allocRounds),
		tracing.AttrNegAllocMS.Float64(ms(max(alloc, 0))),
	)
	tracing.SetError(span, err)
	span.End()
}

// statsMark is a cycle's running counts when a round or spin began.
type statsMark struct {
	spins, considered, matches, rejections, failed int
}

func markOf(s *negotiator.CycleStats) statsMark {
	return statsMark{s.PieSpins, s.JobsConsidered, s.Matches, s.Rejections, s.SubmittersFailed}
}

// startRound starts a round's span.
func (t *cycleTrace) startRound(ctx context.Context, ri roundInfo, submitters int, stats *negotiator.CycleStats) (context.Context, trace.Span, statsMark) {
	ctx, span := t.startCounted(ctx, SpanRound, trace.SpanKindInternal)
	if span.IsRecording() {
		span.SetAttributes(
			tracing.AttrNegFloor.Bool(ri.isFloor),
			tracing.AttrNegSubmitters.Int(submitters),
		)
		if i, ok := t.groupIndex[ri.node]; ok {
			span.SetAttributes(tracing.AttrNegGroupIndex.Int(i))
		}
		if !math.IsInf(ri.quota, 0) {
			span.SetAttributes(tracing.AttrNegQuota.Float64(ri.quota))
		}
	}
	return ctx, span, markOf(stats)
}

// endRound records what a round did and ends its span.
func (t *cycleTrace) endRound(span trace.Span, before statsMark, stats *negotiator.CycleStats, err error) {
	if span.IsRecording() {
		span.SetAttributes(
			tracing.AttrNegSpins.Int(stats.PieSpins-before.spins),
			tracing.AttrNegRequestsConsidered.Int(stats.JobsConsidered-before.considered),
			tracing.AttrNegMatches.Int(stats.Matches-before.matches),
			tracing.AttrNegRejections.Int(stats.Rejections-before.rejections),
		)
		tracing.SetError(span, err)
	}
	span.End()
}

// startSpin starts a spin's span and zeroes the spin's totals.
func (t *cycleTrace) startSpin(ctx context.Context, spin, submitters int, pie float64, slots int, stats *negotiator.CycleStats) (context.Context, trace.Span, statsMark) {
	if t == nil {
		return ctx, tracing.NoSpan(), statsMark{}
	}
	t.spin = roundTotals{}
	ctx, span := t.startCounted(ctx, SpanSpin, trace.SpanKindInternal)
	if span.IsRecording() {
		span.SetAttributes(
			tracing.AttrNegSpin.Int(spin),
			tracing.AttrNegSubmitters.Int(submitters),
			tracing.AttrNegPie.Float64(pie),
			tracing.AttrNegSlotsAvailable.Int(slots),
		)
	}
	return ctx, span, markOf(stats)
}

// endSpin records what a spin did and ends its span.
func (t *cycleTrace) endSpin(span trace.Span, before statsMark, pieLeft float64, stats *negotiator.CycleStats) {
	if t == nil {
		return
	}
	if span.IsRecording() {
		span.SetAttributes(
			tracing.AttrNegPieLeft.Float64(pieLeft),
			tracing.AttrNegSubmittersNegotiated.Int(t.spin.negotiated),
			tracing.AttrNegSubmittersSkipped.Int(t.spin.skipped),
			tracing.AttrNegSubmittersFailed.Int(stats.SubmittersFailed-before.failed),
			tracing.AttrNegRequestsFetched.Int(t.spin.fetched),
			tracing.AttrNegRequestsConsidered.Int(stats.JobsConsidered-before.considered),
			tracing.AttrNegMatches.Int(stats.Matches-before.matches),
			tracing.AttrNegRejections.Int(stats.Rejections-before.rejections),
			tracing.AttrNegFetchMS.Float64(ms(t.spin.fetch)),
			tracing.AttrNegMatchMS.Float64(ms(t.spin.match)),
		)
	}
	span.End()
}

// noteSkip and noteNegotiated count a submitter the spin skipped or negotiated.
func (t *cycleTrace) noteSkip() {
	if t != nil {
		t.spin.skipped++
	}
}

func (t *cycleTrace) noteNegotiated() {
	if t != nil {
		t.spin.negotiated++
	}
}

// startPrefetch starts a spin's prefetch span.
func (t *cycleTrace) startPrefetch(ctx context.Context) trace.Span {
	if t == nil {
		return tracing.NoSpan()
	}
	_, span := t.startCounted(ctx, SpanPrefetch, trace.SpanKindInternal)
	return span
}

// endPrefetch records the rounds the prefetch ran and ends its span. A
// submitter whose prefetch failed has its span ended here, on the spine, since
// it gets no delivery round to end it.
func (t *cycleTrace) endPrefetch(span trace.Span, subs []*subState) {
	if t == nil {
		return
	}
	sessions, failed, fetched := 0, 0, 0
	for _, sub := range subs {
		tr := sub.tr
		if tr == nil {
			continue
		}
		sessions++
		fetched += tr.fetched
		if sub.err() != nil {
			failed++
			sub.tr = nil
			tr.result = resultBeginFailed
			t.absorb(tr)
			tr.finish(sub.err())
		}
	}
	if span.IsRecording() {
		span.SetAttributes(
			tracing.AttrNegSessions.Int(sessions),
			tracing.AttrNegSessionsFailed.Int(failed),
			tracing.AttrNegRequestsFetched.Int(fetched),
		)
	}
	span.End()
}

// subTrace is one submitter round's trace: its negotiate span, if the cap allowed
// one, and what the round did, which the spin's and the cycle's totals take in
// whether or not it has a span. It exists only in a traced cycle.
//
// The prefetch fills the begin and first-fetch fields (on the schedd's worker in
// fast mode, before the spine reads them); the spine fills the rest; finish runs
// once, on the worker that ends the round, after the spine is done with it.
type subTrace struct {
	ct    *cycleTrace
	ctx   context.Context // carries span, when there is one
	span  trace.Span
	index int

	begin      time.Duration
	fetch      time.Duration
	fetches    int
	fetched    int
	considered int
	matches    int
	rejections int
	match      time.Duration
	limit      float64
	negotiated bool
	result     string

	sent, received uint64
}

// startNegotiate starts a submitter round's trace, under the spin's span.
func (t *cycleTrace) startNegotiate(ctx context.Context, sub *subState) *subTrace {
	if t == nil {
		return nil
	}
	tr := &subTrace{ct: t, index: sub.origIdx}
	tr.ctx, tr.span = t.startCounted(ctx, SpanNegotiate, trace.SpanKindClient)
	return tr
}

// absorb adds a submitter round's work to the spin's and the cycle's totals.
func (t *cycleTrace) absorb(tr *subTrace) {
	t.spin.add(tr)
	t.total.add(tr)
}

// context is the context the round's session opens under: ctx with the round's
// span, or ctx itself untraced.
func (tr *subTrace) context(ctx context.Context) context.Context {
	if tr == nil {
		return ctx
	}
	return tr.ctx
}

// note records how the round ended, unless it already has.
func (tr *subTrace) note(result string) {
	if tr != nil && tr.result == "" {
		tr.result = result
	}
}

// fetchContext is ctx carrying the round's span, so a re-dial during a fetch
// carries the round's trace context to the schedd.
func (tr *subTrace) fetchContext(ctx context.Context) context.Context {
	if tr == nil || !tr.span.IsRecording() {
		return ctx
	}
	return trace.ContextWithSpan(ctx, tr.span)
}

// wireByter is the session capability that reports a round's wire bytes;
// protocol's sessions have it.
type wireByter interface {
	WireBytes() (sent, received uint64)
}

// readBytes adds sess's wire bytes to the span's, when it reports them: the
// prefetch round's, then the delivery round's.
func (tr *subTrace) readBytes(sess negotiator.ScheddSession) {
	if wb, ok := sess.(wireByter); ok {
		sent, received := wb.WireBytes()
		tr.sent += sent
		tr.received += received
	}
}

// finish records the round on its span and ends it. err is the session's error:
// a failed round is marked with its class.
func (tr *subTrace) finish(err error) {
	span := tr.span
	if !span.IsRecording() {
		span.End()
		return
	}
	span.SetAttributes(
		tracing.AttrNegSubmitterIndex.Int(tr.index),
		tracing.AttrNegResult.String(tr.result),
		tracing.AttrNegBeginMS.Float64(ms(tr.begin)),
		tracing.AttrNegFetches.Int(tr.fetches),
		tracing.AttrNegRequestsFetched.Int(tr.fetched),
		tracing.AttrNegFetchMS.Float64(ms(tr.fetch)),
	)
	if tr.negotiated {
		span.SetAttributes(
			tracing.AttrNegLimit.Float64(tr.limit),
			tracing.AttrNegRequestsConsidered.Int(tr.considered),
			tracing.AttrNegMatches.Int(tr.matches),
			tracing.AttrNegRejections.Int(tr.rejections),
			tracing.AttrNegMatchMS.Float64(ms(tr.match)),
		)
	}
	if tr.sent > 0 || tr.received > 0 {
		span.SetAttributes(
			tracing.AttrNegBytesSent.Int64(int64(tr.sent)),
			tracing.AttrNegBytesReceived.Int64(int64(tr.received)),
		)
	}
	if err == nil && (tr.result == resultError || tr.result == resultBeginFailed) {
		err = errSessionFailed
	}
	tracing.SetError(span, err)
	span.End()
}

// endPublish records the accounting ads published and ends span.
func (t *cycleTrace) endPublish(span trace.Span, ads int, err error) {
	if t == nil {
		return
	}
	span.SetAttributes(tracing.AttrNegAds.Int(ads))
	tracing.SetError(span, err)
	span.End()
}

// ms is d in fractional milliseconds, the unit the collector's spans use.
func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
