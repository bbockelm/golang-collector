// Fast-mode machinery: concurrent RRL prefetch and asynchronous, ordered
// match delivery (design doc section 2, items 2 and 4).
//
// Determinism contract: every matchmaking DECISION is made on the single
// serial spine in submitter-sorted order in both modes. Fast mode overlaps
// only I/O:
//
//   - prefetch: each spin, every listed submitter's request list is fetched
//     in its own NEGOTIATE round that ends right after the fetch, as
//     Matchmaker::prefetchResourceRequestLists does (matchmaker.cpp): the
//     list is kept, and the submitter's matches go out later in a second
//     round. Compat mode prefetches serially in list order; fast mode runs
//     each schedd's prefetches, in list order, concurrently with the other
//     schedds'.
//   - delivery: PERMISSION_AND_AD / REJECTED_WITH_REASON writes are enqueued
//     to the schedd's worker goroutine, which executes all of that schedd's
//     session I/O in decision order; the spine moves on to the next decision
//     immediately. A delivery error marks the session broken and the
//     submitter is MM_ERROR'd at the next decision point -- identical
//     decisions to compat mode, with error DETECTION differing in timing only
//     (compat fails the very call, fast fails the submitter at its next
//     decision).
//
// In both modes a schedd has at most one NEGOTIATE round open at a time, on
// one socket (protocol.Factory caches one per schedd address), so TCP keeps
// one round's matches ahead of the next round's NEGOTIATE and the schedd
// builds every request list after the matches before it. The C++ negotiator
// holds the same invariant with its one blocking socket per schedd.
package cycle

import (
	"context"
	"runtime"
	"sync"
	"time"

	"github.com/PelicanPlatform/classad/classad"

	"github.com/bbockelm/golang-collector/negotiator"
)

// endTimeout bounds the asynchronous END_NEGOTIATE write (the C++
// NEGOTIATOR_TIMEOUT default).
const endTimeout = 30 * time.Second

// subState is one submitter's cycle-lived state: identity, budgets, the
// current NEGOTIATE round, and (fast mode) its schedd's ordered I/O worker.
type subState struct {
	ad         *classad.ClassAd
	name       string
	scheddName string
	scheddAddr string
	tag        string
	idleJobs   int
	lastHeard  int64
	origIdx    int // snapshot order; the final sort tiebreak

	// USE_GLOBAL_JOB_PRIOS only (globaljobprio.go): the job priority this fanned-out
	// round negotiates (secondary sort key), the [min,max] band it covers after
	// consolidation (the JOBPRIO_MIN/MAX header limit), and whether the submitter ad
	// carried a JobPrioArray (a round without one is never ranged or consolidated).
	jobPrio         int
	jobPrioMin      int
	jobPrioMax      int
	hasJobPrioArray bool

	timeUsed   time.Duration // cumulative negotiation time this cycle
	starvation float64       // stamped by calculatePieLeft each spin

	// Current round (owned by the spine; worker closures capture the session
	// by value so late async ops never race these fields). queue and
	// exhausted are the prefetched request list (the C++ cached
	// ResourceRequestList); they outlive the prefetch round. exhausted means
	// the schedd sent NO_MORE_JOBS, so the list is complete.
	sess      negotiator.ScheddSession
	sessOpen  bool
	queue     []*negotiator.Request
	exhausted bool

	w *subWorker // the schedd's worker (runState.ioWorker); nil in compat mode

	// tr is the current round's trace; nil unless the cycle is traced.
	tr *subTrace

	mu    sync.Mutex
	ioErr error
}

// setErr records the first session I/O error (worker or spine side).
func (s *subState) setErr(err error) {
	if err == nil {
		return
	}
	s.mu.Lock()
	if s.ioErr == nil {
		s.ioErr = err
	}
	s.mu.Unlock()
}

// err returns the recorded session error, if any.
func (s *subState) err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ioErr
}

func (s *subState) clearErr() {
	s.mu.Lock()
	s.ioErr = nil
	s.mu.Unlock()
}

// run executes f in session order: inline in compat mode, else enqueued on
// the worker and waited for. All blocking session reads go through here so
// they order after any pending async writes on the same session.
func (s *subState) run(f func()) {
	if s.w == nil {
		f()
		return
	}
	done := make(chan struct{})
	s.w.enqueue(func() {
		defer close(done)
		f()
	})
	<-done
}

// runAsync executes f in session order without waiting (fast mode); inline in
// compat mode.
func (s *subState) runAsync(f func()) {
	if s.w == nil {
		f()
		return
	}
	s.w.enqueue(f)
}

// ioWorker returns the ordered I/O worker for a schedd address, starting it on
// first use (fast mode only). Every submitter of that schedd shares it, so the
// cycle's NEGOTIATE rounds with one schedd run one after another, in decision
// order, as the C++ negotiator's do on its one socket per schedd
// (matchmaker.cpp: sockCache is keyed by schedd address).
func (st *runState) ioWorker(addr string) *subWorker {
	if w, ok := st.workers[addr]; ok {
		return w
	}
	w := &subWorker{
		ops:  make(chan func(), 1024),
		done: make(chan struct{}),
	}
	go func() {
		defer close(w.done)
		for f := range w.ops {
			f()
		}
	}()
	if st.workers == nil {
		st.workers = make(map[string]*subWorker)
	}
	st.workers[addr] = w
	return w
}

// stopWorkers drains and stops every schedd's worker; idempotent.
func (st *runState) stopWorkers() {
	for addr, w := range st.workers {
		close(w.ops)
		<-w.done
		delete(st.workers, addr)
	}
	for _, sub := range st.subs {
		sub.w = nil
	}
}

// subWorker executes session operations strictly in enqueue order.
type subWorker struct {
	ops  chan func()
	done chan struct{}
}

func (w *subWorker) enqueue(f func()) { w.ops <- f }

// prefetchSpin fetches every listed submitter's first request batch, each in
// a NEGOTIATE round of its own that ends once the batch is read
// (Matchmaker::prefetchResourceRequestLists, matchmaker.cpp). Compat mode does
// this serially in list order; fast mode shards by schedd address, keeping
// list order within a schedd, across a pool bounded by PrefetchWorkers.
// NEGOTIATOR_PREFETCH_REQUESTS = false skips it: each submitter's list is
// then fetched in the round that delivers its matches.
//
// In a traced cycle the prefetch is a negotiator.prefetch span, and each
// submitter's negotiator.negotiate span starts here, beside it, under the
// spin's span (ctx). That span covers both of the submitter's rounds this spin.
func (c *Cycle) prefetchSpin(ctx context.Context, st *runState, subs []*subState) {
	if c.cfg.DisablePrefetch {
		return
	}
	span := st.tr.startPrefetch(ctx)
	c.prefetchAll(ctx, st, subs)
	st.tr.endPrefetch(span, subs)
}

func (c *Cycle) prefetchAll(ctx context.Context, st *runState, subs []*subState) {
	if c.cfg.CompatMode {
		for _, sub := range subs {
			c.prefetch(ctx, st, sub)
		}
		return
	}

	var order []string
	byAddr := make(map[string][]*subState)
	for _, sub := range subs {
		sub.w = st.ioWorker(sub.scheddAddr)
		if _, ok := byAddr[sub.scheddAddr]; !ok {
			order = append(order, sub.scheddAddr)
		}
		byAddr[sub.scheddAddr] = append(byAddr[sub.scheddAddr], sub)
	}

	workers := c.cfg.PrefetchWorkers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	sem := make(chan struct{}, workers)
	var wg sync.WaitGroup
	for _, addr := range order {
		list := byAddr[addr]
		wg.Add(1)
		go func(list []*subState) {
			defer wg.Done()
			for _, sub := range list {
				sem <- struct{}{}
				c.prefetch(ctx, st, sub)
				<-sem
			}
		}(list)
	}
	wg.Wait()
}

// prefetch runs one submitter's prefetch round: Begin (NEGOTIATE + header),
// one request batch, then End, all in session order (after the previous
// round's END_NEGOTIATE on the schedd's worker). It keeps the batch as the
// submitter's request list. End sends END_NEGOTIATE unless the schedd ended
// the round with a bare NO_MORE_JOBS, the C++ needsEndNegotiateNow rule
// (matchmaker_negotiate.cpp ResourceRequestList::tryRetrieve).
//
// A failed END_NEGOTIATE does not fail the submitter: the session dropped
// the socket, and the delivery round dials a new one, as the C++ endNegotiate
// invalidates the socket but keeps the cached list.
func (c *Cycle) prefetch(ctx context.Context, st *runState, sub *subState) {
	if sub.sessOpen {
		return // a delivery round is open (defensive; it is closed before the next prefetch)
	}
	hdr := c.headerFor(st, sub)
	n := c.cfg.RequestListSize

	// In a traced cycle the round's span is on the context the session opens
	// under, so its handshake carries the round's trace context.
	tr := st.tr.startNegotiate(ctx, sub)
	sctx := tr.context(ctx)

	var (
		reqs []*negotiator.Request
		ok   bool
	)
	sub.run(func() {
		// Every round is a fresh chance: a failed END on the previous round
		// must not poison this one (the protocol layer re-dials on Begin).
		sub.clearErr()
		var began time.Time
		if tr != nil {
			began = time.Now()
		}
		s := c.sf.Session(sub.name, sub.scheddName, sub.scheddAddr, sub.ad)
		err := s.Begin(sctx, hdr)
		if tr != nil {
			tr.begin = time.Since(began)
		}
		if err != nil {
			sub.setErr(err)
			_ = s.Close()
			return
		}
		if tr != nil {
			began = time.Now()
		}
		r, err := s.FetchRequests(sctx, n)
		if tr != nil {
			tr.fetch += time.Since(began)
			tr.fetches++
			tr.fetched += len(r)
		}
		if err != nil {
			sub.setErr(err)
			_ = s.Close()
			if tr != nil {
				tr.readBytes(s)
			}
			return
		}
		_ = s.End(ctx)
		if tr != nil {
			tr.readBytes(s)
		}
		reqs, ok = r, true
	})
	sub.tr = tr

	sub.queue = reqs
	// Fewer than n requests: the schedd sent NO_MORE_JOBS, so the delivery
	// round must not ask for more (the C++ m_send_end_negotiate).
	sub.exhausted = ok && len(reqs) < n
}

// openRound opens the submitter's delivery round (Matchmaker::startNegotiate):
// a new NEGOTIATE on the schedd's socket that carries this spin's matches and
// rejections for the prefetched list, and fetches more requests if that list
// runs out before NO_MORE_JOBS. Fast mode queues the Begin behind the
// schedd's pending I/O; a failure there fails the submitter at its next
// decision point, like a failed delivery.
func (c *Cycle) openRound(ctx context.Context, st *runState, sub *subState) {
	if !c.cfg.CompatMode {
		sub.w = st.ioWorker(sub.scheddAddr)
	}
	hdr := c.headerFor(st, sub)
	if sub.tr == nil {
		// No prefetch started the submitter's span this spin.
		sub.tr = st.tr.startNegotiate(ctx, sub)
	}
	// A fresh dial carries the span's trace context; a kept socket carries none.
	sctx := sub.tr.context(ctx)
	s := c.sf.Session(sub.name, sub.scheddName, sub.scheddAddr, sub.ad)
	sub.sess = s
	sub.sessOpen = true
	begin := func() {
		if err := s.Begin(sctx, hdr); err != nil {
			sub.setErr(err)
		}
	}
	if c.cfg.DisablePrefetch {
		// No prefetch round cleared the previous spin's error or the list.
		sub.queue = nil
		sub.exhausted = false
		sub.run(func() {
			sub.clearErr()
			begin()
		})
		return
	}
	sub.runAsync(begin)
}

// headerFor builds the NEGOTIATE header for one submitter: Owner is the
// submitter ad's OriginalName when present (matchmaker.cpp:4066-4072).
func (c *Cycle) headerFor(st *runState, sub *subState) *negotiator.NegotiateHeader {
	owner := sub.name
	if orig, ok := sub.ad.EvaluateAttrString("OriginalName"); ok && orig != "" {
		owner = orig
	}
	h := &negotiator.NegotiateHeader{
		Owner:            owner,
		AutoClusterAttrs: st.sigAttrs,
		SubmitterTag:     sub.tag,
		NegotiatorName:   c.cfg.NegotiatorName,
		JobConstraint:    c.cfg.JobConstraint,
	}
	// USE_GLOBAL_JOB_PRIOS: limit this round to the consolidated priority band.
	// A submitter ad without a JobPrioArray gets no band (negotiated in full),
	// matching the C++ guard on JOBPRIO_MIN presence (matchmaker.cpp:4074).
	if c.cfg.WantGlobalJobPrio && sub.hasJobPrioArray {
		h.HasJobPrio = true
		h.JobPrioMin = sub.jobPrioMin
		h.JobPrioMax = sub.jobPrioMax
	}
	return h
}

// sendMatch delivers PERMISSION_AND_AD: synchronously in compat mode
// (returning false on failure, the C++ matchmakingProtocol MM_ERROR path),
// asynchronously in fast mode (errors surface at the submitter's next
// decision point).
func (c *Cycle) sendMatch(ctx context.Context, sub *subState, mr *negotiator.MatchResult) bool {
	sess := sub.sess
	if sub.w == nil {
		if err := sess.SendMatch(ctx, mr); err != nil {
			sub.setErr(err)
			return false
		}
		return true
	}
	sub.w.enqueue(func() {
		if sub.err() != nil {
			return
		}
		if err := sess.SendMatch(ctx, mr); err != nil {
			sub.setErr(err)
		}
	})
	return true
}

// startdInformer is the SessionFactory capability the NEGOTIATOR_INFORM_STARTD
// path needs: send a MATCH_INFO to a startd. The concrete protocol.Factory
// implements it; type-asserting here keeps the notify optional without widening
// the negotiator.SessionFactory interface.
type startdInformer interface {
	InformStartd(ctx context.Context, startdAddr, claimID string) error
}

// informStartd best-effort notifies the matched slot's startd of the match
// (NEGOTIATOR_INFORM_STARTD, matchmaker.cpp:5412-5426). It is a side channel to
// the startd, not part of the schedd match list, so a failure never fails the
// match; the error is dropped (the C++ send is likewise best-effort). Runs on
// the submitter's ordered worker in fast mode (lifecycle-managed by stopWorker),
// synchronously in compat mode. No-op if the factory cannot inform startds, the
// claim is absent, or the offer carries no startd address.
func (c *Cycle) informStartd(ctx context.Context, sub *subState, offer *classad.ClassAd, claimID string) {
	if claimID == "" || claimID == "null" {
		return
	}
	informer, ok := c.sf.(startdInformer)
	if !ok {
		return
	}
	addr := startdAddrOf(offer)
	if addr == "" {
		return
	}
	notify := func() { _ = informer.InformStartd(ctx, addr, claimID) }
	if sub.w == nil {
		notify()
		return
	}
	sub.w.enqueue(notify)
}

// startdAddrOf returns the startd command address from a match ad, preferring
// StartdIpAddr (what matchmakingProtocol reads, matchmaker.cpp:5470) and falling
// back to MyAddress.
func startdAddrOf(offer *classad.ClassAd) string {
	if offer == nil {
		return ""
	}
	if v, ok := offer.EvaluateAttrString("StartdIpAddr"); ok && v != "" {
		return v
	}
	if v, ok := offer.EvaluateAttrString("MyAddress"); ok && v != "" {
		return v
	}
	return ""
}

// sendReject delivers REJECTED_WITH_REASON with the same sync/async split as
// sendMatch, preserving on-wire ordering with prior matches.
func (c *Cycle) sendReject(ctx context.Context, sub *subState, req *negotiator.Request, reason string) bool {
	sess := sub.sess
	if sub.w == nil {
		if err := sess.Reject(ctx, req, reason); err != nil {
			sub.setErr(err)
			return false
		}
		return true
	}
	sub.w.enqueue(func() {
		if sub.err() != nil {
			return
		}
		if err := sess.Reject(ctx, req, reason); err != nil {
			sub.setErr(err)
		}
	})
	return true
}

// endRound closes out the submitter's current NEGOTIATE round: END_NEGOTIATE
// (returning the socket to the warm cache) on the happy path, Close on the
// broken path. With no round open it only ends the submitter's span. The END
// travels in session order after any queued deliveries, under its own timeout
// so cycle teardown never hangs on a dead peer.
func (c *Cycle) endRound(sub *subState, broken bool) {
	if !sub.sessOpen {
		// No delivery round (the spin skipped the submitter, or the cycle
		// halted first): its span, if any, ends here.
		if tr := sub.tr; tr != nil {
			sub.tr = nil
			if broken {
				tr.note(resultError)
			}
			tr.ct.absorb(tr)
			tr.finish(sub.err())
		}
		return
	}
	sess := sub.sess
	sub.sess = nil
	sub.sessOpen = false
	sub.queue = nil
	sub.exhausted = false
	tr := sub.tr
	sub.tr = nil
	if tr != nil {
		tr.ct.absorb(tr)
	}
	sub.runAsync(func() {
		if broken || sub.err() != nil {
			_ = sess.Close()
			if tr != nil {
				if tr.result != resultCycleCancelled {
					tr.result = resultError
				}
				tr.readBytes(sess)
				tr.finish(sub.err())
			}
			return
		}
		ectx, cancel := context.WithTimeout(context.Background(), endTimeout)
		defer cancel()
		err := sess.End(ectx)
		if err != nil {
			sub.setErr(err)
		}
		if tr != nil {
			tr.readBytes(sess)
			tr.finish(err)
		}
	})
}
