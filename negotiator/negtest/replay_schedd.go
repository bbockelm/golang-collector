package negtest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/PelicanPlatform/classad/classad"

	"github.com/htcondor/cedar/commands"
	"github.com/htcondor/cedar/message"
	"github.com/htcondor/cedar/security"
	cedarserver "github.com/htcondor/cedar/server"
)

// ReplaySchedd is an in-process schedd that serves a ReplayPool's request
// lists over the NEGOTIATE protocol to either negotiator (C++ or Go) and
// records every decision it is told about.
//
// Unlike LoopbackSchedd (whose per-round plans are scripted by the test), it
// models the real schedd's state across the rounds of a cycle, following
// src/condor_schedd.V6/schedd_negotiate.cpp:
//
//   - Each NEGOTIATE builds a fresh request list for the Owner in the header,
//     from the groups that still have idle (unmatched) jobs. A group's
//     _condor_RESOURCE_COUNT is its remaining idle count at send time.
//   - PERMISSION_AND_AD names its request by _condor_RESOURCE_CLUSTER/PROC
//     (ResourceRequestCluster/Proc); the match consumes one idle job of that
//     group, so later rounds (pie spins, the post-prefetch negotiation) offer
//     a smaller count. A match for a group with no idle job left is recorded
//     as surplus.
//   - REJECTED_WITH_REASON marks the request's autocluster rejected for the
//     rest of that NEGOTIATE session (setAutoClusterRejected): later sends in
//     the same session skip it.
//   - The session ends on END_NEGOTIATE, or when the schedd answers a
//     SEND_RESOURCE_REQUEST_LIST with NO_MORE_JOBS before any JOB_INFO in that
//     batch, or answers SEND_JOB_INFO with NO_MORE_JOBS
//     (sendResourceRequestList / sendJobInfo set m_negotiation_finished; the
//     C++ negotiator's tryRetrieve documents the same rule). Either way the
//     socket is kept for the negotiator's next NEGOTIATE.
//   - A NEGOTIATE for an owner whose previous session is still open on another
//     connection waits for that session to end before it builds its request
//     list. The protocol has no reply to PERMISSION_AND_AD or END_NEGOTIATE,
//     so a negotiator that moves a submitter to a new socket can have its
//     next NEGOTIATE read before the old socket's trailing matches; without
//     the wait, the list would count jobs those matches already took, and the
//     outcome would depend on goroutine scheduling. The C++ negotiator never
//     needs the wait (it holds one session per schedd at a time, on one
//     socket); MaxOpenSessions records how many the negotiator held at once.
//   - A negotiate opcode that arrives after the schedd ended the session is
//     read by the real schedd as the next command, after which it fails to
//     read a NEGOTIATE header and closes the socket (negotiatorSocketHandler
//     -> Scheduler::negotiate). The replay schedd records it as a
//     ReplayViolation and closes the socket the same way.
//
// It sends WantMatchDiagnostics = 2 so neither negotiator appends a match
// diagnostics ad to REJECTED_WITH_REASON.
type ReplaySchedd struct {
	srv *cedarserver.Server
	ln  net.Listener

	mu       sync.Mutex
	subs     map[string]*replaySub
	active   int       // NEGOTIATE sessions between header and END_NEGOTIATE
	lastSeen time.Time // last protocol activity
	sessions int       // NEGOTIATE headers read
	// ownerOpen counts each owner's open sessions; ownerWaits counts the
	// NEGOTIATEs that waited for an earlier session of their owner to end.
	ownerOpen  map[string]int
	ownerWaits int
	maxOpen    int // most sessions open at once
	errs       []string
	matches    []ReplayMatch
	rejects    []ReplayReject
	// violations are protocol messages the real schedd would not accept.
	violations []ReplayViolation
	// lastEnd records, per connection, how its last session ended.
	lastEnd map[any]string
}

// ReplayViolation is a negotiate opcode received after the schedd had ended
// the session.
type ReplayViolation struct {
	Opcode int
	// After describes how the session had ended.
	After string
}

// Session-end descriptions recorded in ReplayViolation.After.
const (
	EndByEndNegotiate     = "END_NEGOTIATE"
	EndByNoMoreJobsList   = "NO_MORE_JOBS with no JOB_INFO in the batch"
	EndByNoMoreJobsSingle = "NO_MORE_JOBS answering SEND_JOB_INFO"
)

// StrayEndNegotiate reports whether v is an END_NEGOTIATE sent after the schedd
// had already ended the session by answering with NO_MORE_JOBS.
func (v ReplayViolation) StrayEndNegotiate() bool {
	return v.Opcode == commands.END_NEGOTIATE && (v.After == EndByNoMoreJobsList || v.After == EndByNoMoreJobsSingle)
}

func (v ReplayViolation) String() string {
	return fmt.Sprintf("%s (%d) after %s", negotiateOpName(v.Opcode), v.Opcode, v.After)
}

// negotiateOpName names a negotiate-protocol opcode (cedar's command table
// does not name all of them).
func negotiateOpName(op int) string {
	switch op {
	case commands.END_NEGOTIATE:
		return "END_NEGOTIATE"
	case commands.SEND_JOB_INFO:
		return "SEND_JOB_INFO"
	case commands.SEND_RESOURCE_REQUEST_LIST:
		return "SEND_RESOURCE_REQUEST_LIST"
	case commands.PERMISSION_AND_AD:
		return "PERMISSION_AND_AD"
	case commands.REJECTED:
		return "REJECTED"
	case commands.REJECTED_WITH_REASON:
		return "REJECTED_WITH_REASON"
	}
	return commands.GetCommandName(op)
}

// ReplayMatch is one PERMISSION_AND_AD the schedd received.
type ReplayMatch struct {
	Submitter string
	Request   string // "cluster.proc" from the match ad
	Slot      string // the match ad's Name
	ClaimID   string
	Surplus   bool // no idle job of the request was left to take it
	MatchAd   *classad.ClassAd
}

// ReplayReject is one REJECTED / REJECTED_WITH_REASON.
type ReplayReject struct {
	Submitter string
	Request   string // "cluster.proc" from the reason suffix, "" if absent
	Reason    string
}

type replaySub struct {
	groups []*replayGroup
	byID   map[string]*replayGroup
}

type replayGroup struct {
	req  ReplayRequest
	idle int
}

// ReplayServerSecurity is the security policy the replay schedd serves
// NEGOTIATE under: FS authentication (both negotiators run on the same host as
// the schedd) and AES encryption. Authentication is required because the C++
// negotiator only gets a session key (and so encryption for the claim id it
// sends with put_secret) from an authenticated session; the Go negotiator
// requires encryption on NEGOTIATE outright.
func ReplayServerSecurity() *security.SecurityConfig {
	return &security.SecurityConfig{
		AuthMethods:    []security.AuthMethod{security.AuthFS},
		Authentication: security.SecurityRequired,
		CryptoMethods:  []security.CryptoMethod{security.CryptoAES},
		Encryption:     security.SecurityRequired,
		Integrity:      security.SecurityOptional,
	}
}

// StartReplaySchedd serves pool's request lists on a fresh 127.0.0.1 port
// until ctx is cancelled.
func StartReplaySchedd(ctx context.Context, pool *ReplayPool) (*ReplaySchedd, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	s := &ReplaySchedd{
		srv:       cedarserver.New(ReplayServerSecurity()),
		ln:        ln,
		subs:      map[string]*replaySub{},
		lastEnd:   map[any]string{},
		ownerOpen: map[string]int{},
	}
	for _, sub := range pool.Submitters {
		rs := &replaySub{byID: map[string]*replayGroup{}}
		for _, r := range sub.Requests {
			g := &replayGroup{req: r, idle: r.Count}
			rs.groups = append(rs.groups, g)
			rs.byID[r.ID()] = g
		}
		s.subs[sub.Name] = rs
	}
	s.srv.Handle(commands.NEGOTIATE, s.handle)
	// Negotiate opcodes that arrive where the schedd expects a new command.
	for _, op := range []int{commands.END_NEGOTIATE, commands.SEND_JOB_INFO, commands.SEND_RESOURCE_REQUEST_LIST,
		commands.PERMISSION_AND_AD, commands.REJECTED, commands.REJECTED_WITH_REASON} {
		op := op
		s.srv.Handle(op, func(ctx context.Context, c *cedarserver.Conn) error {
			s.mu.Lock()
			after := s.lastEnd[c.Stream]
			if after == "" {
				after = "no open session"
			}
			s.violations = append(s.violations, ReplayViolation{Opcode: op, After: after})
			s.touch()
			s.mu.Unlock()
			return nil // no KeepAlive: the real schedd closes the socket
		})
	}
	go func() { _ = s.srv.Serve(ctx, ln) }()
	go func() { <-ctx.Done(); _ = ln.Close() }()
	return s, nil
}

// Addr is the schedd's sinful string, "<127.0.0.1:port>".
func (s *ReplaySchedd) Addr() string { return "<" + s.ln.Addr().String() + ">" }

// WaitQuiet blocks until at least one NEGOTIATE session was served, none is
// open, and there has been no protocol activity for quiet; or ctx is done.
func (s *ReplaySchedd) WaitQuiet(ctx context.Context, quiet time.Duration) error {
	for {
		s.mu.Lock()
		done := s.sessions > 0 && s.active == 0 && time.Since(s.lastSeen) >= quiet
		s.mu.Unlock()
		if done {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// Sessions is the number of NEGOTIATE headers served so far.
func (s *ReplaySchedd) Sessions() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sessions
}

// MaxOpenSessions is the most NEGOTIATE sessions that were open at once.
func (s *ReplaySchedd) MaxOpenSessions() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.maxOpen
}

// OwnerWaits is the number of NEGOTIATEs that waited for an earlier session of
// the same owner, still open on another connection, to end.
func (s *ReplaySchedd) OwnerWaits() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ownerWaits
}

// Errors returns protocol errors the schedd hit (unexpected opcodes, unknown
// owners or requests, read failures other than a clean close).
func (s *ReplaySchedd) Errors() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.errs...)
}

// Violations returns the protocol violations recorded so far.
func (s *ReplaySchedd) Violations() []ReplayViolation {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]ReplayViolation(nil), s.violations...)
}

// Matches returns every match received, in arrival order.
func (s *ReplaySchedd) Matches() []ReplayMatch {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]ReplayMatch(nil), s.matches...)
}

// Rejects returns every rejection received, in arrival order.
func (s *ReplaySchedd) Rejects() []ReplayReject {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]ReplayReject(nil), s.rejects...)
}

// Outcome summarizes the recorded decisions for comparison.
func (s *ReplaySchedd) Outcome() *ReplayOutcome {
	s.mu.Lock()
	defer s.mu.Unlock()
	o := &ReplayOutcome{Matches: map[string][]string{}, Rejects: map[string][]string{}}
	for _, m := range s.matches {
		o.Matches[m.Submitter] = append(o.Matches[m.Submitter], m.Request+" -> "+m.Slot)
		if m.Surplus {
			o.Surplus = append(o.Surplus, m.Submitter+" "+m.Request+" -> "+m.Slot)
		}
	}
	for _, r := range s.rejects {
		o.Rejects[r.Submitter] = append(o.Rejects[r.Submitter], r.Request)
	}
	o.Violations = append(o.Violations, s.violations...)
	o.MaxOpenSessions = s.maxOpen
	o.OwnerWaits = s.ownerWaits
	for _, v := range o.Matches {
		sort.Strings(v)
	}
	for _, v := range o.Rejects {
		sort.Strings(v)
	}
	return o
}

func (s *ReplaySchedd) touch() {
	s.lastSeen = time.Now()
}

func (s *ReplaySchedd) fail(format string, args ...any) error {
	err := fmt.Errorf("replay schedd: "+format, args...)
	s.mu.Lock()
	s.errs = append(s.errs, err.Error())
	s.mu.Unlock()
	return err
}

func (s *ReplaySchedd) handle(ctx context.Context, c *cedarserver.Conn) error {
	rm := c.Message
	if rm == nil {
		rm = message.NewMessageFromStream(c.Stream)
	}
	header, err := rm.GetClassAd(ctx)
	if err != nil {
		return s.fail("reading NEGOTIATE header: %v", err)
	}
	owner, _ := header.EvaluateAttrString(attrOwner)

	s.mu.Lock()
	s.sessions++
	s.active++
	s.maxOpen = max(s.maxOpen, s.active)
	s.touch()
	sub := s.subs[owner]
	s.mu.Unlock()
	ended := false
	ownerHeld := false
	// release ends this session's hold on its owner and on the open count.
	release := func() {
		if ended {
			return
		}
		ended = true
		s.active--
		if ownerHeld {
			s.ownerOpen[owner]--
		}
		s.touch()
	}
	// endSession marks the session over (the schedd will read the next message
	// as a new command) and keeps the socket.
	endSession := func(how string) {
		s.mu.Lock()
		release()
		s.lastEnd[c.Stream] = how
		s.mu.Unlock()
		c.KeepAlive()
	}
	defer func() {
		s.mu.Lock()
		release()
		s.mu.Unlock()
	}()
	if err := s.waitOwner(ctx, owner); err != nil {
		return s.fail("%s: %v", owner, err)
	}
	ownerHeld = true
	if sub == nil {
		// A real schedd answers an unknown owner with NO_MORE_JOBS on the
		// first request; record it, since the harness never advertises one.
		_ = s.fail("NEGOTIATE for unknown owner %q", owner)
	}

	var groups []*replayGroup
	if sub != nil {
		groups = sub.groups
	}
	cursor := 0
	rejectedAC := map[int]bool{}

	// nextGroup returns the next group with idle jobs whose autocluster was not
	// rejected in this session (schedd nextJob), or nil.
	nextGroup := func() *replayGroup {
		s.mu.Lock()
		defer s.mu.Unlock()
		for cursor < len(groups) {
			g := groups[cursor]
			cursor++
			if g.idle > 0 && !rejectedAC[g.req.AutoClusterID] {
				return g
			}
		}
		return nil
	}
	sendGroup := func(g *replayGroup) error {
		s.mu.Lock()
		count := g.idle
		s.mu.Unlock()
		ad := copyAd(g.req.Ad)
		ad.InsertAttrString(attrOwner, owner)
		ad.InsertAttr(attrClusterID, int64(g.req.Cluster))
		ad.InsertAttr(attrProcID, int64(g.req.Proc))
		ad.InsertAttr(attrAutoClusterID, int64(g.req.AutoClusterID))
		ad.InsertAttr(attrResourceRequestCount, int64(count))
		ad.InsertAttr(attrWantMatchDiagnostics, 2)
		ad.InsertAttrBool(attrWantPslotPreemption, true)
		out := message.NewMessageForStream(c.Stream)
		if err := out.PutInt(ctx, commands.JOB_INFO); err != nil {
			return err
		}
		if err := out.PutClassAd(ctx, ad); err != nil {
			return err
		}
		return out.FinishMessage(ctx)
	}
	sendNoMoreJobs := func() error {
		out := message.NewMessageForStream(c.Stream)
		if err := out.PutInt(ctx, commands.NO_MORE_JOBS); err != nil {
			return err
		}
		return out.FinishMessage(ctx)
	}
	// sendRequests answers a request for n requests. finished reports that it
	// sent NO_MORE_JOBS before any JOB_INFO, which ends the session.
	sendRequests := func(n int) (finished bool, err error) {
		for i := 0; i < n; i++ {
			g := nextGroup()
			if g == nil {
				return i == 0, sendNoMoreJobs()
			}
			if err := sendGroup(g); err != nil {
				return false, err
			}
		}
		return false, nil
	}

	for {
		msg := message.NewMessageFromStream(c.Stream)
		op, err := msg.GetInt(ctx)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return s.fail("%s: reading opcode: %v", owner, err)
		}
		s.mu.Lock()
		s.touch()
		s.mu.Unlock()

		switch op {
		case commands.SEND_JOB_INFO:
			finished, err := sendRequests(1)
			if err != nil {
				return s.fail("%s: SEND_JOB_INFO: %v", owner, err)
			}
			if finished {
				endSession(EndByNoMoreJobsSingle)
				return nil
			}
		case commands.SEND_RESOURCE_REQUEST_LIST:
			n, err := msg.GetInt(ctx)
			if err != nil {
				return s.fail("%s: reading request count: %v", owner, err)
			}
			finished, err := sendRequests(n)
			if err != nil {
				return s.fail("%s: SEND_RESOURCE_REQUEST_LIST: %v", owner, err)
			}
			if finished {
				endSession(EndByNoMoreJobsList)
				return nil
			}
		case commands.PERMISSION_AND_AD:
			rec, err := readMatch(ctx, msg)
			if err != nil {
				return s.fail("%s: %v", owner, err)
			}
			id := fmt.Sprintf("%d.%d", rec.RepCluster, rec.RepProc)
			m := ReplayMatch{Submitter: owner, Request: id, Slot: rec.SlotName, ClaimID: rec.ClaimID, MatchAd: rec.MatchAd}
			s.mu.Lock()
			var g *replayGroup
			if sub != nil {
				g = sub.byID[id]
			}
			switch {
			case g == nil:
				s.errs = append(s.errs, fmt.Sprintf("replay schedd: %s: match for unknown request %s (slot %s)", owner, id, rec.SlotName))
				m.Surplus = true
			case g.idle <= 0:
				m.Surplus = true
			default:
				g.idle--
			}
			s.matches = append(s.matches, m)
			s.mu.Unlock()
		case commands.REJECTED:
			s.mu.Lock()
			s.rejects = append(s.rejects, ReplayReject{Submitter: owner, Reason: "(REJECTED)"})
			s.mu.Unlock()
		case commands.REJECTED_WITH_REASON:
			reason, err := msg.GetString(ctx)
			if err != nil {
				return s.fail("%s: reading reject reason: %v", owner, err)
			}
			rej := ReplayReject{Submitter: owner, Reason: trimReason(reason)}
			if rep, ok := parseRejectRep(reason); ok {
				rej.Request = fmt.Sprintf("%d.%d", rep[0], rep[1])
				s.mu.Lock()
				if sub != nil {
					if g := sub.byID[rej.Request]; g != nil {
						rejectedAC[g.req.AutoClusterID] = true
					}
				}
				s.mu.Unlock()
			}
			s.mu.Lock()
			s.rejects = append(s.rejects, rej)
			s.mu.Unlock()
		case commands.END_NEGOTIATE:
			endSession(EndByEndNegotiate)
			return nil
		default:
			return s.fail("%s: unexpected opcode %d (%s)", owner, op, negotiateOpName(op))
		}
	}
}

// ownerWaitLimit bounds how long a NEGOTIATE waits for its owner's earlier
// session to end. The negotiator wrote that session's last message before it
// started the new one, so the wait is only for this process to read it; a
// timeout means the negotiator held two sessions of one owner open at once.
const ownerWaitLimit = 30 * time.Second

// waitOwner blocks until no other session of owner is open, then counts this
// one as open.
func (s *ReplaySchedd) waitOwner(ctx context.Context, owner string) error {
	deadline := time.Now().Add(ownerWaitLimit)
	waited := false
	for {
		s.mu.Lock()
		if s.ownerOpen[owner] == 0 {
			s.ownerOpen[owner]++
			if waited {
				s.ownerWaits++
			}
			s.mu.Unlock()
			return nil
		}
		s.mu.Unlock()
		waited = true
		if time.Now().After(deadline) {
			return fmt.Errorf("NEGOTIATE while another session of the owner stayed open for %v", ownerWaitLimit)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Millisecond):
		}
	}
}

// FormatOutcome renders an outcome as sorted text, one line per decision, for
// test logs and divergence reports.
func FormatOutcome(o *ReplayOutcome) string {
	var b strings.Builder
	names := make([]string, 0, len(o.Matches))
	for n := range o.Matches {
		names = append(names, n)
	}
	for n := range o.Rejects {
		if _, ok := o.Matches[n]; !ok {
			names = append(names, n)
		}
	}
	sort.Strings(names)
	for _, n := range names {
		fmt.Fprintf(&b, "%s: %d matches, %d rejects\n", n, len(o.Matches[n]), len(o.Rejects[n]))
		for _, m := range o.Matches[n] {
			fmt.Fprintf(&b, "  match  %s\n", m)
		}
		for _, r := range o.Rejects[n] {
			fmt.Fprintf(&b, "  reject %s\n", r)
		}
	}
	for _, x := range o.Surplus {
		fmt.Fprintf(&b, "  SURPLUS %s\n", x)
	}
	for _, v := range o.Violations {
		fmt.Fprintf(&b, "  PROTOCOL VIOLATION %s\n", v)
	}
	fmt.Fprintf(&b, "  sessions open at once: %d; NEGOTIATEs that waited for the owner's earlier session: %d\n", o.MaxOpenSessions, o.OwnerWaits)
	return b.String()
}
