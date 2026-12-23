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
//   - END_NEGOTIATE keeps the socket for the negotiator's next NEGOTIATE.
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
	errs     []string
	matches  []ReplayMatch
	rejects  []ReplayReject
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
		srv:  cedarserver.New(ReplayServerSecurity()),
		ln:   ln,
		subs: map[string]*replaySub{},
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

// Errors returns protocol errors the schedd hit (unexpected opcodes, unknown
// owners or requests, read failures other than a clean close).
func (s *ReplaySchedd) Errors() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.errs...)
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
	s.touch()
	sub := s.subs[owner]
	s.mu.Unlock()
	ended := false
	defer func() {
		s.mu.Lock()
		if !ended {
			s.active--
		}
		s.touch()
		s.mu.Unlock()
	}()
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
	sendRequests := func(n int) error {
		for i := 0; i < n; i++ {
			g := nextGroup()
			if g == nil {
				return sendNoMoreJobs()
			}
			if err := sendGroup(g); err != nil {
				return err
			}
		}
		return nil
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
			if err := sendRequests(1); err != nil {
				return s.fail("%s: SEND_JOB_INFO: %v", owner, err)
			}
		case commands.SEND_RESOURCE_REQUEST_LIST:
			n, err := msg.GetInt(ctx)
			if err != nil {
				return s.fail("%s: reading request count: %v", owner, err)
			}
			if err := sendRequests(n); err != nil {
				return s.fail("%s: SEND_RESOURCE_REQUEST_LIST: %v", owner, err)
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
			s.mu.Lock()
			s.active--
			ended = true
			s.touch()
			s.mu.Unlock()
			c.KeepAlive()
			return nil
		default:
			return s.fail("%s: unexpected opcode %d (%s)", owner, op, commands.GetCommandName(op))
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
	return b.String()
}
