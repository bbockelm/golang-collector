// Package negtest provides an in-process, pure-Go schedd-side NEGOTIATE server
// for exercising the negotiator's client-side protocol without a real schedd.
//
// LoopbackSchedd is a faithful re-implementation of the wire behavior in
// golang-ap/internal/negotiate/negotiate.go (which is internal to another
// module and cannot be imported): it reads the NEGOTIATE header, answers
// SEND_RESOURCE_REQUEST_LIST / SEND_JOB_INFO with batched JOB_INFO ads carrying
// _condor_RESOURCE_COUNT (one NO_MORE_JOBS at the cursor end), assigns each
// PERMISSION_AND_AD to the next member of the matched request group, records
// REJECTED_WITH_REASON suffixes, and keeps the socket alive after END_NEGOTIATE
// for warm reuse -- so the next NEGOTIATE arrives as a bare command int on the
// still-encrypted session. Like the C++ schedd (schedd_negotiate.cpp), it also
// ends the session, keeping the socket, when it answers a request batch with
// NO_MORE_JOBS and no JOB_INFO; the negotiator then sends no END_NEGOTIATE.
//
// A scripted round is one request list and the decisions about it, which the
// negotiator may spread over two NEGOTIATE sessions: a prefetch session that
// fetches the list and ends, and a delivery session that sends the matches and
// rejections (Matchmaker::prefetchResourceRequestLists, then
// Matchmaker::negotiate). A session whose first message is a fetch starts the
// next scripted round; one that starts with a decision or END_NEGOTIATE
// continues its owner's latest round, as the real schedd resolves a match by
// the request id it carries rather than by session.
//
// It is deliberately not a _test.go file so Phase 5/6 cycle and daemon tests in
// other packages can import and drive it.
package negtest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/PelicanPlatform/classad/classad"

	"github.com/htcondor/cedar/commands"
	"github.com/htcondor/cedar/message"
	"github.com/htcondor/cedar/rpctrace"
	"github.com/htcondor/cedar/security"
	cedarserver "github.com/htcondor/cedar/server"
)

// Job is a (cluster, proc) job id offered as a member of a request group.
type Job struct{ Cluster, Proc int }

// J is a shorthand constructor for a Job (keeps test group literals compact
// while keeping go vet's unkeyed-fields check happy).
func J(cluster, proc int) Job { return Job{Cluster: cluster, Proc: proc} }

// Group is one resource-request group the schedd offers in a round. Only the
// representative (RepCluster/RepProc) and the count (len(Members)) go on the
// wire; Members lets the loopback assign successive PERMISSION_AND_AD matches to
// distinct jobs exactly as the real schedd's nextIdle does.
type Group struct {
	RepCluster, RepProc int
	AutoClusterID       int
	Members             []Job
	// RepAd, if set, is offered verbatim (with the id/count attrs stamped on
	// top); otherwise a minimal representative ad is built.
	RepAd *classad.ClassAd
}

// MatchRecord captures one PERMISSION_AND_AD the negotiator delivered.
type MatchRecord struct {
	ClaimID string
	Extra   string
	// RepCluster/RepProc are the representative id read back from the match ad.
	RepCluster, RepProc int
	// HasCondorSpelling / HasPlainSpelling record which resource-request id
	// attribute spellings the negotiator stamped (both must be present).
	HasCondorSpelling bool
	HasPlainSpelling  bool
	// Assigned* is the group member this match was assigned to (-1,-1 for a
	// surplus match beyond the group's members).
	AssignedCluster, AssignedProc int
	SlotName                      string
	MatchAd                       *classad.ClassAd
}

// RejectRecord captures one REJECTED / REJECTED_WITH_REASON.
type RejectRecord struct {
	Reason              string // reason with the id suffix trimmed off
	RawReason           string // full reason as received
	RepCluster, RepProc int
	HasRep              bool
}

// RoundLog is the record of one scripted round (header + outcomes), which may
// span a prefetch session and a delivery session.
type RoundLog struct {
	Owner string
	// User is the identity the connection serving the round authenticated as
	// ("" when it did not authenticate).
	User    string
	Header  *classad.ClassAd
	Matches []MatchRecord
	Rejects []RejectRecord
}

// Negotiate-protocol attribute names the schedd side reads/writes.
const (
	attrOwner                = "Owner"
	attrClusterID            = "ClusterId"
	attrProcID               = "ProcId"
	attrAutoClusterID        = "AutoClusterId"
	attrResourceRequestCount = "_condor_RESOURCE_COUNT"
	attrCondorResReqCluster  = "_condor_RESOURCE_CLUSTER"
	attrCondorResReqProc     = "_condor_RESOURCE_PROC"
	attrPlainResReqCluster   = "ResourceRequestCluster"
	attrPlainResReqProc      = "ResourceRequestProc"
	attrName                 = "Name"
	attrWantMatchDiagnostics = "WantMatchDiagnostics"
	attrWantPslotPreemption  = "WantPslotPreemption"
)

// LoopbackSchedd is a running in-process NEGOTIATE server.
type LoopbackSchedd struct {
	srv *cedarserver.Server
	ln  *countingListener
	sec *security.SecurityConfig
	seq atomic.Int64

	mu             sync.Mutex
	start          time.Time // startup time stamped into minted capabilities
	rounds         [][]Group
	roundIdx       int
	logs           []*RoundLog
	latest         map[string]*loopRound // each owner's latest round
	open           int                   // sessions between NEGOTIATE and their end
	maxOpen        int                   // most sessions open at once
	dropAfterRound int                   // if >0, close the socket (no keepalive) once this many rounds have completed
	completed      int64                 // atomic: sessions that ended (END_NEGOTIATE or bare NO_MORE_JOBS)
	traces         []rpctrace.TraceContext
}

// loopRound is one scripted round's state, shared by the sessions that serve
// it (one at a time).
type loopRound struct {
	idx    int
	groups []Group
	cursor int
	byRep  map[[2]int]*gstate
	last   *gstate
	rlog   *RoundLog
}

// Option configures a LoopbackSchedd at Start.
type Option func(*startConfig)

type startConfig struct {
	ln  *countingListener
	sec *security.SecurityConfig
}

// WithTap records every byte the schedd reads off the wire (the negotiator->
// schedd direction, which carries the PERMISSION_AND_AD claim string) so a test
// can assert secrets never travel in cleartext.
func WithTap() Option { return func(c *startConfig) { c.ln.tap = &bytes.Buffer{} } }

// WithServerSecurity replaces ServerSecurity() as the schedd's security
// config. Its SessionCache, if set, is where MintNegotiatorCapability
// registers sessions.
func WithServerSecurity(sec *security.SecurityConfig) Option {
	return func(c *startConfig) { c.sec = sec }
}

// countingListener wraps a net.Listener to count accepted connections (so tests
// can prove warm-socket reuse) and optionally tee the bytes read from each
// accepted connection into a shared buffer (the wire tap).
type countingListener struct {
	net.Listener
	conns int64
	mu    sync.Mutex
	tap   *bytes.Buffer // nil unless WithTap
}

func (l *countingListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	atomic.AddInt64(&l.conns, 1)
	if l.tap == nil {
		return c, nil
	}
	return &tappedConn{Conn: c, l: l}, nil
}

// tappedConn tees Read into the listener's tap buffer.
type tappedConn struct {
	net.Conn
	l *countingListener
}

func (t *tappedConn) Read(b []byte) (int, error) {
	n, err := t.Conn.Read(b)
	if n > 0 {
		t.l.mu.Lock()
		t.l.tap.Write(b[:n])
		t.l.mu.Unlock()
	}
	return n, err
}

// ServerSecurity is the schedd-side security config: unauthenticated but
// AES-encrypted, so PERMISSION_AND_AD claim strings never hit the wire in the
// clear. The negotiator dials with a matching config (ClientSecurity).
func ServerSecurity() *security.SecurityConfig {
	return &security.SecurityConfig{
		AuthMethods:    []security.AuthMethod{security.AuthNone},
		Authentication: security.SecurityOptional,
		CryptoMethods:  []security.CryptoMethod{security.CryptoAES},
		Encryption:     security.SecurityRequired,
		Integrity:      security.SecurityOptional,
	}
}

// ClientSecurity is the matching negotiator-side config (Command is filled in by
// the session factory per dial).
func ClientSecurity() *security.SecurityConfig {
	return &security.SecurityConfig{
		AuthMethods:    []security.AuthMethod{security.AuthNone},
		Authentication: security.SecurityOptional,
		CryptoMethods:  []security.CryptoMethod{security.CryptoAES},
		Encryption:     security.SecurityRequired,
		Integrity:      security.SecurityOptional,
	}
}

// Start launches a loopback schedd on a fresh 127.0.0.1 port. It serves until
// ctx is cancelled. rounds is the per-round plan: round i offers rounds[i]
// (rounds beyond the slice offer nothing -> immediate NO_MORE_JOBS).
func Start(ctx context.Context, rounds [][]Group, opts ...Option) (*LoopbackSchedd, error) {
	base, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	cfg := &startConfig{ln: &countingListener{Listener: base}, sec: ServerSecurity()}
	for _, o := range opts {
		o(cfg)
	}
	ln := cfg.ln
	l := &LoopbackSchedd{
		srv:    cedarserver.New(cfg.sec),
		ln:     ln,
		sec:    cfg.sec,
		start:  time.Now(),
		rounds: rounds,
		latest: map[string]*loopRound{},
	}
	l.srv.Handle(commands.NEGOTIATE, l.handle)
	l.srv.TraceCommand = l.observeTrace
	go func() { _ = l.srv.Serve(ctx, ln) }()
	return l, nil
}

// observeTrace is the server's TraceCommand: it records the trace context each
// command's handshake carried, and traces nothing itself.
func (l *LoopbackSchedd) observeTrace(ctx context.Context, cmd cedarserver.TracedCommand) (context.Context, func(cedarserver.TraceResult)) {
	if !cmd.FollowOn && cmd.Trace.IsValid() {
		l.mu.Lock()
		l.traces = append(l.traces, cmd.Trace)
		l.mu.Unlock()
	}
	return ctx, nil
}

// TraceContexts returns the trace contexts the NEGOTIATE handshakes carried, in
// the order they arrived. A command on a kept-alive socket carries none.
func (l *LoopbackSchedd) TraceContexts() []rpctrace.TraceContext {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]rpctrace.TraceContext(nil), l.traces...)
}

// Addr is the schedd's dial address ("127.0.0.1:port").
func (l *LoopbackSchedd) Addr() string { return l.ln.Addr().String() }

// NewIncarnation advances the startup time stamped into capabilities minted
// afterwards, as a restarted schedd's would differ. The server keeps its open
// sockets and sessions.
func (l *LoopbackSchedd) NewIncarnation() {
	l.mu.Lock()
	l.start = l.start.Add(time.Second)
	l.mu.Unlock()
}

// MintNegotiatorCapability mints the security session a schedd publishes in
// its submitter ads for the negotiator, as Scheduler::SetupNegotiatorSession
// does (schedd.cpp): id "<addr>#<startup time>#<sequence>", valid for
// NEGOTIATE only, authenticating its holder as
// security.NegotiatorSideMatchSessionFQU. It returns the capability (the
// submitter ad's Capability). The session lives in the schedd's session cache
// (WithServerSecurity's SessionCache, else cedar's global cache).
func (l *LoopbackSchedd) MintNegotiatorCapability(lifetime time.Duration) (string, error) {
	l.mu.Lock()
	start := l.start
	l.mu.Unlock()
	cache := l.sec.SessionCache
	if cache == nil {
		cache = security.GetSessionCache()
	}
	m, err := security.MintClaimSession(cache, security.MintClaimOptions{
		Sinful:        "<" + l.Addr() + ">",
		Birthdate:     start.Unix(),
		SequenceNum:   int(l.seq.Add(1)),
		PeerFQU:       security.NegotiatorSideMatchSessionFQU,
		ValidCommands: []int{commands.NEGOTIATE},
		Lifetime:      lifetime,
	})
	if err != nil {
		return "", err
	}
	return m.ClaimID(), nil
}

// Conns returns the number of connections accepted so far (each fresh dial is
// one; warm-socket reuse across rounds does not increment it).
func (l *LoopbackSchedd) Conns() int { return int(atomic.LoadInt64(&l.ln.conns)) }

// WireBytes returns a copy of every byte read off the wire so far (only
// populated when started WithTap).
func (l *LoopbackSchedd) WireBytes() []byte {
	l.ln.mu.Lock()
	defer l.ln.mu.Unlock()
	if l.ln.tap == nil {
		return nil
	}
	return append([]byte(nil), l.ln.tap.Bytes()...)
}

// DropWarmAfter makes the server close the connection (skip keepalive) once n
// rounds have completed on it, simulating a schedd that dropped the kept-alive
// socket between cycles. Used to exercise the negotiator's transparent re-dial.
func (l *LoopbackSchedd) DropWarmAfter(n int) {
	l.mu.Lock()
	l.dropAfterRound = n
	l.mu.Unlock()
}

// WaitRounds blocks until at least n NEGOTIATE sessions have ended
// (END_NEGOTIATE processed, or the session ended on a bare NO_MORE_JOBS) or ctx
// is done. Because matches and rejects are recorded before the session ends on
// the same handler goroutine, once n equals the sessions the negotiator began,
// every RoundLog is stable and safe to read.
func (l *LoopbackSchedd) WaitRounds(ctx context.Context, n int) error {
	for atomic.LoadInt64(&l.completed) < int64(n) {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
	return nil
}

// MaxOpenSessions is the most NEGOTIATE sessions that were open at once.
func (l *LoopbackSchedd) MaxOpenSessions() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.maxOpen
}

// Logs returns the per-round logs in the order rounds were served.
func (l *LoopbackSchedd) Logs() []*RoundLog {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]*RoundLog, len(l.logs))
	copy(out, l.logs)
	return out
}

// gstate tracks one offered group's match-assignment cursor for a round.
type gstate struct {
	g         Group
	assignIdx int
	rejected  bool
}

func (l *LoopbackSchedd) handle(ctx context.Context, c *cedarserver.Conn) error {
	rm := c.Message
	if rm == nil {
		rm = message.NewMessageFromStream(c.Stream)
	}
	header, err := rm.GetClassAd(ctx)
	if err != nil {
		return fmt.Errorf("loopback: reading header: %w", err)
	}
	owner, _ := header.EvaluateAttrString(attrOwner)
	if owner == "" {
		return errors.New("loopback: header missing Owner")
	}

	user := ""
	if c.Negotiation != nil {
		user = c.Negotiation.User
	}
	l.mu.Lock()
	l.open++
	l.maxOpen = max(l.maxOpen, l.open)
	dropAfter := l.dropAfterRound
	l.mu.Unlock()
	sessionOpen := true
	closeSession := func() {
		l.mu.Lock()
		if sessionOpen {
			sessionOpen = false
			l.open--
		}
		l.mu.Unlock()
	}
	defer closeSession()

	// r is the round this session serves, chosen by its first message.
	var r *loopRound
	newRound := func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		idx := l.roundIdx
		l.roundIdx++
		var groups []Group
		if idx < len(l.rounds) {
			groups = l.rounds[idx]
		}
		rlog := &RoundLog{Owner: owner, Header: header, User: user}
		l.logs = append(l.logs, rlog)
		r = &loopRound{idx: idx, groups: groups, byRep: map[[2]int]*gstate{}, rlog: rlog}
		l.latest[owner] = r
	}
	continueRound := func() {
		l.mu.Lock()
		r = l.latest[owner]
		l.mu.Unlock()
		if r == nil {
			newRound()
		}
	}

	sendGroup := func(g Group) error {
		ad := classad.New()
		if g.RepAd != nil {
			for _, name := range g.RepAd.GetAttributes() {
				if expr, ok := g.RepAd.Lookup(name); ok {
					ad.InsertExpr(name, expr)
				}
			}
		}
		_ = ad.Set(attrClusterID, int64(g.RepCluster))
		_ = ad.Set(attrProcID, int64(g.RepProc))
		_ = ad.Set(attrAutoClusterID, int64(g.AutoClusterID))
		_ = ad.Set(attrResourceRequestCount, int64(len(g.Members)))
		_ = ad.Set(attrWantMatchDiagnostics, int64(2))
		_ = ad.Set(attrWantPslotPreemption, true)
		gs := &gstate{g: g}
		r.byRep[[2]int{g.RepCluster, g.RepProc}] = gs
		r.last = gs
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
	// sendRequests answers one request batch. ended reports that the batch was
	// a bare NO_MORE_JOBS, which ends the round on the schedd side.
	sendRequests := func(n int) (ended bool, err error) {
		for i := 0; i < n; i++ {
			if r.cursor >= len(r.groups) {
				return i == 0, sendNoMoreJobs()
			}
			if err := sendGroup(r.groups[r.cursor]); err != nil {
				return false, err
			}
			r.cursor++
		}
		return false, nil
	}
	// finishRound publishes the session's end so WaitRounds callers can
	// safely read the log, then keeps the socket for the negotiator's next
	// session unless asked to drop it after this many rounds (re-dial test).
	finishRound := func() error {
		closeSession()
		atomic.AddInt64(&l.completed, 1)
		if dropAfter > 0 && r.idx+1 >= dropAfter {
			return nil
		}
		c.KeepAlive()
		return nil
	}

	for {
		msg := message.NewMessageFromStream(c.Stream)
		op, err := msg.GetInt(ctx)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return fmt.Errorf("loopback: reading opcode: %w", err)
		}
		if r == nil {
			switch op {
			case commands.SEND_JOB_INFO, commands.SEND_RESOURCE_REQUEST_LIST:
				newRound()
			default:
				continueRound()
			}
		}

		switch op {
		case commands.SEND_JOB_INFO:
			ended, err := sendRequests(1)
			if err != nil {
				return err
			}
			if ended {
				return finishRound()
			}
		case commands.SEND_RESOURCE_REQUEST_LIST:
			n, err := msg.GetInt(ctx)
			if err != nil {
				return fmt.Errorf("loopback: reading request count: %w", err)
			}
			ended, err := sendRequests(n)
			if err != nil {
				return err
			}
			if ended {
				return finishRound()
			}
		case commands.PERMISSION_AND_AD:
			rec, err := readMatch(ctx, msg)
			if err != nil {
				return err
			}
			assignMatch(r.byRep, &rec)
			l.mu.Lock()
			r.rlog.Matches = append(r.rlog.Matches, rec)
			l.mu.Unlock()
		case commands.REJECTED:
			rec := RejectRecord{}
			if r.last != nil {
				r.last.rejected = true
				rec.RepCluster, rec.RepProc = r.last.g.RepCluster, r.last.g.RepProc
				rec.HasRep = true
			}
			l.mu.Lock()
			r.rlog.Rejects = append(r.rlog.Rejects, rec)
			l.mu.Unlock()
		case commands.REJECTED_WITH_REASON:
			reason, err := msg.GetString(ctx)
			if err != nil {
				return fmt.Errorf("loopback: reading reject reason: %w", err)
			}
			rec := RejectRecord{RawReason: reason, Reason: trimReason(reason)}
			if rep, ok := parseRejectRep(reason); ok {
				rec.RepCluster, rec.RepProc, rec.HasRep = rep[0], rep[1], true
				if gs := r.byRep[rep]; gs != nil {
					gs.rejected = true
				}
			} else if r.last != nil {
				r.last.rejected = true
			}
			l.mu.Lock()
			r.rlog.Rejects = append(r.rlog.Rejects, rec)
			l.mu.Unlock()
		case commands.END_NEGOTIATE:
			return finishRound()
		default:
			return fmt.Errorf("loopback: unexpected opcode %d (%s)", op, commands.GetCommandName(op))
		}
	}
}

// assignMatch resolves a match to the next unassigned member of its group,
// mirroring the schedd's nextIdle (all members are treated as still-idle here).
func assignMatch(byRep map[[2]int]*gstate, rec *MatchRecord) {
	rec.AssignedCluster, rec.AssignedProc = -1, -1
	gs := byRep[[2]int{rec.RepCluster, rec.RepProc}]
	if gs == nil || gs.rejected {
		return
	}
	if gs.assignIdx < len(gs.g.Members) {
		m := gs.g.Members[gs.assignIdx]
		gs.assignIdx++
		rec.AssignedCluster, rec.AssignedProc = m.Cluster, m.Proc
	}
}

func readMatch(ctx context.Context, msg *message.Message) (MatchRecord, error) {
	claimBlob, err := msg.GetString(ctx)
	if err != nil {
		return MatchRecord{}, fmt.Errorf("loopback: reading claim id: %w", err)
	}
	ad, err := msg.GetClassAd(ctx)
	if err != nil {
		return MatchRecord{}, fmt.Errorf("loopback: reading match ad: %w", err)
	}
	rec := MatchRecord{MatchAd: ad, ClaimID: claimBlob}
	if i := strings.IndexByte(claimBlob, ' '); i >= 0 {
		rec.ClaimID = claimBlob[:i]
		rec.Extra = strings.TrimSpace(claimBlob[i+1:])
	}
	cc, okcc := ad.EvaluateAttrInt(attrCondorResReqCluster)
	cp, okcp := ad.EvaluateAttrInt(attrCondorResReqProc)
	rec.HasCondorSpelling = okcc && okcp
	pc, okpc := ad.EvaluateAttrInt(attrPlainResReqCluster)
	pp, okpp := ad.EvaluateAttrInt(attrPlainResReqProc)
	rec.HasPlainSpelling = okpc && okpp
	// Resolve the representative id from the _condor_ spelling (the one
	// golang-ap's readMatch trusts), falling back to the plain spelling.
	switch {
	case rec.HasCondorSpelling:
		rec.RepCluster, rec.RepProc = int(cc), int(cp)
	case rec.HasPlainSpelling:
		rec.RepCluster, rec.RepProc = int(pc), int(pp)
	}
	rec.SlotName, _ = ad.EvaluateAttrString(attrName)
	return rec, nil
}

// parseRejectRep extracts "cluster.proc" from "reason |autocluster|cluster.proc|".
func parseRejectRep(reason string) ([2]int, bool) {
	parts := strings.Split(reason, "|")
	if len(parts) < 3 {
		return [2]int{}, false
	}
	jid := strings.TrimSpace(parts[2])
	dot := strings.IndexByte(jid, '.')
	if dot < 0 {
		return [2]int{}, false
	}
	c, err1 := strconv.Atoi(jid[:dot])
	p, err2 := strconv.Atoi(jid[dot+1:])
	if err1 != nil || err2 != nil {
		return [2]int{}, false
	}
	return [2]int{c, p}, true
}

func trimReason(reason string) string {
	if i := strings.IndexByte(reason, '|'); i >= 0 {
		return strings.TrimSpace(reason[:i])
	}
	return reason
}
