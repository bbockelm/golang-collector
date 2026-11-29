package server

import (
	"context"
	"log/slog"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/htcondor/cedar/commands"
	"github.com/htcondor/cedar/security"
	htcondor "github.com/htcondor/golang-htcondor"
	"go.opentelemetry.io/otel/trace"

	"github.com/bbockelm/golang-collector/tracing"
	"github.com/bbockelm/golang-collector/tracing/cedarhook"
)

// viewQueueDepth bounds how many ads may be queued for a single view collector
// before new forwards are dropped. Forwarding is best-effort (a view collector is
// a secondary, aggregating sink); the primary store must never block on a slow or
// unreachable view host, so we drop-and-log rather than apply backpressure.
const viewQueueDepth = 4096

// Forwarder relays ad updates and invalidations on to one or more CONDOR_VIEW_HOST
// collectors, exactly like the C++ collector's view forwarding. Each view host has
// its own bounded queue and worker goroutine, so a slow host cannot block the
// others or the primary store, and per-host ordering is preserved.
//
// A nil *Forwarder is valid and forwards nothing, so callers with no view hosts
// need no special-casing.
type Forwarder struct {
	hosts []*viewHost
}

type viewHost struct {
	addr string
	col  *htcondor.Collector
	sec  *security.SecurityConfig
	ctx  context.Context
	ch   chan forwardItem
}

// forwardItem is one queued forward. span is the sampled update or invalidate span
// that queued it, or zero; queued is when, set only with span.
type forwardItem struct {
	cmd    int
	ad     *classad.ClassAd
	span   tracing.SpanRef
	queued time.Time
}

// NewForwarder builds a Forwarder that relays to each address in addrs, securing
// each connection with sec. It returns nil if addrs is empty (nothing to forward
// to). The caller is responsible for excluding this collector's own address to
// avoid a forwarding loop.
func NewForwarder(addrs []string, sec *security.SecurityConfig) *Forwarder {
	if len(addrs) == 0 {
		return nil
	}
	f := &Forwarder{}
	for _, addr := range addrs {
		vh := &viewHost{
			addr: addr,
			col:  htcondor.NewCollector(addr),
			sec:  sec,
			ctx:  htcondor.WithSecurityConfig(context.Background(), sec),
			ch:   make(chan forwardItem, viewQueueDepth),
		}
		go vh.run()
		f.hosts = append(f.hosts, vh)
	}
	return f
}

// forwardText parses a raw old-ClassAd wire body and enqueues it for every view
// host under command cmd. Parsing happens once here (view forwarding is opt-in, so
// the streaming store path stays parse-free when no view host is configured).
// ctx is the handler's: a sampled span on it becomes the forward's parent.
func (f *Forwarder) forwardText(ctx context.Context, cmd int, text string) {
	if f == nil {
		return
	}
	ad, err := classad.ParseOld(text)
	if err != nil {
		slog.Warn("view forward: could not parse ad", "err", err)
		return
	}
	f.forward(ctx, cmd, ad)
}

// forward enqueues ad for every view host under command cmd, dropping (with a log,
// and an event on ctx's span) for any host whose queue is full.
func (f *Forwarder) forward(ctx context.Context, cmd int, ad *classad.ClassAd) {
	if f == nil {
		return
	}
	item := forwardItem{cmd: cmd, ad: ad, span: tracing.RefFromContext(ctx)}
	if item.span.IsValid() {
		item.queued = time.Now()
	}
	for _, vh := range f.hosts {
		select {
		case vh.ch <- item:
		default:
			slog.Warn("view forward: queue full, dropping ad", "host", vh.addr)
			if item.span.IsValid() {
				trace.SpanFromContext(ctx).AddEvent(eventForwardDropped)
			}
		}
	}
}

// run drains a view host's queue, advertising each item with its original command.
func (vh *viewHost) run() {
	for item := range vh.ch {
		vh.send(item)
	}
}

// send advertises one item. A traced item (one queued by a sampled update or
// invalidate span) is sent under a collector.forward client span, a child of that
// span even though it has ended: the forward is the update's own work, done later.
// The span's context rides in the forward's CEDAR handshake (cedarhook.
// OutgoingTraceContext), so a view host that honours it records its spans in the
// same trace.
func (vh *viewHost) send(item forwardItem) {
	ctx := vh.ctx
	span := tracing.NoSpan()
	if item.span.IsValid() && tracing.Enabled() {
		ctx = trace.ContextWithSpanContext(ctx, item.span.SpanContext())
		ctx, span = tracing.StartChild(ctx, spanForward, trace.SpanKindClient, trace.WithAttributes(
			tracing.AttrCommand.String(commandName(item.cmd)),
			tracing.AttrForwardWaitMS.Float64(ms(time.Since(item.queued))),
		))
		if vh.sec != nil {
			// A copy per traced forward, so the configuration the forwarder was given
			// is never written and an untraced forward sends exactly what it did.
			sec := *vh.sec
			sec.TraceContext = cedarhook.OutgoingTraceContext
			ctx = htcondor.WithSecurityConfig(ctx, &sec)
		}
	}
	err := vh.col.Advertise(ctx, item.ad, &htcondor.AdvertiseOptions{Command: commands.CommandType(item.cmd)})
	tracing.SetError(span, err)
	span.End()
	if err != nil {
		slog.Warn("view forward: advertise failed", "host", vh.addr, "err", err)
	}
}
