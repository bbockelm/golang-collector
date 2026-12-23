# OpenTelemetry tracing for htc-collector

Status: implemented. The first part (queries, store flushes, dbrpc propagation)
needed nothing from cedar and landed with this document. The rest (updates,
invalidations, forwards, the CEDAR server span, watch) waited for cedar's trace
hooks and landed with cedar v0.7.19. See [What landed](#what-landed), and
[What cedar provides](#what-cedar-provides-v0719) for where cedar's API turned out
different from what this document first asked for. Collector line numbers are at the
head of the PR that implemented the cedar phase; cedar line numbers are at v0.7.19.

## Goals and non-goals

The goal is for a request that some caller traced to show up in the collector's
trace: a QUERY from a traced client, or an UPDATE from a traced daemon. The trace
should show where the collector spent its time: matching, writing to the client,
waiting on the ad database, or forwarding to a view host. An operator can also turn
on a small sample of the collector's own work (queries, store flushes) when no
caller traces.

Non-goals:

- A trace per ad update. Updates arrive by the thousand per second, and metrics
  already cover their rate and latency (`store/metrics.go`).
- Recording what an ad or a query says. Spans leave the host. See
  [Attributes](#attributes).
- The negotiator's cycle is covered in [The negotiator](#the-negotiator), not here.

## What already exists

| Component | Where | Shape |
| --- | --- | --- |
| HTTP API server | golang-htcondor `webapi/tracing`, `webapi/httpserver/spans.go` | `otelhttp` server spans, child spans per operation, `ParentBased(TraceIDRatioBased(HTTP_API_OTEL_SAMPLE_RATIO))`, propagates to dbrpc with `dbrpc.WithTraceContext` |
| htcondordb | htcondordb `tracing/`, `server/server.go` | `dbrpc.ServeOptions.TraceRequest` hook builds a server span per traced dbrpc request; `ParentBased(NeverSample)`; honours only `HTCONDORDB_OTEL_TRUSTED_PEERS`; bearer token from `HTCONDORDB_OTEL_TOKEN_FILE` read with `droppriv.OpenAsRoot` |
| dbrpc (classad v0.45.0) | `dbrpc/frameext.go` | binary W3C trace context in a request-frame extension; client sends it only when sampled and the server advertises the feature |
| cedar (v0.7.19) | `rpctrace/`, `server/trace.go`, `security/auth.go` | W3C trace context as the `TraceParent` attribute of the client's security ad, a `Server.TraceCommand` hook called for every command, `SecurityConfig.TraceContext` on the client (see [What cedar provides](#what-cedar-provides-v0719)) |

## How the collector receives requests

Two facts about cedar dispatch shape the whole design:

1. **Trace context can only arrive with a handshake.** cedar's `ServeConn`
   (`cedar@v0.7.19/server/server.go:704`) runs the security handshake (`:769`),
   builds a `Conn` (`:827`) and calls the handler (`:835`). The collector's update
   and invalidate handlers call `c.KeepAlive()` (`server/server.go:88`, `:201`,
   `:675`), so cedar then reads the *next* command integer on the same session
   (`:852` in cedar) and dispatches it with **no new handshake**. A daemon streams its schedd ad and
   every submitter ad down one socket this way. A C++ collector forwarding to us as
   a view host streams the whole pool's update feed down one socket. A trace context
   in the security ClassAd therefore belongs to the first command on a connection.
   No later command on that connection carries one of its own.
2. **Updates are buffered.** `updateHandler` calls `st.UpdateOldText`
   (`server/server.go:119`). For a `BufferedBackend` that is `enqueue`
   (`store/batch.go:310`), which returns at once. The write to storage
   happens later in a flush on the background writer (`store/batch.go:286`, `:291`)
   that carries up to `COLLECTOR_BATCH_MAX_ADS` ads from many senders. An update's
   storage cost is not on its own call stack.

## Where spans belong

### Queries (QUERY_\*, QUERY_MULTIPLE_\*)

| Span | Kind | Where | Status |
| --- | --- | --- | --- |
| `collector.query` | server (internal under a cedar server span) | `queryHandler`, `server/server.go:246` | landed |
| `collector.query` with `collector.query.table` children | server, internal children | `multiQueryHandler`, `server/server.go:287` | landed |
| `collector.store.flush` (read-triggered) | internal, child of the query | `flushLocked`, `store/batch.go:452` via `tryFlush` | landed |
| `dbrpc.<Op>` in htcondordb | server, child of the query | dbrpc client option at `store/rpcbackend.go:271` | landed (htcondordb records it) |

The span starts after the query ad is read, so the read of the query ad is not
part of it, and ends when the handler returns. `relay` (`server/server.go:344`)
measures only when the span is recording. It picks up the read path that served the
query (`condor.query.path`: `wire_rows` at `:410` through `materialized` at `:527`),
the ads and rendered bytes sent, and the time spent in client writes. The "matching
phase" is the rest of the time: `match_ms = duration - write_ms`. That is the time
spent waiting on the store for the next matching ad. For the remote database it
includes the round trips. For the in-memory and embedded stores it is constraint
evaluation and decompression. `first_ad_ms` separates time to the first match from
streaming.

**DB-backend path.** For `COLLECTOR_STORE=db` the query's context reaches the
dbrpc client through `withRetry` (`store/rpcbackend.go:341`) and
`streamWireTable` (`:1426`). With `dbrpc.WithTraceContext` (`:271`), htcondordb
records each round trip as a child of `collector.query`, with its scan counters
(segments pruned, records visited, ...). The collector does not repeat those
counters. A retry shows up as a second dbrpc child under the same query. The
embedded `DBBackend` (`store/dbbackend.go:204`) and the in-memory store run
in-process and need no span of their own: the query span covers them.

**Locally rooted queries.** Most queries come from C++ tools (`condor_status`)
that send no trace context. Before cedar lands, and for such clients afterwards,
`COLLECTOR_OTEL_SAMPLE_RATIO` roots a trace for that fraction of queries. Queries
run at human or negotiator-cycle rate, so even 1.0 is a modest volume.

### Updates (UPDATE_\*, UPDATE_STARTD_AD_WITH_ACK)

| Span | Kind | Where | Status |
| --- | --- | --- | --- |
| `cedar.server` for the traced command | server | `tracing/cedarhook`, set as `Server.TraceCommand` in `cmd/golang-collector/main.go:159` | landed |
| `collector.update` | internal | `updateHandler`, `server/server.go:82`, around the store calls | landed |
| `collector.update` (ack) | internal | `ackUpdateHandler`, `server/server.go:194`, around `store.DurableUpdate` | landed |
| `collector.store.flush` with **links** to buffered update spans | internal | `flushLocked`, `store/batch.go:452`; links from `flushLinks` (`:507`), collected in `enqueue` (`:310`) | landed |
| `collector.forward` | client | `viewHost.send`, `server/forward.go:126` | landed |

Updates are never locally rooted. Their spans exist only under the `cedar.server`
span of a command a trusted sender sampled (`tracing.StartChild`). See
[Volume](#volume) for the limits.

The span tree for a traced update to a collector with a view host:

```
caller's span (another process; its context rides in the CEDAR handshake)
└─ cedar.server                      server, starts at the handshake
   └─ collector.update               internal
      └─ collector.forward           client, ends when the view host has the ad
         └─ cedar.server             (on the view host, if it honours the context)
            └─ collector.update
collector.store.flush                its own root (or the child of a read), with a link
                                     to each collector.update whose ad it carried
```

`collector.update` records the command, the ad type, the public and private ad
sizes (`condor.update.bytes`, `condor.update.pvt_bytes`), whether the store
buffered the ad (`condor.update.buffered`, set by `BufferedBackend.enqueue`) and how
long the store calls took on the handler's goroutine (`condor.update.store_ms`). A
store refusal of the ad, which the handler skips without dropping the connection, is
`error.type` `rejected`, never the error's text. It does not record the ad's `Name`:
that is a host or user name.

**Flush: links, not children.** A buffered update's storage write happens in a
flush that also carries other senders' ads, and the flush can run after the update
span has ended. Making the flush a child of one update would misattribute it.
Instead `PendingUpdate` has an optional `Span tracing.SpanRef`: the update span's
trace and span IDs, set only when that span is sampled. It is 24 bytes, so an
untraced update stores 24 zero bytes. (This document first said
`trace.SpanContext`, which is larger: it carries a `TraceState`.) On dedup the
newest update wins, as it already does for the ad. `flushLocked` starts its span
once the batch is known and adds a link per carried span, capped at 32
(`tracing.MaxFlushLinks`), with `condor.flush.links_dropped` counting the rest. A
startd update with a private ad buffers two entries under one span, which get one
link. The flush span stays its own root or a child of the read that triggered it.
Someone looking at a traced update follows its link to see how long its ad waited
and how long the commit took.

A background flush is a root, and at the default ratio of 0 a root is never
sampled, so as first designed the flush that applied a traced update would never be
recorded. `export.Sampler` therefore records a root that links to a sampled span
(`linkedRoot`, under `ParentBased`, so a link never overrides an unsampled parent).
Only the collector's own spans carry links, and only to spans recorded under a
trusted caller's trace, so the rule cannot be driven from outside, and a flush runs
at most once per `COLLECTOR_BATCH_WINDOW_MS`. A program that embeds the collector
with its own provider needs the same rule in its sampler to see these flushes.

The ack path (`store.DurableUpdate`, `store/batch.go:149`) writes synchronously, so
there the storage call (a flush of what was buffered, then the write) is a plain
child, and `condor.update.buffered` is false.

**Forwarding.** `forwardText` and `forward` enqueue onto a per-view-host channel.
`forwardItem` carries the update or invalidate span's `SpanRef` and the time it was
queued. The worker (`viewHost.send`) starts `collector.forward` as a child of that
span (kind client, `condor.command` and `condor.forward.wait_ms`, ended when
`Advertise` returns) and calls `Advertise` under it with a copy of the forwarder's
`SecurityConfig` whose `TraceContext` is `cedarhook.OutgoingTraceContext`. cedar puts
the span's context in the forward's handshake, so a view host that honours it
records its spans in the same trace. golang-htcondor needed no change: `Advertise`
copies the `SecurityConfig` from its ctx and handshakes under that ctx, one
connection per ad. An untraced forward sends exactly what it did before, with no
copy. The forward runs after the update handler has returned. A child that outlives
its parent is normal for async work, and is clearer than a link for a one-to-one
relation. A drop because the queue was full is the event `collector.forward.dropped`
on the update span.

golang-htcondor's `Advertise` dials with `client.ConnectAndAuthenticate`, not the
`ConnectAndAuthenticateWithConfig` form that takes cedar's client
`ClientConfig.TraceCommand`, so `collector.forward` does not have the dial route,
resumed-or-full handshake and byte counts that hook reports. See
[Left for later](#left-for-later).

### Invalidations (INVALIDATE_\*)

`collector.invalidate` (internal) in `invalidateHandler`, `server/server.go:668`,
around `st.Invalidate` and the forward, under the same rule as `collector.update`:
only inside a trusted sender's sampled trace. It records whether the invalidation was
by key or by constraint (`condor.invalidate.by`, never the constraint) and how many
ads it removed (`condor.invalidate.removed`). An invalidation the store defers behind
a flush while it is stalled (`BufferedBackend.Invalidate`, `store/batch.go:974`) sets
`condor.invalidate.deferred`, reports 0 removed (the count is not known yet), is
counted on the flush span (`condor.flush.invalidations`) and is linked from it the
same way updates are. Its forward is a `collector.forward` child, as for updates.

### Watch (WatchAds)

A subscription lives as long as the client does, so a span over it would last for
hours. `watchHandler` (`server/watch.go:27`) gets a short `collector.watch.subscribe`
span covering the subscribe call only, and nothing per event. It is kind server
when the collector roots it (at `COLLECTOR_OTEL_SAMPLE_RATIO`, as a query is) and
internal under a `cedar.server` span. The handler then calls cedar's
`Conn.FinishTrace` (`:67`), which ends the command's `cedar.server` span at the
subscribe rather than when the subscription ends.

### Persistent DB writes

All writes to storage go through `BufferedBackend.flushLocked` (`store/batch.go:452`)
or the direct and durable paths. On the remote backend those become dbrpc commits
(`store/rpcbackend.go:527`, `:657`). The flush span's context reaches them, so
htcondordb records the commits as children of the flush. The embedded
`DBBackend.UpdateBatch` (`store/dbbackend.go:41`) is in-process: the flush span is
its span.

Expiry (`collector.go:196`, `:204`) runs every `COLLECTOR_UPDATE_INTERVAL`
(15 minutes by default). It is a cheap candidate for a locally rooted
`collector.store.expire` span with the count removed. It is still left for a
follow-up: it never needed cedar, and nothing has needed it yet.

## Volume

**Untraced senders cost nothing.** With tracing off the server has no hook
(`startTracing` returns nil), and cedar then does nothing per command: it does not
even read the `TraceParent` attribute. With tracing on, cedar calls the hook for
*every* command, traced or not (this document first assumed it would call it only for
a valid, sampled context; see [What cedar provides](#what-cedar-provides-v0719)).
The hook's first test is the cheap one: a command with no sampled context returns at
once and allocates nothing (`TestHookUntracedCommandAllocatesNothing`). In the
collector every span site checks `tracing.Enabled()`, one atomic load, and the update
and invalidate sites then check for a sampled span on ctx, before building anything:
an untraced update allocates nothing more than it did
(`TestUpdateSpanSitesAllocateNothingUntraced`, `TestUntracedEnqueueNoTracingWork`).
`relay` measures nothing unless its span is recording.

**A traced daemon that sends many updates** is bounded at three levels:

1. **One span per handshake, not per command.** Because trace context comes only
   with a handshake, only the first command on a kept-alive connection is traced.
   Follow-on commands on that session are counted, not spanned. cedar calls the hook
   for each follow-on with `FollowOn` set; the hook declines it and counts it in
   `condor_collector_trace_declined_total{reason="follow_on"}`. The first command's
   `cedar.server` span records `condor.cedar.keep_alive` when its handler kept the
   connection open. (This document first asked for a follow-on count on that span.
   cedar cannot report one: the first command's result is delivered when its handler
   returns, before any follow-on has run, and its span has ended by then.) A
   view-host feed of thousands of updates per second down one socket produces one
   span when it connects, not thousands. A daemon that opens a new connection per
   update (resuming its cached session each time) produces one span per update.
   That is the case the next two limits are for.
2. **Trusted senders only.** cedar trusts a context only from a session that
   authenticated its peer and is encrypted (`TracedCommand.Trusted`); the collector
   further requires the peer to be in `COLLECTOR_OTEL_TRUSTED_PEERS`, as htcondordb
   does. A context from anyone else is ignored (`reason="untrusted"` or
   `reason="peer"`). Without this, any startd that can advertise could make the
   collector export spans of its choosing.
3. **A rate cap on remote-parented update and invalidate spans**
   (`COLLECTOR_OTEL_MAX_UPDATE_SPANS`, per second, token bucket, default 100).
   Over the cap the hook declines and the update is served untraced. The declines
   are counted in `condor_collector_trace_declined_total{reason="rate"}`. This keeps a
   misconfigured, fully sampled pool from turning the collector into a span firehose.
   Queries are not capped: their rate is low and their spans are the valuable ones.
   0 traces no update or invalidation; a negative value is no cap.

**Per-command opt-out.** `COLLECTOR_OTEL_UNTRACED_COMMANDS` lists command names
(e.g. `UPDATE_STARTD_AD`, case-insensitive) whose trace context is ignored, for a site
that traces its schedds and wants nothing from startds (`reason="command"`). The
default is empty, because limits 1 to 3 already bound the volume. Commands outside
the collector protocol that share the command socket (DC_\*, the embedded CCB's and
negotiator's) are never spanned by this hook. A CCB registration lasts days, and
golang-ccb does not yet end its command early with `Conn.FinishTrace`.

**Counting instead of spans** is the answer for everything high-volume that is not
a traced request: per-command rates and latencies stay in Prometheus
(`condor_collector_update_seconds`, the query histograms, batch and flush metrics in
`store/metrics.go`). Spans are for following one request across daemons, not for
measuring the aggregate.

## Attributes

Every value is a fixed name, a count, a size, a duration or a boolean. Keys are in
`tracing/tracing.go`.

| Key | On | Meaning |
| --- | --- | --- |
| `condor.command` | query, update, invalidate | command name from the collector's table (`server/commands.go:94`) |
| `condor.ad_type` | query/table, update | table name (`Startd`, `Submitter`, ...) |
| `condor.query.targets` | multi-query | number of target types named |
| `condor.query.constraint_present` | query/table | whether a non-trivial constraint was given |
| `condor.query.projection` | query/table | number of projected attributes (0: whole ad) |
| `condor.query.limit` | query/table | result limit (0: none) |
| `condor.query.redacted` | query/table | private attributes stripped from the reply |
| `condor.query.path` | query/table | store read path that served it |
| `condor.query.ads` | query/table | ads sent |
| `condor.query.bytes` | query/table | rendered ad bytes sent (before CEDAR framing and encryption; 0 per ad on the materialized path, which renders inside the encoder) |
| `condor.query.match_ms`, `write_ms`, `first_ad_ms` | query/table | time waiting on the store, time writing to the client, time to first ad |
| `condor.flush.ads`, `condor.flush.invalidations` | flush | batch size |
| `condor.flush.links_dropped` | flush | links left out past the cap of 32 |
| `condor.update.bytes`, `condor.update.pvt_bytes` | update | ad sizes, in wire text |
| `condor.update.buffered` | update | the store queued the ad for a later flush (linked) rather than writing it |
| `condor.update.store_ms` | update | time in the store calls on the handler's goroutine |
| `condor.invalidate.by` | invalidate | `key` or `constraint` |
| `condor.invalidate.removed`, `condor.invalidate.deferred` | invalidate | ads removed (0 when deferred), and whether the store deferred it behind a flush |
| `condor.forward.wait_ms` | forward | time the ad waited in the view host's queue |
| `condor.cedar.auth_method` | cedar server span | negotiated method (`FS`, `TOKEN`, `SSL`, ...) |
| `condor.cedar.authenticated`, `condor.cedar.encrypted` | cedar server span | the session's properties |
| `condor.cedar.resumed` | cedar server span | resumed session rather than a full handshake |
| `condor.cedar.handshake_ms` | cedar server span | the handshake's duration (the span starts when it did) |
| `condor.cedar.keep_alive` | cedar server span | the handler kept the connection for follow-on commands |
| `condor.cedar.bytes_sent`, `condor.cedar.bytes_received` | cedar server span | bytes exchanged while the command ran, handshake excluded |
| `error.type` | any | `error`, `canceled` or `deadline_exceeded`; on the cedar server span `denied` for a refused command; on an update `rejected` for an ad the store refused; the error text is never recorded |

The following never go into a span:

- the constraint (it can name private attributes and compare their values) and the
  projected attribute names;
- any attribute value from an ad, including `Name`, `Machine` and `MyAddress`;
- the peer's identity or address (used only for the trusted-peer check, as in
  htcondordb);
- an error's text, which can quote the constraint or the ad
  (`tracing.SetError`).

`server/tracing_test.go` writes a marker value into the ads and into the constraint
and fails if either appears in any span attribute, event or status. Adding a
constraint-valued attribute makes it fail. `server/tracing_cedar_test.go` does the
same over real CEDAR connections for every span above, and also fails if any span
name, attribute key or value, event or link attribute contains the peer's
authenticated identity or an address (`assertPrivate`). `tracing/cedarhook` reads
`Negotiation.User` for the trusted-peer check and records only the method name.

## Configuration

| Knob | Default | Status | Meaning |
| --- | --- | --- | --- |
| `COLLECTOR_OTEL_ENDPOINT` | empty (off) | landed | OTLP/HTTP base URL; `/v1/traces` is appended |
| `COLLECTOR_OTEL_SAMPLE_RATIO` | `0` | landed | fraction of locally rooted traces recorded (queries, background flushes; never updates). 0 is `ParentBased(NeverSample)`, htcondordb's sampler, plus the rule that a root linking to a sampled span is recorded |
| `COLLECTOR_OTEL_TOKEN_FILE` | empty | landed | bearer token for the endpoint, read at startup with `droppriv.OpenAsRoot` |
| `COLLECTOR_OTEL_TRUSTED_PEERS` | empty | landed | identities whose trace context is honoured, compared with `authz.SameUser`, no wildcards; empty honours none (logged as a warning) |
| `COLLECTOR_OTEL_MAX_UPDATE_SPANS` | `100` | landed | per-second cap on remote-parented update and invalidate spans; 0 none, negative no cap |
| `COLLECTOR_OTEL_UNTRACED_COMMANDS` | empty | landed | collector command names whose trace context is ignored |
| `NEGOTIATOR_OTEL_*` | | landed | the negotiator's; see [Configuration](#negotiator-configuration) under [The negotiator](#the-negotiator) |

These follow `HTCONDORDB_OTEL_*` and `HTTP_API_OTEL_*`. The default ratio is 0,
unlike the API server's 0.1, because the collector is not a front door for people:
by default it records only what a caller chose to trace.

**Token file.** The file is read as root, exclusively, whenever the process can
become root: under `condor_master` the collector drops its effective uid
(`daemon.New`) and keeps root as its real and saved uid, and `droppriv.OpenAsRoot`
raises the effective uid for the open alone. It never tries the daemon's uid first,
and it never uses `droppriv.OpenMaybeAsRoot`. A process that cannot become root (a
container, a developer) reads as itself. The file must be mode 0600 or stricter and
owned by the reader (root on a privileged host). The checks use the open descriptor.
Errors name the path, never the contents. The code is htcondordb's `ReadTokenFile`;
the two should move to one shared package.

A bad value in any of these knobs is logged and the collector runs untraced.
Tracing is observability, and it must not stop a pool's central daemon from starting.

## What cedar provides (v0.7.19)

This section first listed what the collector needed from cedar. cedar v0.7.19
provides all of it, in a different shape in several places. What it provides, and
where it differs from the request:

**Server side** (`server/trace.go`, `rpctrace/`)

1. **The caller's trace context in the handler's `context.Context`**, as asked:
   `rpctrace.TraceContext` (`TraceID [16]byte`, `SpanID [8]byte`, `Flags byte`,
   dbrpc's layout) with `rpctrace.ContextWithTraceContext` and
   `TraceContextFromContext`. They live in the `rpctrace` package, not at
   `cedar.ContextWithTraceContext` as first written. cedar puts the context there
   only when it trusts it (below) and only for the command its handshake carried.
2. **A hook that can replace the handler's context**, as asked, named
   `Server.TraceCommand func(ctx, TracedCommand) (context.Context, func(TraceResult))`
   (first written `TraceRequest`/`TracedRequest`). Returning `(ctx, nil)` declines.
   The returned context may only add values: one whose `Done` channel is not ctx's is
   ignored. `trace.ContextWithSpan` adds a value, so the collector's server span does
   reach the handler and everything under it nests. **It is called for every command
   dispatched** (raw, authenticated, follow-on), whether or not a context arrived,
   not only for a valid, sampled one as first assumed: most CEDAR peers are C++
   daemons that never send a context, and cedar leaves rooting such commands to the
   embedder's sampler. The collector's hook therefore does its own cheap
   valid-and-sampled test first. A server with no hook does nothing per command.
3. **`TracedCommand`** has `Command`, `Peer`, `Raw`, `FollowOn`, `Sequence`,
   `Trace`, `Trusted`, and the session as `Negotiation *security.SecurityNegotiation`
   rather than flat fields: `User` (cleared when the session did not authenticate),
   `NegotiatedAuth`, `Authentication`, `Encryption`, `SessionResumed`,
   `HandshakeStart`, `HandshakeDuration`, `AuthorizationLimits`. **`Trusted` is
   cedar's decision**: the context is valid and the session authenticated its peer
   and is encrypted (AES-GCM binds the cleartext handshake ad into the session's
   integrity check, so a context rewritten in transit fails the first encrypted
   frame). The collector narrows it with `COLLECTOR_OTEL_TRUSTED_PEERS`.
4. **`TraceResult`** has `Class rpctrace.ErrorClass` (`ok`, `denied`, `canceled`,
   `handler`; first written `Outcome`), `KeptOpen`, `KeepAlive`, `FinishedEarly`,
   `BytesSent` and `BytesReceived`, and no error text. It has no follow-on count, and
   cannot: the result is delivered when the first command's handler returns, before
   any follow-on runs.
5. **Follow-on commands** carry no context of their own, and cedar does not put the
   connection's context on their ctx, as recommended. Unlike the recommendation,
   cedar still calls the hook for each one (`FollowOn`, `Sequence` from 1) and
   reports the connection's context in `Trace`, suggesting the embedder record it as
   a link. The collector declines them and counts them instead, to keep the bound in
   [Volume](#volume).
6. **Refused commands** are reported, as asked, with `Class` `denied`, whether the
   handshake or dispatch refused them. The hook is called after the refusal, so the
   collector starts every `cedar.server` span at `Negotiation.HandshakeStart`.
7. **`Conn.FinishTrace`**, not asked for, ends a command's report early for a
   handler that serves its connection for its whole life. The watch handler uses it.

**Client side (forwarding)**

8. **`SecurityConfig.TraceContext func(context.Context) (rpctrace.TraceContext, bool)`**,
   as asked: called once per handshake with the handshake's ctx, sent only when valid
   and sampled, on full and resumed handshakes alike. golang-htcondor did not need to
   pass anything through: it copies the `SecurityConfig` from ctx for each dial.
   cedar also has `ClientConfig.TraceCommand`, a client-side hook with the dial route,
   negotiation and byte counts, which golang-htcondor's `Advertise` does not use.

**Wire compatibility.** The context is the string attribute `TraceParent` in the
client's security ad. cedar checked that C++ daemons ignore it
(`protocol/RPC_TRACING.md`, with an integration test against a real C++ collector).
C++ HTCondor does not send it, so a C++ daemon's update or a C++ view-host feed is
never remote-parented.

## How it is plugged in

- `cmd/golang-collector/tracing.go`: `startTracing` parses
  `COLLECTOR_OTEL_TRUSTED_PEERS`, `_MAX_UPDATE_SPANS` and `_UNTRACED_COMMANDS`
  (`traceHookConfig`) and returns the hook from `tracing/cedarhook`, the only package
  that imports both cedar's trace types and OpenTelemetry, or nil when tracing is off
  or a knob is unusable. `main.go` sets it as the server's `TraceCommand`, which the
  embedded CCB and negotiator share.
- Handlers: `startQuerySpan` picks its kind with `tracing.ServerKind`, so a query
  under the hook's span is internal and needed no change. The update and invalidate
  handlers start their spans with `tracing.StartChild`, which starts nothing without
  a sampled span on ctx. `PendingUpdate`, `pendingInvalidate` and `forwardItem` carry
  a `tracing.SpanRef`.
- The embeddable `collector.Collector` takes no new configuration. A host daemon
  installs its own provider (with the link rule above if it wants flushes recorded),
  calls `tracing.SetEnabled(true)`, and sets `cedarhook.Hook(...)` as its own cedar
  server's `TraceCommand`. Its forwarder propagates context with no further setup.

## What landed

With this document (no cedar needed):

- `tracing/`: span helpers on the OpenTelemetry API only (`Start`, `SetError`,
  `ServerKind`, `DBRPCTraceContext`, attribute keys), zero-cost when off.
- `tracing/export/`: the OTLP/HTTP provider, sampler and endpoint resolution, and
  `ReadTokenFile` (`droppriv.OpenAsRoot`, mode and owner checks). Kept apart so a
  program embedding the collector library does not link an exporter.
- `cmd/golang-collector/tracing.go`: the three knobs, off by default; a bad value is
  logged and leaves tracing off.
- `collector.query` and `collector.query.table` spans; the `collector.store.flush`
  span; dbrpc trace propagation to htcondordb (classad modules v0.44.1 → v0.45.0 for
  `dbrpc.WithTraceContext`).

With cedar v0.7.19:

- `tracing/cedarhook`: the `cedar.server` span, the trust, peer, command and rate
  checks, `condor_collector_trace_declined_total`, and `OutgoingTraceContext`.
- `tracing/`: `StartChild`, `InSampledTrace`, `Annotate`, `SpanRef`, the update,
  invalidate, forward and `condor.cedar.*` keys.
- `collector.update` (plain and ack), `collector.invalidate`, `collector.forward`
  with context propagation to the view host, `collector.watch.subscribe`; flush links
  to buffered updates and deferred invalidations; the link rule in `export.Sampler`.
- The three `with cedar` knobs.
- Tests: `tracing/cedarhook/cedarhook_test.go` (span shape, every decline reason,
  the rate cap, no allocation for untraced commands); `server/tracing_cedar_test.go`
  (over real FS-authenticated, AES-encrypted CEDAR connections: the update, ack,
  invalidate, query and watch span trees, flush links, the forward hop into a second
  collector, untrusted and unlisted callers parenting nothing, the leak guard, and no
  allocation at the update span sites when untraced); `store/tracing_test.go` (links,
  the cap, dedup, deferred invalidations, enqueue allocations);
  `tracing/export/export_test.go` (the link rule); `cmd/golang-collector/tracing_test.go`
  (the knobs, and no hook when tracing is off).

## Left for later

- `collector.store.expire`: never needed cedar, and nothing has needed it yet.
- Links for untrusted contexts. cedar suggests recording an untrusted context, and
  a follow-on command's connection context, as a span link. The collector ignores
  both: updates are never locally rooted, so there is no span to put the link on,
  and a query from an untrusted tracer is rare. A locally rooted query span could
  link to its caller's untrusted context later if someone wants it.
- Dial facts on `collector.forward`. They need golang-htcondor's `Advertise` to dial
  with `ConnectAndAuthenticateWithConfig` and accept a `ClientConfig.TraceCommand`;
  until then the forward span records the command, the queue wait and the outcome.
- Tracing the embedded CCB's and negotiator's commands on the shared socket. CCB
  needs golang-ccb to call `Conn.FinishTrace` after a registration is answered. The
  negotiator's cycle is traced (see [The negotiator](#the-negotiator)); its userprio
  and RESCHEDULE commands are not.

## The negotiator

The negotiator traces its cycles, embedded in the collector or standalone
(`golang-negotiator`). The span helpers are in `negotiator/cycle/trace.go` and
`negotiator/source/trace.go`; the attribute keys are in `tracing/negotiator.go`.

### Span tree

One root span per traced cycle:

```
negotiator.cycle
├─ negotiator.snapshot
│  └─ negotiator.snapshot.query              one per table: Startd, Submitter, StartdPvt
├─ negotiator.accountant.update_priorities
├─ negotiator.accountant.check_matches
├─ negotiator.significant_attrs
├─ negotiator.group_quota                    group quotas only
├─ negotiator.groups                         group quotas only; the rounds are its children
├─ negotiator.round                          one per pie or floor round
│  └─ negotiator.spin
│     ├─ negotiator.prefetch
│     └─ negotiator.negotiate                one per submitter round (client kind)
└─ negotiator.publish_accounting
```

A `negotiator.negotiate` span runs from the round's NEGOTIATE (dial or warm-socket
reuse, and the header) to its `END_NEGOTIATE` or close. In fast mode its start
overlaps the spin's `negotiator.prefetch` and its end is written by the
submitter's I/O worker.

A snapshot query is internal when the negotiator is embedded (a store read) and
client when standalone (a CEDAR query to the collector).

### Attributes

| Key | On | Meaning |
| --- | --- | --- |
| `condor.negotiator.mode` | cycle | `compat` or `fast` |
| `condor.negotiator.slots` | cycle, snapshot, check_matches | slot ads read |
| `condor.negotiator.slots_trimmed` | cycle | slots dropped before matchmaking |
| `condor.negotiator.slots_available` | cycle, spin | candidate slots; on a spin, those not yet matched |
| `condor.negotiator.claim_ids` | snapshot | slots with a claim id |
| `condor.negotiator.submitters` | cycle, snapshot, group_quota, round, spin | submitter ads (cycle, snapshot) or submitters in the round or spin |
| `condor.negotiator.submitters_active`, `schedds` | cycle | distinct submitters and schedds negotiated |
| `condor.negotiator.submitters_negotiated`, `submitters_skipped` | spin | submitters whose request loop ran, and those skipped |
| `condor.negotiator.submitters_failed` | cycle, spin | failed submitter negotiations |
| `condor.negotiator.submitters_out_of_time`, `schedds_out_of_time` | cycle | cut off by the cycle deadline |
| `condor.negotiator.idle_jobs` | cycle | idle jobs the submitter ads reported |
| `condor.negotiator.requests_fetched` | cycle, spin, prefetch, negotiate | resource requests read from schedds |
| `condor.negotiator.requests_considered` | cycle, round, spin, negotiate | request offers matched |
| `condor.negotiator.matches`, `rejections` | cycle, round, spin, negotiate | matches made, requests rejected |
| `condor.negotiator.pies`, `spins` | cycle (both), round (`spins`) | pies divided, pie spins run |
| `condor.negotiator.spin` | spin | the spin's number in its round |
| `condor.negotiator.pie`, `pie_left` | spin | weighted slots to hand out at the start, and left at the end |
| `condor.negotiator.floor` | round | a floor round |
| `condor.negotiator.groups` | cycle, group_quota, groups | accounting groups (1 on a flat pool) |
| `condor.negotiator.group_index` | round | the round's group, by breadth-first position in the group tree (0 is the root); group quotas only |
| `condor.negotiator.quota` | group_quota, round | total quota divided, or the round's quota, in weighted slots; unset on a flat pool |
| `condor.negotiator.group_rounds`, `alloc_ms` | groups | group negotiations run, and the allocation's own time outside them |
| `condor.negotiator.significant_attrs` | significant_attrs | attributes sent to schedds |
| `condor.negotiator.submitter_index` | negotiate | the submitter's position in the order the cycle first saw submitters |
| `condor.negotiator.result` | negotiate | `done`, `resume`, `error`, `begin_failed`, `skip_no_idle`, `skip_submitter_time`, `skip_cycle_time`, `skip_under_weight`, `skip_ceiling`, `group_quota_met`, `cycle_deadline` |
| `condor.negotiator.limit` | negotiate | the submitter's limit, in weighted slots |
| `condor.negotiator.fetches` | negotiate | request batches read |
| `condor.negotiator.begin_ms`, `fetch_ms`, `match_ms` | negotiate (all), spin and cycle (`fetch_ms`, `match_ms`) | time opening the round, reading requests, in the matchmaker |
| `condor.negotiator.bytes_sent`, `bytes_received` | negotiate, StartdPvt query (standalone) | wire bytes on the socket, frame headers included; a fresh socket's handshake counts |
| `condor.negotiator.sort_ms`, `prefetch_ms`, `matchmaking_ms`, `cpu_ms` | cycle | the cycle's phase 3, prefetch and phase 4 times, and its process CPU time |
| `condor.negotiator.sessions`, `sessions_failed` | prefetch | rounds opened, and those that failed to open or fetch |
| `condor.negotiator.ads` | publish_accounting | accounting ads published |
| `condor.negotiator.spans_dropped` | cycle | spans not started past `NEGOTIATOR_OTEL_MAX_CYCLE_SPANS` |
| `condor.ad_type`, `condor.query.constraint_present`, `condor.query.ads` | snapshot.query | the table, whether it was constrained, ads returned |
| `error.type` | any | as for the collector |

No span carries a submitter, owner, schedd or group name, an address, a claim id,
a constraint or an ad value. `negotiator/cycle/trace_test.go` and
`negotiator/source/trace_test.go` fail if a submitter name, a group name, a schedd
name or address, a slot name or a claim id appears in any span.

### Volume

Phase spans (snapshot, accountant, significant attributes, group quota, groups,
publish) are always recorded in a traced cycle. Round, spin, prefetch and
negotiate spans count against `NEGOTIATOR_OTEL_MAX_CYCLE_SPANS` per cycle; past it
they are not started, `condor.negotiator.spans_dropped` counts them, and their
counts still go into their parents' and the cycle's totals.

With tracing off, or a cycle that is not sampled, every trace site is a nil check
(`TestTraceSitesUntracedAllocateNothing`), and the snapshot query sites one atomic
load. `BenchmarkCycle` (`negotiator/cycle/cycle_bench_test.go`, 2000 slots, 40
submitters, in-memory schedds) allocates the same per cycle with and without these
sites.

### Propagation

With tracing on, the NEGOTIATE handshake carries the `negotiator.negotiate`
span's context (`cedarhook.OutgoingTraceContext` as the session's
`SecurityConfig.TraceContext`), in both modes. Standalone, the collector queries'
handshakes carry the `negotiator.snapshot.query` span's. A round on a kept-alive
socket sends a bare command and carries no context.

A C++ schedd and collector ignore the attribute (cedar's `protocol/RPC_TRACING.md`).
`TestGoNegotiatorTracingUnderCondorMaster` (`integration/`) runs the standalone
negotiator with tracing on against a C++ collector, schedd and startd: the job
runs, the schedd's and the collector's `D_SECURITY:2` logs show the `TraceParent`
they received, and its trace id is the one the negotiator exported.

### Negotiator configuration

| Knob | Default | Meaning |
| --- | --- | --- |
| `NEGOTIATOR_OTEL_ENDPOINT` | empty (off) | standalone: OTLP/HTTP base URL; `/v1/traces` is appended |
| `NEGOTIATOR_OTEL_SAMPLE_RATIO` | `1` | fraction of cycles traced, 0 to 1; both modes |
| `NEGOTIATOR_OTEL_TOKEN_FILE` | empty | standalone: bearer token for the endpoint, read as `COLLECTOR_OTEL_TOKEN_FILE` is |
| `NEGOTIATOR_OTEL_MAX_CYCLE_SPANS` | `1000` | round, spin, prefetch and negotiate spans per cycle; 0 or less records only the phase spans; both modes |

Embedded (`NEGOTIATOR_EMBEDDED`): the negotiator uses the collector's exporter.
`COLLECTOR_OTEL_ENDPOINT`, `_TOKEN_FILE` and `_SAMPLE_RATIO` apply;
`NEGOTIATOR_OTEL_ENDPOINT` and `_TOKEN_FILE` are not read. Cycle roots are sampled at
`NEGOTIATOR_OTEL_SAMPLE_RATIO` (`export.Config.RootSampleRatios`), the collector's
own roots at `COLLECTOR_OTEL_SAMPLE_RATIO`. Spans are exported as `service.name`
`htc-collector`.

Standalone: `NEGOTIATOR_OTEL_ENDPOINT` turns tracing on, and spans are exported as
`service.name` `htc-negotiator`. The knobs are read with
`export.FromKnobs`/`export.Launch`, which the collector uses too. A bad value is
logged and the negotiator runs untraced.

HTCondor's own configuration has no OpenTelemetry knobs; these follow the
`<SUBSYS>_OTEL_*` names of the collector, htcondordb and the HTTP API server.

## Open questions

- Whether the C++ collector, which already speaks to this one as a view-host
  source, will ever send a trace context. If it does, limit 1 in
  [Volume](#volume) is what keeps its feed cheap.
- Whether `ReadTokenFile` and the endpoint resolution should move to golang-htcondor
  for all three daemons. Today it is copied from htcondordb.
