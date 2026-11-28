# OpenTelemetry tracing for htc-collector

Status: design, plus the first part of the work, which needs nothing from cedar
(see [What lands now](#what-lands-now)). Line numbers are at the head of the PR that
adds this document.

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
- The embedded negotiator's matchmaking cycle. It deserves its own spans, but it is
  a separate design.

## What already exists

| Component | Where | Shape |
| --- | --- | --- |
| HTTP API server | golang-htcondor `webapi/tracing`, `webapi/httpserver/spans.go` | `otelhttp` server spans, child spans per operation, `ParentBased(TraceIDRatioBased(HTTP_API_OTEL_SAMPLE_RATIO))`, propagates to dbrpc with `dbrpc.WithTraceContext` |
| htcondordb | htcondordb `tracing/`, `server/server.go` | `dbrpc.ServeOptions.TraceRequest` hook builds a server span per traced dbrpc request; `ParentBased(NeverSample)`; honours only `HTCONDORDB_OTEL_TRUSTED_PEERS`; bearer token from `HTCONDORDB_OTEL_TOKEN_FILE` read with `droppriv.OpenAsRoot` |
| dbrpc (classad v0.45.0) | `dbrpc/frameext.go` | binary W3C trace context in a request-frame extension; client sends it only when sampled and the server advertises the feature |
| cedar | in progress | trace context in the security-negotiation ClassAd plus a server hook (see [What the collector needs from cedar](#what-the-collector-needs-from-cedar)) |

## How the collector receives requests

Two facts about cedar dispatch shape the whole design:

1. **Trace context can only arrive with a handshake.** cedar's `ServeConn` runs the
   security handshake (`cedar@v0.7.17/server/server.go:668`), builds a `Conn`
   (`:715`) and calls the handler (`:722`). The collector's update and invalidate
   handlers call `c.KeepAlive()` (`server/server.go:88`, `:186`, `:649`), so cedar then
   reads the *next* command integer on the same session (`server.go:736` in cedar)
   and dispatches it with **no new handshake**. A daemon streams its schedd ad and
   every submitter ad down one socket this way. A C++ collector forwarding to us as
   a view host streams the whole pool's update feed down one socket. A trace context
   in the security ClassAd therefore belongs to the first command on a connection.
   No later command on that connection carries one of its own.
2. **Updates are buffered.** With a persistent backend, `updateHandler` calls
   `st.UpdateOldText` (`server/server.go:107`). For a `BufferedBackend` that is
   `enqueue` (`store/batch.go:304`), which returns at once. The write to storage
   happens later in a flush on the background writer (`store/batch.go:272`, `:284`)
   that carries up to `COLLECTOR_BATCH_MAX_ADS` ads from many senders. An update's
   storage cost is not on its own call stack.

## Where spans belong

### Queries (QUERY_\*, QUERY_MULTIPLE_\*)

| Span | Kind | Where | Status |
| --- | --- | --- | --- |
| `collector.query` | server (internal under a cedar server span) | `queryHandler`, `server/server.go:235` | **lands now** |
| `collector.query` with `collector.query.table` children | server, internal children | `multiQueryHandler`, `server/server.go:270` and `:284` | **lands now** |
| `collector.store.flush` (read-triggered) | internal, child of the query | `flushLocked`, `store/batch.go:441` via `tryFlush` (`:418`) | **lands now** |
| `dbrpc.<Op>` in htcondordb | server, child of the query | dbrpc client option at `store/rpcbackend.go:271` | **lands now** (htcondordb records it) |

The span starts after the query ad is read, so the read of the query ad is not
part of it, and ends when the handler returns. `relay` (`server/server.go:318`)
measures only when the span is recording. It picks up the read path that served the
query (`condor.query.path`: `wire_rows` at `:389` through `materialized` at `:501`),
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
| cedar server span for the traced command | server | cedar hook, installed on the server in `cmd/golang-collector/main.go` | needs cedar |
| `collector.update` | internal | `updateHandler`, `server/server.go:82` (around `:107` and `:137`) | needs cedar |
| `collector.update` (ack) | internal | `ackUpdateHandler`, `server/server.go:179` (around `:202`) | needs cedar |
| `collector.store.flush` with **links** to buffered update spans | internal | `flushLocked`, `store/batch.go:441`; links collected in `enqueue` (`:304`) | span lands now; links need cedar |
| `collector.forward` | client | `viewHost.run`, `server/forward.go:95` | needs cedar client side |

Updates are never locally rooted. Their spans exist only when a trusted sender
sampled the request. See [Volume](#volume) for the limits.

`collector.update` records the ad type, the public and private ad sizes, and whether
the ad was buffered or written directly. It records the store call's duration and
whether it was rejected, as an error class only. It does not record the ad's
`Name`: that is a host or user name.

**Flush: links, not children.** A buffered update's storage write happens in a
flush that also carries other senders' ads, and the flush can run after the update
span has ended. Making the flush a child of one update would misattribute it.
Instead `PendingUpdate` gains an optional `trace.SpanContext` (set only when the
update span is sampled, so an untraced update stores 24 zero bytes). On dedup the
newest update wins, as it already does for the ad. `flushLocked` adds a link per
carried context, capped at 32, with `condor.flush.links_dropped` counting the
rest. The flush span stays its own root (sampled at the local ratio) or a child of
the read that triggered it. Someone looking at a traced update follows its link to
see how long its ad waited and how long the commit took. The ack path
(`store.DurableUpdate`, `store/batch.go:745`) writes synchronously, so there the
storage call is a plain child.

**Forwarding.** `forwardText` and `forward` enqueue onto a per-view-host channel
(`server/forward.go:67`, `:81`). The worker sends with a background context
(`:55`, `:97`). `forwardItem` (`:37`) gains the update span's context. The worker
starts `collector.forward` as a child of it (kind client, ended when `Advertise`
returns) and passes that context to `Advertise`. A cedar client that puts the
context in its handshake then joins the view host's spans to the same trace. The
forward runs after the update handler has returned. A child that outlives its parent
is normal for async work, and is clearer than a link for a one-to-one relation. A
drop because the queue was full is recorded as an event on the update span.

### Invalidations (INVALIDATE_\*)

`collector.invalidate` (internal) in `invalidateHandler`, `server/server.go:642`,
around `st.Invalidate` (`:662`, `:666`) and the forward (`:671`). It records whether
the invalidation was by key or by constraint (never the constraint) and how many ads
it removed. Invalidations deferred behind a flush (`applyInvalidations`,
`store/batch.go:541`) are counted on the flush span (`condor.flush.invalidations`,
lands now) and linked to their invalidate spans the same way updates are.

### Watch (WatchAds)

A subscription lives as long as the client does, so a span over it would last for
hours. `watchHandler` (`server/watch.go:25`) gets a short `collector.watch.subscribe`
span covering the subscribe call (`:53`) only, and nothing per event (`:76`).

### Persistent DB writes

All writes to storage go through `BufferedBackend.flushLocked` (`store/batch.go:438`)
or the direct and durable paths. On the remote backend those become dbrpc commits
(`store/rpcbackend.go:527`, `:657`). The flush span's context reaches them, so
htcondordb records the commits as children of the flush (lands now). The embedded
`DBBackend.UpdateBatch` (`store/dbbackend.go:41`) is in-process: the flush span is
its span.

Expiry (`collector.go:196`, `:204`) runs every `COLLECTOR_UPDATE_INTERVAL`
(15 minutes by default). It is a cheap candidate for a locally rooted
`collector.store.expire` span with the count removed. It is left for a follow-up
because nothing has needed it yet.

## Volume

**Untraced senders cost nothing.** cedar calls the hook only for a valid, sampled
trace context, so an untraced update does no tracing work in cedar. In the collector
every span site checks `tracing.Enabled()`, one atomic load, before doing anything.
`relay` measures nothing unless its span is recording.

**A traced daemon that sends many updates** is bounded at three levels:

1. **One span per handshake, not per command.** Because trace context comes only
   with a handshake, only the first command on a kept-alive connection is traced.
   Follow-on commands on that session are counted, not spanned: the cedar server
   span gets a `condor.cedar.follow_on_commands` count when cedar reports it, and
   Prometheus has the rest. A view-host feed of thousands of updates per second down
   one socket produces one span when it connects, not thousands. A daemon that opens
   a new connection per update (resuming its cached session each time) produces one
   span per update. That is the case the
   next two limits are for.
2. **Trusted senders only** (`COLLECTOR_OTEL_TRUSTED_PEERS`, as in htcondordb). A
   context from anyone else is ignored. Without this, any startd that can advertise
   could make the collector export spans of its choosing.
3. **A rate cap on remote-parented update and invalidate spans**
   (`COLLECTOR_OTEL_MAX_UPDATE_SPANS`, per second, token bucket, default 100).
   Over the cap the hook declines and the update is served untraced. The declines
   are counted in `condor_collector_trace_declined_total{reason="rate"}`. This keeps a
   misconfigured, fully sampled pool from turning the collector into a span firehose.
   Queries are not capped: their rate is low and their spans are the valuable ones.

**Per-command opt-out.** `COLLECTOR_OTEL_UNTRACED_COMMANDS` lists command names
(e.g. `UPDATE_STARTD_AD`) whose trace context is ignored, for a site that traces its
schedds and wants nothing from startds. The default is empty, because limits 1 to 3
already bound the volume.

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
| `condor.command` | query, update, invalidate | command name from the collector's table (`server/commands.go:47`) |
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
| `condor.update.bytes`, `condor.update.pvt_bytes`, `condor.update.buffered` | update (with cedar) | ad sizes, path taken |
| `condor.cedar.*` | cedar server span (with cedar) | auth method, resumed or full handshake, encrypted, follow-on count |
| `error.type` | any | `error`, `canceled` or `deadline_exceeded`; the error text is never recorded |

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
constraint-valued attribute makes it fail.

## Configuration

| Knob | Default | Status | Meaning |
| --- | --- | --- | --- |
| `COLLECTOR_OTEL_ENDPOINT` | empty (off) | **lands now** | OTLP/HTTP base URL; `/v1/traces` is appended |
| `COLLECTOR_OTEL_SAMPLE_RATIO` | `0` | **lands now** | fraction of locally rooted traces recorded (queries, background flushes; never updates). 0 is `ParentBased(NeverSample)`, htcondordb's sampler |
| `COLLECTOR_OTEL_TOKEN_FILE` | empty | **lands now** | bearer token for the endpoint, read at startup with `droppriv.OpenAsRoot` |
| `COLLECTOR_OTEL_TRUSTED_PEERS` | empty | with cedar | identities whose trace context is honoured, compared with `authz.SameUser`, no wildcards |
| `COLLECTOR_OTEL_MAX_UPDATE_SPANS` | `100` | with cedar | per-second cap on remote-parented update and invalidate spans |
| `COLLECTOR_OTEL_UNTRACED_COMMANDS` | empty | with cedar | command names whose trace context is ignored |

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

## What the collector needs from cedar

The collector keeps OpenTelemetry out of cedar. It needs the following.

**Server side**

1. **The caller's trace context in the handler's `context.Context`.** Provide
   `cedar.ContextWithTraceContext` / `TraceContextFromContext`, with a type laid out
   as dbrpc's: `TraceID [16]byte`, `SpanID [8]byte`, `Flags byte`. Then the collector
   builds the remote parent with array copies, and its handler spans,
   `collector.store.flush` children and dbrpc propagation all nest under the caller.
   This is the one hard requirement. dbrpc's hook cannot replace the handler's
   context, which is why htcondordb's spans are siblings of its handler work.
2. **A hook called once per traced command, before the handler, that can replace the
   context**:

   ```go
   TraceRequest func(ctx context.Context, req TracedRequest) (context.Context, func(TraceResult))
   ```

   It is called only when the context is valid and sampled, so an untraced command
   costs nothing. Returning `(ctx, nil)` declines. The collector declines for an
   untrusted peer, an opted-out command, or the rate cap. Otherwise it returns a
   context holding its cedar server span. If cedar prefers the narrower
   `func(ctx, TracedRequest) func(TraceResult)`, item 1 still lets the collector
   parent its spans. The cedar span is then a sibling, as in htcondordb.
3. **`TracedRequest`** with what the hook needs to decide and to label the span:
   - `Command int`;
   - `Trace TraceContext`;
   - `User string` (`Conn.AuthorizationUser()` semantics: empty when the session did
     not authenticate), for the trusted-peer check only;
   - `AuthMethod string`, `Authenticated bool`, `Encrypted bool`;
   - `SessionResumed bool` (resumed or full handshake);
   - `HandshakeStart time.Time` and `HandshakeDuration time.Duration`, so the server
     span starts when the connection's handshake started;
   - `FollowOn bool`: always false today. See item 5.
4. **`TraceResult`**, passed when the handler returns:
   - `Outcome`: ok, error, refused (authorization denied after the handshake),
     canceled;
   - `KeepAlive bool`: the handler kept the connection for follow-on commands;
   - `FollowOnCommands int`, if cedar can report on the first command's result how
     many commands later ran on the session. Otherwise the collector counts them
     itself.
   - No error text.
5. **Follow-on commands.** Their semantics must be stated. Recommended: the
   handshake's trace context applies to the first command only. cedar must not leave
   it in the context of later commands on the session. Otherwise every update on a
   view-host feed would claim the same parent span, and the bound in
   [Volume](#volume) would not hold. A per-command trace context on follow-on frames
   would need a wire change that C++ peers do not speak. It is out of scope.
6. **Refused commands.** The hook should also run when cedar refuses the command
   after a sampled handshake (`commandRefusal`), with `Outcome` refused, so the
   caller's trace shows the denial and not a gap.

**Client side (forwarding)**

7. **A way to send the trace context from ctx in the handshake**, e.g.
   `SecurityConfig.TraceContext func(context.Context) (TraceContext, bool)`, called
   on the dialing goroutine, sent only when sampled, like
   `dbrpc.WithTraceContext`. The collector's view-host forwarder goes through
   golang-htcondor `Collector.Advertise` (`server/forward.go:97`), so golang-htcondor
   has to pass the option through. A resumed session sends a context too, since
   every new connection still has a short handshake.

**Wire compatibility.** The trace-context attribute in the security ClassAd must be
one that C++ daemons ignore. That is cedar's to verify against the C++ negotiation
code. The Go server must ignore it from untrusted peers, which is the hook's
decline.

## Plugging in when cedar lands

- `cmd/golang-collector/main.go`: parse `COLLECTOR_OTEL_TRUSTED_PEERS`,
  `_MAX_UPDATE_SPANS` and `_UNTRACED_COMMANDS`, build the hook in a new
  `tracing/cedarhook` (the only package that imports both cedar's trace types and
  OpenTelemetry), and set it on `srv` next to `startTracing` (`main.go:109`).
- Handlers: `startQuerySpan` already picks its kind with `tracing.ServerKind`,
  which returns internal under a local server span and server under a bare remote
  context. Queries therefore need no change for either form of item 1 or 2. The
  update, invalidate and watch spans above are added in the handlers, and
  `PendingUpdate` and `forwardItem` gain their span-context fields.
- The embeddable `collector.Collector` takes no new configuration. A host daemon
  installs its own provider, calls `tracing.SetEnabled(true)`, and sets the hook on
  its own cedar server.

## What lands now

- `tracing/`: span helpers on the OpenTelemetry API only (`Start`, `SetError`,
  `ServerKind`, `DBRPCTraceContext`, attribute keys), zero-cost when off.
- `tracing/export/`: the OTLP/HTTP provider, sampler and endpoint resolution, and
  `ReadTokenFile` (`droppriv.OpenAsRoot`, mode and owner checks). Kept apart so a
  program embedding the collector library does not link an exporter.
- `cmd/golang-collector/tracing.go`: the three knobs above, off by default; a bad
  value is logged and leaves tracing off.
- `collector.query` and `collector.query.table` spans; the `collector.store.flush`
  span; dbrpc trace propagation to htcondordb (classad modules v0.44.1 → v0.45.0 for
  `dbrpc.WithTraceContext`).
- Tests: attribute content and the leak guard (`server/tracing_test.go`), flush
  parentage (`store/tracing_test.go`), sampler, endpoint and token-file rules
  (`tracing/export/export_test.go`).

## Open questions

- Whether the C++ collector, which already speaks to this one as a view-host
  source, will ever send a trace context. If it does, limit 1 in
  [Volume](#volume) is what keeps its feed cheap.
- Whether `ReadTokenFile` and the endpoint resolution should move to golang-htcondor
  for all three daemons. Today it is copied from htcondordb.
- Negotiator-cycle tracing, which would make the `QUERY_MULTIPLE_ADS` spans above
  children of a cycle span when the negotiator is embedded.
