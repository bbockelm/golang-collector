# golang-collector

A pure-Go reimplementation of HTCondor's **`condor_collector`** (and, optionally,
**`condor_negotiator`**), shipped as two daemons:

| Binary | Replaces | Role |
| --- | --- | --- |
| `htc-collector` | `condor_collector` | Receives daemon ClassAd updates, answers queries, expires/invalidates ads; optional CONDOR_VIEW forwarding, embedded CCB, and embedded negotiator. |
| `htc-negotiator` | `condor_negotiator` | Matchmaking cycle over the collector's ad store (also available embedded inside `htc-collector`). |

It reads a normal HTCondor configuration, speaks the CEDAR wire protocol, runs
under `condor_master` like any other daemon (shared-port endpoint, privilege drop,
`DC_*` commands), and is backed by the [classad collections
engine](https://github.com/bbockelm/golang-classads) for compact ad storage.

> **Status: experimental.** The intended first production use is as a **CONDOR_VIEW
> host** observing an existing pool (see [Deploying alongside an existing
> condor_collector](#deploying-htc-collector-alongside-an-existing-condor_collector)).

## Building

```sh
make build          # -> build/htc-collector, build/htc-negotiator (version-stamped)
make test           # go test ./...
make test-short     # go test -short ./...
make install PREFIX=/usr/local   # installs both into $(PREFIX)/sbin
```

Binaries report their version:

```sh
$ build/htc-collector -version
htc-collector v0.3.0
```

Cross-compile for a Linux deployment target from any host:

```sh
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 make build
```

Tagged releases publish prebuilt `linux/amd64` + `linux/arm64` binaries, tarballs,
and checksums to the GitHub release.

## Running

### Under condor_master (production)

Point `condor_master` at the binary the same way you would any daemon. To run the
Go collector as the pool's collector, set:

```
COLLECTOR = /usr/local/sbin/htc-collector
```

Started as root under the master, `htc-collector` drops its effective uid/gid to
the `condor` account, inherits the shared-port endpoint, writes its address file,
and answers `condor_status` / `condor_who` / `condor_ping` like the C++ collector.
Keep `USE_SHARED_PORT = True` (the default and the recommended mode).

To instead run it *next to* the stock collector as a view host — the recommended
first rollout — see [Deploying htc-collector alongside an existing
condor_collector](#deploying-htc-collector-alongside-an-existing-condor_collector).

### Standalone (testing)

```sh
htc-collector -listen 127.0.0.1:9618
```

Reads `CONDOR_CONFIG` for its security and forwarding policy but does not need a
`condor_master`. Useful for local experimentation.

Flags: `-listen` (fallback bind when not under shared port), `-metrics`
(`:9720`-style address for a Prometheus `/metrics` endpoint), `-version`, and the
`-local-name`/`-sock` flags `condor_master` passes automatically.

## Deploying htc-collector alongside an existing condor_collector

The lowest-risk way to run `htc-collector` against a live pool is as a **CONDOR_VIEW
host**: a second collector that receives a *copy* of every ad your existing
(C++) collector receives. Your production `condor_collector` stays the source of
truth; `htc-collector` just mirrors it, so you can validate it against real pool
traffic with zero impact on matchmaking.

Run it as a **second, differently-named DaemonCore daemon under the same
`condor_master`** as the stock collector — not as a hand-started process. The
master supervises it, drops it to `condor`, and hands it a shared-port endpoint,
exactly like every other daemon.

```
                       condor_master
                        ├── condor_collector   (C++, unchanged) ──┐
                        └── htc-collector       (HTC_COLLECTOR)  ◀─┘ CONDOR_VIEW_HOST
                                                                     (a copy of every ad)
```

### Minimal example

Drop this into a new config file on the central manager — e.g.
`/etc/condor/config.d/50-htc-view.conf` — and `condor_reconfig` (or restart the
master). It adds the view host without changing anything about the existing
collector.

```
# --- htc-collector as a CONDOR_VIEW host, under the existing condor_master ---

# Define a second daemon. Do NOT call it COLLECTOR (that is the stock collector);
# a distinct name + a -local-name is what keeps the two from colliding.
HTC_COLLECTOR       = /usr/local/sbin/htc-collector
HTC_COLLECTOR_ARGS  = -local-name HTCVIEW
DAEMON_LIST         = $(DAEMON_LIST), HTC_COLLECTOR
DC_DAEMON_LIST      = +HTC_COLLECTOR     # append to the built-in DaemonCore list

# Its own log and address file. Do NOT reset LOG or reuse COLLECTOR_ADDRESS_FILE
# (those belong to the stock collector). The "HTCVIEW." prefix scopes these knobs
# to this daemon only.
HTCVIEW.COLLECTOR_LOG          = $(LOG)/HTCViewCollectorLog
HTCVIEW.COLLECTOR_ADDRESS_FILE = $(LOG)/.htcview_collector_address
# It is a view *sink*; make sure it never forwards onward (avoids a loop).
HTCVIEW.CONDOR_VIEW_HOST       =

# Point the stock collector at the view host. Under shared port the daemon shares
# the collector's port and is addressed by its socket name, which is derived from
# the local name ("HTCVIEW" -> "htcview"). Use your collector's actual port.
CONDOR_VIEW_HOST              = <$(CONDOR_HOST):9618?sock=htcview>
# REQUIRED: htc-collector speaks TCP only, but view forwarding defaults to UDP
# (UPDATE_VIEW_COLLECTOR_WITH_TCP is false), which would be silently dropped.
UPDATE_VIEW_COLLECTOR_WITH_TCP = True
# A collector forwards only Machine (startd) ads to a view host by default (the
# classic CondorView utilization use); opt every daemon type in to mirror the pool.
CONDOR_VIEW_CLASSAD_TYPES      = Machine, Scheduler, Negotiator, DaemonMaster
```

Notes:

- **Shared port stays on** (`USE_SHARED_PORT = True`, the default). The view host
  needs no port of its own — the master gives it the socket name `htcview` on the
  collector's shared port, so its address is `<host:9618?sock=htcview>`.
- **Leave security alone.** `htc-collector` inherits the pool's `SEC_*` policy; it
  interoperates on a normal pool (AES with `IDTOKENS`/`FS`). Do not hand-craft a
  separate security config for it.
- **Authorization applies to forwarded ads.** The stock collector forwards under
  its own daemon identity, so the view daemon's `ALLOW_DAEMON` (or
  `ALLOW_ADVERTISE_*`) and `ALLOW_NEGOTIATOR` (negotiator and accounting ads) must
  admit it. The recommended policy (`condor@*`, `condor_pool@*`) does.
- **Nothing about the stock collector changes** except the three
  `CONDOR_VIEW_HOST` / `UPDATE_VIEW_COLLECTOR_WITH_TCP` / `CONDOR_VIEW_CLASSAD_TYPES`
  lines, which are read only by the `COLLECTOR` subsystem; the `HTCVIEW.`-scoped
  overrides above keep the view daemon from acting on them.
- The `HTCVIEW.`-prefixed knobs rely on HTCondor subsystem/local-name config
  scoping. Build `htc-collector` against a `golang-htcondor` new enough to
  implement it; an older build ignores the prefix and the two daemons collide on
  `COLLECTOR_LOG` / `COLLECTOR_ADDRESS_FILE`.

### Verify

The view daemon logs to `HTCViewCollectorLog` and writes its address to
`.htcview_collector_address`. Query it directly — it mirrors the pool's daemon ads:

```sh
condor_status -pool '<CM-HOST:9618?sock=htcview>'                # machine ads
condor_status -pool '<CM-HOST:9618?sock=htcview>' -schedd
condor_status -pool '<CM-HOST:9618?sock=htcview>' -negotiator
condor_status -pool '<CM-HOST:9618?sock=htcview>' -master
```

All four daemon ad types (Startd, Schedd, Negotiator, Master) should appear.

### The reverse direction

`htc-collector` can also be the **source** and forward to a C++ view host — set
`CONDOR_VIEW_HOST` in the Go collector's own (scoped) config. It forwards every ad
type over TCP (no `CONDOR_VIEW_CLASSAD_TYPES` needed on the Go side). Note the C++
*sink* then needs `ALLOW_NEGOTIATOR` to accept forwarded negotiator/accounting ads.

## Configuration

`htc-collector` reads standard HTCondor knobs; the notable ones:

| Knob | Purpose |
| --- | --- |
| `COLLECTOR_HOST` | Well-known bind address/port (default `:9618`). |
| `CONDOR_VIEW_HOST` | Comma/space-separated view collectors to forward every ad to (TCP). |
| `COLLECTOR_STORE` | Ad store backend: `memory` (default), `embedded`, or `db` (see [Ad store backends](#ad-store-backends)). |
| `COLLECTOR_DB_PATH` | `embedded` store location (default `$(LOCAL_DIR)/collector-db`). |
| `COLLECTOR_DB_ENCRYPTION` | `embedded` store: wrap the key that seals private attribute values under the pool signing keys. Default `True`. Only private attribute values are sealed (see [Ad store backends](#ad-store-backends)). |
| `COLLECTOR_DB_HOST` | `db` store: address of the external database daemon (CEDAR). |
| `COLLECTOR_BATCH_WINDOW_MS` | Ad-update batching window for the persistent backends. Default `100`; `0` disables. |
| `COLLECTOR_BATCH_MAX_ADS` | Flush the batch early once this many ads buffer. Default `2048`. |
| `COLLECTOR_QUEUE_STALL_MS` | A backend flush at least this slow engages the [deep update queue](#never-blocking-on-storage). Default `1000`; `0` keeps it engaged permanently. |
| `COLLECTOR_QUEUE_CLEAR_S` | Stall-free seconds before the deep queue disengages. Default `300`. |
| `COLLECTOR_QUEUE_MAX_ADS` | Queued-ad cap while the deep queue is engaged (coalesced, one entry per ad). Default `200000`; `0` = no cap. |
| `COLLECTOR_QUEUE_MAX_MB` | Memory cap for queued ads — the bound worth tuning. Default `256`; `0` = no cap. |
| `COLLECTOR_QUEUE_MAX_INVALIDATES` | Cap on invalidations deferred while stalled. Default `4096`; `0` = no cap. |
| `COLLECTOR_INGEST_DIRECT` | Apply ad updates on the receiving goroutine while the backend is healthy (pre-guard behavior). Default `False`; see [Never blocking on storage](#never-blocking-on-storage). |
| `COLLECTOR_FLUSH_TIMEOUT_S` | Bound on one backend flush, so a writer wedged on a dead-but-open connection retries. Default `300`; `0` = no bound. |
| `COLLECTOR_PERSIST_SESSIONS` | Persist the CEDAR session cache across restarts (see below). Default off. |
| `COLLECTOR_SESSION_CACHE_FILE` | Path to the encrypted session DB (default `$(SPOOL)/collector_sessions.db`). |
| `SEC_PASSWORD_DIRECTORY` | Pool signing keys — required for session persistence, embedded-store and accountant-store encryption, and IDTOKENS. |
| `ENABLE_CCB_SERVER` | Run an embedded CCB server on the collector's command socket. Default `True`, as in the C++ collector; set `False` to turn it off. The collector then advertises the minimum HTCondor version for CCB streaming (private-to-private) requests, cedar's `ccb.StreamingMinVersion`, in its security handshake. |
| `NEGOTIATOR_EMBEDDED` | Run the negotiator inside `htc-collector` (reads the store directly). |
| `NEGOTIATOR_WAKE_ON_NEW_SUBMITTER` | Start a negotiation cycle early (subject to `NEGOTIATOR_CYCLE_DELAY` and `NEGOTIATOR_MIN_INTERVAL`) when a submitter newly has idle jobs, without waiting for a schedd's `RESCHEDULE`. Default `True`. Embedded and standalone; the standalone `htc-negotiator` needs `htc-collector` as its collector. See [docs/NEGOTIATOR_CPP_DIFFERENCES.md](docs/NEGOTIATOR_CPP_DIFFERENCES.md#6-new-submitters-start-a-cycle-without-a-reschedule). |
| `ACCOUNTANT_STORE` | Where the negotiator keeps its accountant state (priorities, usage, matched resources): `embedded` (default), a single-shard collection under `ACCOUNTANT_DB_PATH`; or `db`, a table in an HTCondorDB. In `db` mode the embedded negotiator starts negotiating once the table loads; the collector does not wait for it. |
| `ACCOUNTANT_DB_PATH` | `embedded` accountant store directory. Default `$(SPOOL)/accountant`. One process opens it at a time. |
| `ACCOUNTANT_DB_ENCRYPTION` | `embedded` accountant store: seal every attribute value under a key wrapped under the pool signing keys. Default `True`. Record keys and attribute names are not sealed (see [Accountant store encryption](#accountant-store-encryption)). |
| `ACCOUNTANT_DB_TABLE` | `db` accountant store: the table. Default `Accountant`. |
| `ACCOUNTANT_DB_HOST` / `ACCOUNTANT_DB_ADDRESS_FILE` | `db` accountant store: the database's address, else the file holding it (default `HTCONDORDB_ADDRESS_FILE`, else `$(LOG)/.htcondordb_address`). |
| `ACCOUNTANT_IMPORT_LOG` | A C++ negotiator's `Accountantnew.log`, imported once into an accountant store that has no submitter records. |
| `ACCOUNTANT_DATABASE_FILE` | The JSON-lines accountant log of an earlier Go negotiator, imported once into an accountant store that has no submitter records; read only when set in the configuration, else `$(SPOOL)/GoAccountant.log` if present. Nothing writes it. |
| `COLLECTOR_METRICS_ADDRESS` / `-metrics` | Serve Prometheus metrics at `/metrics`. |
| `COLLECTOR_UPDATE_INTERVAL` | Ad expiry sweep interval, and how often the collector refreshes its own Collector ad. Default `900`. |
| `COLLECTOR_NAME` | `Name` of the collector's own Collector ad, with `@$(FULL_HOSTNAME)` appended when it has no `@`, as in the C++ collector. |
| `COLLECTOR_ATTRS` | Configuration attributes to add to the collector's own Collector ad. |
| `COLLECTOR_DICT_RETRAIN_INTERVAL`, `COLLECTOR_DICT_SAMPLE_SIZE` | Compression-dictionary retraining cadence and sample size. |
| `COLLECTOR_SLOW_OP_MS` | Log a WARN when a single ad update or batch flush blocks at least this long. Default `2000`; `0` disables. |
| `COLLECTOR_DEBUG_PPROF` | Serve Go `pprof` endpoints under `/debug/pprof/` on the metrics listener. Default off (debugging only). |
| `SEC_*` | Authentication/encryption policy, exactly as for the C++ collector: each command negotiates under the `SEC_<level>_*` settings of the level it is authorized at below, an `ADVERTISE_*` level falling back to `SEC_DAEMON_*` and every level to `SEC_DEFAULT_*`. |
| `ALLOW_*` / `DENY_*` | Authorization of every command, at the C++ collector's levels: queries at `READ`; startd, schedd/submitter and master ad updates and invalidations at `ADVERTISE_STARTD`, `ADVERTISE_SCHEDD` and `ADVERTISE_MASTER`; private-ad queries and negotiator/accounting ads at `NEGOTIATOR`; other ad types at `DAEMON`; the embedded CCB and negotiator commands at their own levels. Denials are logged as `PERMISSION DENIED` with the command, level, peer, identity and the deciding `ALLOW_`/`DENY_` knob. Reloaded on `condor_reconfig`. Private attributes (`Capability`, `ClaimId`, `ClaimIds`, `ClaimIdList`, `ChildClaimIds`, `TransferKey`) are removed from every ad a query returns, except when the query ad sets `SendPrivateAttributes = true` and the peer holds `NEGOTIATOR` or `ADMINISTRATOR` under these lists and that level's `SEC_<level>_*` policy, as in the C++ collector. A C++ negotiator reads each submitter ad's `Capability` this way, to open its session to the schedd. |

### Ad store backends

`COLLECTOR_STORE` selects where advertised ads live:

- **`memory`** (default) — ads are held in the in-memory collections engine
  (compressed, footprint-tuned). Fastest, but the pool is lost on restart.
- **`embedded`** — ads are persisted to a local database under `COLLECTOR_DB_PATH`,
  so a restart resumes with the pool intact (stale ads are pruned by the startup
  expiry sweep, not lost). Private attribute values are sealed (see below).
- **`db`** — ads are stored in an external database daemon reached over CEDAR at
  `COLLECTOR_DB_HOST`, so several collectors can share one durable store.

**Sealed attributes (`embedded`).** The embedded database seals the values of
private attributes (`Capability`, `ClaimId`, `ClaimIds`, `ClaimIdList`,
`ChildClaimIds`, `TransferKey`, and names beginning `_condor_priv`) with
AES-256-GCM. Ad keys, attribute names and all other values are stored in the
clear.

- With `COLLECTOR_DB_ENCRYPTION = True` (the default), the sealing key is
  wrapped under each pool signing key in `SEC_PASSWORD_DIRECTORY`, read as root
  as for the [session cache](#encrypted-session-persistence-and-the-privilege-model).
  Any one of those keys opens the database; a key added to the directory is
  added to the database at the next start. No signing key available is a fatal
  error.
- With `COLLECTOR_DB_ENCRYPTION = False`, private values are still sealed, but
  under a key stored unwrapped beside the data (`masterkey.unprotected`), so
  anyone who can read the directory can read them.

**Update batching.** For the persistent backends, ad updates are buffered for
`COLLECTOR_BATCH_WINDOW_MS` (default `100`), deduplicated per ad, and committed in
one transaction — collapsing a daemon's rapid re-advertises and coalescing startup
storms into far fewer commits/round-trips. Reads flush the buffer first, so the
window bounds only write-visibility latency (well under the C++ collector's update
cadence, and imperceptible to `condor_status`); `UPDATE_*_AD_WITH_ACK` updates
bypass the buffer entirely, so an acknowledgment always follows durability. Set the
window to `0` to disable batching — but note that the same buffer is what keeps ingest
from blocking on storage (below), so disabling it gives that up. The `memory` store is
buffered for that protection rather than for batching; it has no commit to amortize.

### Never blocking on storage

A collector's ingest path is a persistent CEDAR command socket, and the daemon on the
other end writes to it synchronously. A primary collector forwarding to this one as its
`CONDOR_VIEW_HOST` is the case that matters: if an update handler here blocks, that
collector blocks in its TCP send, and a storage problem on a *monitoring* collector
becomes a scheduling problem for the *whole source pool*.

So with a persistent backend the ingest path never waits on storage — not on a disk
that has stopped completing I/O, not on a database daemon that has been `SIGSTOP`ped,
not on a storage bug that never returns. An ad update costs only a hash, a mutex and a
copy of the wire text into the update buffer; commits happen on a background writer.

When the backend does stall — a flush slower than `COLLECTOR_QUEUE_STALL_MS`, or the
buffer reaching its high-water mark while a commit is still outstanding — the buffer
becomes a **deep update queue**:

- Updates keep being accepted and stay **coalesced per ad in wire form**, so the queue
  holds one entry per advertising daemon at roughly the size of the ad on the wire.
- It is bounded by `COLLECTOR_QUEUE_MAX_MB` and `COLLECTOR_QUEUE_MAX_ADS`. Past either
  bound the collector **sheds** queued ads — an arbitrary victim, never the ad just
  accepted — rather than applying backpressure. Losing a monitoring ad costs one update
  interval, because every daemon re-advertises; blocking the ingest socket costs the
  source pool its scheduling cycle.
- **Invalidations are deferred too**, into their own bounded FIFO applied after the
  queued updates (a view feed interleaves `UPDATE_*` and `INVALIDATE_*` down one
  socket, so an invalidation that blocked would stall it exactly as an update would).
  A shed invalidation only means its ad lingers until `ClassAdLifetime` expires.
- Queries skip the buffer flush while a flush is in progress instead of queueing behind
  it, so a write stall does not spread to the read path.
- The queue disengages after `COLLECTOR_QUEUE_CLEAR_S` without a stall, returning the
  buffer to its ordinary high-water mark.

`/metrics` reports the mode and its cost: `condor_collector_queue_shed_mode` (the
series to alert on), `condor_collector_queue_stalls_total`,
`condor_collector_queue_dropped_total{reason}`, and `condor_collector_queue_ads` /
`_bytes` / `_invalidations` for occupancy. The log records entry and exit, with the
shed rate rate-limited to one line per 10s.

This applies to every store, including `memory`. The in-memory store has no disk and no
network to stall on today, which is exactly the reason to guard it: the collector's
ability to keep accepting ads should not depend on that remaining true as the storage
engine underneath it changes. Buffering also makes its ingest path cheaper, because the
store write moves off the receiving goroutine — ~1.0 µs to accept an ad rather than
~3.4 µs.

`COLLECTOR_INGEST_DIRECT = True` restores the previous behavior, applying each update on
the receiving goroutine while the backend is healthy. It is an escape hatch rather than a
tuning knob: it cannot protect a producer that is already inside the backend when it
stalls, so every daemon that advertises within `COLLECTOR_QUEUE_STALL_MS` of the onset
blocks with it.

### Accountant store encryption

With `ACCOUNTANT_DB_ENCRYPTION = True` (the default), the negotiator's
`embedded` accountant store seals every attribute value (priorities, usage,
ceilings, match records) with AES-256-GCM. The sealing key is wrapped under the
pool signing keys as for the collector's store (`masterkeys.json` in
`ACCOUNTANT_DB_PATH`). Record keys (`Accountant.`, `Customer.<submitter or
group>`, `Resource.<slot>@<address>`, `Accountant.ConcurrencyLimit.<name>`) and
attribute names are stored in the clear. No signing key available is a fatal
error.

With `ACCOUNTANT_DB_ENCRYPTION = False` the store is plaintext. A store created
encrypted does not open with `False`; one created with `False` has its values
sealed on the first start with `True`.

With `ACCOUNTANT_STORE = db` the negotiator seals nothing: encryption at rest is
the HTCondorDB server's.

### Encrypted session persistence and the privilege model

With `COLLECTOR_PERSIST_SESSIONS = True`, `htc-collector` persists its CEDAR
security-session cache to an at-rest-encrypted SQLite database so a restart resumes
sessions instead of triggering a re-authentication storm. The database's data key
is wrapped by the pool signing key(s) in `SEC_PASSWORD_DIRECTORY`.

This exercises HTCondor's privilege model end to end:

- Started as root under `condor_master`, the collector **drops** its effective
  uid/gid to `condor`.
- Its log file and the session database are opened *after* the drop, so they are
  **owned by `condor`**.
- The pool signing key (root-owned, `0600`) is read by **re-elevating to root**,
  then dropping back — so a stolen database is useless without a signing key, and
  the daemon never runs privileged longer than the key read.

`integration/privilege_drop_test.go` verifies all three properties under a real
`condor_master` (root-gated; it runs in the `test-root` CI job).

### Metrics

```sh
htc-collector -metrics :9720    # or COLLECTOR_METRICS_ADDRESS = :9720
curl -s localhost:9720/metrics
```

Reports the compressed storage footprint per ad type plus standard Go/process
metrics, so a pool can be sized from live numbers.

### Debugging stalls

When updates back up — e.g. a C++ collector forwarding to `htc-collector` hits its
write timeout — the cause is usually a slow store operation blocking the per-connection
handler. Three layered aids surface it without leaving a profiler exposed in production:

- **Operational metrics** (always on `/metrics`): `condor_collector_update_seconds`,
  `condor_collector_batch_flush_seconds`, `condor_collector_backoff_seconds`, and
  `condor_collector_retries_total{cause}` — the `cause` label
  (`no_txn`/`deadline`/`conn_closed`/`transport`/`dial`) attributes retry storms against
  the `db` backend. A rising `backoff_seconds` relative to `batch_flush_seconds` means the
  database, not the collector, is the bottleneck.
- **Slow-op WARN** (`COLLECTOR_SLOW_OP_MS`, default 2s): any update/flush that blocks past
  the threshold logs a WARN with the ad type/name — so a stall shows up in the log even
  though `withRetry` eventually succeeds and would otherwise hide it as latency. The same
  path also rate-limits a WARN naming the transient error each retry backs off on.
- **`kill -USR1 <pid>`**: dumps every goroutine's stack to the collector log — the
  on-demand way to see exactly which lock/syscall/channel a handler is parked on during a
  live stall, with no HTTP surface and no restart.
- **`COLLECTOR_DEBUG_PPROF = True`**: when the above is not enough, exposes the standard Go
  `pprof` endpoints under `/debug/pprof/` on the metrics listener for a full CPU/heap/block
  profile. Off by default; enable only while investigating.

## Testing

```sh
make test                       # unit + integration (integration tests skip if
                                # condor_master is not on PATH)
go test -run TestGoCollectorAsView ./integration/    # the CONDOR_VIEW round trips
```

CI runs the suite through `gotestsum`; the root-gated privilege-drop test runs in a
separate `test-root` job (installing HTCondor provides the `condor` account).

### Fleet CM rehearsal

```sh
test/fleet/run.sh go    # htc-collector with its embedded negotiator
test/fleet/run.sh cpp   # htc-collector with condor_negotiator
```

Runs an htc-fleet central manager in Docker on the
official `htcondor/cm`, `htcondor/submit` and `htcondor/execute` images, with
`htc-collector` built from the checkout and installed by its `-install` flag as
a Kubernetes init container would. An access point of another pool flocks to
it with a token for `ADVERTISE_SCHEDD` and `READ` only, and a machine behind NAT
is claimed through the collector's CCB. The `Fleet CM rehearsal` workflow runs
both. [docs/FLEET_CM_REHEARSAL.md](docs/FLEET_CM_REHEARSAL.md) describes what it
checks, how it is put together, and the configuration that moves a central
manager to the embedded negotiator.

## Repository layout

```
cmd/golang-collector/   htc-collector daemon (condor_master glue, CCB, metrics, sessions)
cmd/golang-negotiator/  htc-negotiator daemon
collector.go            embeddable collector library (New / RegisterOn / Serve)
server/                 CEDAR command handlers (UPDATE_*/QUERY_*/INVALIDATE_*, forwarding)
store/                  ad store backed by the classad collections engine
negotiator/             matchmaking engine (also embeddable via NEGOTIATOR_EMBEDDED)
metrics/                Prometheus exporter
integration/            live tests under condor_master (condor-view, privilege drop)
test/fleet/             the fleet CM rehearsal (docker compose)
docs/                   negotiator design, roadmap, and C++ differences
```

### Related repositories

- [`golang-htcondor`](https://github.com/htcondor/golang-htcondor) — config, daemon
  core, privilege drop, security, session cache.
- [`golang-classads`](https://github.com/bbockelm/golang-classads) — the ClassAd
  collections/compression engine backing the store.
- [`cedar`](https://github.com/htcondor/cedar) — the CEDAR wire/security library.
- [`golang-ccb`](https://github.com/bbockelm/golang-ccb) — the embedded CCB server.
