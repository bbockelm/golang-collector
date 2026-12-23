# Go negotiator vs. the C++ negotiator: differences that matter

Orientation for future agents extending `negotiator/` or differential-testing it
against `condor_negotiator`. The Go negotiator is a faithful port of
`src/condor_negotiator.V6/` (matchmaker.cpp, Accountant.cpp, GroupEntry.cpp) and
its *decisions* are meant to match C++ on a static pool — but several things are
deliberately different. Read this before assuming a divergence is a bug.

The normative spec is [`NEGOTIATOR_DESIGN.md`](NEGOTIATOR_DESIGN.md); this doc is
just the delta.

---

## 1. Concurrency: "concurrency for speed, determinism for decisions"

**C++** is a single-threaded event loop: for each submitter (in priority order)
it synchronously RPCs the schedd for its resource requests, matches them serially
against the slot set, and RPCs matches back — every schedd round-trip stalls the
whole cycle (`NEGOTIATOR_NUM_THREADS` only parallelizes one `IsAMatch`).

**Go** overlaps the I/O and CPU without changing the decision sequence:
- concurrent RRL **prefetch** across schedds (read-only; reserves nothing); a
  schedd's own prefetches run one after another,
- a **sharded** candidate scan with a deterministic reduce (`Candidate.Better`
  tie-breaks on `ScanIndex`, so N-worker results are byte-identical to serial),
- **async per-schedd match delivery** off the decision spine.

The decision *spine* stays serial and priority-ordered, so a given pool yields
the same matches either way. This is enforced by a test, not just asserted:
`negotiator/cycle` `TestCompatFastEquality` runs 20 seeded pools in
`CompatMode` (fully serial) and fast mode and asserts the per-submitter ordered
match lists and reject counts are identical.

**Implication:** if you add logic to the matchmaking hot path, it must be a pure
function of `(request, candidate, limits)` — no cross-candidate state — or you
break the sharded-equals-serial invariant. Keep `CompatMode` working as the
oracle.

## 2. Deferred behaviors that change *decisions* (the differential-test trap)

The MVP intentionally omits three things the C++ negotiator does by default.
Until Phase 7 lands them, Go and C++ will disagree on any pool that exercises
them:

- **Preemption.** `NEGOTIATOR_CONSIDER_PREEMPTION` defaults **true** in C++ but
  the Go accountant/matchmaker default it **false** (`GroupConfig.ConsiderPreemption`,
  `matchmaker` pins `PreemptTier = NO_PREEMPTION`). No `PREEMPTION_REQUIREMENTS`/
  `PREEMPTION_RANK`, no rank/prio preemption tiers. **To differential-test, set
  `NEGOTIATOR_CONSIDER_PREEMPTION = FALSE` on the C++ side** (and avoid claimed
  slots), or you are comparing against behavior Go does not implement yet.
- **Concurrency limits.** `CONCURRENCY_LIMIT` is not enforced during matchmaking.
- **Negotiator-side p-slot splitting.** Go **matches** a partitionable slot and
  hands the whole slot + claim to the schedd; the EP carves dynamic slots via the
  claim-leftovers protocol (this was the design intent). C++'s consumption
  policies (`CP_MATCH_COST`, `cp_deduct_assets`) and `NEGOTIATOR_DEPTH_FIRST`
  that let one cycle pack many jobs into a p-slot are **not** implemented. Without
  them each p-slot is matched once per cycle on both sides, and the outcomes
  agree; with them they will not.

**Implication:** the first differential harness must config the C++ negotiator
into the MVP feature set (preemption off, no concurrency limits, default p-slot
handling). Widening scope is Phase 7.

## 3. Accountant persistence: a ClassAd collection, not `Accountantnew.log`

**C++** persists priority/usage state in `$(SPOOL)/Accountantnew.log`, a
`ClassAdLog` transaction journal.

**Go** keeps the same records, keyed as C++ keys them (`Accountant.`,
`Customer.<name>`, `Resource.<startd@ip>`, with the C++ attribute names), as
ClassAds in one table. `ACCOUNTANT_STORE` selects where:

- `embedded` (default): a single-shard ClassAd collection in
  `ACCOUNTANT_DB_PATH` (default `$(SPOOL)/accountant`). Every attribute value
  is sealed under the pool signing keys unless `ACCOUNTANT_DB_ENCRYPTION =
  False`; record keys and attribute names are not.
- `db`: the table `ACCOUNTANT_DB_TABLE` (default `Accountant`) in an
  HTCondorDB, found through `ACCOUNTANT_DB_HOST` or `ACCOUNTANT_DB_ADDRESS_FILE`.
  Negotiation waits until the table loads. Writes that fail stay queued and
  are retried.

Each operation that changes state commits its changed records in one
transaction when it returns. As in C++, `AddMatch` and `RemoveMatch` commit
without waiting for the disk; every other change waits.

`ACCOUNTANT_DATABASE_FILE` is not the store. When set, it names the JSON-lines
log of an earlier Go negotiator, imported once.

**Implication:** a Go negotiator takes over a C++ pool's history through
`ACCOUNTANT_IMPORT_LOG` (or `htc-negotiator -import`), imported once into a
store with no `Customer` records. Without it, it starts fresh. The
write-on-read side effects of `GetPriority`/`GetPriorityFactor` ARE replicated
(see §5).

## 4. Determinism where C++ is unspecified (stable sorts)

**C++** uses `std::sort` (unstable) for the submitter negotiation order
(`submitterLessThan`) and the group round-robin index sort; on **equal keys** the
resulting order is unspecified and can vary run to run.

**Go** uses **stable sorts with an explicit final tie-break** — snapshot/
breadth-first index for submitters and groups, `ScanIndex` for candidates. So Go
is 100% reproducible, and on a genuine key tie it may pick a different (but
equally valid) order than any particular C++ run.

**Implication:** a strict "identical output" differential test can spuriously
fail on ties. Compare on the *set* of matches and the fair-share numbers, or
construct fixtures with no tied keys, rather than demanding identical ordering of
tied entries. This is a determinism **improvement**, not a semantic change — do
not "fix" it back to unstable.

## 5. Embeddable in the collector

**C++** `condor_negotiator` is always a standalone daemon that CEDAR-queries the
collector for ads.

**Go** runs **either** standalone (`cmd/golang-negotiator`, `RemoteSource`
querying a collector, like C++) **or embedded in the collector binary**
(`NEGOTIATOR_EMBEDDED`), where `EmbeddedSource` reads the collector's
collections store **directly, in-process** — no serialization, no query
round-trip — via the same `RegisterOn(server)` / `StartBackground` seam the
embedded CCB uses. The `AdSource` interface is the only thing the cycle sees, so
the two modes are otherwise identical.

**Implication:** an embedded negotiator shares the collector's process, security
config, and command server. Claim ids read from private ads are consumed
in-process and **must never be republished**. When adding ad-gathering logic, put
it behind `AdSource` so both modes get it.

---

## 6. New submitters start a cycle without a RESCHEDULE

**C++** starts a cycle early only on `RESCHEDULE`, which a schedd sends after
a submit that brings idle jobs to a schedd that had none
(`Scheduler::endSubmitTransaction` -> `needReschedule` -> `timeout`, which
first re-advertises the submitter ads, then `sendReschedule`). A schedd sends
none when `SCHEDD_SEND_RESCHEDULE = false`, and a flocking schedd's
`RESCHEDULE` reaches a flock negotiator only if that negotiator authorizes it
at `DAEMON`. Otherwise new work waits for `NEGOTIATOR_INTERVAL`.

**Go** (`NEGOTIATOR_WAKE_ON_NEW_SUBMITTER`, default `True`) also watches the
collector's submitter ads and starts a cycle when a submitter newly has idle
jobs: one not seen before with `IdleJobs > 0`, or one whose `IdleJobs` goes
from 0 (or absent) to more. The `NEGOTIATOR_CYCLE_DELAY` and
`NEGOTIATOR_MIN_INTERVAL` guards still apply, and it shares `RESCHEDULE`'s
one-pending-cycle signal, so a burst of new submitters (and `RESCHEDULE`s)
starts one cycle. It does not wake for:

- a refresh of a submitter that already had idle jobs (every schedd
  re-advertises each `SCHEDD_INTERVAL`);
- a submitter the cycle would skip: outside `NEGOTIATOR_SUBMITTER_CONSTRAINT`,
  `SkipMatchmaking`, or missing `ScheddIpAddr` / `SubmitterTag`;
- the submitters already in the collector when the watch starts.

Embedded, it watches the collector's store. Standalone, it subscribes with
the `WatchAds` command, which `htc-collector` serves; a C++ collector does
not (it logs each attempt as an unregistered command), so `htc-negotiator`
logs one line, retries at most every 15 minutes, and otherwise behaves like
the C++ negotiator.

**Implication:** the trigger is the submitter ad, not the submit. A C++ schedd
re-advertises its submitter ads at once only when it had no idle jobs before
the submit (subject to `SCHEDD_MIN_INTERVAL`); a new user on a schedd that
already has idle jobs appears at the next `SCHEDD_INTERVAL` (default 300s).
After an in-memory collector restarts, submitters re-advertising over the
first `SCHEDD_INTERVAL` are new to it, so cycles run every
`NEGOTIATOR_CYCLE_DELAY` while they arrive.

---

## Smaller differences (worth knowing, unlikely to bite)

- **Direct modular queries ARE handled.** A modern `condor_userprio -modular` /
  `condor_status -direct` sends the negotiator a collector-style `CondorQuery`
  (`QUERY_ACCOUNTING_ADS` 78, `QUERY_NEGOTIATOR_ADS` 50) rather than
  `GET_PRIORITY`; both are served (`handleQueryAds`, mirroring
  `Matchmaker::QUERY_ADS_commandHandler`) — Requirements + projection honored,
  streamed with the collector `more`-flag framing. The accounting response uses
  the **unfiltered** `ReportStateAds` (every Customer, like C++ `ReportState`),
  not the usage-filtered `AccountingAds` used for the collector publish, so
  submitters seeded via `SET_PRIORITY`/`SET_PRIORITYFACTOR` with no usage still
  appear. (An older `condor_userprio` that falls back to `GET_PRIORITY` doesn't
  exercise this path, which is why it went unnoticed until a distro build hit it
  in CI.)
- **Unimplemented userprio bits.** `GET_RESLIST` (463) is skipped — the command
  int isn't in `cedar/commands` yet. `SET_PRIORITYFACTOR` requires `ADMINISTRATOR`
  (the C++ `PRIORITY_FACTOR_AUTHORIZATION` user-map path is deferred). The
  ceiling/floor/priority-factor **lease** commands (HTCondor 25.12+) are not
  ported.
- **ClassAd cycle handling.** A mutually-recursive cross-ad reference in a
  `Requirements`/`Rank` expression yields **ERROR** in the Go classad library vs.
  **UNDEFINED** in C++ (a pre-existing library-wide convention, not introduced by
  the negotiator). Both mean "no match," so matchmaking outcomes agree.
- **NegotiatorAd cycle stats.** Go now keeps a **ring of the last N cycles**
  (`NEGOTIATION_CYCLE_STATS_LENGTH`, default 3, cap 100), published newest-first
  with suffix `0..N-1`, and the full C++ attribute set: Period, MatchRate/
  MatchRateSustained, Pies, SlotShareIter, NumSchedulers, ActiveSubmitterCount,
  ScheddsOutOfTime, SubmittersFailed/OutOfTime. Two deviations remain:
  **CpuTime** is whole-process (getrusage, all goroutines) rather than the C++
  single-threaded per-phase rusage — only the aggregate `LastNegotiationCycleCpuTime<i>`
  is published, not the per-phase CPU splits; and **SubmittersShareLimit** (a
  submitter halted purely by its fair-share limit) is not yet classified and is
  published as 0.
- **Collector discovery (standalone).** The Go daemon prefers the collector's
  **address file** (`$(LOG)/.collector_address`) over `COLLECTOR_HOST`, so a
  co-located negotiator finds a collector on a shared/ephemeral port. C++ resolves
  `COLLECTOR_HOST` via `CollectorList`. Same result for a normal CM on port 9618.
- **`condor_userprio` locate.** For `DT_NEGOTIATOR`, `condor_daemon_client`
  locates strictly through the collector's NegotiatorAd (never the address file:
  `_is_local` is false for negotiators, daemon.cpp:1290), and `getInfoFromAd`
  (daemon.cpp:2052) fails the locate unless the ad carries an address, `Machine`,
  **and `CondorVersion`** (ATTR_VERSION, :2098-2101). The real negotiator gets
  `CondorVersion` free from `daemonCore->publish()`; the Go ad must set it
  explicitly. It now does (`buildNegotiatorAd`, guarded by
  `TestNegotiatorAdLocateContract`) — without it, a stock `condor_userprio`
  reports "Can't locate negotiator in local pool" even though the query would
  otherwise work. (A lenient/locally-built `condor_userprio` may locate without
  it, which masked the gap until a distro build ran it in CI.)

- **Schedd capability sessions.** Like C++, the negotiator dials a schedd on the
  session in the submitter ad's `Capability` (while
  `SEC_ENABLE_MATCH_PASSWORD_AUTHENTICATION` is on) and does not fall back to
  authentication when the schedd rejects it. Three differences: the session is
  imported when a dial needs it, not for every submitter ad at the start of the
  cycle; a capability cedar cannot import (a cipher other than AES-GCM) is
  logged and the dial authenticates instead, where C++ would fail it; and a warm
  socket is dropped when the capability's schedd startup time changes (the
  schedd restarted), where C++ keeps it until a write or read fails.

## Faithfully replicated — do NOT "simplify" these

These look like quirks but are exact C++ parity; changing them will cause
divergence:

- **One NEGOTIATE session per schedd, on one socket.** The session cache is
  keyed by schedd address (C++ `sockCache`), and each schedd's rounds run one
  after another, in both compat and fast mode. Each pie spin, a submitter gets
  two rounds: a prefetch round that fetches its request list and ends
  (END_NEGOTIATE, or nothing after a bare NO_MORE_JOBS), then a delivery round
  that sends the matches and rejections for that list and fetches more only if
  the list ran out before NO_MORE_JOBS (`prefetchResourceRequestLists`,
  `startNegotiate`, `ResourceRequestList::tryRetrieve`). A match carries only
  the request's representative job id; the schedd gives it to that job if it is
  still idle and unmatched, else to another of the submitter's jobs
  (`scheduler_handleMatch`, `FindRunnableJob`). With
  `NEGOTIATOR_PREFETCH_REQUESTS = false` a submitter gets one round per spin.
  The replay harness (`integration/negotiator_replay_test.go`, "sessions")
  requires both negotiators to hold at most one session open.
- **A group's submitter list lasts the whole cycle.** With group quotas,
  `negotiateWithGroup` works on the group's own list (`*(g->submitterAds)`),
  filled once per cycle by `hgq_prepare_for_matchmaking`. Each group round
  removes the submitters it is done with (`MM_DONE`, failed, no idle jobs, or
  merged by the `USE_GLOBAL_JOB_PRIOS` consolidation), so later round-robin
  passes and allocation rounds negotiate only with the rest, and a group whose
  list is empty is skipped. With autoregroup the root's list is separate from
  the child groups' lists. Floor rounds work on a copy. Each consolidation
  starts a submitter's `JOBPRIO_MIN`/`JOBPRIO_MAX` range from the first ad of
  its run, so a survivor whose other ads have left the list gets a narrower
  range.
- **Write-on-read.** `GetPriority`/`GetPriorityFactor` persist the value they
  compute (a fresh submitter's factor; a below-`MinPriority` real priority)
  (Accountant.cpp:320-399). The store must accept writes on read paths.
- **Per-cycle weighted-usage rebuild.** `CheckMatches` zeroes every
  `WeightedResourcesUsed` and re-adds from the claimed slot ads each cycle; only
  the integer `ResourcesUsed` is incremental (Accountant.cpp:1260-1338).
- **`SetAccumUsage` writes the *weighted* attr** (`WeightedAccumulatedUsage`),
  not the unweighted one (Accountant.cpp:784).
- **Effective priority = real × factor**, `MinPriority = 0.5` floor and
  new-submitter init; the pie-spin `submitterShare = maxPrio/(prio·normalFactor)`
  and `SubmitterLimitPermits` round-up rule (`used<=0 && allowed>0`). The
  matchmaker does **not** re-check `pieLeft` (the C++ parameter is commented out;
  the outer loop pre-caps the submitter limit) and does **not** enforce the
  ceiling (the cycle loop does).
