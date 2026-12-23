# Fleet CM rehearsal

`test/fleet` runs an htc-fleet central manager on the official HTCondor
images, with `htc-collector` built from this checkout, an access point from
another pool that flocks to it, and a machine behind NAT. It submits one job
and checks how it ran. CI runs it on every pull request to `main` and every
push to `main` (`.github/workflows/fleet-rehearsal.yml`), once per negotiator:

```sh
test/fleet/run.sh go    # htc-collector's embedded negotiator
test/fleet/run.sh cpp   # condor_negotiator, the image's default
```

`run.sh` builds the image (`docker build`, tagged `golang-collector:rehearsal`;
`COLLECTOR_IMAGE` changes the tag, `SKIP_BUILD=1` uses an existing image),
starts `test/fleet/compose.yaml`, and removes the containers and volumes
afterwards (`KEEP=1` leaves them running). Every container's
`/var/log/condor` is copied to `LOG_DIR` (default: a new temporary directory);
on a failure the script also prints them. A run takes about 30 seconds with
the Go negotiator and about 70 with condor_negotiator, plus the image build.
Only one rehearsal runs at a time on a host: the networks have fixed subnets.

## What it checks

1. The machine registers with the collector's CCB and advertises a CCB contact;
   the access point's schedd advertises to the fleet CM on its token.
2. Neither the access point nor the CM can open a connection to the machine.
3. A job submitted on the access point runs on the machine and exits 0.
4. The schedd took `NEGOTIATE` from `negotiator-side@matchsession`: the
   negotiator reached it on the session the schedd published as `Capability`
   in its submitter ad. The access point authorizes no negotiator otherwise.
5. The collector's CCB received the schedd's `CCB_REQUEST`, and the schedd
   received the machine's `CCB_REVERSE_CONNECT`.
6. With the Go negotiator, at `NEGOTIATOR_INTERVAL = 600`: the negotiator
   woke for the new submitter, and the job started within 120 seconds of its
   submission.

## How it is put together

| Part | Rehearsal |
|---|---|
| Central manager | service `cm`, `htcondor/cm:${HTCONDOR_TAG:-26.0.3-el9}`, configured by `test/fleet/cm/90-fleet-cm.conf` and `pre-exec.sh` at `/root/config`; `91-rehearsal.conf` adds debug logging; `95-negotiator.conf` is `negotiator-go.conf` or `negotiator-cpp.conf` |
| htc-collector | service `htc-collector-install`, the image built from this checkout, running `-install /opt/htc-collector/htc-collector` into the volume `htc-collector`, as a Kubernetes init container would into an emptyDir; it runs as root, because a new compose volume belongs to root where an emptyDir is writable by all |
| Pool key | volume `pool-key`, a new random `fleet-cm` key from the `mint` service on every run |
| Spool | volume `spool` |
| Names | `cm.fleet.test` (CONDOR_HOST, TRUST_DOMAIN, TCP_FORWARDING_HOST), a network alias standing in for a load balancer's name; container hostname `htc-fleet-cm`, as a pod's |
| Access point | service `ap` (`htcondor/submit`): its own collector as CONDOR_HOST and no negotiator, `FLOCK_TO = cm.fleet.test`, a token for `ap1@cm.fleet.test` with `ADVERTISE_SCHEDD` and `READ` |
| Machine | service `ep` (`htcondor/execute`) on network `lan`, whose only way out is the NAT of service `router`; a token for `fleetd-ep1@cm.fleet.test` with `ADVERTISE_STARTD`, as htc-fleetd mints one |

The `cm` service is healthy once the collector answers a query; the access
point and the machine start after that. A schedd whose first update to a
collector fails waits `SCHEDD_INTERVAL` (300 seconds) before the next one.

### Flocking: MIN_FLOCK_LEVEL

In 26.0 the schedd sends a submitter's ad, with its idle jobs, to the n-th
`FLOCK_TO` collector only once the submitter's flock level is at least n
(`Scheduler::fill_submitter_ad`). A new submitter starts at `MIN_FLOCK_LEVEL`
(default 0: the home pool only). Its level rises by `FLOCK_INCREMENT` (default
1) when the negotiator at its current level negotiates with it and leaves it
unsatisfied, and by `FLOCK_INCREMENT` when it has had idle jobs and no
negotiation for twice `SCHEDD_INTERVAL` (10 minutes by default); once it
flocks, a failed update to the collector at its current level moves it to the
next. The access point here sets `MIN_FLOCK_LEVEL = 1`, so every submitter is
advertised to the fleet CM from its first update. An access point that leaves
it at 0 flocks to the fleet only after its home negotiator leaves the
submitter unsatisfied, or after 10 minutes without a negotiation.

The schedd also sends `RESCHEDULE` to the negotiators of the pools it flocks
to, finding each in the collector by the `FLOCK_TO` name. Neither negotiator
advertises under that name (both use the host's name, `htc-fleet-cm`), so no
`RESCHEDULE` arrives: condor_negotiator starts the job at its next
`NEGOTIATOR_INTERVAL`, the embedded negotiator when it sees the new submitter
ad (`NEGOTIATOR_WAKE_ON_NEW_SUBMITTER`).

## Moving a central manager to the embedded negotiator

`test/fleet/cm/negotiator-go.conf` is the change:

```
NEGOTIATOR_EMBEDDED = true
DAEMON_LIST = MASTER, COLLECTOR
ACCOUNTANT_STORE = embedded
ACCOUNTANT_DB_PATH = $(SPOOL)/accountant
```

- `DAEMON_LIST` drops `NEGOTIATOR`, which the image's `ROLE : CentralManager`
  lists.
- The accountant's state is a collection in `$(SPOOL)/accountant`, apart from
  condor_negotiator's `$(SPOOL)/Accountantnew.log`. Both settings are the
  defaults. `ACCOUNTANT_STORE = db` keeps it in an HTCondorDB table instead.
  The rehearsal imports nothing, so accumulated usage and priority factors
  start fresh; `ACCOUNTANT_IMPORT_LOG = $(SPOOL)/Accountantnew.log` would
  carry them over once. Going back to condor_negotiator resumes from
  `Accountantnew.log` as it was at the cutover.
- The accountant's values are sealed under the pool key in
  `/etc/condor/passwords.d` (`ACCOUNTANT_DB_ENCRYPTION`, default `True`); the
  collector reads it as root. A CM with no pool key needs
  `ACCOUNTANT_DB_ENCRYPTION = False`.
- `pre-exec.sh` stays: the collector, which now writes the accounting, runs as
  `condor`.
- `NEGOTIATOR_INTERVAL` can stay at its default; the rehearsal sets 600 only
  to show that the new-submitter wake, not the interval, starts the job.
