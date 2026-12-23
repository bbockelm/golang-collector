#!/usr/bin/env bash
# Runs the fleet CM rehearsal (compose.yaml) once and checks it:
#
#   test/fleet/run.sh [go|cpp]
#
#   go   htc-collector with its embedded negotiator (NEGOTIATOR_EMBEDDED)
#   cpp  htc-collector with condor_negotiator, the image's default
#
# It builds the golang-collector image from this checkout, starts the CM, an
# access point that flocks to it and a machine behind NAT, submits a job on
# the access point and checks that the job ran on the machine, that the
# negotiator reached the schedd on the schedd's capability session, and that
# the schedd claimed the machine through the collector's CCB. With the Go
# negotiator, the job must also start long before NEGOTIATOR_INTERVAL.
#
# Environment:
#   COLLECTOR_IMAGE   image tag to build and use (default golang-collector:rehearsal)
#   SKIP_BUILD=1      use COLLECTOR_IMAGE as it is
#   HTCONDOR_TAG      htcondor/{cm,submit,execute} tag (default: compose.yaml's)
#   LOG_DIR           where to copy every container's logs (default: a new
#                     temporary directory)
#   KEEP=1            leave the containers running afterwards
#
# One rehearsal at a time: the networks have fixed subnets.

set -euo pipefail

variant=${1:-${FLEET_NEGOTIATOR:-go}}
case $variant in
go | cpp) ;;
*)
    echo "usage: $0 [go|cpp]" >&2
    exit 2
    ;;
esac

here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../.." && pwd)
export FLEET_NEGOTIATOR=$variant
export COLLECTOR_IMAGE=${COLLECTOR_IMAGE:-golang-collector:rehearsal}
LOG_DIR=${LOG_DIR:-$(mktemp -d "${TMPDIR:-/tmp}/fleet-rehearsal.XXXXXX")}
mkdir -p "$LOG_DIR"

# With the Go negotiator, the job must start within this many seconds of its
# submission: above the schedd's submitter update and NEGOTIATOR_CYCLE_DELAY,
# far below its NEGOTIATOR_INTERVAL (600). condor_negotiator runs at the
# default NEGOTIATOR_INTERVAL of 60, and its job gets job_wait.
start_budget=120
job_wait=240

compose() { docker compose -f "$here/compose.yaml" "$@"; }
in_cm() { compose exec -T cm "$@"; }
in_ap() { compose exec -T ap "$@"; }
as_submitter() { compose exec -T -u submituser -w /home/submituser ap "$@"; }

started=$(date +%s)
log() { printf '[%4ds] %s\n' "$(($(date +%s) - started))" "$*"; }

failed=""
fail() {
    failed=1
    echo "FAIL: $*" >&2
    exit 1
}

# wait_for SECONDS DESCRIPTION COMMAND...: retries COMMAND every 2s.
wait_for() {
    local timeout=$1 what=$2
    shift 2
    local deadline=$(($(date +%s) + timeout))
    until "$@" >/dev/null 2>&1; do
        if (($(date +%s) >= deadline)); then
            fail "$what: not after ${timeout}s"
        fi
        sleep 2
    done
    log "$what"
}

diagnose() {
    echo
    echo "=================== diagnosis ($variant) ==================="
    # What the logs say about the usual ways this fails.
    if in_ap grep -q 'required authentication of 172.30.71.10 failed' /var/log/condor/SchedLog 2>/dev/null; then
        echo "* The CM's negotiator tried to authenticate to the schedd, which admits no negotiator that way, instead of using the schedd's capability session."
    fi
    if [[ $variant == cpp ]] && in_cm grep -q 'Failed to send NEGOTIATE' /var/log/condor/NegotiatorLog 2>/dev/null; then
        echo "* condor_negotiator could not open NEGOTIATE to the schedd: it uses the capability session only if the collector serves it the submitter ad's Capability."
    fi
    if [[ $variant == go ]] && ! in_cm grep -q 'scheduling an early cycle' /var/log/condor/CollectorLog 2>/dev/null; then
        echo "* The embedded negotiator never woke for the new submitter; its next cycle is NEGOTIATOR_INTERVAL (600s) after the last."
    fi
    echo "--- ap SchedLog: negotiation and permissions"
    in_ap grep -E 'NEGOTIATE|matchsession|PERMISSION DENIED|CCB|authentication of 172.30.71.10 failed' /var/log/condor/SchedLog 2>/dev/null | tail -n 40 || true
    echo "--- cm CollectorLog: warnings, errors, negotiator"
    in_cm grep -E 'level=(WARN|ERROR)|negotiat|CCB_REQUEST' /var/log/condor/CollectorLog 2>/dev/null | tail -n 60 || true
    if [[ $variant == cpp ]]; then
        echo "--- cm NegotiatorLog"
        in_cm tail -n 80 /var/log/condor/NegotiatorLog 2>/dev/null || true
    fi
    echo "--- the pool, as the CM sees it"
    in_cm condor_status -any -af MyType Name MyAddress 2>&1 || true
    in_cm condor_status -submitters -af Name IdleJobs RunningJobs ScheddName 2>&1 || true
    echo "--- the job"
    as_submitter condor_q -af ClusterId JobStatus LastRejMatchReason 2>&1 || true
    as_submitter cat job.log 2>/dev/null || true
}

dump_logs() {
    local svc
    for svc in cm ap ep; do
        mkdir -p "$LOG_DIR/$svc"
        compose cp "$svc:/var/log/condor/." "$LOG_DIR/$svc/" >/dev/null 2>&1 || true
    done
    compose logs --no-color >"$LOG_DIR/compose.log" 2>&1 || true
    if [[ -n $failed ]]; then
        for svc in cm ap ep; do
            local f
            for f in "$LOG_DIR/$svc"/*Log; do
                # The audit logs are in LOG_DIR only.
                [[ -f $f && $f != *AuditLog ]] || continue
                echo
                echo "=================== $svc ${f##*/} (last 200 lines) ==================="
                tail -n 200 "$f"
            done
        done
        echo
        echo "=================== docker compose logs ==================="
        cat "$LOG_DIR/compose.log"
    fi
    echo
    echo "logs: $LOG_DIR"
}

cleanup() {
    local rc=$?
    if ((rc != 0)); then
        failed=1
        diagnose || true
    fi
    dump_logs || true
    if [[ ${KEEP:-} == 1 ]]; then
        echo "KEEP=1: containers left running; stop them with: docker compose -f $here/compose.yaml down -v"
    else
        compose down -v --remove-orphans >/dev/null 2>&1 || true
    fi
    if ((rc == 0)); then
        echo "PASS ($variant) in $(($(date +%s) - started))s"
    else
        echo "FAIL ($variant) after $(($(date +%s) - started))s"
    fi
    exit "$rc"
}

if [[ ${SKIP_BUILD:-} != 1 ]]; then
    log "building $COLLECTOR_IMAGE from $repo"
    docker build -q -t "$COLLECTOR_IMAGE" --build-arg VERSION=rehearsal "$repo" >/dev/null
fi

compose down -v --remove-orphans >/dev/null 2>&1 || true
trap cleanup EXIT
log "starting the rehearsal: negotiator $variant, collector image $COLLECTOR_IMAGE"
compose up -d --build --quiet-pull

# The machine registers with the collector's CCB and advertises the contact.
machine_has_ccb_contact() { in_cm condor_status -af MyAddress | grep -q 'CCBID=172.30.71.10'; }
wait_for 180 "the machine advertises a CCB contact at the CM" machine_has_ccb_contact
# The access point's schedd advertises to the fleet CM on its token.
schedd_advertised() { in_cm condor_status -schedd -af Name | grep -qx 'ap.ap.test'; }
wait_for 120 "the access point's schedd advertises to the CM" schedd_advertised
if [[ $variant == go ]]; then
    first_cycle_done() { in_cm grep -q 'negotiation cycle complete' /var/log/condor/CollectorLog; }
    wait_for 60 "the embedded negotiator finished its first cycle" first_cycle_done
else
    negotiator_advertised() { in_cm condor_status -negotiator -af Name | grep -q .; }
    wait_for 120 "condor_negotiator advertises to the collector" negotiator_advertised
fi

# The machine is behind NAT: nothing reaches it but its own connections.
if in_ap timeout 3 bash -c '</dev/tcp/172.30.72.10/9618' 2>/dev/null; then
    fail "the access point reaches the machine directly; the claim would not need CCB"
fi
if in_cm timeout 3 bash -c '</dev/tcp/172.30.72.10/9618' 2>/dev/null; then
    fail "the CM reaches the machine directly"
fi
log "the machine is unreachable from the access point and the CM"

as_submitter tee job.sub >/dev/null <<'EOF'
executable = /bin/sh
arguments = "-c 'hostname; sleep 2'"
transfer_executable = false
output = job.out
error = job.err
log = job.log
request_cpus = 1
request_memory = 64
request_disk = 1024
queue
EOF
cluster=$(as_submitter condor_submit -terse job.sub | cut -d. -f1)
log "submitted job $cluster.0 on the access point"

job_started() { as_submitter grep -q 'Job executing on host' job.log; }
if [[ $variant == go ]]; then
    wait_for "$start_budget" "job $cluster.0 started (NEGOTIATOR_INTERVAL is 600)" job_started
else
    wait_for "$job_wait" "job $cluster.0 started" job_started
fi
if ! as_submitter condor_wait -wait "$job_wait" job.log "$cluster.0" >/dev/null; then
    fail "job $cluster.0 did not complete within ${job_wait}s of starting"
fi
log "job $cluster.0 completed"

# What ran, where.
as_submitter grep -q 'Normal termination (return value 0)' job.log ||
    fail "job $cluster.0 did not terminate normally"
ran_on=$(as_submitter cat job.out | tr -d '[:space:]')
[[ $ran_on == ep ]] || fail "job $cluster.0 ran on '$ran_on', not on the machine ep"
read -r qdate startdate < <(as_submitter condor_history "$cluster" -limit 1 -af QDate JobStartDate)
latency=$((startdate - qdate))
log "job $cluster.0 ran on the machine; it started ${latency}s after submission"

# The negotiator reached the schedd on the schedd's capability session: the
# access point authorizes no negotiator otherwise.
in_ap grep -q 'for command 416 (NEGOTIATE) from negotiator-side@matchsession' /var/log/condor/SchedLog ||
    fail "the schedd did not take NEGOTIATE from negotiator-side@matchsession"
log "the negotiator authenticated to the schedd as negotiator-side@matchsession"

# The claim went through the collector's CCB: the schedd asked the CCB, the
# machine connected back.
in_cm grep -q 'CCB_REQUEST received.*remote=172.30.71.20:' /var/log/condor/CollectorLog ||
    fail "the collector's CCB received no CCB_REQUEST from the access point"
in_ap grep -q 'command 69 (CCB_REVERSE_CONNECT)' /var/log/condor/SchedLog ||
    fail "the schedd received no CCB_REVERSE_CONNECT from the machine"
log "the schedd claimed the machine through the collector's CCB"

if [[ $variant == go ]]; then
    in_cm grep -q 'scheduling an early cycle.*new idle jobs from submitter submituser@ap.ap.test' /var/log/condor/CollectorLog ||
        fail "the embedded negotiator did not wake for the new submitter"
    log "the embedded negotiator woke for the new submitter (NEGOTIATOR_INTERVAL is 600)"

    spool=$(in_cm condor_config_val SPOOL | tr -d '\r')
    in_cm grep -q 'embedded negotiator enabled.*accountant_store=embedded.*accountant_encrypted=true' /var/log/condor/CollectorLog ||
        fail "the embedded negotiator did not open an encrypted embedded accountant store"
    in_cm test -d "$spool/accountant/0" ||
        fail "no accountant collection in $spool/accountant"
    in_cm test -s "$spool/accountant/masterkeys.json" ||
        fail "the accountant store's key is not wrapped under the pool key"
    log "the accountant state is a collection in $spool/accountant, sealed under the pool key"
fi
