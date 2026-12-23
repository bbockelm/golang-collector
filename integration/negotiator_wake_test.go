package integration

import (
	"fmt"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"strings"
	"testing"
	"time"

	htcondor "github.com/htcondor/golang-htcondor"
)

// TestEmbeddedNegotiatorWakesOnNewSubmitter runs htc-collector with the
// embedded negotiator (no NEGOTIATOR in DAEMON_LIST) under condor_master, with
// the C++ schedd and startd. NEGOTIATOR_INTERVAL is 600 and the schedd sends
// no RESCHEDULE (SCHEDD_SEND_RESCHEDULE = false), so after the first cycle
// the only thing that can start another within the test's budget is the
// negotiator noticing the new submitter ad: a job submitted after the first
// cycle must start within about NEGOTIATOR_CYCLE_DELAY plus the schedd's
// submitter-ad update delay.
//
// The schedd re-advertises its submitter ads at once after a submit that
// brings idle jobs to a schedd that had none (schedd.cpp
// Scheduler::endSubmitTransaction -> needReschedule -> Reset_Timer(timeoutid,
// 0) -> timeout -> count_jobs), held back only by SCHEDD_MIN_INTERVAL since
// the last count_jobs; with idle jobs already queued it waits for the next
// SCHEDD_INTERVAL. SCHEDD_INTERVAL is 600 here, so the prompt update is the
// only one in the window.
//
// Running it with _CONDOR_NEGOTIATOR_WAKE_ON_NEW_SUBMITTER=false in the
// environment turns the feature off; the test then fails waiting for the job.
func TestEmbeddedNegotiatorWakesOnNewSubmitter(t *testing.T) {
	for _, tool := range []string{"condor_master", "condor_submit", "condor_q"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s not found in PATH, skipping integration test", tool)
		}
	}
	tmp := t.TempDir()
	collBin := buildGoCollector(t, tmp)
	me, err := user.Current()
	if err != nil {
		t.Fatal(err)
	}

	const (
		cycleDelay = 2 * time.Second
		// The budget from submit to the job running: the schedd's update
		// (SCHEDD_MIN_INTERVAL = 1), the cycle delay, then the claim and the
		// starter. Far below NEGOTIATOR_INTERVAL.
		budget = 45 * time.Second
	)
	extra := fmt.Sprintf(`
DAEMON_LIST = MASTER, COLLECTOR, SCHEDD, STARTD
COLLECTOR = %[1]s
COLLECTOR_LOG = $(LOG)/CollectorLog
COLLECTOR_ADDRESS_FILE = $(LOG)/.collector_address
COLLECTOR_DEBUG = D_FULLDEBUG
CONDOR_VIEW_HOST =

NEGOTIATOR_EMBEDDED = true
NEGOTIATOR_INTERVAL = 600
NEGOTIATOR_MIN_INTERVAL = 1
NEGOTIATOR_CYCLE_DELAY = %[3]d
ACCOUNTANT_DATABASE_FILE = $(SPOOL)/GoAccountant.log

SCHEDD_SEND_RESCHEDULE = false
SCHEDD_INTERVAL = 600
SCHEDD_MIN_INTERVAL = 1

SEC_DEFAULT_AUTHENTICATION = REQUIRED
SEC_DEFAULT_AUTHENTICATION_METHODS = FS
SEC_CLIENT_AUTHENTICATION_METHODS = FS
SEC_DEFAULT_CRYPTO_METHODS = AES
ALLOW_DAEMON = %[2]s@* condor@* condor_pool@*
ALLOW_NEGOTIATOR = %[2]s@* condor@* condor_pool@*
ALLOW_ADMINISTRATOR = %[2]s@* condor@* condor_pool@*

START = TRUE
SUSPEND = FALSE
CONTINUE = TRUE
PREEMPT = FALSE
KILL = FALSE
RUNBENCHMARKS = FALSE
`, collBin, me.Username, int(cycleDelay/time.Second))

	h := htcondor.SetupCondorHarnessWithConfig(t, extra)
	defer h.Shutdown()
	logDir := h.GetLogDir()
	defer saveLogs(t, logDir)
	collLog := filepath.Join(logDir, "CollectorLog")
	failLogs := func() {
		for _, name := range []string{"CollectorLog", "ScheddLog", "StartLog", "ShadowLog", "MasterLog"} {
			dumpLog(t, filepath.Join(logDir, name))
		}
	}

	if err := h.WaitForStartd(90 * time.Second); err != nil {
		failLogs()
		t.Fatalf("startd did not advertise: %v", err)
	}
	// The first cycle runs when the collector starts; the next timed one is
	// ten minutes away.
	waitForLog(t, collLog, "negotiator: negotiation cycle complete", 60*time.Second)
	if os.Getenv("_CONDOR_NEGOTIATOR_WAKE_ON_NEW_SUBMITTER") == "" {
		waitForLog(t, collLog, "watching submitter ads for new idle jobs", 30*time.Second)
	}

	jobScript := filepath.Join(tmp, "job.sh")
	writeFile(t, jobScript, "#!/bin/sh\nexec /bin/sleep \"$@\"\n")
	if err := os.Chmod(jobScript, 0o755); err != nil {
		t.Fatal(err)
	}
	logFile := filepath.Join(tmp, "job.log")
	submitFile := filepath.Join(tmp, "job.sub")
	writeFile(t, submitFile, fmt.Sprintf(`universe = vanilla
executable = %s
arguments = 1
log = %s
output = %s
error = %s
should_transfer_files = YES
transfer_executable = true
when_to_transfer_output = ON_EXIT
queue 1
`, jobScript, logFile, filepath.Join(tmp, "job.out"), filepath.Join(tmp, "job.err")))

	submitted := time.Now()
	runCondor(t, h.GetConfigFile(), 60*time.Second, "condor_submit", submitFile)

	var woke, executing time.Duration
	for deadline := submitted.Add(budget); time.Now().Before(deadline); time.Sleep(200 * time.Millisecond) {
		if woke == 0 {
			if data, err := os.ReadFile(collLog); err == nil && strings.Contains(string(data), "new idle jobs from submitter") {
				woke = time.Since(submitted)
			}
		}
		if data, err := os.ReadFile(logFile); err == nil && strings.Contains(string(data), "Job executing") {
			executing = time.Since(submitted)
			break
		}
	}
	if executing == 0 {
		failLogs()
		t.Fatalf("job did not start within %v of submit (NEGOTIATOR_INTERVAL is 600s); the negotiator was not woken by the new submitter", budget)
	}
	t.Logf("submit -> negotiator woken: %v; submit -> job executing: %v", woke.Round(100*time.Millisecond), executing.Round(100*time.Millisecond))
	if woke == 0 {
		t.Errorf("the job ran, but CollectorLog never logged the wake")
	}
}
