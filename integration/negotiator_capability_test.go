package integration

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	htcondor "github.com/htcondor/golang-htcondor"
)

// TestEmbeddedNegotiatorCapabilitySession runs htc-collector as the COLLECTOR
// with the negotiator embedded (NEGOTIATOR_EMBEDDED, no NEGOTIATOR in
// DAEMON_LIST) beside a C++ schedd that admits no negotiator by
// authentication: SCHEDD.ALLOW_NEGOTIATOR names an identity nobody has, and
// the schedd stays out of the master's family session. The only way in is the
// security session the schedd publishes as Capability in its submitter ads, as
// for an access point that flocks in and gives the negotiator no credential.
// The Go negotiator must dial the schedd on that session for the job to run.
func TestEmbeddedNegotiatorCapabilitySession(t *testing.T) {
	for _, tool := range []string{"condor_master", "condor_submit", "condor_wait"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s not found in PATH, skipping integration test", tool)
		}
	}
	tmp := t.TempDir()
	collBin := buildGoCollector(t, tmp)

	extra := fmt.Sprintf(`
COLLECTOR = %s
COLLECTOR_LOG = $(LOG)/CollectorLog
COLLECTOR_ADDRESS_FILE = $(LOG)/.collector_address
COLLECTOR_DEBUG = D_FULLDEBUG
CONDOR_VIEW_HOST =

# The negotiator runs inside the collector.
DAEMON_LIST = MASTER, COLLECTOR, SCHEDD, STARTD
NEGOTIATOR_EMBEDDED = true
NEGOTIATOR_INTERVAL = 5
NEGOTIATOR_MIN_INTERVAL = 1
NEGOTIATOR_CYCLE_DELAY = 1

# cedar implements only AES-GCM; keep every session on it.
SEC_DEFAULT_CRYPTO_METHODS = AES

# No negotiator gets in by authenticating, nor on the family session.
SCHEDD.ALLOW_NEGOTIATOR = nobody@nowhere.invalid
SCHEDD.SEC_USE_FAMILY_SESSION = False
SHADOW.SEC_USE_FAMILY_SESSION = False
SCHEDD_DEBUG = D_FULLDEBUG D_SECURITY D_COMMAND

START = TRUE
SUSPEND = FALSE
CONTINUE = TRUE
PREEMPT = FALSE
KILL = FALSE
RUNBENCHMARKS = FALSE
`, collBin)

	h := htcondor.SetupCondorHarnessWithConfig(t, extra)
	defer h.Shutdown()
	logDir := h.GetLogDir()
	defer saveLogs(t, logDir)
	failLogs := func() {
		for _, name := range []string{"CollectorLog", "ScheddLog", "StartLog", "ShadowLog", "MasterLog"} {
			dumpLog(t, filepath.Join(logDir, name))
		}
	}

	if err := h.WaitForStartd(90 * time.Second); err != nil {
		failLogs()
		t.Fatalf("startd did not become available: %v", err)
	}
	waitForLog(t, filepath.Join(logDir, "CollectorLog"), "embedded negotiator enabled", 60*time.Second)

	jobScript := filepath.Join(tmp, "job.sh")
	if err := os.WriteFile(jobScript, []byte("#!/bin/sh\nexec /bin/sleep \"$@\"\n"), 0o755); err != nil {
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
	cfgFile := h.GetConfigFile()
	runCondor(t, cfgFile, 60*time.Second, "condor_submit", submitFile)
	if out, err := runCondorErr(cfgFile, 200*time.Second, "condor_wait", "-wait", "180", logFile); err != nil {
		failLogs()
		t.Fatalf("condor_wait: %v\n%s", err, out)
	}
	data, err := os.ReadFile(logFile)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), "Job terminated") {
		failLogs()
		t.Fatalf("job did not terminate normally; job log:\n%s", data)
	}
	// The schedd admitted the negotiator as the holder of its session.
	waitForLog(t, filepath.Join(logDir, "ScheddLog"), "for command 416 (NEGOTIATE) from negotiator-side@matchsession", 10*time.Second)
	t.Log("job completed: the embedded Go negotiator reached the schedd only on its capability session")
}
