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

// TestNegotiatorReachesScheddThroughSubmitterCapability runs a pool in which
// the schedd admits the negotiator only through the security session the
// schedd puts in each submitter ad's Capability (SetupNegotiatorSession), as a
// flocking access point admits a pool's negotiator that holds no credential
// of its own: SCHEDD.ALLOW_NEGOTIATOR names an identity nobody has, and
// neither side uses the master's family session, so only the hole the schedd
// punches for negotiator-side@matchsession lets NEGOTIATE in. The C++
// negotiator reads the Capability from the collector by asking for private
// attributes (SendPrivateAttributes on QUERY_MULTIPLE_PVT_ADS).
//
// The job runs with the C++ condor_collector (the control) and with
// htc-collector as the COLLECTOR.
func TestNegotiatorReachesScheddThroughSubmitterCapability(t *testing.T) {
	for _, tool := range []string{"condor_master", "condor_collector", "condor_submit", "condor_wait"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s not found in PATH, skipping integration test", tool)
		}
	}
	for _, kind := range []string{"cpp", "go"} {
		t.Run(kind, func(t *testing.T) {
			tmp := t.TempDir()
			collector := ""
			if kind == "go" {
				collector = "COLLECTOR = " + buildGoCollector(t, tmp) + "\nCOLLECTOR_DEBUG = D_FULLDEBUG\n"
			}
			runCapabilityOnlyPool(t, tmp, collector)
		})
	}
}

// runCapabilityOnlyPool starts the pool described at
// TestNegotiatorReachesScheddThroughSubmitterCapability, with collectorCfg
// selecting the collector, and runs one job through it.
func runCapabilityOnlyPool(t *testing.T, tmp, collectorCfg string) {
	t.Helper()
	extra := collectorCfg + `
COLLECTOR_LOG = $(LOG)/CollectorLog
COLLECTOR_ADDRESS_FILE = $(LOG)/.collector_address
CONDOR_VIEW_HOST =

# The schedd admits no negotiator by identity. Its NEGOTIATOR hole for
# negotiator-side@matchsession (SEC_ENABLE_MATCH_PASSWORD_AUTHENTICATION,
# on by default) is the only way in.
SCHEDD.ALLOW_NEGOTIATOR = nobody@capability-only.invalid
SCHEDD.SEC_USE_FAMILY_SESSION = False
NEGOTIATOR.SEC_USE_FAMILY_SESSION = False
SEC_ENABLE_MATCH_PASSWORD_AUTHENTICATION = True

START = TRUE
SUSPEND = FALSE
CONTINUE = TRUE
PREEMPT = FALSE
KILL = FALSE
RUNBENCHMARKS = FALSE
NEGOTIATOR_INTERVAL = 5
NEGOTIATOR_MIN_INTERVAL = 1
NEGOTIATOR_DEBUG = D_FULLDEBUG D_SECURITY
`
	h := htcondor.SetupCondorHarnessWithConfig(t, extra)
	defer h.Shutdown()
	logDir := h.GetLogDir()
	defer saveLogs(t, logDir)
	failLogs := func() {
		for _, name := range []string{"NegotiatorLog", "ScheddLog", "CollectorLog"} {
			dumpLog(t, filepath.Join(logDir, name))
		}
	}
	if err := h.WaitForStartd(90 * time.Second); err != nil {
		failLogs()
		t.Fatalf("startd did not advertise to the collector: %v", err)
	}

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
	if out, err := runCondorErr(cfgFile, 150*time.Second, "condor_wait", "-wait", "120", logFile); err != nil {
		failLogs()
		t.Fatalf("job did not complete: condor_wait: %v\n%s", err, out)
	}
	data, err := os.ReadFile(logFile)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), "Job terminated") {
		failLogs()
		t.Fatalf("job did not terminate normally; job log:\n%s", data)
	}
	// The negotiator built its session to the schedd from the Capability.
	waitForLog(t, filepath.Join(logDir, "NegotiatorLog"), "Creating a new session for capability", 10*time.Second)
}
