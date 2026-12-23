package integration

import (
	"context"
	"crypto/rand"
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

// TestFleetCMUnderCondorMaster runs htc-collector as the COLLECTOR of a pool
// configured like a central manager whose machines sit behind NAT and whose
// access points flock in, with the real C++ master, negotiator, schedd and
// startd:
//
//   - every peer must authenticate, encrypt and check integrity, READ included;
//   - the machine and the access point authenticate with IDTOKENS signed by a
//     named key (kid "fleet-cm", no POOL key), the machine as an identity only
//     a wildcard in ALLOW_ADVERTISE_STARTD admits, the access point as the one
//     identity in ALLOW_ADVERTISE_SCHEDD;
//   - the local daemons and tools authenticate with FS as the
//     <user>@$(UID_DOMAIN) of the collector's ALLOW_NEGOTIATOR / ALLOW_DAEMON;
//   - ENABLE_CCB_SERVER is not set, and the startd registers with the
//     collector's CCB, so the schedd reaches it by CCB reversal.
//
// The C++ negotiator then matches a job, the schedd claims the slot through
// the collector's CCB, and the job runs to completion.
func TestFleetCMUnderCondorMaster(t *testing.T) {
	for _, tool := range []string{"condor_master", "condor_submit", "condor_wait", "condor_token_create", "condor_reconfig", "condor_status"} {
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
	trustDomain := htcondor.HarnessTrustDomain

	// The named signing key, alone in the password directory.
	passwdDir := filepath.Join(tmp, "passwords.d")
	if err := os.MkdirAll(passwdDir, 0o700); err != nil {
		t.Fatal(err)
	}
	key := make([]byte, 64)
	if _, err := rand.Read(key); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(passwdDir, "fleet-cm"), key, 0o600); err != nil {
		t.Fatal(err)
	}

	// One token directory per party, each holding the one token it presents.
	tokenCfg := filepath.Join(tmp, "token_config")
	writeFile(t, tokenCfg, fmt.Sprintf("RELEASE_DIR = %s\nSEC_PASSWORD_DIRECTORY = %s\nTRUST_DOMAIN = %s\n", releaseDir(t), passwdDir, trustDomain))
	tokenDir := func(name, identity string) string {
		dir := filepath.Join(tmp, name+"-tokens.d")
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		out, err := runCondorErr(tokenCfg, 20*time.Second, "condor_token_create", "-key", "fleet-cm", "-identity", identity)
		if err != nil {
			t.Fatalf("condor_token_create -identity %s: %v\n%s", identity, err, out)
		}
		writeFile(t, filepath.Join(dir, name), strings.TrimSpace(out)+"\n")
		return dir
	}
	startdTokens := tokenDir("machine", "fleet-machine-host1@"+trustDomain)
	scheddTokens := tokenDir("ap", "ap1@"+trustDomain)

	extra := fmt.Sprintf(`
COLLECTOR = %[1]s
COLLECTOR_LOG = $(LOG)/CollectorLog
COLLECTOR_ADDRESS_FILE = $(LOG)/.collector_address
COLLECTOR_DEBUG = D_FULLDEBUG
CONDOR_VIEW_HOST =

SEC_PASSWORD_DIRECTORY = %[2]s
SEC_TOKEN_ISSUER_KEY = fleet-cm
SEC_DEFAULT_AUTHENTICATION = REQUIRED
SEC_DEFAULT_AUTHENTICATION_METHODS = FS, IDTOKENS
SEC_READ_AUTHENTICATION = REQUIRED
SEC_CLIENT_AUTHENTICATION_METHODS = FS, IDTOKENS
SEC_DEFAULT_ENCRYPTION = REQUIRED
SEC_DEFAULT_INTEGRITY = REQUIRED

# The central manager's policy, on the collector. The harness keeps its own
# permissive lists for the other daemons, which in a real pool are on other
# hosts with their own policy.
FLEET_MACHINES = fleet-machine-*@$(TRUST_DOMAIN)
FLEET_ACCESS_POINTS = ap1@$(TRUST_DOMAIN)
FLEET_CM_LOCAL = %[3]s@$(UID_DOMAIN) condor@$(UID_DOMAIN) root@$(UID_DOMAIN)
COLLECTOR.ALLOW_READ = $(FLEET_MACHINES) $(FLEET_ACCESS_POINTS) $(FLEET_CM_LOCAL)
COLLECTOR.ALLOW_WRITE = $(FLEET_CM_LOCAL)
COLLECTOR.ALLOW_DAEMON = $(FLEET_CM_LOCAL)
COLLECTOR.ALLOW_NEGOTIATOR = $(FLEET_CM_LOCAL)
COLLECTOR.ALLOW_ADMINISTRATOR = $(FLEET_CM_LOCAL)
COLLECTOR.ALLOW_ADVERTISE_STARTD = $(FLEET_MACHINES)
COLLECTOR.ALLOW_ADVERTISE_SCHEDD = $(FLEET_ACCESS_POINTS)
COLLECTOR.ALLOW_ADVERTISE_MASTER = $(FLEET_CM_LOCAL)

# The machine and the access point (schedd and shadow) present their tokens
# to the collector, not the master's family session (a real machine or access
# point is not in the central manager's family).
STARTD.SEC_CLIENT_AUTHENTICATION_METHODS = IDTOKENS
STARTD.SEC_TOKEN_DIRECTORY = %[4]s
STARTD.SEC_USE_FAMILY_SESSION = False
SCHEDD.SEC_CLIENT_AUTHENTICATION_METHODS = IDTOKENS
SCHEDD.SEC_TOKEN_DIRECTORY = %[5]s
SCHEDD.SEC_USE_FAMILY_SESSION = False
SHADOW.SEC_CLIENT_AUTHENTICATION_METHODS = IDTOKENS
SHADOW.SEC_TOKEN_DIRECTORY = %[5]s
SHADOW.SEC_USE_FAMILY_SESSION = False
# Behind a shared port, the shared_port daemon would register with the CCB
# for the startd; this one shares the central manager's, so it gets a port of
# its own and registers itself.
STARTD.USE_SHARED_PORT = False
# On a network of its own, as behind NAT: a peer on another network reaches it
# only through its CCB contact.
STARTD.PRIVATE_NETWORK_NAME = fleet-machine-net

START = TRUE
SUSPEND = FALSE
CONTINUE = TRUE
PREEMPT = FALSE
KILL = FALSE
RUNBENCHMARKS = FALSE
NEGOTIATOR_INTERVAL = 5
NEGOTIATOR_MIN_INTERVAL = 1
STARTD_DEBUG = D_FULLDEBUG D_SECURITY
SHADOW_DEBUG = D_FULLDEBUG
`, collBin, passwdDir, me.Username, startdTokens, scheddTokens)

	h := htcondor.SetupCondorHarnessWithConfig(t, extra)
	defer h.Shutdown()
	logDir := h.GetLogDir()
	defer saveLogs(t, logDir)
	failLogs := func() {
		for _, name := range []string{"CollectorLog", "NegotiatorLog", "SchedLog", "StartLog", "ShadowLog", "MasterLog"} {
			dumpLog(t, filepath.Join(logDir, name))
		}
	}

	// Only the wildcard identity in ALLOW_ADVERTISE_STARTD can have put the
	// startd's ad in; only ap1 the schedd's.
	if err := h.WaitForStartd(90 * time.Second); err != nil {
		failLogs()
		t.Fatalf("startd did not advertise to the collector: %v", err)
	}
	ctx := context.Background()
	col := htcondor.NewCollector(h.GetCollectorAddr())
	if addr := locateWithRetry(t, ctx, col, "Schedd", 75*time.Second); addr == "" {
		failLogs()
		t.Fatal("schedd never became locatable through the collector")
	}

	// Point the startd at the collector's CCB, as a machine behind NAT is
	// configured. The harness picks the collector's port at startup, so the
	// address is known only now.
	collAddr := h.GetCollectorAddr()
	cfgFile := h.GetConfigFile()
	f, err := os.OpenFile(cfgFile, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fmt.Fprintf(f, "\nSTARTD.CCB_ADDRESS = %s\n", collAddr); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	runCondor(t, cfgFile, 30*time.Second, "condor_reconfig", "-daemon", "startd")

	// The startd re-advertises with a CCB contact naming the collector.
	var startdAddr, lastOut string
	var lastErr error
	for deadline := time.Now().Add(90 * time.Second); time.Now().Before(deadline); time.Sleep(time.Second) {
		lastOut, lastErr = runCondorErr(cfgFile, 30*time.Second, "condor_status", "-af", "MyAddress")
		if lastErr == nil && strings.Contains(lastOut, "CCBID=") {
			startdAddr = strings.TrimSpace(lastOut)
			break
		}
	}
	if startdAddr == "" {
		failLogs()
		t.Fatalf("startd never advertised a CCB contact; last condor_status: %v\n%s", lastErr, lastOut)
	}
	t.Logf("startd advertises %s", startdAddr)
	// The slot's ad from before it registered with the CCB was replaced, not
	// kept beside the new one: same name, same host.
	if n := len(strings.Fields(startdAddr)); n != 1 {
		t.Errorf("condor_status lists %d slot ads, want 1:\n%s", n, startdAddr)
	}
	// condor_status -startd lists the startd's daemon ad. The startd sends it
	// in its own update, which can arrive after the slot ad.
	var daemonAd string
	for deadline := time.Now().Add(30 * time.Second); ; {
		daemonAd = strings.TrimSpace(runCondor(t, cfgFile, 30*time.Second, "condor_status", "-startd", "-af", "MyType"))
		if daemonAd == "StartD" || time.Now().After(deadline) {
			break
		}
		time.Sleep(time.Second)
	}
	if daemonAd != "StartD" {
		t.Errorf("condor_status -startd -af MyType = %q after 30s, want StartD", daemonAd)
	}
	if _, port, ok := strings.Cut(strings.SplitN(collAddr, "?", 2)[0], ":"); !ok || !strings.Contains(startdAddr, "CCBID=127.0.0.1:"+port) {
		t.Errorf("startd's CCB contact does not name the collector %s: %s", collAddr, startdAddr)
	}
	waitForLog(t, filepath.Join(logDir, "CollectorLog"), "target registered", 30*time.Second)

	// A job: the C++ negotiator reads the slot's claim id from the collector
	// and the schedd claims the slot through the collector's CCB.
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
	waitForLog(t, filepath.Join(logDir, "CollectorLog"), "CCB_REQUEST received", 10*time.Second)
	// The machine and the access point were admitted on their tokens.
	for _, who := range []string{"fleet-machine-host1@" + trustDomain, "ap1@" + trustDomain} {
		waitForLog(t, filepath.Join(logDir, "CollectorAuditLog"), `User = "`+who+`"`, 10*time.Second)
	}
	t.Log("job completed: tokens under a named key, wildcard identity, and a claim through the collector's default CCB")
}
