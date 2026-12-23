package integration

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/bbockelm/golang-collector/negotiator/negtest"
)

// Steady-state accounting differential: claimed slots held across many
// negotiation cycles. The usage counters must describe the current claims on
// every cycle rather than accumulate per cycle (HTCONDOR-3904): each
// submitter's ResourcesUsed equals its running jobs, and an accounting group's
// ResourcesUsed and HierWeightedResourcesUsed equal its members' claims.
// Checked on both negotiators, then compared.

const (
	steadySlots  = 4
	steadyGroup  = "group_a"
	steadyAlice  = "alice" // submits in group_a
	steadyBob    = "bob"   // submits with no group
	steadyCycles = 5       // cycles to observe after every slot is claimed
)

type steadyResult struct {
	running map[string]int // accounting_group_user -> running jobs
	state   map[string]negtest.SubmitterPrio
	domain  string
	cycles  int
}

func TestAccountingSteadyStateDifferential(t *testing.T) {
	requireCondor(t)
	for _, tool := range []string{"condor_submit", "condor_q", "condor_status", "condor_config_val"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s not found in PATH", tool)
		}
	}
	// C++ before 26.0.1 has the HTCONDOR-3904 bug this test checks for.
	requireCondorVersion(t, 26, 0, 1)
	goBin := buildGoNegotiatorBin(t)

	cpp, goRes := runPairParallel(t, goBin, runSteadyState)

	for _, r := range []struct {
		kind string
		res  steadyResult
	}{{"cpp", cpp}, {"go", goRes}} {
		checkSteadyInvariants(t, r.kind, r.res)
	}
	// The claim split can differ by a slot between two live pools; the
	// records each side keeps must not.
	for _, name := range []string{steadyGroup, steadyGroup + "." + steadyAlice + "@" + cpp.domain, steadyBob + "@" + cpp.domain} {
		_, inCPP := cpp.state[name]
		_, inGo := goRes.state[name]
		if inCPP != inGo {
			t.Errorf("record %s: present in C++=%v, Go=%v", name, inCPP, inGo)
		}
	}
}

func checkSteadyInvariants(t *testing.T, kind string, r steadyResult) {
	t.Helper()
	if r.cycles < steadyCycles {
		t.Errorf("[%s] observed %d negotiation cycles after the slots were claimed, want >= %d", kind, r.cycles, steadyCycles)
	}
	alice := steadyGroup + "." + steadyAlice + "@" + r.domain
	bob := steadyBob + "@" + r.domain
	t.Logf("[%s] %d cycles observed; running %v", kind, r.cycles, r.running)
	if r.running[steadyAlice]+r.running[steadyBob] != steadySlots {
		t.Fatalf("[%s] running jobs %v, want %d in total", kind, r.running, steadySlots)
	}
	for _, c := range []struct {
		record, attr string
		want         int
	}{
		{alice, "ResourcesUsed", r.running[steadyAlice]},
		{alice, "WeightedResourcesUsed", r.running[steadyAlice]},
		{bob, "ResourcesUsed", r.running[steadyBob]},
		{bob, "WeightedResourcesUsed", r.running[steadyBob]},
		{steadyGroup, "ResourcesUsed", r.running[steadyAlice]},
		{steadyGroup, "WeightedResourcesUsed", r.running[steadyAlice]},
		{steadyGroup, "HierWeightedResourcesUsed", r.running[steadyAlice]},
	} {
		sp, ok := r.state[c.record]
		if !ok {
			t.Errorf("[%s] no accountant record %s", kind, c.record)
			continue
		}
		raw, ok := sp.Raw[c.attr]
		if !ok {
			t.Errorf("[%s] %s has no %s", kind, c.record, c.attr)
			continue
		}
		got, err := strconv.ParseFloat(raw, 64)
		if err != nil || got != float64(c.want) {
			t.Errorf("[%s] %s %s = %s after %d cycles, want %d", kind, c.record, c.attr, raw, r.cycles, c.want)
		}
	}
}

func runSteadyState(t *testing.T, goBin string) steadyResult {
	t.Helper()
	knobs := fmt.Sprintf(`
NUM_CPUS = %d
MEMORY = 4096
SLOT_TYPE_1 = cpus=1 mem=256
NUM_SLOTS_TYPE_1 = %d
SLOT_TYPE_1_PARTITIONABLE = false
NEGOTIATOR_INTERVAL = 5
NEGOTIATOR_MIN_INTERVAL = 2
NEGOTIATOR_CYCLE_DELAY = 1
GROUP_NAMES = %s
GROUP_QUOTA_DYNAMIC_%s = 0.5
GROUP_ACCEPT_SURPLUS = true
`, steadySlots, steadySlots, steadyGroup, steadyGroup)

	p := startDiffPool(t, goBin, knobs)
	defer p.h.Shutdown()
	defer saveLogs(t, p.logs)
	p.waitNegotiatorReady(t, 90*time.Second)

	domain := strings.TrimSpace(condorTool(t, p.cfg, "condor_config_val", "UID_DOMAIN"))

	tmp := t.TempDir()
	jobScript := filepath.Join(tmp, "job.sh")
	if err := os.WriteFile(jobScript, []byte("#!/bin/sh\nexec /bin/sleep \"$@\"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	submitSteadyJobs(t, p.cfg, tmp, jobScript, steadyAlice, steadyGroup, steadySlots+2)
	submitSteadyJobs(t, p.cfg, tmp, jobScript, steadyBob, "", steadySlots+2)

	deadline := time.Now().Add(150 * time.Second)
	for time.Now().Before(deadline) {
		split := p.runningBySubmitter(t)
		if split[steadyAlice]+split[steadyBob] >= steadySlots {
			break
		}
		time.Sleep(2 * time.Second)
	}

	// Idle jobs remain, so every cycle negotiates and re-runs CheckMatches.
	cycles := p.countCycles(t, steadyCycles, 90*time.Second)
	return steadyResult{
		running: p.runningBySubmitter(t),
		state:   p.readState(t),
		domain:  domain,
		cycles:  cycles,
	}
}

func submitSteadyJobs(t *testing.T, cfg, tmp, jobScript, user, group string, n int) {
	t.Helper()
	groupLine := ""
	if group != "" {
		groupLine = "accounting_group = " + group + "\n"
	}
	sub := filepath.Join(tmp, "job_"+user+".sub")
	body := fmt.Sprintf(`universe = vanilla
executable = %s
arguments = 600
%saccounting_group_user = %s
should_transfer_files = YES
transfer_executable = true
when_to_transfer_output = ON_EXIT
log = %s
queue %d
`, jobScript, groupLine, user, filepath.Join(tmp, user+".log"), n)
	if err := os.WriteFile(sub, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	if out, err := runToolEnv(cfg, 60*time.Second, "condor_submit", sub); err != nil {
		t.Fatalf("condor_submit for %s: %v\n%s", user, err, out)
	}
}

// countCycles waits until the NegotiatorAd has reported n new cycle end times
// (LastNegotiationCycleEnd0), and returns how many it saw.
func (p *diffPool) countCycles(t *testing.T, n int, timeout time.Duration) int {
	t.Helper()
	seen := map[string]bool{}
	first := ""
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		out, err := runToolEnv(p.cfg, 30*time.Second, "condor_status", "-negotiator", "-af", "LastNegotiationCycleEnd0")
		end := strings.TrimSpace(out)
		if err == nil && end != "" && end != "undefined" {
			if first == "" {
				first = end
			} else if end != first {
				seen[end] = true
			}
			if len(seen) >= n {
				break
			}
		}
		time.Sleep(time.Second)
	}
	return len(seen)
}

var condorVersionRE = regexp.MustCompile(`\$CondorVersion: (\d+)\.(\d+)\.(\d+)`)

// requireCondorVersion skips the test when the installed HTCondor is older
// than major.minor.patch.
func requireCondorVersion(t *testing.T, major, minor, patch int) {
	t.Helper()
	out, err := exec.Command("condor_version").CombinedOutput()
	m := condorVersionRE.FindStringSubmatch(string(out))
	if err != nil || m == nil {
		t.Skipf("cannot read condor_version: %v", err)
	}
	have := [3]int{}
	for i := range have {
		have[i], _ = strconv.Atoi(m[i+1])
	}
	want := [3]int{major, minor, patch}
	for i := range have {
		if have[i] != want[i] {
			if have[i] < want[i] {
				t.Skipf("HTCondor %d.%d.%d is older than %d.%d.%d", have[0], have[1], have[2], major, minor, patch)
			}
			return
		}
	}
}
