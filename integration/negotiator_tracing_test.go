package integration

import (
	"bytes"
	"compress/gzip"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sync"
	"testing"
	"time"

	htcondor "github.com/htcondor/golang-htcondor"
)

// otlpSink is an OTLP/HTTP trace endpoint that keeps every export body it is sent.
type otlpSink struct {
	mu     sync.Mutex
	bodies [][]byte
}

func (s *otlpSink) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var body io.Reader = r.Body
	if r.Header.Get("Content-Encoding") == "gzip" {
		zr, err := gzip.NewReader(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		body = zr
	}
	data, err := io.ReadAll(body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	s.bodies = append(s.bodies, data)
	s.mu.Unlock()
	w.Header().Set("Content-Type", "application/x-protobuf")
	w.WriteHeader(http.StatusOK)
}

// contains reports whether any export body holds every one of needles. The OTLP
// protobuf carries span names as raw strings and trace ids as raw bytes.
func (s *otlpSink) contains(needles ...[]byte) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, b := range s.bodies {
		all := true
		for _, n := range needles {
			if !bytes.Contains(b, n) {
				all = false
				break
			}
		}
		if all {
			return true
		}
	}
	return false
}

// traceParentRE matches the TraceParent a C++ daemon's D_SECURITY:2 log prints from
// the DC_AUTHENTICATE ad it received.
var traceParentRE = regexp.MustCompile(`TraceParent = "00-([0-9a-f]{32})-([0-9a-f]{16})-01"`)

// TestGoNegotiatorTracingUnderCondorMaster runs golang-negotiator with tracing on
// (NEGOTIATOR_OTEL_ENDPOINT, pointed at an in-test OTLP endpoint) as the pool's
// NEGOTIATOR, against the stock C++ collector, schedd and startd. It checks that
// the C++ daemons ignore the trace context the negotiator's handshakes carry:
//
//   - the job runs, so the C++ schedd accepted the NEGOTIATE that carried it and
//     the C++ collector answered the queries that did;
//   - the schedd's and the collector's D_SECURITY:2 logs show the TraceParent they
//     received, so it was sent, not dropped on the way;
//   - the negotiator exported a negotiator.cycle trace whose id is the one the
//     schedd received.
func TestGoNegotiatorTracingUnderCondorMaster(t *testing.T) {
	for _, tool := range []string{"condor_master", "condor_submit", "condor_wait"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s not found in PATH, skipping integration test", tool)
		}
	}

	sink := &otlpSink{}
	otlp := httptest.NewServer(sink)
	defer otlp.Close()

	tmp := t.TempDir()
	extra := goNegotiatorPoolConfig(t, tmp) + `
# --- Tracing: export every cycle to the test's OTLP endpoint ---
NEGOTIATOR_OTEL_ENDPOINT = ` + otlp.URL + `
# --- The C++ daemons log the DC_AUTHENTICATE ads they receive ---
SCHEDD_DEBUG = D_SECURITY:2
COLLECTOR_DEBUG = D_SECURITY:2
`
	h := htcondor.SetupCondorHarnessWithConfig(t, extra)
	defer h.Shutdown()
	logDir := h.GetLogDir()
	defer saveLogs(t, logDir)

	if err := h.WaitForStartd(90 * time.Second); err != nil {
		dumpLog(t, filepath.Join(logDir, "NegotiatorLog"))
		t.Fatalf("startd did not become available: %v", err)
	}
	waitForLog(t, filepath.Join(logDir, "NegotiatorLog"), "OpenTelemetry tracing enabled", 60*time.Second)

	runSleepJob(t, h, tmp)
	t.Log("job completed with the negotiator's handshakes carrying a trace context")

	schedd := traceParents(t, filepath.Join(logDir, "ScheddLog"))
	if len(schedd) == 0 {
		dumpLog(t, filepath.Join(logDir, "ScheddLog"))
		t.Fatal("the C++ schedd's log shows no TraceParent: the NEGOTIATE handshakes carried none")
	}
	if len(traceParents(t, filepath.Join(logDir, "CollectorLog"))) == 0 {
		t.Fatal("the C++ collector's log shows no TraceParent: the negotiator's queries carried none")
	}

	// The trace the schedd joined is one the negotiator exported as a cycle.
	cycle := []byte("negotiator.cycle")
	deadline := time.Now().Add(60 * time.Second)
	for {
		found := false
		for _, traceID := range schedd {
			if sink.contains(cycle, []byte("negotiator.negotiate"), traceID) {
				found = true
				break
			}
		}
		if found {
			break
		}
		if time.Now().After(deadline) {
			dumpLog(t, filepath.Join(logDir, "NegotiatorLog"))
			t.Fatalf("no exported negotiator.cycle trace has any of the %d trace ids the schedd received", len(schedd))
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Logf("the schedd received %d trace contexts; the negotiator exported their cycle", len(schedd))
}

// traceParents returns the trace ids, as raw bytes, of the TraceParent attributes
// in a C++ daemon's log.
func traceParents(t *testing.T, path string) [][]byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	var out [][]byte
	seen := map[string]bool{}
	for _, m := range traceParentRE.FindAllSubmatch(data, -1) {
		if seen[string(m[1])] {
			continue
		}
		seen[string(m[1])] = true
		id, err := hex.DecodeString(string(m[1]))
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, id)
	}
	return out
}
