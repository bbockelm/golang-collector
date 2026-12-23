package cycle

import (
	"bytes"
	"log/slog"
	"net"
	"strings"
	"testing"

	"github.com/PelicanPlatform/classad/classad"
)

// A submitter whose schedd cannot be reached is counted and logged by name,
// the only sign of a schedd that refuses the negotiator.
func TestFailedSubmitterIsLogged(t *testing.T) {
	for _, mode := range []struct {
		name   string
		compat bool
	}{{"compat", true}, {"fast", false}} {
		t.Run(mode.name, func(t *testing.T) {
			ctx := testCtx(t)

			// An address nothing listens on.
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			dead := ln.Addr().String()
			_ = ln.Close()

			ads := []*classad.ClassAd{
				machineAd(t, "slot1@ep", 1), pvtAd("slot1@ep", claimForSlot("slot1@ep")),
				submitterAd("alice@pool", "schedd_alice", dead, 1),
			}
			var buf bytes.Buffer
			cfg := DefaultConfig()
			cfg.CompatMode = mode.compat
			cfg.NegotiatorName = "negotiator@test"
			cfg.Logger = slog.New(slog.NewTextHandler(&buf, nil))
			cyc, err := New(embeddedSource(t, seedStore(t, ads...)), newAccountant(t), newFactory(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			stats, err := cyc.Run(ctx)
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
			if stats.SubmittersFailed != 1 {
				t.Errorf("SubmittersFailed = %d, want 1", stats.SubmittersFailed)
			}
			out := buf.String()
			for _, want := range []string{"ignoring it for this cycle", "submitter=alice@pool", "addr=" + dead} {
				if !strings.Contains(out, want) {
					t.Errorf("log lacks %q:\n%s", want, out)
				}
			}
		})
	}
}
