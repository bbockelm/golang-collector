package negotiator_test

import (
	"testing"
	"time"

	"github.com/bbockelm/golang-collector/negotiator"
)

// TestWakeCoalescesAndKeepsGuards: a burst of Wakes right after a cycle
// yields exactly one more cycle, no sooner than NEGOTIATOR_CYCLE_DELAY after
// the first completed and long before NEGOTIATOR_INTERVAL.
func TestWakeCoalescesAndKeepsGuards(t *testing.T) {
	ctx := testCtx(t)
	stub := newStubCycle()
	const cycleDelay = 300 * time.Millisecond
	_, _, neg := newDaemon(t, ctx, allowAll, func(cfg *negotiator.Config) {
		cfg.Cycle = stub
		cfg.Interval = time.Hour
		cfg.CycleDelay = cycleDelay
		cfg.MinInterval = 10 * time.Millisecond
		cfg.UpdateInterval = time.Hour
	})
	stop := neg.StartBackground(ctx)
	defer stop()

	first := stub.wait(t, ctx, "the immediate first cycle")
	for range 50 {
		neg.Wake("test burst")
	}
	second := stub.wait(t, ctx, "the woken cycle")
	gap := second.Sub(first)
	if gap < cycleDelay {
		t.Errorf("woken cycle came %v after the first, inside NEGOTIATOR_CYCLE_DELAY (%v)", gap, cycleDelay)
	}
	if gap > 5*time.Second {
		t.Errorf("woken cycle came %v after the first; Wake did not fire it early", gap)
	}
	select {
	case ts := <-stub.runs:
		t.Errorf("the burst produced another cycle at +%v", ts.Sub(first))
	case <-time.After(2 * cycleDelay):
	}
}
