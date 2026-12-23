package negotiator_test

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/bbockelm/golang-collector/negotiator"
	"github.com/bbockelm/golang-collector/negotiator/accountant"
	"github.com/bbockelm/golang-collector/negotiator/source"
	"github.com/bbockelm/golang-collector/store"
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

// syncedHandler is a slog handler that signals the demand watcher catching
// up.
type syncedHandler struct{ synced chan struct{} }

func (h syncedHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h syncedHandler) Handle(_ context.Context, r slog.Record) error {
	if strings.Contains(r.Message, "watching submitter ads") {
		select {
		case h.synced <- struct{}{}:
		default:
		}
	}
	return nil
}
func (h syncedHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h syncedHandler) WithGroup(string) slog.Handler      { return h }

// TestNewSubmitterStartsEarlyCycle wires the embedded demand watcher to a
// negotiator whose interval is an hour: a submitter that appears with idle
// jobs after the first cycle starts the next one once NEGOTIATOR_CYCLE_DELAY
// has passed; its refreshes start none.
func TestNewSubmitterStartsEarlyCycle(t *testing.T) {
	ctx := testCtx(t)
	st := store.New()
	src, err := source.NewEmbedded(st, source.Config{})
	if err != nil {
		t.Fatal(err)
	}
	acct, err := accountant.New(accountant.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = acct.Close() })
	stub := newStubCycle()
	const cycleDelay = 200 * time.Millisecond
	neg, err := negotiator.New(negotiator.Config{
		Source:         src,
		Accountant:     acct,
		Cycle:          stub,
		NegotiatorName: "neg@test",
		Interval:       time.Hour,
		CycleDelay:     cycleDelay,
		MinInterval:    10 * time.Millisecond,
		UpdateInterval: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	h := syncedHandler{synced: make(chan struct{}, 1)}
	dw, err := source.NewDemandWatcher(source.EmbeddedSubmitterWatch(st), source.DemandConfig{
		Wake:   neg.Wake,
		Logger: slog.New(h),
	})
	if err != nil {
		t.Fatal(err)
	}
	stop := neg.StartBackground(ctx)
	defer stop()
	go dw.Run(ctx)

	first := stub.wait(t, ctx, "the immediate first cycle")
	select {
	case <-h.synced:
	case <-ctx.Done():
		t.Fatal("demand watcher never caught up")
	}
	select {
	case ts := <-stub.runs:
		t.Fatalf("a cycle ran at +%v with no new submitter", ts.Sub(first))
	case <-time.After(2 * cycleDelay):
	}

	ad := submitterAd("alice@pool.test", "ap1.pool.test", "<10.0.0.21:9618>", 3)
	posted := time.Now()
	if err := st.Update(ctx, store.SubmitterAd, ad); err != nil {
		t.Fatal(err)
	}
	second := stub.wait(t, ctx, "the cycle started by the new submitter")
	if d := second.Sub(posted); d > 5*time.Second {
		t.Errorf("cycle started %v after the submitter appeared", d)
	}

	// Refreshing the same submitter, still with idle jobs, starts nothing.
	for range 3 {
		if err := st.Update(ctx, store.SubmitterAd, submitterAd("alice@pool.test", "ap1.pool.test", "<10.0.0.21:9618>", 3)); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case ts := <-stub.runs:
		t.Errorf("a refresh started a cycle at +%v", ts.Sub(second))
	case <-time.After(3 * cycleDelay):
	}
}
