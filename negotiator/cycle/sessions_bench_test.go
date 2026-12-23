package cycle

import (
	"fmt"
	"testing"

	"github.com/PelicanPlatform/classad/classad"

	"github.com/bbockelm/golang-collector/negotiator/negtest"
)

// BenchmarkManySubmittersOneSchedd times a steady-state cycle (after a warm-up
// cycle that leaves the schedd socket cached) in which every submitter lives
// on the same schedd, the case the per-schedd session serialization affects:
// each submitter's request list is fetched, its matches delivered and its
// rounds ended on the one socket to that schedd. The pool has room for every
// request, so the cycle is one pie spin.
func BenchmarkManySubmittersOneSchedd(b *testing.B) {
	for _, n := range []int{10, 100} {
		for _, mode := range []struct {
			name   string
			compat bool
		}{{"compat", true}, {"fast", false}} {
			b.Run(fmt.Sprintf("submitters=%d/%s", n, mode.name), func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					b.StopTimer()
					cyc, cf, sched := manySubmittersFixture(b, n, mode.compat)
					ctx := testCtx(b)
					if _, err := cyc.Run(ctx); err != nil {
						b.Fatalf("warm-up Run: %v", err)
					}
					waitSched(b, ctx, cf, sched)
					b.StartTimer()
					if _, err := cyc.Run(ctx); err != nil {
						b.Fatalf("Run: %v", err)
					}
					waitSched(b, ctx, cf, sched)
				}
			})
		}
	}
}

// manySubmittersFixture builds n equal-priority submitters on one loopback
// schedd, each with two request groups of five one-cpu jobs in each of two
// cycles, and a pool of 10n one-cpu slots.
func manySubmittersFixture(b *testing.B, n int, compat bool) (*Cycle, *countingFactory, *negtest.LoopbackSchedd) {
	b.Helper()
	ctx := testCtx(b)
	var slots, pvts []*classad.ClassAd
	for i := 0; i < 10*n; i++ {
		name := fmt.Sprintf("slot%04d@ep", i)
		slots = append(slots, machineAd(b, name, 1))
		pvts = append(pvts, pvtAd(name, claimForSlot(name)))
	}
	rounds := make([][]negtest.Group, 2*n)
	for s := range rounds {
		u := s % n
		rounds[s] = []negtest.Group{
			group(b, 10*u+1, 10*u+1, 5, 1, ""),
			group(b, 10*u+2, 10*u+2, 5, 1, ""),
		}
	}
	sched := startSchedd(b, ctx, rounds)
	acct := newAccountant(b)
	var subs []*classad.ClassAd
	for s := 0; s < n; s++ {
		subs = append(subs, submitterAd(fmt.Sprintf("user%03d@pool", s), "schedd0", sched.Addr(), 10))
	}
	cf := newCountingFactory(newFactory())
	cfg := DefaultConfig()
	cfg.CompatMode = compat
	cfg.ConsiderPreemption = false
	cyc, err := New(newFixedSource(b, slots, subs, pvts), acct, cf, cfg)
	if err != nil {
		b.Fatalf("New: %v", err)
	}
	return cyc, cf, sched
}
