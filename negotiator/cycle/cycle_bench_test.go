package cycle

import (
	"context"
	"testing"

	"github.com/PelicanPlatform/classad/classad"

	"github.com/bbockelm/golang-collector/negotiator"
	"github.com/bbockelm/golang-collector/negotiator/accountant"
	"github.com/bbockelm/golang-collector/negotiator/negtest"
	"github.com/bbockelm/golang-collector/negotiator/source"
)

// memFactory serves each submitter's generated request list from memory, so a
// benchmark measures the cycle without sockets or cedar.
type memFactory struct {
	reqs map[string][]*negotiator.Request
}

func (f *memFactory) Session(submitter, _, _ string, _ *classad.ClassAd) negotiator.ScheddSession {
	return &memSession{reqs: f.reqs[submitter]}
}

// memSession is one in-memory NEGOTIATE round.
type memSession struct {
	reqs []*negotiator.Request
	pos  int
}

func (s *memSession) Begin(context.Context, *negotiator.NegotiateHeader) error {
	s.pos = 0
	return nil
}

func (s *memSession) FetchRequests(_ context.Context, n int) ([]*negotiator.Request, error) {
	end := min(s.pos+n, len(s.reqs))
	// Capped, so the cycle's appends to its queue never write into reqs.
	out := s.reqs[s.pos:end:end]
	s.pos = end
	return out, nil
}

func (s *memSession) SendMatch(context.Context, *negotiator.MatchResult) error { return nil }

func (s *memSession) Reject(context.Context, *negotiator.Request, string) error { return nil }

func (s *memSession) End(context.Context) error { return nil }

func (s *memSession) Close() error { return nil }

// benchPool is the generated pool a cycle benchmark negotiates: 2000 slots and
// 40 submitters on 8 schedds, each with 50 requests.
func benchPool() *negtest.Pool {
	pool := negtest.Generate(negtest.GenParams{
		Slots: 2000, PartitionableFrac: 0.2,
		Submitters: 40, Schedds: 8, RRLDepth: 50, AutoClusters: 8, Seed: 3,
	})
	for _, s := range pool.Snapshot.Slots {
		source.FixupSlot(s, source.ParseSlotWeight(""))
	}
	return pool
}

// BenchmarkCycle runs whole negotiation cycles against in-memory schedds. Each
// iteration gets a fresh pool and accountant (outside the timer), so every
// iteration makes the same decisions and allocates the same.
func BenchmarkCycle(b *testing.B) {
	for _, mode := range []struct {
		name   string
		compat bool
	}{{"compat", true}, {"fast", false}} {
		b.Run(mode.name, func(b *testing.B) {
			ctx := context.Background()
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				pool := benchPool()
				acct, err := accountant.New(accountant.DefaultConfig())
				if err != nil {
					b.Fatal(err)
				}
				cfg := DefaultConfig()
				cfg.CompatMode = mode.compat
				cfg.DisableAccountingAds = true
				src := &fixedSource{snap: pool.Snapshot}
				cyc, err := New(src, acct, &memFactory{reqs: pool.Requests}, cfg)
				if err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
				stats, err := cyc.Run(ctx)
				b.StopTimer()
				if err != nil {
					b.Fatal(err)
				}
				if stats.Matches == 0 {
					b.Fatal("no matches")
				}
				_ = acct.Close()
				b.StartTimer()
			}
		})
	}
}
