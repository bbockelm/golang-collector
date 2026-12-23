package source

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/htcondor/cedar/commands"
	"github.com/htcondor/cedar/message"
	cedarserver "github.com/htcondor/cedar/server"
)

// TestRemoteSubmitterQueryAsksForPrivateAttrs checks that the submitter query
// requests private attributes and that a Capability the collector sends back
// reaches the snapshot's submitter ad.
func TestRemoteSubmitterQueryAsksForPrivateAttrs(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	const capability = "<127.0.0.1:9618>#1700000000#7#[Encryption=\"YES\";]secret"
	var (
		mu       sync.Mutex
		subQuery *classad.ClassAd
	)
	answer := func(ads ...*classad.ClassAd) cedarserver.HandlerFunc {
		return func(ctx context.Context, c *cedarserver.Conn) error {
			rm := c.Message
			if rm == nil {
				rm = message.NewMessageFromStream(c.Stream)
			}
			q, err := rm.GetClassAd(ctx)
			if err != nil {
				return err
			}
			if tt, _ := q.EvaluateAttrString("TargetType"); tt == "Submitter" {
				mu.Lock()
				subQuery = q
				mu.Unlock()
			}
			out := message.NewMessageForStream(c.Stream)
			for _, ad := range ads {
				if err := out.PutInt(ctx, 1); err != nil {
					return err
				}
				if err := out.PutClassAdWithOptions(ctx, ad, &message.PutClassAdConfig{Options: message.PutClassAdIncludePrivate}); err != nil {
					return err
				}
			}
			if err := out.PutInt(ctx, 0); err != nil {
				return err
			}
			return out.FinishMessage(ctx)
		}
	}

	sub := classad.New()
	_ = sub.Set("MyType", "Submitter")
	_ = sub.Set("Name", "alice@pool")
	_ = sub.Set("ScheddName", "schedd@pool")
	_ = sub.Set("ScheddIpAddr", "<127.0.0.1:9618>")
	_ = sub.Set("SubmitterTag", "")
	_ = sub.Set("IdleJobs", 1)
	_ = sub.Set("Capability", capability)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			// One server per connection: the cedar server keeps handshake state
			// on its SecurityConfig (see startTestCollector).
			srv := cedarserver.New(plaintextSec())
			srv.Handle(commands.QUERY_STARTD_ADS, answer())
			srv.Handle(commands.QUERY_STARTD_PVT_ADS, answer())
			srv.Handle(commands.QUERY_SUBMITTOR_ADS, answer(sub))
			go func() { _ = srv.ServeConn(ctx, conn) }()
		}
	}()

	src, err := NewRemote(Config{CollectorAddr: ln.Addr().String(), Security: plaintextSec()})
	if err != nil {
		t.Fatal(err)
	}
	snap, err := src.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}

	mu.Lock()
	q := subQuery
	mu.Unlock()
	if q == nil {
		t.Fatal("collector saw no submitter query")
	}
	if v, ok := q.EvaluateAttrBool("SendPrivateAttributes"); !ok || !v {
		t.Errorf("submitter query SendPrivateAttributes = %v (present %v), want true", v, ok)
	}
	if len(snap.Submitters) != 1 {
		t.Fatalf("got %d submitters, want 1", len(snap.Submitters))
	}
	if got, _ := snap.Submitters[0].EvaluateAttrString("Capability"); got != capability {
		t.Errorf("submitter Capability did not survive the remote source")
	}
}
