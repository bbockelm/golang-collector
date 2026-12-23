package accountant

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/dbrpc"
)

// fakeDB is an in-process HTCondorDB: a dbrpc server over a catalog, reached
// through net.Pipe connections it can refuse and cut.
type fakeDB struct {
	srv *dbrpc.Server

	mu    sync.Mutex
	down  bool
	conns []net.Conn
	dials int
}

func newFakeDB(t *testing.T) *fakeDB {
	t.Helper()
	cat, err := db.OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	f := &fakeDB{srv: dbrpc.NewServerCatalog(cat)}
	t.Cleanup(func() {
		f.setDown(true)
		_ = cat.Close()
	})
	return f
}

// setDown refuses new connections and cuts the live ones (down), or accepts
// connections again.
func (f *fakeDB) setDown(down bool) {
	f.mu.Lock()
	f.down = down
	conns := f.conns
	if down {
		f.conns = nil
	}
	f.mu.Unlock()
	if down {
		for _, c := range conns {
			_ = c.Close()
		}
	}
}

func (f *fakeDB) dial(context.Context) (dbrpc.MsgConn, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dials++
	if f.down {
		return nil, errors.New("dial: connection refused")
	}
	sc, cc := net.Pipe()
	f.conns = append(f.conns, sc, cc)
	go func() { _ = f.srv.ServeConnOpts(dbrpc.NewStreamConn(sc), dbrpc.ServeOptions{IncludePrivate: true}) }()
	return dbrpc.NewStreamConn(cc), nil
}

// client returns a separate client of the database for checking its contents.
func (f *fakeDB) client(t *testing.T) *dbrpc.Client {
	t.Helper()
	mc, err := f.dial(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	c := dbrpc.NewClient(mc)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// stored returns the table's records, keyed and parsed.
func (f *fakeDB) stored(t *testing.T, table string) map[string]*classad.ClassAd {
	t.Helper()
	c := f.client(t)
	ctx := context.Background()
	keys, err := c.QueryKeysTable(ctx, table, "true")
	if err != nil {
		t.Fatal(err)
	}
	tx, err := c.BeginTable(ctx, table)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Abort(ctx) }()
	out := map[string]*classad.ClassAd{}
	for _, k := range keys {
		text, ok, err := tx.LookupClassAd(ctx, k)
		if err != nil || !ok {
			t.Fatalf("lookup %q: %v %v", k, ok, err)
		}
		ad, err := parseAdText(text)
		if err != nil {
			t.Fatal(err)
		}
		out[k] = ad
	}
	return out
}

var fastBackoff = Backoff{Initial: 5 * time.Millisecond, Max: 20 * time.Millisecond, Multiplier: 2}

// syncBuffer is a goroutine-safe log sink.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func newRemote(t *testing.T, f *fakeDB, table string, logs *syncBuffer) *RemoteBackend {
	t.Helper()
	cfg := RemoteConfig{Dial: f.dial, Table: table, Backoff: fastBackoff}
	if logs != nil {
		cfg.Logger = slog.New(slog.NewTextHandler(logs, nil))
	}
	b, err := NewRemoteBackend(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestRemoteRoundTrip: an accountant's records are saved to the database
// table under their C++ keys, and a new accountant loads them all back.
func TestRemoteRoundTrip(t *testing.T) {
	f := newFakeDB(t)
	cfg := DefaultConfig()
	cfg.HalfLife = 100 * time.Second
	cfg.Backend = newRemote(t, f, "NegA", nil)
	a, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	populate(a, time.Unix(5_000_000, 0))
	a.RemoveMatch("s1@e1@<1:9>", time.Unix(5_000_200, 0))
	before := dumpAll(a)
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}

	ads := f.stored(t, "NegA")
	for _, k := range []string{"Accountant.", "Customer.alice@pool.test", "Resource.s2@e1@<1:9>"} {
		if ads[k] == nil {
			t.Errorf("the table has no %q record; keys %v", k, keysOf(ads))
		}
	}
	if _, ok := ads["Resource.s1@e1@<1:9>"]; ok {
		t.Error("the removed match's Resource record is still in the table")
	}
	// Another table in the same database would be another negotiator's.
	tables, err := f.client(t).Tables(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, tb := range tables {
		if tb == DefaultRemoteTable {
			t.Errorf("the default table was created too: %v", tables)
		}
	}

	cfg.Backend = newRemote(t, f, "NegA", nil)
	b, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Close() })
	after := dumpAll(b)
	if !reflect.DeepEqual(before, after) {
		t.Errorf("state changed across the database:\nbefore=%v\nafter =%v", before, after)
	}
}

func keysOf(m map[string]*classad.ClassAd) []string {
	var ks []string
	for k := range m {
		ks = append(ks, k)
	}
	return ks
}

// TestRemoteOutageKeepsRecords: commits made while the database is down stay
// queued, the latest value of each key wins, they are saved once it is back,
// and the outage is logged once.
func TestRemoteOutageKeepsRecords(t *testing.T) {
	f := newFakeDB(t)
	logs := &syncBuffer{}
	rb := newRemote(t, f, "", logs)
	cfg := DefaultConfig()
	cfg.Backend = rb
	a, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.Close() })
	base := time.Unix(8_000_000, 0)
	a.UpdatePriorities(base)
	a.SetPriorityFactor("alice@pool.test", 5)
	waitFor(t, "the first records to be saved", func() bool {
		return rb.Pending() == 0 && f.stored(t, DefaultRemoteTable)["Customer.alice@pool.test"] != nil
	})

	f.setDown(true)
	a.SetPriorityFactor("alice@pool.test", 6)
	a.AddMatch("bob@pool.test", slotAd("s1@e", "<1:9>", "Claimed", "bob@pool.test", 1), base)
	waitFor(t, "several failed flushes", func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.dials > 6
	})
	if rb.Pending() == 0 {
		t.Fatal("nothing queued while the database is down")
	}
	a.SetPriorityFactor("alice@pool.test", 7)
	a.RemoveMatch("s1@e@<1:9>", base.Add(time.Minute))
	a.AddMatch("bob@pool.test", slotAd("s2@e", "<1:9>", "Claimed", "bob@pool.test", 1), base.Add(time.Minute))

	f.setDown(false)
	waitFor(t, "the queue to drain", func() bool { return rb.Pending() == 0 })
	var ads map[string]*classad.ClassAd
	waitFor(t, "the queued records to be saved", func() bool {
		ads = f.stored(t, DefaultRemoteTable)
		v, _ := ads["Customer.alice@pool.test"].EvaluateAttrNumber(attrPriorityFactor)
		if v != 7 {
			t.Logf("alice: %v", ads["Customer.alice@pool.test"])
		}
		return v == 7
	})
	if _, ok := ads["Resource.s1@e@<1:9>"]; ok {
		t.Error("a match removed during the outage is in the table")
	}
	if ads["Resource.s2@e@<1:9>"] == nil {
		t.Error("a match made during the outage is not in the table")
	}
	if n, _ := ads["Customer.bob@pool.test"].EvaluateAttrInt(attrResourcesUsed); n != 1 {
		t.Errorf("bob ResourcesUsed = %d, want 1", n)
	}
	// The flusher logs the recovery after the write it reports has landed.
	waitFor(t, "the recovery to be logged", func() bool {
		return strings.Contains(logs.String(), "database reachable again")
	})
	out := logs.String()
	if n := strings.Count(out, "cannot save accountant records"); n != 1 {
		t.Errorf("the outage was logged %d times, want once:\n%s", n, out)
	}
	if n := strings.Count(out, "database reachable again"); n != 1 {
		t.Errorf("the recovery was logged %d times, want once:\n%s", n, out)
	}
}

// TestRemoteStartupWaitsForDatabase: an accountant on an unreachable database
// does not start with default priorities; it waits, and loads the saved state
// once the database answers. Cancelling the wait gives up.
func TestRemoteStartupWaitsForDatabase(t *testing.T) {
	f := newFakeDB(t)
	cfg := DefaultConfig()
	cfg.Backend = newRemote(t, f, "", nil)
	a, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	a.SetPriorityFactor("alice@pool.test", 42)
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}

	f.setDown(true)
	logs := &syncBuffer{}
	cfg.Backend = newRemote(t, f, "", logs)
	got := make(chan *Accountant, 1)
	go func() {
		b, err := NewContext(context.Background(), cfg)
		if err != nil {
			t.Error(err)
		}
		got <- b
	}()
	select {
	case <-got:
		t.Fatal("the accountant started while the database was down")
	case <-time.After(300 * time.Millisecond):
	}
	if !strings.Contains(logs.String(), "negotiation waits") {
		t.Errorf("the wait was not logged:\n%s", logs.String())
	}
	f.setDown(false)
	var b *Accountant
	select {
	case b = <-got:
	case <-time.After(10 * time.Second):
		t.Fatal("the accountant did not start once the database came back")
	}
	t.Cleanup(func() { b.Close() })
	almost(t, "alice factor loaded from the database", b.GetPriorityFactor("alice@pool.test"), 42)

	// Giving up: the context ends the wait and closes the backend.
	f.setDown(true)
	cfg.Backend = newRemote(t, f, "", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if _, err := NewContext(ctx, cfg); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("NewContext with the database down and a deadline = %v, want the deadline", err)
	}
}
