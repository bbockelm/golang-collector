package source

import (
	"context"
	"fmt"
	"iter"
	"log/slog"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/collections"
	cedarserver "github.com/htcondor/cedar/server"

	"github.com/bbockelm/golang-collector/store"
)

// subAd is a negotiable submitter ad with the given idle jobs.
func subAd(t *testing.T, name string, idle int64, extra ...string) *classad.ClassAd {
	t.Helper()
	text := fmt.Sprintf(`MyType="Submitter"
Name=%q
ScheddName="ap1.pool.test"
ScheddIpAddr="<10.0.0.21:9618>"
SubmitterTag=""
IdleJobs=%d
RunningJobs=0`, name, idle)
	for _, e := range extra {
		text += "\n" + e
	}
	return mustOld(t, text)
}

func upsert(t *testing.T, name string, idle int64, extra ...string) collections.WatchEvent {
	return collections.WatchEvent{Kind: collections.WatchUpsert, Key: []byte(name), Ad: subAd(t, name, idle, extra...)}
}

func del(name string) collections.WatchEvent {
	return collections.WatchEvent{Kind: collections.WatchDelete, Key: []byte(name)}
}

var (
	reset  = collections.WatchEvent{Kind: collections.WatchReset, Reason: collections.WatchResetInitial}
	synced = collections.WatchEvent{Kind: collections.WatchSynced, Cursor: []byte("c")}
)

func newTestTracker(t *testing.T, constraint string) *demandTracker {
	t.Helper()
	q, err := compileConstraint(constraint)
	if err != nil {
		t.Fatal(err)
	}
	return newDemandTracker(wantsCycle(q))
}

func TestDemandTracker(t *testing.T) {
	type step struct {
		ev   collections.WatchEvent
		want []string
	}
	cases := []struct {
		name       string
		constraint string
		steps      func(t *testing.T) []step
	}{
		{"initial replay does not wake", "", func(t *testing.T) []step {
			return []step{
				{reset, nil},
				{upsert(t, "alice", 5), nil},
				{upsert(t, "bob", 1), nil},
				{synced, nil},
			}
		}},
		{"new submitter wakes, refresh does not", "", func(t *testing.T) []step {
			return []step{
				{reset, nil}, {upsert(t, "alice", 5), nil}, {synced, nil},
				{upsert(t, "bob", 2), []string{"bob"}},
				{upsert(t, "bob", 2), nil},
				{upsert(t, "bob", 7), nil},
				{upsert(t, "alice", 9), nil},
			}
		}},
		{"0 -> N wakes, N -> 0 -> N wakes again", "", func(t *testing.T) []step {
			return []step{
				{reset, nil}, {upsert(t, "alice", 0), nil}, {synced, nil},
				{upsert(t, "alice", 3), []string{"alice"}},
				{upsert(t, "alice", 0), nil},
				{upsert(t, "alice", 0), nil},
				{upsert(t, "alice", 1), []string{"alice"}},
			}
		}},
		{"new submitter without idle jobs does not wake until it has some", "", func(t *testing.T) []step {
			return []step{
				{reset, nil}, {synced, nil},
				{upsert(t, "carol", 0), nil},
				{upsert(t, "carol", 4), []string{"carol"}},
			}
		}},
		{"deleted then re-advertised wakes", "", func(t *testing.T) []step {
			return []step{
				{reset, nil}, {upsert(t, "alice", 5), nil}, {synced, nil},
				{del("alice"), nil},
				{upsert(t, "alice", 5), []string{"alice"}},
			}
		}},
		{"constraint-excluded submitter does not wake", `SubmitterGroup =!= "flock"`, func(t *testing.T) []step {
			return []step{
				{reset, nil}, {synced, nil},
				{upsert(t, "flocker", 5, `SubmitterGroup="flock"`), nil},
				{upsert(t, "local", 5, `SubmitterGroup="local"`), []string{"local"}},
				// Leaving the excluded set with idle jobs is news.
				{upsert(t, "flocker", 5, `SubmitterGroup="local"`), []string{"flocker"}},
			}
		}},
		{"submitter the negotiator skips does not wake", "", func(t *testing.T) []step {
			return []step{
				{reset, nil}, {synced, nil},
				{upsert(t, "skipper", 5, "SkipMatchmaking=true"), nil},
				{upsert(t, "skipper", 5, "SkipMatchmaking=false"), []string{"skipper"}},
			}
		}},
		{"a later replay wakes only for submitters new since the last state", "", func(t *testing.T) []step {
			return []step{
				{reset, nil}, {upsert(t, "alice", 5), nil}, {upsert(t, "bob", 0), nil}, {synced, nil},
				{reset, nil},
				{upsert(t, "alice", 5), nil},
				{upsert(t, "bob", 2), nil},
				{upsert(t, "dave", 1), nil},
				{synced, []string{"bob", "dave"}},
				{upsert(t, "dave", 1), nil},
			}
		}},
		{"a resumed catch-up is compared with the known state", "", func(t *testing.T) []step {
			// No Reset: the watch resumed from its cursor.
			return []step{
				{reset, nil}, {upsert(t, "alice", 5), nil}, {synced, nil},
				{upsert(t, "alice", 5), nil},
				{upsert(t, "erin", 3), []string{"erin"}},
				{synced, nil},
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tr := newTestTracker(t, tc.constraint)
			for i, s := range tc.steps(t) {
				if got := tr.apply(s.ev); !slices.Equal(got, s.want) {
					t.Fatalf("step %d (kind %d key %q): woke for %v, want %v", i, s.ev.Kind, s.ev.Key, got, s.want)
				}
			}
		})
	}
}

// wakeRecorder collects wake reasons.
type wakeRecorder struct{ ch chan string }

func newWakeRecorder() *wakeRecorder { return &wakeRecorder{ch: make(chan string, 64)} }

func (r *wakeRecorder) wake(reason string) { r.ch <- reason }

func (r *wakeRecorder) expect(t *testing.T, contains string) {
	t.Helper()
	select {
	case got := <-r.ch:
		if !strings.Contains(got, contains) {
			t.Fatalf("wake reason %q does not name %q", got, contains)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("no wake for %s", contains)
	}
}

func (r *wakeRecorder) expectNone(t *testing.T, within time.Duration) {
	t.Helper()
	select {
	case got := <-r.ch:
		t.Fatalf("unexpected wake: %s", got)
	case <-time.After(within):
	}
}

// logRecorder is a slog handler that records messages.
type logRecorder struct {
	mu   sync.Mutex
	msgs []string
	seen chan string
}

func newLogRecorder() *logRecorder { return &logRecorder{seen: make(chan string, 256)} }

func (h *logRecorder) Enabled(context.Context, slog.Level) bool { return true }
func (h *logRecorder) Handle(_ context.Context, r slog.Record) error {
	msg := r.Level.String() + " " + r.Message
	h.mu.Lock()
	h.msgs = append(h.msgs, msg)
	h.mu.Unlock()
	select {
	case h.seen <- msg:
	default:
	}
	return nil
}
func (h *logRecorder) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *logRecorder) WithGroup(string) slog.Handler      { return h }

func (h *logRecorder) waitFor(t *testing.T, needle string) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case m := <-h.seen:
			if strings.Contains(m, needle) {
				return
			}
		case <-deadline:
			t.Fatalf("log never contained %q; got %v", needle, h.messages())
		}
	}
}

func (h *logRecorder) messages() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.msgs)
}

func (h *logRecorder) count(level slog.Level, needle string) int {
	n := 0
	for _, m := range h.messages() {
		if strings.HasPrefix(m, level.String()+" ") && strings.Contains(m, needle) {
			n++
		}
	}
	return n
}

// TestDemandWatcherEmbedded runs the watcher over a real store: the replay of
// existing submitters does not wake, a new one and a 0 -> N one do, refreshes
// do not.
func TestDemandWatcherEmbedded(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	st := store.New()
	put := func(ad *classad.ClassAd) {
		t.Helper()
		if err := st.Update(ctx, store.SubmitterAd, ad); err != nil {
			t.Fatal(err)
		}
	}
	put(subAd(t, "alice@pool.test", 5))
	put(subAd(t, "bob@pool.test", 0))

	rec, logs := newWakeRecorder(), newLogRecorder()
	dw, err := NewDemandWatcher(EmbeddedSubmitterWatch(st), DemandConfig{
		SubmitterConstraint: `Name =!= "ignored@pool.test"`,
		Wake:                rec.wake,
		Logger:              slog.New(logs),
	})
	if err != nil {
		t.Fatal(err)
	}
	go dw.Run(ctx)
	logs.waitFor(t, "watching submitter ads")
	rec.expectNone(t, 100*time.Millisecond)

	put(subAd(t, "alice@pool.test", 5)) // refresh
	put(subAd(t, "carol@pool.test", 2)) // new
	rec.expect(t, "carol@pool.test")
	put(subAd(t, "bob@pool.test", 3)) // 0 -> N
	rec.expect(t, "bob@pool.test")
	put(subAd(t, "ignored@pool.test", 3)) // outside NEGOTIATOR_SUBMITTER_CONSTRAINT
	put(subAd(t, "carol@pool.test", 4))   // refresh
	rec.expectNone(t, 200*time.Millisecond)
}

// fakeSub is a scripted SubmitterSubscription: each call takes the next
// script (an error or a list of events) and records the cursor it was given.
type fakeSub struct {
	mu      sync.Mutex
	scripts []func() (iter.Seq[collections.WatchEvent], error)
	cursors [][]byte
	calls   chan struct{}
}

func (f *fakeSub) subscribe(ctx context.Context, cursor []byte) (iter.Seq[collections.WatchEvent], error) {
	f.mu.Lock()
	f.cursors = append(f.cursors, cursor)
	var script func() (iter.Seq[collections.WatchEvent], error)
	if len(f.scripts) > 0 {
		script, f.scripts = f.scripts[0], f.scripts[1:]
	}
	f.mu.Unlock()
	f.calls <- struct{}{}
	if script == nil {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return script()
}

func events(evs ...collections.WatchEvent) func() (iter.Seq[collections.WatchEvent], error) {
	return func() (iter.Seq[collections.WatchEvent], error) { return slices.Values(evs), nil }
}

func failing(err error) func() (iter.Seq[collections.WatchEvent], error) {
	return func() (iter.Seq[collections.WatchEvent], error) { return nil, err }
}

// TestDemandWatcherResubscribes: a watch that ends or falls behind is resumed
// from its cursor, keeping the known state, so a submitter seen before the
// drop is not news after it.
func TestDemandWatcherResubscribes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cur := func(s string) collections.WatchEvent {
		return collections.WatchEvent{Kind: collections.WatchSynced, Cursor: []byte(s)}
	}
	live := func(ev collections.WatchEvent, c string) collections.WatchEvent { ev.Cursor = []byte(c); return ev }
	f := &fakeSub{calls: make(chan struct{}, 16), scripts: []func() (iter.Seq[collections.WatchEvent], error){
		events(reset, upsert(t, "alice", 5), cur("c1"), live(upsert(t, "bob", 1), "c2")),
		failing(fmt.Errorf("connection refused")),
		events(live(upsert(t, "bob", 1), "c3"), cur("c3"), collections.WatchEvent{Kind: collections.WatchResync}),
		events(cur("c3"), live(upsert(t, "carol", 1), "c4")),
	}}
	rec, logs := newWakeRecorder(), newLogRecorder()
	dw, err := NewDemandWatcher(f.subscribe, DemandConfig{
		Wake: rec.wake, Logger: slog.New(logs), MinBackoff: time.Millisecond, MaxBackoff: 4 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	go dw.Run(ctx)
	rec.expect(t, "bob")
	rec.expect(t, "carol")
	rec.expectNone(t, 50*time.Millisecond)

	f.mu.Lock()
	got := f.cursors[:4]
	f.mu.Unlock()
	want := []string{"", "c2", "c2", "c3"}
	for i := range want {
		if string(got[i]) != want[i] {
			t.Errorf("subscription %d resumed from %q, want %q", i, got[i], want[i])
		}
	}
}

// TestDemandWatcherUnavailableLogsOnce: a collector that does not serve the
// watch is retried with backoff, and reported once.
func TestDemandWatcherUnavailableLogsOnce(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f := &fakeSub{calls: make(chan struct{}, 16)}
	for range 5 {
		f.scripts = append(f.scripts, failing(fmt.Errorf("EOF")))
	}
	logs := newLogRecorder()
	dw, err := NewDemandWatcher(f.subscribe, DemandConfig{
		Wake: func(string) { t.Error("unexpected wake") }, Logger: slog.New(logs),
		MinBackoff: time.Millisecond, MaxBackoff: 2 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	go dw.Run(ctx)
	for range 6 {
		select {
		case <-f.calls:
		case <-ctx.Done():
			t.Fatal("watcher stopped retrying")
		}
	}
	if n := logs.count(slog.LevelInfo, "cannot watch submitter ads"); n != 1 {
		t.Errorf("logged the unavailable watch %d times at info, want 1: %v", n, logs.messages())
	}
}

// TestRemoteSubmitterWatch: the standalone negotiator watches an
// htc-collector over WatchAds.
func TestRemoteSubmitterWatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	st := store.New()
	if err := st.Update(ctx, store.SubmitterAd, subAd(t, "alice@pool.test", 5)); err != nil {
		t.Fatal(err)
	}
	addr, stop := startTestCollector(t, st)
	defer stop()
	src, err := NewRemote(Config{CollectorAddr: addr, Security: plaintextSec()})
	if err != nil {
		t.Fatal(err)
	}
	rec, logs := newWakeRecorder(), newLogRecorder()
	dw, err := NewDemandWatcher(src.SubmitterWatch(), DemandConfig{Wake: rec.wake, Logger: slog.New(logs)})
	if err != nil {
		t.Fatal(err)
	}
	go dw.Run(ctx)
	logs.waitFor(t, "watching submitter ads")
	if err := st.Update(ctx, store.SubmitterAd, subAd(t, "alice@pool.test", 5)); err != nil {
		t.Fatal(err)
	}
	if err := st.Update(ctx, store.SubmitterAd, subAd(t, "bob@pool.test", 1)); err != nil {
		t.Fatal(err)
	}
	rec.expect(t, "bob@pool.test")
	rec.expectNone(t, 100*time.Millisecond)
}

// TestRemoteSubmitterWatchUnsupported: a collector without WatchAds (as a C++
// collector) gets one log line and no wakes.
func TestRemoteSubmitterWatchUnsupported(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := cedarserver.New(plaintextSec()) // serves no commands
	go func() { _ = srv.Serve(ctx, ln) }()
	src, err := NewRemote(Config{CollectorAddr: ln.Addr().String(), Security: plaintextSec()})
	if err != nil {
		t.Fatal(err)
	}
	logs := newLogRecorder()
	dw, err := NewDemandWatcher(src.SubmitterWatch(), DemandConfig{
		Wake: func(string) { t.Error("unexpected wake") }, Logger: slog.New(logs),
		MinBackoff: 5 * time.Millisecond, MaxBackoff: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	go dw.Run(ctx)
	logs.waitFor(t, "cannot watch submitter ads")
	time.Sleep(100 * time.Millisecond)
	if n := logs.count(slog.LevelInfo, "submitter"); n != 1 {
		t.Errorf("logged %d info lines about the watch, want 1: %v", n, logs.messages())
	}
}
