package accountant

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strings"
	"sync"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/dbrpc"
)

// DefaultRemoteTable is the HTCondorDB table the accountant uses when none is
// configured (ACCOUNTANT_DB_TABLE).
const DefaultRemoteTable = "Accountant"

// Backoff spaces the remote backend's reconnection attempts.
type Backoff struct {
	Initial    time.Duration // first wait after a failure
	Max        time.Duration // ceiling on one wait
	Multiplier float64       // growth per consecutive failure
	Jitter     float64       // 0..1 fraction of random jitter on each wait
}

// DefaultBackoff matches the collector's database retry defaults.
var DefaultBackoff = Backoff{Initial: 100 * time.Millisecond, Max: 5 * time.Second, Multiplier: 2, Jitter: 0.2}

func (b Backoff) withDefaults() Backoff {
	if b.Initial <= 0 {
		b.Initial = DefaultBackoff.Initial
	}
	if b.Max < b.Initial {
		b.Max = max(DefaultBackoff.Max, b.Initial)
	}
	if b.Multiplier < 1 {
		b.Multiplier = DefaultBackoff.Multiplier
	}
	if b.Jitter < 0 || b.Jitter > 1 {
		b.Jitter = DefaultBackoff.Jitter
	}
	return b
}

func (b Backoff) next(cur time.Duration) time.Duration {
	return min(time.Duration(float64(cur)*b.Multiplier), b.Max)
}

func (b Backoff) jittered(d time.Duration) time.Duration {
	if b.Jitter == 0 {
		return d
	}
	f := 1 + b.Jitter*(2*rand.Float64()-1) //nolint:gosec // jitter, not security
	return time.Duration(float64(d) * f)
}

// RemoteConfig configures NewRemoteBackend.
type RemoteConfig struct {
	// Dial opens a fresh dbrpc connection to the database (see htcdb.Dial).
	// Required.
	Dial func(context.Context) (dbrpc.MsgConn, error)
	// Table is the table holding the records; DefaultRemoteTable when empty.
	Table string
	// Backoff spaces reconnection attempts; zero fields take DefaultBackoff's.
	Backoff Backoff
	// Logger for outage reports (default slog.Default()).
	Logger *slog.Logger
}

// remoteLoadWorkers is how many concurrent lookups Load issues.
const remoteLoadWorkers = 8

// remoteFlushTimeout bounds one flush of pending records to the database.
const remoteFlushTimeout = time.Minute

// remoteCloseTimeout bounds Close's last flush.
const remoteCloseTimeout = 10 * time.Second

// RemoteBackend keeps the accountant's records in a table of an HTCondorDB
// reached over dbrpc.
//
// Load retries, with backoff, until it has read the whole table, so a
// negotiator never starts negotiating on default priorities because the
// database was unreachable. Commit queues the records (the latest value of each
// key wins) and returns; a background flusher writes the queue as one database
// transaction. A failed flush keeps its records queued and is retried after a
// backoff or with a later commit. An outage is logged once when it starts and
// once when it ends.
type RemoteBackend struct {
	cfg   RemoteConfig
	table string
	bo    Backoff
	log   *slog.Logger

	ctx    context.Context // lifetime of the backend's connections
	cancel context.CancelFunc

	connMu sync.Mutex
	client *dbrpc.Client

	mu      sync.Mutex
	pending map[string]*classad.ClassAd // queued records; a nil ad is a delete
	writing int                         // records of the flush in progress
	closed  bool
	started bool

	kick chan struct{}
	stop chan struct{}
	done chan struct{}
}

// NewRemoteBackend returns a backend for cfg.Table. It does not connect until
// Load.
func NewRemoteBackend(cfg RemoteConfig) (*RemoteBackend, error) {
	if cfg.Dial == nil {
		return nil, errors.New("accountant: remote store needs a dial function")
	}
	table := cfg.Table
	if table == "" {
		table = DefaultRemoteTable
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &RemoteBackend{
		cfg: cfg, table: table, bo: cfg.Backoff.withDefaults(), log: log,
		ctx: ctx, cancel: cancel,
		pending: map[string]*classad.ClassAd{},
		kick:    make(chan struct{}, 1),
		stop:    make(chan struct{}),
		done:    make(chan struct{}),
	}, nil
}

// conn returns the current client, dialing one if there is none.
func (r *RemoteBackend) conn() (*dbrpc.Client, error) {
	r.connMu.Lock()
	defer r.connMu.Unlock()
	if r.client != nil {
		return r.client, nil
	}
	mc, err := r.cfg.Dial(r.ctx)
	if err != nil {
		return nil, err
	}
	r.client = dbrpc.NewClient(mc)
	return r.client, nil
}

// dropClient closes the current client, so the next call redials.
func (r *RemoteBackend) dropClient() {
	r.connMu.Lock()
	defer r.connMu.Unlock()
	if r.client != nil {
		_ = r.client.Close()
		r.client = nil
	}
}

// Load implements Backend: it reads the whole table, retrying with backoff until
// it succeeds or ctx ends. On success it starts the flusher.
func (r *RemoteBackend) Load(ctx context.Context) (map[string]*classad.ClassAd, error) {
	wait := r.bo.Initial
	attempts := 0
	var lastLog time.Time
	for {
		ads, err := r.loadOnce(ctx)
		if err == nil {
			if attempts > 0 {
				r.log.Info("accountant: database reachable; accountant table loaded",
					"table", r.table, "records", len(ads), "failed_attempts", attempts)
			}
			r.startFlusher()
			return ads, nil
		}
		r.dropClient()
		attempts++
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if attempts == 1 || time.Since(lastLog) >= time.Minute {
			r.log.Warn("accountant: cannot load the accountant table from the database; negotiation waits until it loads",
				"table", r.table, "attempts", attempts, "err", err.Error())
			lastLog = time.Now()
		}
		t := time.NewTimer(r.bo.jittered(wait))
		select {
		case <-ctx.Done():
			t.Stop()
			return nil, ctx.Err()
		case <-r.ctx.Done():
			t.Stop()
			return nil, errClosed
		case <-t.C:
		}
		wait = r.bo.next(wait)
	}
}

func (r *RemoteBackend) loadOnce(ctx context.Context) (map[string]*classad.ClassAd, error) {
	cl, err := r.conn()
	if err != nil {
		return nil, err
	}
	if err := cl.CreateTable(ctx, r.table); err != nil {
		return nil, fmt.Errorf("creating table %s: %w", r.table, err)
	}
	keys, err := cl.QueryKeysTable(ctx, r.table, "true")
	if err != nil {
		return nil, fmt.Errorf("listing table %s: %w", r.table, err)
	}
	out := make(map[string]*classad.ClassAd, len(keys))
	var (
		mu       sync.Mutex
		firstErr error
		wg       sync.WaitGroup
	)
	work := make(chan string)
	for range min(remoteLoadWorkers, max(len(keys), 1)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tx, err := cl.BeginTable(ctx, r.table)
			if err != nil {
				mu.Lock()
				firstErr = cmpErr(firstErr, err)
				mu.Unlock()
				for range work { //nolint:revive // drain
				}
				return
			}
			defer func() { _ = tx.Abort(ctx) }()
			for key := range work {
				text, ok, err := tx.LookupClassAd(ctx, key)
				var ad *classad.ClassAd
				if err == nil && ok {
					ad, err = parseAdText(text)
					if err != nil {
						err = fmt.Errorf("record %q: %w", key, err)
					}
				}
				mu.Lock()
				switch {
				case err != nil:
					firstErr = cmpErr(firstErr, err)
				case ok:
					out[key] = ad
				}
				mu.Unlock()
			}
		}()
	}
	for _, k := range keys {
		work <- k
	}
	close(work)
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	return out, nil
}

// parseAdText parses an ad as a dbrpc lookup returns it: new-ClassAd syntax
// ("[a = 1; ...]") from current servers, old-ClassAd lines from others.
func parseAdText(text string) (*classad.ClassAd, error) {
	if t := strings.TrimSpace(text); strings.HasPrefix(t, "[") {
		return classad.Parse(t)
	}
	return classad.ParseOld(text)
}

func cmpErr(first, err error) error {
	if first != nil {
		return first
	}
	return err
}

func (r *RemoteBackend) startFlusher() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.started || r.closed {
		return
	}
	r.started = true
	go r.flushLoop()
}

// Commit implements Backend: it queues the changes for the flusher. durable is
// ignored; the database decides its own durability.
func (r *RemoteBackend) Commit(changes []Change, _ bool) error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return errClosed
	}
	for _, c := range changes {
		r.pending[c.Key] = c.Ad
	}
	r.mu.Unlock()
	select {
	case r.kick <- struct{}{}:
	default:
	}
	return nil
}

func (r *RemoteBackend) flushLoop() {
	defer close(r.done)
	wait := r.bo.Initial
	var retry <-chan time.Time
	outage := false
	for {
		select {
		case <-r.stop:
			return
		case <-r.kick:
			if retry != nil {
				continue // backing off; the timer retries with everything queued
			}
		case <-retry:
			retry = nil
		}
		n, err := r.flushOnce(r.ctx, remoteFlushTimeout)
		if err == nil {
			if outage {
				r.log.Info("accountant: database reachable again; saved the queued accountant records",
					"table", r.table, "records", n)
				outage = false
			}
			wait = r.bo.Initial
			continue
		}
		if !outage {
			r.log.Error("accountant: cannot save accountant records to the database; keeping them queued and retrying",
				"table", r.table, "records", n, "err", err.Error())
			outage = true
		}
		retry = time.After(r.bo.jittered(wait))
		wait = r.bo.next(wait)
	}
}

// flushOnce writes the queued records in one transaction. On failure the
// records go back on the queue unless a newer value for the key has been queued
// since. It returns how many records it tried to write.
func (r *RemoteBackend) flushOnce(parent context.Context, timeout time.Duration) (int, error) {
	r.mu.Lock()
	batch := r.pending
	r.pending = map[string]*classad.ClassAd{}
	r.writing = len(batch)
	r.mu.Unlock()
	if len(batch) == 0 {
		return 0, nil
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	err := r.write(ctx, batch)
	if err != nil {
		r.dropClient()
	}
	r.mu.Lock()
	if err != nil {
		for k, v := range batch {
			if _, newer := r.pending[k]; !newer {
				r.pending[k] = v
			}
		}
	}
	r.writing = 0
	r.mu.Unlock()
	return len(batch), err
}

func (r *RemoteBackend) write(ctx context.Context, batch map[string]*classad.ClassAd) error {
	cl, err := r.conn()
	if err != nil {
		return err
	}
	tx, err := cl.BeginTable(ctx, r.table)
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Abort(ctx)
		}
	}()
	puts := make([]dbrpc.AdKV, 0, len(batch))
	for key, ad := range batch {
		if ad == nil {
			if err := tx.DestroyClassAd(ctx, key); err != nil {
				return err
			}
			continue
		}
		puts = append(puts, dbrpc.AdKV{Key: key, Ad: ad.MarshalOld()})
	}
	rejects, err := tx.NewClassAdBatchPipelined(ctx, puts, 0)
	if err != nil {
		return err
	}
	if len(rejects) > 0 {
		// An ad the database cannot parse will never be stored; report and drop it.
		for _, rj := range rejects {
			r.log.Error("accountant: the database refused an accountant record; it is not saved",
				"table", r.table, "key", puts[rj.Index].Key, "err", rj.Err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	committed = true
	return nil
}

// Close implements Backend: it stops the flusher, makes one last attempt to save
// what is queued, and closes the connection.
func (r *RemoteBackend) Close() error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	started := r.started
	r.mu.Unlock()
	if started {
		close(r.stop)
		<-r.done
	}
	n, err := r.flushOnce(r.ctx, remoteCloseTimeout)
	if err != nil {
		err = fmt.Errorf("accountant: %d accountant records not saved to the database: %w", n, err)
	}
	r.cancel()
	r.dropClient()
	return err
}

// Pending returns how many records are not yet saved to the database: queued,
// or in a write that has not finished.
func (r *RemoteBackend) Pending() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.pending) + r.writing
}
