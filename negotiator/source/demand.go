package source

import (
	"context"
	"fmt"
	"iter"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/collections"
	"github.com/PelicanPlatform/classad/collections/vm"
	"github.com/htcondor/cedar/watch"

	"github.com/bbockelm/golang-collector/store"
)

// SubmitterSubscription opens one watch on the collector's submitter ads,
// resuming from cursor (nil replays the table from the start). The sequence
// ends when the watch does; the DemandWatcher then resubscribes.
type SubmitterSubscription func(ctx context.Context, cursor []byte) (iter.Seq[collections.WatchEvent], error)

// EmbeddedSubmitterWatch subscribes to the submitter table of the collector's
// own store.
func EmbeddedSubmitterWatch(st store.Backend) SubmitterSubscription {
	return func(ctx context.Context, cursor []byte) (iter.Seq[collections.WatchEvent], error) {
		return st.Watch(ctx, store.SubmitterAd, cursor, "")
	}
}

// SubmitterWatch subscribes to the collector's submitter ads with the WatchAds
// command, which htc-collector serves and a C++ collector does not (there the
// subscription fails or ends before its first event).
func (s *RemoteSource) SubmitterWatch() SubmitterSubscription {
	return func(ctx context.Context, cursor []byte) (iter.Seq[collections.WatchEvent], error) {
		subCtx, cancel := context.WithCancel(ctx)
		ch, err := s.collector().WatchAds(s.secCtx(subCtx), "Submitter", "", cursor)
		if err != nil {
			cancel()
			return nil, err
		}
		return func(yield func(collections.WatchEvent) bool) {
			// Cancelling releases WatchAds' reader goroutine and closes the
			// connection when the consumer stops early.
			defer cancel()
			for ev := range ch {
				// GoingAway: the collector is shutting down; end the stream so
				// the watcher resubscribes with its cursor.
				if ev.Kind < watch.KindUpsert || ev.Kind > watch.KindResync {
					return
				}
				if !yield(collections.WatchEvent{
					Kind:   collections.WatchKind(ev.Kind),
					Key:    []byte(ev.Key),
					Ad:     ev.Ad,
					Cursor: ev.Cursor,
				}) {
					return
				}
			}
		}, nil
	}
}

// DemandConfig configures a DemandWatcher.
type DemandConfig struct {
	// SubmitterConstraint is NEGOTIATOR_SUBMITTER_CONSTRAINT: a submitter the
	// negotiator would skip never wakes it.
	SubmitterConstraint string
	// Wake requests an early negotiation cycle (negotiator.Negotiator.Wake).
	// Required.
	Wake func(reason string)
	// MinBackoff and MaxBackoff bound the wait before resubscribing after the
	// watch fails or ends (defaults 1s and 5m). The wait doubles on each
	// consecutive failure and resets once a watch catches up.
	MinBackoff, MaxBackoff time.Duration
	// Logger for operational logging (default slog.Default()).
	Logger *slog.Logger
}

// DemandWatcher wakes the negotiator when a submitter newly has idle jobs: a
// submitter not seen before with IdleJobs > 0, or one whose IdleJobs goes from
// 0 (or absent) to > 0. A refresh of a submitter that already had idle jobs
// does not wake it; nor does a submitter the negotiator would skip
// (NEGOTIATOR_SUBMITTER_CONSTRAINT, or the KeepSubmitter filters); nor does
// the initial replay of the table, so a restart does not count every
// submitter as new.
//
// This is what a schedd's RESCHEDULE does in the C++ pool
// (schedd.cpp Scheduler::endSubmitTransaction -> needReschedule ->
// sendReschedule), done by the negotiator itself: a flocking schedd sends
// RESCHEDULE to a flock negotiator only where it is authorized at DAEMON, and
// SCHEDD_SEND_RESCHEDULE = false turns it off altogether.
type DemandWatcher struct {
	subscribe  SubmitterSubscription
	wake       func(reason string)
	minBackoff time.Duration
	maxBackoff time.Duration
	log        *slog.Logger
	tracker    *demandTracker
}

// NewDemandWatcher returns a watcher over sub. It fails if the submitter
// constraint does not parse.
func NewDemandWatcher(sub SubmitterSubscription, cfg DemandConfig) (*DemandWatcher, error) {
	if sub == nil || cfg.Wake == nil {
		return nil, fmt.Errorf("source: demand watcher requires a subscription and a Wake func")
	}
	q, err := compileConstraint(strings.TrimSpace(cfg.SubmitterConstraint))
	if err != nil {
		return nil, fmt.Errorf("source: NEGOTIATOR_SUBMITTER_CONSTRAINT %q: %w", cfg.SubmitterConstraint, err)
	}
	if cfg.MinBackoff <= 0 {
		cfg.MinBackoff = time.Second
	}
	if cfg.MaxBackoff < cfg.MinBackoff {
		cfg.MaxBackoff = 5 * time.Minute
		if cfg.MaxBackoff < cfg.MinBackoff {
			cfg.MaxBackoff = cfg.MinBackoff
		}
	}
	return &DemandWatcher{
		subscribe:  sub,
		wake:       cfg.Wake,
		minBackoff: cfg.MinBackoff,
		maxBackoff: cfg.MaxBackoff,
		log:        cfg.logger(),
		tracker:    newDemandTracker(wantsCycle(q)),
	}, nil
}

func (c DemandConfig) logger() *slog.Logger {
	if c.Logger != nil {
		return c.Logger
	}
	return slog.Default()
}

// wantsCycle reports whether a submitter ad is one the negotiator would
// negotiate for idle jobs: it passes the submitter constraint and the
// KeepSubmitter filters, and has IdleJobs > 0.
func wantsCycle(q *vm.Query) func(*classad.ClassAd) bool {
	return func(ad *classad.ClassAd) bool {
		if ad == nil || !KeepSubmitter(ad) {
			return false
		}
		if idle, _ := ad.EvaluateAttrInt(attrIdleJobs); idle <= 0 {
			return false
		}
		return q == nil || q.Matches(ad)
	}
}

// Run watches until ctx is done, resubscribing with the last cursor (and
// backing off) whenever the watch fails or ends. It logs one line the first
// time the watch is unavailable (a C++ collector does not serve WatchAds),
// one the first time it catches up, and one each time a caught-up watch ends;
// everything else logs at debug level.
func (w *DemandWatcher) Run(ctx context.Context) {
	var cursor []byte
	backoff := w.minBackoff
	everSynced, reported := false, false
	for ctx.Err() == nil {
		synced, err := w.watchOnce(ctx, &cursor, !everSynced)
		if ctx.Err() != nil {
			return
		}
		if err == nil {
			err = fmt.Errorf("watch ended")
		}
		switch {
		case synced:
			everSynced = true
			backoff = w.minBackoff
			w.log.Info("negotiator: submitter watch ended; resubscribing", "err", err.Error())
		case !reported && !everSynced:
			reported = true
			w.log.Info("negotiator: cannot watch submitter ads (a C++ collector does not serve WatchAds); new submitters wait for NEGOTIATOR_INTERVAL or RESCHEDULE",
				"err", err.Error())
		default:
			w.log.Debug("negotiator: submitter watch unavailable", "err", err.Error(), "retry_in", backoff.String())
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		if !synced {
			backoff = min(2*backoff, w.maxBackoff)
		}
	}
}

// watchOnce runs one subscription to its end, feeding the tracker and waking
// the negotiator. It reports whether the subscription caught up (WatchSynced)
// and why it ended; *cursor tracks the resume point. first logs the catch-up
// at info level.
func (w *DemandWatcher) watchOnce(ctx context.Context, cursor *[]byte, first bool) (synced bool, err error) {
	seq, err := w.subscribe(ctx, *cursor)
	if err != nil {
		return false, err
	}
	for ev := range seq {
		switch ev.Kind {
		case collections.WatchResync:
			return synced, fmt.Errorf("watch fell behind")
		case collections.WatchReset:
			// A full replay follows; until it ends there is no resume point.
			*cursor = nil
		}
		if news := w.tracker.apply(ev); len(news) > 0 {
			w.wake(newDemandReason(news))
		}
		if ev.Cursor != nil {
			*cursor = ev.Cursor
		}
		if ev.Kind == collections.WatchSynced && !synced {
			synced = true
			lvl := slog.LevelDebug
			if first {
				lvl = slog.LevelInfo
			}
			w.log.Log(ctx, lvl, "negotiator: watching submitter ads for new idle jobs",
				"submitters_with_idle_jobs", w.tracker.wanting())
		}
	}
	return synced, nil
}

// newDemandReason renders the wake reason for submitters newly wanting a
// cycle, naming at most three.
func newDemandReason(names []string) string {
	const show = 3
	if len(names) == 1 {
		return "new idle jobs from submitter " + names[0]
	}
	list := names
	if len(list) > show {
		list = list[:show]
	}
	s := fmt.Sprintf("new idle jobs from %d submitters: %s", len(names), strings.Join(list, ", "))
	if len(names) > show {
		s += ", ..."
	}
	return s
}

// demandTracker folds submitter watch events into the set of submitters that
// want a cycle and reports the ones that newly do.
//
// It tracks the state itself rather than watching with a constraint such as
// IdleJobs > 0: a constrained watch resumed from a cursor drops a catch-up
// update whose ad no longer matches without a Delete (collections.WatchFilter
// only remembers the keys it matched in the current subscription), so a
// submitter that went to 0 idle jobs while the watch was down would stay
// "wanting", and its next 0 -> N would not wake. Seeing every update keeps
// the comparison exact; the submitter table is small and each schedd refreshes
// its ads only every SCHEDD_INTERVAL.
type demandTracker struct {
	wants func(*classad.ClassAd) bool
	// live maps the key of each submitter that wants a cycle to its name.
	live map[string]string
	// shadow is rebuilt during a WatchReset replay and replaces live at
	// WatchSynced.
	shadow  map[string]string
	inReset bool
	// primed is set once a replay has completed: from then on a submitter
	// that newly wants a cycle is news.
	primed bool
}

func newDemandTracker(wants func(*classad.ClassAd) bool) *demandTracker {
	return &demandTracker{wants: wants, live: map[string]string{}}
}

// wanting returns how many submitters currently want a cycle.
func (t *demandTracker) wanting() int { return len(t.live) }

// apply folds ev into the state and returns the names of the submitters that
// newly want a cycle (sorted), or nil.
func (t *demandTracker) apply(ev collections.WatchEvent) []string {
	k := string(ev.Key)
	switch ev.Kind {
	case collections.WatchReset:
		t.inReset = true
		t.shadow = map[string]string{}
	case collections.WatchUpsert:
		set := t.live
		if t.inReset {
			set = t.shadow
		}
		if !t.wants(ev.Ad) {
			delete(set, k)
			return nil
		}
		name, _ := ev.Ad.EvaluateAttrString(attrName)
		_, had := set[k]
		set[k] = name
		if !had && t.primed && !t.inReset {
			return []string{name}
		}
	case collections.WatchDelete:
		if t.inReset {
			delete(t.shadow, k)
		} else {
			delete(t.live, k)
		}
	case collections.WatchSynced:
		var news []string
		if t.inReset {
			// A replay after the first (the watch could not resume) is
			// compared with what was known before it.
			if t.primed {
				for k, name := range t.shadow {
					if _, had := t.live[k]; !had {
						news = append(news, name)
					}
				}
				sort.Strings(news)
			}
			t.live, t.shadow, t.inReset = t.shadow, nil, false
		}
		t.primed = true
		return news
	}
	return nil
}
