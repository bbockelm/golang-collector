package accountant

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/collections"
)

// LocalOptions are the collections options the local backend opens its
// directory with: one shard (the table is a few hundred small records, and each
// shard is its own chain of segment files), 1 MiB segments, whole records under
// the identity codec (no compression dictionaries to train), and no columnar
// rewrite, indexes or watch journal.
func LocalOptions(dir string) collections.Options {
	return collections.Options{
		Dir:                   dir,
		Shards:                1,
		SegmentSize:           1 << 20,
		ColumnarSegmentBudget: -1,
		GroupSchemaCount:      -1,
		QueryParallelism:      1,
	}
}

// localCompactEvery bounds how often a durable commit also runs the
// collection's compaction pass, which reclaims superseded records.
const localCompactEvery = time.Minute

// LocalBackend keeps the accountant's records in a classad collection under a
// local directory.
//
// A commit is one all-or-nothing collections transaction. A durable commit
// returns after the transaction's pages are msync'd; a nondurable one (AddMatch,
// RemoveMatch) is flushed by the next durable commit or by Close.
type LocalBackend struct {
	mu          sync.Mutex
	c           *collections.Collection
	lock        *os.File
	dir         string
	lastCompact time.Time
}

// OpenLocalBackend opens (or creates) the collection in dir. It holds an
// exclusive lock on dir/LOCK until Close, so two negotiators cannot share one
// directory.
func OpenLocalBackend(dir string) (*LocalBackend, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("accountant store %s: %w", dir, err)
	}
	lock, err := lockDir(filepath.Join(dir, "LOCK"))
	if err != nil {
		return nil, fmt.Errorf("accountant store %s: %w", dir, err)
	}
	c, err := collections.Open(LocalOptions(dir))
	if err != nil {
		_ = lock.Close()
		return nil, fmt.Errorf("accountant store %s: %w", dir, err)
	}
	return &LocalBackend{c: c, lock: lock, dir: dir, lastCompact: time.Now()}, nil
}

// Load implements Backend.
func (b *LocalBackend) Load(context.Context) (map[string]*classad.ClassAd, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.c == nil {
		return nil, errClosed
	}
	out := map[string]*classad.ClassAd{}
	b.c.ForEachAd(func(key string, ad *classad.ClassAd) bool {
		out[key] = ad
		return true
	})
	return out, nil
}

// Commit implements Backend.
func (b *LocalBackend) Commit(changes []Change, durable bool) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.c == nil {
		return errClosed
	}
	tx := b.c.Begin()
	tx.SetAtomic(true)
	tx.SetDurable(durable)
	var probe *Change
	for i := range changes {
		ch := &changes[i]
		if ch.Ad == nil {
			tx.Delete([]byte(ch.Key))
			continue
		}
		tx.Put([]byte(ch.Key), ch.Ad)
		probe = ch
	}
	res := tx.Commit()
	if res.Conflicted() || res.HasUnapplied() || res.Committed != len(changes) {
		return fmt.Errorf("accountant store %s: commit applied %d of %d records (conflicts %d, unapplied %d %v)",
			b.dir, res.Committed, len(changes), len(res.Conflicts), len(res.Unapplied), res.UnappliedReasons)
	}
	if !durable {
		return nil
	}
	// Txn.Commit does not report a failed segment allocation or msync: the
	// collection latches those and returns them from its next Put. Rewriting one
	// record of this commit (same key, same ad) surfaces them.
	if probe != nil {
		if err := b.c.Put([]byte(probe.Key), probe.Ad); err != nil {
			return fmt.Errorf("accountant store %s: %w", b.dir, err)
		}
	}
	if time.Since(b.lastCompact) >= localCompactEvery {
		b.c.Compact()
		b.lastCompact = time.Now()
	}
	return nil
}

// Close implements Backend: it flushes the collection to disk and releases the
// directory lock.
func (b *LocalBackend) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.c == nil {
		return nil
	}
	err := b.c.Close()
	b.c = nil
	if lerr := b.lock.Close(); err == nil {
		err = lerr
	}
	return err
}
