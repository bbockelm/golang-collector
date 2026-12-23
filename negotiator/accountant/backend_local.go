package accountant

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/collections"
	"github.com/PelicanPlatform/classad/db"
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
//
// Opened with pool keys, the store seals every attribute value with AES-256-GCM
// under a data key whose master is wrapped under each pool key
// (db.ResolveDataKey, masterkeys.json in the directory). Record keys and
// attribute names are not sealed.
type LocalBackend struct {
	mu          sync.Mutex
	c           *collections.Collection
	lock        *os.File
	dir         string
	lastCompact time.Time
	// sealed is the case-folded set of attributes the collection seals; nil when
	// the store is not encrypted.
	sealed map[string]struct{}
}

// masterKeysFile is where db.ResolveDataKey keeps the master key wrapped under
// each pool key; its presence marks an encrypted store.
const masterKeysFile = "masterkeys.json"

// OpenLocalBackend opens (or creates) the collection in dir. It holds an
// exclusive lock on dir/LOCK until Close, so two negotiators cannot share one
// directory.
//
// With poolKeys the store is encrypted (see LocalBackend); a store created with
// them opens only with one of them. Without poolKeys values are stored in the
// clear, and opening a store that was created encrypted is an error.
func OpenLocalBackend(dir string, poolKeys []db.KEK) (*LocalBackend, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("accountant store %s: %w", dir, err)
	}
	lock, err := lockDir(filepath.Join(dir, "LOCK"))
	if err != nil {
		return nil, fmt.Errorf("accountant store %s: %w", dir, err)
	}
	fail := func(err error) (*LocalBackend, error) {
		_ = lock.Close()
		return nil, fmt.Errorf("accountant store %s: %w", dir, err)
	}
	opts := LocalOptions(dir)
	var sealed map[string]struct{}
	if len(poolKeys) == 0 {
		switch _, err := os.Stat(filepath.Join(dir, masterKeysFile)); {
		case err == nil:
			return fail(errors.New("the store is encrypted under the pool signing keys and none was given (ACCOUNTANT_DB_ENCRYPTION is False, or no key could be read)"))
		case !errors.Is(err, fs.ErrNotExist):
			return fail(err)
		}
	} else {
		key, _, err := db.ResolveDataKey(dir, poolKeys)
		if err != nil {
			return fail(err)
		}
		opts.DataKey = key
		opts.EncryptedAttrs = append([]string(nil), storedAttrs...)
		sealed = make(map[string]struct{}, len(storedAttrs))
		for _, a := range storedAttrs {
			sealed[strings.ToLower(a)] = struct{}{}
		}
	}
	c, err := collections.Open(opts)
	if err != nil {
		return fail(err)
	}
	if sealed != nil {
		// Reseal values a store written before encryption was turned on still
		// holds in the clear. Once done, a later open only reads its marker.
		c.MigrateSealedAttrs(1)
	}
	return &LocalBackend{c: c, lock: lock, dir: dir, lastCompact: time.Now(), sealed: sealed}, nil
}

// Encrypted reports whether the store seals its values.
func (b *LocalBackend) Encrypted() bool { return b.sealed != nil }

// sealAttrsLocked adds to the sealed set every attribute of changes it does not
// yet hold, so a value is never written in the clear because its attribute is
// missing from storedAttrs (an attribute an import brought in, or a new one).
func (b *LocalBackend) sealAttrsLocked(changes []Change) error {
	if b.sealed == nil {
		return nil
	}
	added := false
	for _, ch := range changes {
		if ch.Ad == nil {
			continue
		}
		for _, name := range ch.Ad.GetAttributes() {
			k := strings.ToLower(name)
			if _, ok := b.sealed[k]; !ok {
				b.sealed[k] = struct{}{}
				added = true
			}
		}
	}
	if !added {
		return nil
	}
	all := make([]string, 0, len(b.sealed))
	for k := range b.sealed {
		all = append(all, k)
	}
	return b.c.SetEncryptedAttrs(all)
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
	if err := b.sealAttrsLocked(changes); err != nil {
		return fmt.Errorf("accountant store %s: sealing: %w", b.dir, err)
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
