package accountant

import (
	"context"
	"sync"

	"github.com/PelicanPlatform/classad/classad"
)

// Backend persists the accountant's records: one ClassAd per record, keyed by
// its full C++ ClassAdLog key ("Accountant.", "Customer.<name>",
// "Resource.<key>"), all in one table so a compound update is one transaction.
//
// Implementations: NewMemoryBackend (tests), OpenLocalBackend (a single-shard
// classad collection on local disk) and NewRemoteBackend (a table in an
// HTCondorDB reached over dbrpc).
type Backend interface {
	// Load returns every stored record by full key.
	Load(ctx context.Context) (map[string]*classad.ClassAd, error)
	// Commit applies changes as one transaction. A Change with a nil Ad deletes
	// its key. durable false lets the backend defer its disk flush. The ads are
	// owned by the backend after the call.
	Commit(changes []Change, durable bool) error
	// Close flushes and releases the backend.
	Close() error
}

// Change is one record of a commit: the record's whole new ad, or a delete when
// Ad is nil.
type Change struct {
	Key string
	Ad  *classad.ClassAd
}

// MemoryBackend keeps the records in memory. A new Accountant on the same
// MemoryBackend sees what the previous one committed, which is what tests use it
// for.
type MemoryBackend struct {
	mu      sync.Mutex
	ads     map[string]*classad.ClassAd
	commits int
}

// NewMemoryBackend returns an empty MemoryBackend.
func NewMemoryBackend() *MemoryBackend {
	return &MemoryBackend{ads: map[string]*classad.ClassAd{}}
}

// Load implements Backend.
func (m *MemoryBackend) Load(context.Context) (map[string]*classad.ClassAd, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]*classad.ClassAd, len(m.ads))
	for k, v := range m.ads {
		out[k] = v
	}
	return out, nil
}

// Commit implements Backend.
func (m *MemoryBackend) Commit(changes []Change, _ bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, c := range changes {
		if c.Ad == nil {
			delete(m.ads, c.Key)
		} else {
			m.ads[c.Key] = c.Ad
		}
	}
	m.commits++
	return nil
}

// Close implements Backend.
func (m *MemoryBackend) Close() error { return nil }

// Commits returns how many commits the backend has applied.
func (m *MemoryBackend) Commits() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.commits
}
