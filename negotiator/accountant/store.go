package accountant

import (
	"context"
	"fmt"
	"log/slog"
	"sort"

	"github.com/PelicanPlatform/classad/classad"
)

// table enumerates the three key namespaces of the accountant state store,
// mirroring the C++ ClassAdLog AccountantTable exactly:
//
//   - tableAcct     "Accountant."      singleton record, key "" (LastUpdateTime)
//   - tableCustomer "Customer.<name>"  per submitter AND per bare group name
//   - tableResource "Resource.<key>"   per match, keyed "<startdName>@<ip>"
//
// The persisted key of a record is the namespace prefix plus its key, as in the
// C++ journal, so the Accountantnew.log importer is a pure format adapter.
type table uint8

const (
	tableAcct table = iota
	tableCustomer
	tableResource
	numTables
)

func (t table) String() string {
	switch t {
	case tableAcct:
		return "Accountant"
	case tableCustomer:
		return "Customer"
	case tableResource:
		return "Resource"
	}
	return "?"
}

// prefix is the table's C++ ClassAdLog key prefix.
func (t table) prefix() string {
	switch t {
	case tableCustomer:
		return cppPrefixCustomer
	case tableResource:
		return cppPrefixResource
	}
	return cppPrefixAcct
}

// record is one stored ClassAd-like entry: a map of attribute name to a typed
// scalar value. Values are always one of int64, float64, or string, matching
// the three attribute kinds the accountant persists.
type record struct {
	attrs map[string]any
}

func newRecord() *record { return &record{attrs: make(map[string]any)} }

func (r *record) getFloat(attr string) (float64, bool) {
	v, ok := r.attrs[attr]
	if !ok {
		return 0, false
	}
	switch x := v.(type) {
	case float64:
		return x, true
	case int64:
		return float64(x), true
	}
	return 0, false
}

func (r *record) getInt(attr string) (int64, bool) {
	v, ok := r.attrs[attr]
	if !ok {
		return 0, false
	}
	switch x := v.(type) {
	case int64:
		return x, true
	case float64:
		return int64(x), true
	}
	return 0, false
}

func (r *record) getString(attr string) (string, bool) {
	v, ok := r.attrs[attr]
	if !ok {
		return "", false
	}
	s, ok := v.(string)
	return s, ok
}

// has reports whether the attribute is present (any kind).
func (r *record) has(attr string) bool {
	_, ok := r.attrs[attr]
	return ok
}

// Store is the accountant's state: the three C++ tables held in memory, which
// the accountant reads and writes, persisted through a Backend as whole records
// under their C++ ClassAdLog keys.
//
// Mutations mark their record dirty. commit, called at the end of every
// accountant operation, hands the dirty records to the backend as one
// transaction: a record that still exists is written whole, one that was
// deleted is deleted. A commit the backend refuses keeps its records dirty, so
// they go out with the next commit (the latest value of each key wins).
//
// The Store is not safe for concurrent use; the Accountant serializes every
// access under its mutex.
type Store struct {
	tables  [numTables]map[string]*record
	dirty   map[string]struct{} // full keys changed since the last successful commit
	backend Backend             // nil: memory only
	failing bool                // the last commit failed (logged once until one succeeds)
	log     *slog.Logger
}

// newStore returns an empty store persisting through backend (nil for memory
// only).
func newStore(backend Backend, log *slog.Logger) *Store {
	if log == nil {
		log = slog.Default()
	}
	s := &Store{dirty: map[string]struct{}{}, backend: backend, log: log}
	for i := range s.tables {
		s.tables[i] = make(map[string]*record)
	}
	return s
}

// load replaces the in-memory tables with the backend's records. Keys outside
// the three namespaces are ignored.
func (s *Store) load(ctx context.Context) error {
	if s.backend == nil {
		return nil
	}
	ads, err := s.backend.Load(ctx)
	if err != nil {
		return err
	}
	for full, ad := range ads {
		tbl, key, ok := splitCppKey(full)
		if !ok {
			continue
		}
		s.tables[tbl][key] = recordFromAd(ad)
	}
	return nil
}

func fullKey(tbl table, key string) string { return tbl.prefix() + key }

func (s *Store) markDirty(tbl table, key string) {
	s.dirty[fullKey(tbl, key)] = struct{}{}
}

func (s *Store) ensure(tbl table, key string) *record {
	r := s.tables[tbl][key]
	if r == nil {
		r = newRecord()
		s.tables[tbl][key] = r
		s.markDirty(tbl, key)
	}
	return r
}

// set stores one attribute value, marking the record dirty when it changes.
func (s *Store) set(tbl table, key, attr string, v any) {
	r := s.ensure(tbl, key)
	if old, ok := r.attrs[attr]; ok && old == v {
		return
	}
	r.attrs[attr] = v
	s.markDirty(tbl, key)
}

func (s *Store) setFloat(tbl table, key, attr string, v float64) { s.set(tbl, key, attr, v) }

func (s *Store) setInt(tbl table, key, attr string, v int64) { s.set(tbl, key, attr, v) }

func (s *Store) setString(tbl table, key, attr, v string) { s.set(tbl, key, attr, v) }

func (s *Store) getFloat(tbl table, key, attr string) (float64, bool) {
	if r := s.tables[tbl][key]; r != nil {
		return r.getFloat(attr)
	}
	return 0, false
}

func (s *Store) getInt(tbl table, key, attr string) (int64, bool) {
	if r := s.tables[tbl][key]; r != nil {
		return r.getInt(attr)
	}
	return 0, false
}

func (s *Store) getString(tbl table, key, attr string) (string, bool) {
	if r := s.tables[tbl][key]; r != nil {
		return r.getString(attr)
	}
	return "", false
}

func (s *Store) getRecord(tbl table, key string) (*record, bool) {
	r, ok := s.tables[tbl][key]
	return r, ok
}

func (s *Store) deleteRecord(tbl table, key string) {
	if _, ok := s.tables[tbl][key]; !ok {
		return
	}
	delete(s.tables[tbl], key)
	s.markDirty(tbl, key)
}

// forEach visits every record in a table in deterministic (sorted-key) order so
// that ReportState's numbered attributes are stable across runs. The callback
// returns false to stop iteration early.
func (s *Store) forEach(tbl table, fn func(key string, r *record) bool) {
	m := s.tables[tbl]
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if !fn(k, m[k]) {
			return
		}
	}
}

func (s *Store) count(tbl table) int { return len(s.tables[tbl]) }

// commit writes the dirty records to the backend as one transaction. durable
// false lets the backend defer its disk flush (the C++
// CommitNondurableTransaction AddMatch and RemoveMatch use). It returns the
// backend's error; the records stay dirty in that case.
func (s *Store) commit(durable bool) error {
	if len(s.dirty) == 0 {
		return nil
	}
	if s.backend == nil {
		clear(s.dirty)
		return nil
	}
	changes := make([]Change, 0, len(s.dirty))
	for full := range s.dirty {
		tbl, key, _ := splitCppKey(full)
		c := Change{Key: full}
		if r, ok := s.tables[tbl][key]; ok {
			c.Ad = r.toAd()
		}
		changes = append(changes, c)
	}
	sort.Slice(changes, func(i, j int) bool { return changes[i].Key < changes[j].Key })
	if err := s.backend.Commit(changes, durable); err != nil {
		if !s.failing {
			s.log.Error("accountant: saving state failed; keeping the changes to retry with the next commit",
				"records", len(changes), "err", err.Error())
			s.failing = true
		}
		return err
	}
	if s.failing {
		s.log.Info("accountant: saving state works again", "records", len(changes))
		s.failing = false
	}
	clear(s.dirty)
	return nil
}

// Close commits what is still dirty and closes the backend.
func (s *Store) Close() error {
	if s.backend == nil {
		return nil
	}
	cerr := s.commit(true)
	err := s.backend.Close()
	s.backend = nil
	if cerr != nil {
		return cerr
	}
	return err
}

// toAd renders the record as a ClassAd of literal attributes.
func (r *record) toAd() *classad.ClassAd {
	ad := classad.New()
	for name, v := range r.attrs {
		switch x := v.(type) {
		case int64:
			ad.InsertAttr(name, x)
		case float64:
			ad.InsertAttrFloat(name, x)
		case string:
			ad.InsertAttrString(name, x)
		}
	}
	return ad
}

// realAttrs are the attributes the accountant stores as reals. A ClassAd's text
// can render an integral real without its decimal point (an HTCondorDB lookup
// returns "PriorityFactor = 1000" for 1000.0), so recordFromAd reads these back
// as reals whatever their text looks like.
var realAttrs = map[string]bool{
	attrPriority: true, attrPriorityFactor: true, attrAccumulatedUsage: true,
	attrWeightedAccumulatedUsage: true, attrWeightedResourcesUsed: true,
	attrHierWeightedResourcesUsed: true, attrWeightedUnchargedTime: true,
	attrSlotWeight: true, attrRoundRobinTime: true, attrSubmitterShare: true,
	attrSubmitterLimit: true, attrLimitCount: true,
}

// recordFromAd reads a stored ad back into a record: integer, real and string
// attributes keep their kind (realAttrs are always reals), booleans become 0/1
// as in the C++ importer, and anything else is skipped.
func recordFromAd(ad *classad.ClassAd) *record {
	r := newRecord()
	if ad == nil {
		return r
	}
	for _, name := range ad.GetAttributes() {
		v := ad.EvaluateAttr(name)
		switch {
		case v.IsInteger() && realAttrs[name]:
			i, _ := v.IntValue()
			r.attrs[name] = float64(i)
		case v.IsInteger():
			i, _ := v.IntValue()
			r.attrs[name] = i
		case v.IsReal():
			f, _ := v.RealValue()
			r.attrs[name] = f
		case v.IsString():
			str, _ := v.StringValue()
			r.attrs[name] = str
		case v.IsBool():
			b, _ := v.BoolValue()
			if b {
				r.attrs[name] = int64(1)
			} else {
				r.attrs[name] = int64(0)
			}
		}
	}
	return r
}

// loadImported copies imported ads (full C++ keys) into the store as dirty
// records, so the next commit persists them. It returns how many records were
// loaded.
func (s *Store) loadImported(ads map[string]*ImportedAd) int {
	n := 0
	for full, ad := range ads {
		tbl, key, ok := splitCppKey(full)
		if !ok {
			continue
		}
		r := newRecord()
		for attr, v := range ad.Attrs {
			switch v.(type) {
			case int64, float64, string:
				r.attrs[attr] = v
			}
		}
		s.tables[tbl][key] = r
		s.markDirty(tbl, key)
		n++
	}
	return n
}

// errClosed is returned by a backend used after Close.
var errClosed = fmt.Errorf("accountant: store is closed")
