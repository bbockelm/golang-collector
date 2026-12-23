package accountant

import (
	"bytes"
	"encoding/binary"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/db"
)

func newAcct(t *testing.T, cfg Config) *Accountant {
	t.Helper()
	a, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func poolKey(id string, fill byte) db.KEK {
	return db.KEK{ID: id, Material: bytes.Repeat([]byte{fill}, 32)}
}

// Values no other part of a store holds, written to a submitter whose key the
// store keeps in the clear.
const (
	secretFactor  = 7654321.25
	secretCeiling = 9876543
	// The match's MatchedConcurrencyLimits string. Each limit's count record is
	// keyed by its name; no key holds the list.
	secretLimit = "xyzzy_alpha,xyzzy_beta"
	secretUser  = "alice@pool.test"
)

// populateSecrets writes the secret values on top of populate's records.
func populateSecrets(a *Accountant, base time.Time) {
	populate(a, base)
	a.SetPriorityFactor(secretUser, secretFactor)
	a.SetCeiling(secretUser, secretCeiling)
	a.AddMatch(secretUser, limitSlotAd("s9@e1", "<1:9>", "Claimed", secretUser, 1, secretLimit), base)
}

// writeStore fills a local store in dir, opened with keys, and closes it.
func writeStore(t *testing.T, dir string, keys []db.KEK) map[string]map[string]any {
	t.Helper()
	b, err := OpenLocalBackend(dir, keys)
	if err != nil {
		t.Fatal(err)
	}
	if b.Encrypted() != (len(keys) > 0) {
		t.Fatalf("Encrypted() = %v with %d keys", b.Encrypted(), len(keys))
	}
	a := newAcct(t, Config{Backend: b})
	populateSecrets(a, time.Unix(1_700_000_000, 0))
	want := dumpAll(a)
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	return want
}

// storeBytes is every file under dir, concatenated.
func storeBytes(t *testing.T, dir string) []byte {
	t.Helper()
	var all []byte
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		b, err := os.ReadFile(path)
		all = append(all, b...)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return all
}

// secretEncodings are the forms the secret values could take on disk: as text,
// and as the fixed-width binary a record stores numbers in.
func secretEncodings() map[string][]byte {
	out := map[string][]byte{
		"limit string":      []byte(secretLimit),
		"factor as text":    []byte(strconv.FormatFloat(secretFactor, 'f', -1, 64)),
		"ceiling as text":   []byte(strconv.Itoa(secretCeiling)),
		"factor float64 LE": binary.LittleEndian.AppendUint64(nil, math.Float64bits(secretFactor)),
		"factor float64 BE": binary.BigEndian.AppendUint64(nil, math.Float64bits(secretFactor)),
		"ceiling int64 LE":  binary.LittleEndian.AppendUint64(nil, uint64(secretCeiling)),
		"ceiling int64 BE":  binary.BigEndian.AppendUint64(nil, uint64(secretCeiling)),
		"ceiling varint":    binary.AppendVarint(nil, secretCeiling),
		"ceiling uvarint":   binary.AppendUvarint(nil, secretCeiling),
		"factor float32 LE": binary.LittleEndian.AppendUint32(nil, math.Float32bits(secretFactor)),
		"ceiling int32 LE":  binary.LittleEndian.AppendUint32(nil, secretCeiling),
		"ceiling int32 BE":  binary.BigEndian.AppendUint32(nil, secretCeiling),
		"factor float32 BE": binary.BigEndian.AppendUint32(nil, math.Float32bits(secretFactor)),
	}
	return out
}

// foundEncodings names the secret encodings present in b.
func foundEncodings(b []byte) []string {
	var found []string
	for name, enc := range secretEncodings() {
		if bytes.Contains(b, enc) {
			found = append(found, name)
		}
	}
	sort.Strings(found)
	return found
}

// TestEncryptedStoreSealsValues: with pool keys, no accountant value is on disk
// in the clear -- neither as text nor as the binary a record stores it in --
// while the record keys are.
func TestEncryptedStoreSealsValues(t *testing.T) {
	dir := t.TempDir()
	writeStore(t, dir, []db.KEK{poolKey("POOL", 1)})
	b := storeBytes(t, dir)
	if !bytes.Contains(b, []byte("Customer."+secretUser)) {
		t.Error("the submitter's record key is not in the store's bytes")
	}
	if !bytes.Contains(b, []byte("PriorityFactor")) {
		t.Error("the attribute names are not in the store's bytes")
	}
	for _, name := range foundEncodings(b) {
		t.Errorf("the store's bytes hold the secret %s", name)
	}
}

// TestPlaintextStoreWhenEncryptionOff: without pool keys the same values are on
// disk in the clear. It also shows TestEncryptedStoreSealsValues looks for the
// forms the values really take.
func TestPlaintextStoreWhenEncryptionOff(t *testing.T) {
	dir := t.TempDir()
	writeStore(t, dir, nil)
	found := foundEncodings(storeBytes(t, dir))
	t.Logf("plaintext encodings found: %v", found)
	has := func(names ...string) bool {
		for _, n := range names {
			for _, f := range found {
				if f == n {
					return true
				}
			}
		}
		return false
	}
	if !has("limit string") {
		t.Error("the limit string is not in a plaintext store's bytes")
	}
	if !has("factor as text", "factor float64 LE", "factor float64 BE") {
		t.Error("the priority factor is not in a plaintext store's bytes")
	}
	if !has("ceiling as text", "ceiling int64 LE", "ceiling int64 BE", "ceiling varint", "ceiling uvarint", "ceiling int32 LE", "ceiling int32 BE") {
		t.Error("the ceiling is not in a plaintext store's bytes")
	}
	if _, err := os.Stat(filepath.Join(dir, masterKeysFile)); err == nil {
		t.Errorf("a plaintext store has %s", masterKeysFile)
	}
}

// TestEncryptedStoreReopen: the right key restores everything; a rotated-in key
// is added on open and then opens the store alone; no key, or only a wrong key,
// fails.
func TestEncryptedStoreReopen(t *testing.T) {
	dir := t.TempDir()
	k1, k2, wrong := poolKey("POOL", 1), poolKey("POOL2", 2), poolKey("POOL", 3)
	want := writeStore(t, dir, []db.KEK{k1})

	reopen := func(keys ...db.KEK) map[string]map[string]any {
		t.Helper()
		b, err := OpenLocalBackend(dir, keys)
		if err != nil {
			t.Fatalf("reopening with %d keys: %v", len(keys), err)
		}
		a := newAcct(t, Config{Backend: b})
		got := dumpAll(a)
		if err := a.Close(); err != nil {
			t.Fatal(err)
		}
		return got
	}
	if got := reopen(k1); !reflect.DeepEqual(got, want) {
		t.Errorf("reopened with the key:\n got %v\nwant %v", got, want)
	}
	if got := reopen(k1, k2); !reflect.DeepEqual(got, want) {
		t.Errorf("reopened with the key and a new one:\n got %v\nwant %v", got, want)
	}
	if got := reopen(k2); !reflect.DeepEqual(got, want) {
		t.Errorf("reopened with only the rotated-in key:\n got %v\nwant %v", got, want)
	}

	if b, err := OpenLocalBackend(dir, nil); err == nil {
		_ = b.Close()
		t.Error("an encrypted store opened with no key")
	}
	if b, err := OpenLocalBackend(dir, []db.KEK{wrong}); err == nil {
		_ = b.Close()
		t.Error("an encrypted store opened with the wrong key")
	}
}

// TestStoredAttrsListed: every attribute the accountant writes is in
// storedAttrs, which an encrypted store seals from its first write.
func TestStoredAttrsListed(t *testing.T) {
	b := NewMemoryBackend()
	a := newAcct(t, Config{Backend: b})
	base := time.Unix(1_700_000_000, 0)
	populateSecrets(a, base)
	a.SetFloor(secretUser, 1)
	a.SetAccumUsage(secretUser, 5)
	a.SetBeginTime(secretUser, base)
	a.SetLastTime(secretUser, base)
	a.SetSubmitterShare(secretUser, 0.5, 3)
	a.UpdatePriorities(base.Add(time.Hour))
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	listed := map[string]bool{}
	for _, name := range storedAttrs {
		listed[strings.ToLower(name)] = true
	}
	ads, err := b.Load(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for key, ad := range ads {
		for _, name := range ad.GetAttributes() {
			seen[strings.ToLower(name)] = true
			if !listed[strings.ToLower(name)] {
				t.Errorf("record %s has %s, which storedAttrs does not list", key, name)
			}
		}
	}
	if len(seen) < len(storedAttrs)-3 {
		t.Errorf("the records carry only %d of the %d listed attributes: %v", len(seen), len(storedAttrs), seen)
	}
}

// TestEncryptedStoreSealsUnlistedAttrs: an attribute storedAttrs does not list
// (one an import brought in) is sealed too.
func TestEncryptedStoreSealsUnlistedAttrs(t *testing.T) {
	dir := t.TempDir()
	b, err := OpenLocalBackend(dir, []db.KEK{poolKey("POOL", 1)})
	if err != nil {
		t.Fatal(err)
	}
	ad := (&record{attrs: map[string]any{"ImportedOddity": secretLimit}}).toAd()
	if err := b.Commit([]Change{{Key: "Customer." + secretUser, Ad: ad}}, true); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(storeBytes(t, dir), []byte(secretLimit)) {
		t.Error("an unlisted attribute's value is in the store's bytes")
	}
}

// TestPlaintextStoreSealedWhenEncryptionTurnsOn: a store written without keys
// holds no value in the clear once it has been opened with one.
func TestPlaintextStoreSealedWhenEncryptionTurnsOn(t *testing.T) {
	dir := t.TempDir()
	want := writeStore(t, dir, nil)
	b, err := OpenLocalBackend(dir, []db.KEK{poolKey("POOL", 1)})
	if err != nil {
		t.Fatal(err)
	}
	a := newAcct(t, Config{Backend: b})
	if got := dumpAll(a); !reflect.DeepEqual(got, want) {
		t.Errorf("after turning encryption on:\n got %v\nwant %v", got, want)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	for _, name := range foundEncodings(storeBytes(t, dir)) {
		t.Errorf("the store's bytes still hold the secret %s", name)
	}
}
