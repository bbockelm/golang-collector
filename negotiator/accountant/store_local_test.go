package accountant

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
)

func openLocal(t *testing.T, dir string) *LocalBackend {
	t.Helper()
	b, err := OpenLocalBackend(dir, nil)
	if err != nil {
		t.Fatalf("OpenLocalBackend: %v", err)
	}
	return b
}

// populate drives an accountant through every kind of record: the Accountant
// singleton and a concurrency-limit count (Accountant table), submitters and
// groups (Customer), and matches (Resource), with int, real and string values.
func populate(a *Accountant, base time.Time) {
	a.UpdatePriorities(base)
	a.SetPriorityFactor("alice@pool.test", 25)
	a.SetPriority("alice@pool.test", 3.5)
	a.SetCeiling("bob@pool.test", 8)
	a.AddMatch("alice@pool.test", slotAd("s1@e1", "<1:9>", "Claimed", "alice@pool.test", 2), base)
	lim := limitSlotAd("s2@e1", "<1:9>", "Claimed", "group_a.bob@pool.test", 1, "license")
	a.AddMatch("group_a.bob@pool.test", lim, base)
	a.UpdatePriorities(base.Add(100 * time.Second))
	a.SetGroupRRTime("group_a", 12.0)
}

// TestLocalReopenRestoresEveryTable: everything an accountant held comes back,
// with each value's kind, from a reopened local store.
func TestLocalReopenRestoresEveryTable(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "accountant")
	cfg := DefaultConfig()
	cfg.HalfLife = 100 * time.Second
	cfg.Backend = openLocal(t, dir)
	a, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	populate(a, time.Unix(5_000_000, 0))
	before := dumpAll(a)
	for _, want := range []string{"Accountant.", "Accountant.ConcurrencyLimit.license", "Customer.alice@pool.test",
		"Customer.group_a", "Resource.s1@e1@<1:9>", "Resource.s2@e1@<1:9>"} {
		if _, ok := before[want]; !ok {
			t.Fatalf("populate left no %s record: %v", want, before)
		}
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}

	cfg.Backend = openLocal(t, dir)
	b, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Close() })
	if after := dumpAll(b); !reflect.DeepEqual(before, after) {
		t.Errorf("state changed across reopen:\nbefore=%v\nafter =%v", before, after)
	}

	// The collection has one shard: one segment directory.
	if _, err := os.Stat(filepath.Join(dir, "0")); err != nil {
		t.Errorf("shard 0: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "1")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a second shard directory exists (err %v); want one shard", err)
	}
}

const crashDirEnv = "ACCOUNTANT_CRASH_TEST_DIR"

// TestLocalCrashAfterAddMatch: a process killed (no Close, no durable commit)
// right after AddMatch and RemoveMatch calls returned reopens with every one of
// those matches whole -- its Resource record, and the usage it charged to the
// submitter and its group.
func TestLocalCrashAfterAddMatch(t *testing.T) {
	if dir := os.Getenv(crashDirEnv); dir != "" {
		crashChild(dir)
		return
	}
	dir := filepath.Join(t.TempDir(), "accountant")
	cmd := exec.Command(os.Args[0], "-test.run=^TestLocalCrashAfterAddMatch$", "-test.count=1")
	cmd.Env = append(os.Environ(), crashDirEnv+"="+dir)
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	var ee *exec.ExitError
	if !errors.As(err, &ee) || ee.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		t.Fatalf("child did not die by SIGKILL: %v\n%s", err, out)
	}
	if !strings.Contains(string(out), "matched") {
		t.Fatalf("child did not get to its matches:\n%s", out)
	}

	b := openLocal(t, dir)
	ads, err := b.Load(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	// Three matches made, one removed: s0 and s2 for alice, s1 for bob was removed,
	// s3 for bob.
	wantRes := map[string]string{"Resource.s0@e@<1:9>": "alice@pool.test", "Resource.s2@e@<1:9>": "alice@pool.test", "Resource.s3@e@<1:9>": "bob@pool.test"}
	gotRes := map[string]string{}
	for k, ad := range ads {
		if strings.HasPrefix(k, cppPrefixResource) {
			u, _ := ad.EvaluateAttrString(attrRemoteUser)
			gotRes[k] = u
		}
	}
	if !reflect.DeepEqual(gotRes, wantRes) {
		t.Errorf("Resource records after the crash = %v, want %v", gotRes, wantRes)
	}
	used := func(key string) int64 {
		ad := ads[key]
		if ad == nil {
			t.Errorf("no %s record after the crash", key)
			return -1
		}
		v, _ := ad.EvaluateAttrInt(attrResourcesUsed)
		return v
	}
	if got := used("Customer.alice@pool.test"); got != 2 {
		t.Errorf("alice ResourcesUsed = %d, want 2", got)
	}
	if got := used("Customer.bob@pool.test"); got != 1 {
		t.Errorf("bob ResourcesUsed = %d, want 1", got)
	}
	if got := used("Customer." + RootGroupName); got != 3 {
		t.Errorf("root group ResourcesUsed = %d, want 3", got)
	}
}

// crashChild makes matches against a local store in dir, reports, and kills
// itself without closing anything.
func crashChild(dir string) {
	b, err := OpenLocalBackend(dir, nil)
	if err != nil {
		fmt.Println("open:", err)
		os.Exit(2)
	}
	cfg := DefaultConfig()
	cfg.Backend = b
	a, err := New(cfg)
	if err != nil {
		fmt.Println("new:", err)
		os.Exit(2)
	}
	base := time.Unix(7_000_000, 0)
	a.UpdatePriorities(base)
	users := []string{"alice@pool.test", "bob@pool.test", "alice@pool.test", "bob@pool.test"}
	for i, u := range users {
		a.AddMatch(u, slotAd(fmt.Sprintf("s%d@e", i), "<1:9>", "Claimed", u, 1), base.Add(time.Duration(i)*time.Second))
	}
	a.RemoveMatch("s1@e@<1:9>", base.Add(10*time.Second))
	w := bufio.NewWriter(os.Stdout)
	_, _ = w.WriteString("matched\n")
	_ = w.Flush()
	_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
	select {}
}

// TestImportGoLog: an earlier Go negotiator's JSON-lines log is replayed once
// into an empty store, ignoring a torn last line, and is not imported again.
func TestImportGoLog(t *testing.T) {
	tmp := t.TempDir()
	logPath := filepath.Join(tmp, "GoAccountant.log")
	good := `{"op":"set","tbl":0,"key":"","attr":"LastUpdateTime","kind":"i","i":4000000}
{"op":"set","tbl":1,"key":"alice@dom","attr":"Priority","kind":"f","f":12.5}
{"op":"set","tbl":1,"key":"alice@dom","attr":"PriorityFactor","kind":"f","f":100}
{"op":"set","tbl":1,"key":"carol@dom","attr":"Priority","kind":"f","f":9}
{"op":"del","tbl":1,"key":"carol@dom"}
{"op":"set","tbl":2,"key":"s1@e@<1:9>","attr":"RemoteUser","kind":"s","s":"alice@dom"}
{"op":"set","tbl":2,"key":"s1@e@<1:9>","attr":"SlotWeight","kind":"f","f":4}
`
	torn := `{"op":"set","tbl":1,"key":"alice@dom","attr":"Priority","kind":"f","f":99`
	if err := os.WriteFile(logPath, []byte(good+torn), 0o644); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(tmp, "accountant")
	cfg := DefaultConfig()
	cfg.ImportGoLog = logPath
	cfg.Backend = openLocal(t, dir)
	a, err := New(cfg)
	if err != nil {
		t.Fatalf("New with a torn last line: %v", err)
	}
	check := func(a *Accountant, run string) {
		t.Helper()
		almost(t, run+" alice effective priority", a.GetPriority("alice@dom"), 12.5*100)
		almost(t, run+" alice weighted usage (reconciled from the Resource record)", a.GetWeightedResourcesUsed("alice@dom"), 4)
		if _, ok := a.store.getRecord(tableCustomer, "carol@dom"); ok {
			t.Errorf("%s: carol was deleted in the log", run)
		}
		if a.lastUpdate != 4000000 {
			t.Errorf("%s: LastUpdateTime = %d, want 4000000", run, a.lastUpdate)
		}
	}
	check(a, "import")
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}

	// The import was saved, and a store with Customer records takes no import.
	other := filepath.Join(tmp, "other.log")
	if err := os.WriteFile(other, []byte(`{"op":"set","tbl":1,"key":"alice@dom","attr":"Priority","kind":"f","f":77}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg.ImportGoLog = other
	cfg.Backend = openLocal(t, dir)
	b, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	check(b, "reopen")
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}

	// A bad line before the last is an error; a missing log is not.
	bad := filepath.Join(tmp, "bad.log")
	if err := os.WriteFile(bad, []byte("{not json\n"+good), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg = DefaultConfig()
	cfg.ImportGoLog = bad
	if _, err := New(cfg); err == nil {
		t.Error("New imported a log with a corrupt line in the middle")
	}
	cfg.ImportGoLog = filepath.Join(tmp, "absent.log")
	if c, err := New(cfg); err != nil {
		t.Errorf("New with no log to import: %v", err)
	} else {
		c.Close()
	}
}

// flakyBackend is a MemoryBackend whose commits fail while down is set.
type flakyBackend struct {
	*MemoryBackend
	down bool
}

func (f *flakyBackend) Commit(changes []Change, durable bool) error {
	if f.down {
		return errors.New("disk on fire")
	}
	return f.MemoryBackend.Commit(changes, durable)
}

// TestFailedCommitKeepsChanges: a commit the backend refuses is retried, with
// the latest values, by the next commit.
func TestFailedCommitKeepsChanges(t *testing.T) {
	fb := &flakyBackend{MemoryBackend: NewMemoryBackend()}
	cfg := DefaultConfig()
	cfg.Backend = fb
	a, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.Close() })
	fb.down = true
	a.SetPriorityFactor("alice@pool.test", 5)
	a.SetPriorityFactor("alice@pool.test", 6)
	a.SetCeiling("bob@pool.test", 3)
	fb.down = false
	a.SetFloor("carol@pool.test", 1)
	stored := func(key, attr string) float64 {
		ads, _ := fb.Load(context.Background())
		ad := ads[key]
		if ad == nil {
			t.Fatalf("%s was never saved", key)
		}
		v, _ := ad.EvaluateAttrNumber(attr)
		return v
	}
	almost(t, "alice factor saved after the outage", stored("Customer.alice@pool.test", attrPriorityFactor), 6)
	almost(t, "bob ceiling saved after the outage", stored("Customer.bob@pool.test", attrCeiling), 3)
	almost(t, "carol floor", stored("Customer.carol@pool.test", attrFloor), 1)
}

// TestRecordAdKinds: a record's int, real and string values keep their kind
// through a ClassAd's old-ClassAd text (the remote store's form), including
// reals with no fractional part. The text keeps 15 significant digits of a
// real; the local store keeps the exact value (TestLocalReopenRestoresEveryTable).
func TestRecordAdKinds(t *testing.T) {
	r := newRecord()
	r.attrs["I"] = int64(-7)
	r.attrs["F"] = 2.0
	r.attrs["G"] = 1234.56789012345
	r.attrs["S"] = `a "quoted" \ string`
	text := r.toAd().MarshalOld()
	ad, err := classad.ParseOld(text)
	if err != nil {
		t.Fatal(err)
	}
	if got := recordFromAd(ad); !reflect.DeepEqual(got.attrs, r.attrs) {
		t.Errorf("round trip through %q = %v, want %v", text, got.attrs, r.attrs)
	}
}
