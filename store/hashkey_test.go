package store

import (
	"context"
	"testing"
)

func TestHostFromAddr(t *testing.T) {
	for addr, want := range map[string]string{
		"":                "",
		"<10.0.0.5:9618>": "10.0.0.5",
		"10.0.0.5:9618":   "10.0.0.5",
		"<10.0.0.5:9618?addrs=10.0.0.5-9618&alias=h.example.org&sock=startd_12_ab>":               "10.0.0.5",
		"<10.0.0.5:9618?CCBID=192.0.2.1:9618%3fsock%3dcollector#7&PrivNet=h&addrs=10.0.0.5-9618>": "10.0.0.5",
		"<[2001:db8::1]:9618?sock=startd_1_2>":                                                    "2001:db8::1",
		"[2001:db8::1]:9618":                                                                      "2001:db8::1",
		"<host.example.org:9618>":                                                                 "host.example.org",
		"slot1@10.0.0.5":                                                                          "10.0.0.5",
		"10.0.0.5":                                                                                "10.0.0.5",
	} {
		if got := hostFromAddr(addr); got != want {
			t.Errorf("hostFromAddr(%q) = %q, want %q", addr, got, want)
		}
	}
}

// TestHashKeyMatchesCpp: as in the C++ collector, a startd's or schedd's ad
// is keyed by its name and host, not its full address, and negotiator and
// accounting ads by name (accounting ads with their negotiator's name).
func TestHashKeyMatchesCpp(t *testing.T) {
	key := func(at AdType, text string) string {
		t.Helper()
		k, ok := HashKey(at, mustParse(t, text))
		if !ok {
			t.Fatalf("no key for %s", text)
		}
		kt, ok := hashKeyFromText(at, text)
		if !ok || string(kt) != string(k) {
			t.Fatalf("key from text %q != key from ad %q for %s", kt, k, text)
		}
		return string(k)
	}
	slot := func(addr string) string {
		return "Name = \"slot1@host1\"\nMyType = \"Machine\"\nMyAddress = \"" + addr + "\""
	}
	before := key(StartdAd, slot("<10.0.0.5:9618?addrs=10.0.0.5-9618&sock=startd_100_aa>"))
	for _, addr := range []string{
		"<10.0.0.5:9618?addrs=10.0.0.5-9618&sock=startd_200_bb>",                        // restarted: new shared-port id
		"<10.0.0.5:40123?addrs=10.0.0.5-40123>",                                         // restarted: new port
		"<10.0.0.5:9618?CCBID=192.0.2.1:9618%3fsock%3dcollector#9&addrs=10.0.0.5-9618>", // new CCB contact
	} {
		if got := key(StartdAd, slot(addr)); got != before {
			t.Errorf("startd at %s keyed %q, want the same key as before (%q)", addr, got, before)
		}
	}
	if key(StartdAd, slot("<10.0.0.6:9618>")) == before {
		t.Error("startd on another host shares a key")
	}

	sched := func(addr string) string {
		return "Name = \"ap1.example.org\"\nMyType = \"Scheduler\"\nMyAddress = \"" + addr + "\""
	}
	if key(ScheddAd, sched("<192.0.2.1:9618?sock=schedd_1_a>")) != key(ScheddAd, sched("<192.0.2.1:9618?sock=schedd_2_b>")) {
		t.Error("schedd restarted with a new shared-port id gets a new key")
	}

	neg := func(addr string) string {
		return "Name = \"cm.example.org\"\nMyType = \"Negotiator\"\nMyAddress = \"" + addr + "\""
	}
	if key(NegotiatorAd, neg("<10.1.0.2:9618?sock=negotiator_1_a>")) != key(NegotiatorAd, neg("<10.1.0.9:9618?sock=negotiator_2_b>")) {
		t.Error("negotiator ad keyed by its address, want by name only")
	}

	acct := func(neg string) string {
		return "Name = \"alice@ap1.example.org\"\nMyType = \"Accounting\"\nNegotiatorName = \"" + neg + "\""
	}
	if key(AccountingAd, acct("negA")) == key(AccountingAd, acct("negB")) {
		t.Error("accounting ads from two negotiators share a key")
	}
}

// TestRestartedStartdReplacesItsAd: a startd that comes back on the same host
// with a new address replaces its slot (and private) ad instead of leaving the
// old one to expire.
func TestRestartedStartdReplacesItsAd(t *testing.T) {
	ctx := context.Background()
	s := New()
	for _, addr := range []string{
		"<10.0.0.5:9618?sock=startd_100_aa>",
		"<10.0.0.5:9618?CCBID=192.0.2.1:9618%3fsock%3dcollector#9&sock=startd_200_bb>",
	} {
		pub := "Name = \"slot1@host1\"\nMyType = \"Machine\"\nMyAddress = \"" + addr + "\""
		if err := s.UpdateOldText(ctx, StartdAd, pub); err != nil {
			t.Fatal(err)
		}
		if err := s.UpdatePvt(ctx, pub, "Name = \"slot1@host1\"\nMyAddress = \""+addr+"\"\nCapability = \""+addr+"\""); err != nil {
			t.Fatal(err)
		}
	}
	for _, at := range []AdType{StartdAd, StartdPvtAd} {
		if n, _ := s.Len(ctx, at); n != 1 {
			t.Errorf("%s holds %d ads after the restart, want 1", at, n)
		}
	}
}
