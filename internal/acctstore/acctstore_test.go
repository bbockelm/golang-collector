package acctstore

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/htcondor/golang-htcondor/config"
)

func parse(t *testing.T, conf string) *config.Config {
	t.Helper()
	cfg, err := config.NewFromReader(strings.NewReader(conf))
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

// The Go log to import never defaults to the C++ negotiator's
// $(SPOOL)/Accountantnew.log, the param table's ACCOUNTANT_DATABASE_FILE.
func TestGoLogFile(t *testing.T) {
	for _, tc := range []struct {
		name, conf, want string
	}{
		{"spool only", "SPOOL = /var/spool/condor\n", "/var/spool/condor/GoAccountant.log"},
		{"set", "SPOOL = /var/spool/condor\nACCOUNTANT_DATABASE_FILE = $(SPOOL)/Go.log\n", "/var/spool/condor/Go.log"},
		{"neither", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := parse(t, tc.conf)
			if tc.conf == "" {
				cfg.Set("SPOOL", "")
			}
			if got := GoLogFile(cfg); got != tc.want {
				t.Errorf("GoLogFile = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestOpen(t *testing.T) {
	spool := t.TempDir()
	cfg := parse(t, "SPOOL = "+spool+"\n")
	s, err := Open(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	if s.Kind != "embedded" || s.Where != filepath.Join(spool, "accountant") || s.Backend == nil {
		t.Fatalf("default store = %+v, want embedded at $(SPOOL)/accountant", s)
	}
	// The directory is locked while open.
	if _, err := Open(cfg, nil); err == nil {
		t.Error("a second open of the same directory succeeded")
	}
	if err := s.Backend.Close(); err != nil {
		t.Fatal(err)
	}

	cfg = parse(t, "SPOOL = "+spool+"\nACCOUNTANT_STORE = db\nACCOUNTANT_DB_HOST = db.example.org:9618\n")
	s, err = Open(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !s.Remote() || s.Where != "table Accountant via ACCOUNTANT_DB_HOST" {
		t.Errorf("db store = %+v", s)
	}
	_ = s.Backend.Close()

	cfg = parse(t, "ACCOUNTANT_STORE = db\nACCOUNTANT_DB_TABLE = NegB\nACCOUNTANT_DB_ADDRESS_FILE = /run/db.addr\n")
	s, err = Open(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	if s.Where != "table NegB via address file /run/db.addr" {
		t.Errorf("db store = %+v", s)
	}
	_ = s.Backend.Close()

	if _, err := Open(parse(t, "ACCOUNTANT_STORE = bogus\n"), nil); err == nil {
		t.Error("unknown ACCOUNTANT_STORE accepted")
	}
}
