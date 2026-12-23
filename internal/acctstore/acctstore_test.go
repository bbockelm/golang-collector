package acctstore

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/htcondor/cedar/security"
	"github.com/htcondor/golang-htcondor/config"
)

// keyDir is a SEC_PASSWORD_DIRECTORY holding one pool signing key.
func keyDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := security.GeneratePoolSigningKey(filepath.Join(dir, "POOL")); err != nil {
		t.Fatal(err)
	}
	return dir
}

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
	cfg := parse(t, "SPOOL = "+spool+"\nSEC_PASSWORD_DIRECTORY = "+keyDir(t)+"\n")
	s, err := Open(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	if s.Kind != "embedded" || s.Where != filepath.Join(spool, "accountant") || s.Backend == nil || !s.Encrypted {
		t.Fatalf("default store = %+v, want encrypted embedded at $(SPOOL)/accountant", s)
	}
	if _, err := os.Stat(filepath.Join(spool, "accountant", "masterkeys.json")); err != nil {
		t.Errorf("the default store has no wrapped master key: %v", err)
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

	// Encryption on (the default) with no pool signing key is a startup error
	// that names the setting turning it off.
	_, err = Open(parse(t, "SPOOL = "+t.TempDir()+"\nSEC_PASSWORD_DIRECTORY = "+t.TempDir()+"\n"), nil)
	if err == nil || !strings.Contains(err.Error(), "ACCOUNTANT_DB_ENCRYPTION = False") {
		t.Errorf("encryption with no signing key: err = %v, want one naming ACCOUNTANT_DB_ENCRYPTION", err)
	}
	plain := t.TempDir()
	s, err = Open(parse(t, "SPOOL = "+plain+"\nACCOUNTANT_DB_ENCRYPTION = False\n"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if s.Encrypted {
		t.Errorf("ACCOUNTANT_DB_ENCRYPTION = False opened an encrypted store: %+v", s)
	}
	_ = s.Backend.Close()

	if _, err := Open(parse(t, "ACCOUNTANT_STORE = bogus\n"), nil); err == nil {
		t.Error("unknown ACCOUNTANT_STORE accepted")
	}
}
