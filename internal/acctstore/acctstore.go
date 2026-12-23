// Package acctstore reads the accountant's storage settings, shared by the
// standalone negotiator and the collector's embedded one:
//
//	ACCOUNTANT_STORE           embedded (default) | db | memory
//	ACCOUNTANT_DB_PATH         embedded: the collection directory, default $(SPOOL)/accountant
//	ACCOUNTANT_DB_ENCRYPTION   embedded: seal every value under the pool signing keys, default True
//	ACCOUNTANT_DB_TABLE        db: the HTCondorDB table, default Accountant
//	ACCOUNTANT_DB_HOST         db: a static database address
//	ACCOUNTANT_DB_ADDRESS_FILE db: the database's address file, else
//	                           HTCONDORDB_ADDRESS_FILE, else $(LOG)/.htcondordb_address
//	ACCOUNTANT_DATABASE_FILE   a Go negotiator's JSON-lines log, imported once
//	ACCOUNTANT_IMPORT_LOG      a C++ negotiator's Accountantnew.log, imported once
package acctstore

import (
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"

	"github.com/htcondor/golang-htcondor/config"

	"github.com/bbockelm/golang-collector/internal/htcdb"
	"github.com/bbockelm/golang-collector/internal/poolkeys"
	"github.com/bbockelm/golang-collector/negotiator/accountant"
	"github.com/bbockelm/golang-collector/store"
)

// Settings is the resolved storage of an accountant.
type Settings struct {
	// Kind is "embedded", "db" or "memory".
	Kind string
	// Where describes the location for the startup log: the directory, or the
	// table and how the database is found.
	Where string
	// Encrypted reports that an embedded store seals its values.
	Encrypted bool
	// Backend is the opened backend; nil for memory.
	Backend accountant.Backend
	// GoLog is the Go JSON-lines log to import once ("" for none).
	GoLog string
	// CppLog is the C++ Accountantnew.log to import once ("" for none).
	CppLog string
}

// Remote reports whether loading waits on a database.
func (s *Settings) Remote() bool { return s.Kind == "db" }

// Apply sets the storage fields of an accountant configuration.
func (s *Settings) Apply(ac *accountant.Config) {
	ac.Backend = s.Backend
	ac.ImportGoLog = s.GoLog
	ac.ImportFrom = s.CppLog
}

// Open resolves the settings and opens the backend. An embedded store's
// directory is opened (and locked) here; a db store connects when the
// accountant loads.
func Open(cfg *config.Config, log *slog.Logger) (*Settings, error) {
	if log == nil {
		log = slog.Default()
	}
	s := &Settings{GoLog: GoLogFile(cfg), CppLog: knob(cfg, "ACCOUNTANT_IMPORT_LOG")}
	kind := strings.ToLower(knob(cfg, "ACCOUNTANT_STORE"))
	switch kind {
	case "", "embedded", "local":
		dir := DBPath(cfg)
		if dir == "" {
			log.Warn("accountant: no ACCOUNTANT_DB_PATH or SPOOL configured; accountant state is memory-only")
			s.Kind, s.Where = "memory", "memory"
			return s, nil
		}
		keys, err := poolkeys.Load(cfg, "ACCOUNTANT_DB_ENCRYPTION", "accountant: embedded store")
		if err != nil {
			return nil, err
		}
		b, err := accountant.OpenLocalBackend(dir, keys)
		if err != nil {
			return nil, err
		}
		s.Kind, s.Where, s.Backend, s.Encrypted = "embedded", dir, b, b.Encrypted()
	case "db", "database", "remote":
		resolve, source, err := htcdb.AddrResolver(cfg, "ACCOUNTANT_DB_HOST", "ACCOUNTANT_DB_ADDRESS_FILE")
		if err != nil {
			return nil, fmt.Errorf("accountant: %w", err)
		}
		table := knob(cfg, "ACCOUNTANT_DB_TABLE")
		if table == "" {
			table = accountant.DefaultRemoteTable
		}
		p := store.DefaultRetryPolicy
		b, err := accountant.NewRemoteBackend(accountant.RemoteConfig{
			Dial:    htcdb.Dial(cfg, resolve),
			Table:   table,
			Backoff: accountant.Backoff{Initial: p.Initial, Max: p.Max, Multiplier: p.Multiplier, Jitter: p.Jitter},
			Logger:  log,
		})
		if err != nil {
			return nil, err
		}
		s.Kind, s.Where, s.Backend = "db", "table "+table+" via "+source, b
	case "memory", "mem":
		s.Kind, s.Where = "memory", "memory"
	default:
		return nil, fmt.Errorf("accountant: unknown ACCOUNTANT_STORE %q (want \"embedded\", \"db\", or \"memory\")", kind)
	}
	return s, nil
}

// DBPath is the embedded store's directory: ACCOUNTANT_DB_PATH, else
// $(SPOOL)/accountant, else "".
func DBPath(cfg *config.Config) string {
	if p := knob(cfg, "ACCOUNTANT_DB_PATH"); p != "" {
		return p
	}
	if spool := knob(cfg, "SPOOL"); spool != "" {
		return filepath.Join(spool, "accountant")
	}
	return ""
}

// GoLogFile is the Go JSON-lines accountant log to import:
// ACCOUNTANT_DATABASE_FILE if the configuration sets it, else
// $(SPOOL)/GoAccountant.log (where earlier Go negotiators kept it by default),
// else "".
func GoLogFile(cfg *config.Config) string {
	// HTCondor's param table defaults ACCOUNTANT_DATABASE_FILE to
	// $(SPOOL)/Accountantnew.log, the C++ negotiator's file, so only a value the
	// configuration sets counts.
	if v := knob(cfg, "ACCOUNTANT_DATABASE_FILE"); v != "" && !cfg.IsDefault("ACCOUNTANT_DATABASE_FILE") {
		return v
	}
	if spool := knob(cfg, "SPOOL"); spool != "" {
		return filepath.Join(spool, "GoAccountant.log")
	}
	return ""
}

func knob(cfg *config.Config, key string) string {
	v, _ := cfg.Get(key)
	return strings.TrimSpace(v)
}
