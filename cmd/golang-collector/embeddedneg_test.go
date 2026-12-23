package main

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/htcondor/cedar/commands"
	"github.com/htcondor/cedar/security"
	cedarserver "github.com/htcondor/cedar/server"
	"github.com/htcondor/golang-htcondor/config"
	"github.com/htcondor/golang-htcondor/daemon"
	"github.com/htcondor/golang-htcondor/logging"

	"github.com/bbockelm/golang-collector/store"
)

func embeddedNegotiatorDaemon(t *testing.T, settings map[string]string) (*daemon.Daemon, *config.Config) {
	t.Helper()
	cfg := config.NewEmpty()
	cfg.Set("NEGOTIATOR_EMBEDDED", "true")
	cfg.Set("SPOOL", t.TempDir())
	for k, v := range settings {
		cfg.Set(k, v)
	}
	condorConfig := filepath.Join(t.TempDir(), "condor_config")
	if err := os.WriteFile(condorConfig, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CONDOR_CONFIG", condorConfig)
	dlog, err := logging.New(&logging.Config{OutputPath: filepath.Join(t.TempDir(), "CollectorLog")})
	if err != nil {
		t.Fatal(err)
	}
	d, err := daemon.New(daemon.Options{Subsys: "COLLECTOR", Config: cfg, Logger: dlog})
	if err != nil {
		t.Fatal(err)
	}
	return d, cfg
}

// TestEmbeddedNegotiatorDoesNotWaitForDatabase: with ACCOUNTANT_STORE = db and
// the database unreachable, starting the embedded negotiator returns at once --
// the collector goes on to serve -- and the negotiator's commands are not
// registered until the accountant loads. With the embedded store they are
// registered before it returns.
func TestEmbeddedNegotiatorDoesNotWaitForDatabase(t *testing.T) {
	// An address nothing listens on.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	dead := ln.Addr().String()
	_ = ln.Close()
	// The embedded accountant store is encrypted under the pool signing key.
	keyDir := t.TempDir()
	if err := security.GeneratePoolSigningKey(filepath.Join(keyDir, "POOL")); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name       string
		settings   map[string]string
		registered bool
	}{
		{"db", map[string]string{"ACCOUNTANT_STORE": "db", "ACCOUNTANT_DB_HOST": dead}, false},
		{"embedded", map[string]string{"SEC_PASSWORD_DIRECTORY": keyDir}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, cfg := embeddedNegotiatorDaemon(t, tc.settings)
			srv := cedarserver.New(nil)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			type result struct {
				stop func()
				err  error
			}
			started := make(chan result, 1)
			go func() {
				stop, err := maybeStartEmbeddedNegotiator(ctx, d, cfg, srv, store.New(), "127.0.0.1:9618", nil)
				started <- result{stop, err}
			}()
			var stop func()
			select {
			case r := <-started:
				if r.err != nil {
					t.Fatal(r.err)
				}
				stop = r.stop
			case <-time.After(2 * time.Second):
				t.Fatal("starting the embedded negotiator did not return within 2s")
			}
			if got := srv.CommandPerms(commands.GET_PRIORITY) != nil; got != tc.registered {
				t.Errorf("GET_PRIORITY registered = %v, want %v", got, tc.registered)
			}
			done := make(chan struct{})
			go func() { stop(); close(done) }()
			select {
			case <-done:
			case <-time.After(10 * time.Second):
				t.Fatal("stopping the embedded negotiator hung")
			}
		})
	}
}
