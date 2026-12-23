package main

import (
	"testing"

	"github.com/htcondor/golang-htcondor/config"
)

func TestCollectorListenAddr(t *testing.T) {
	cases := []struct {
		name                      string
		collectorHost, condorHost string
		want                      string
	}{
		{"collector host and port", "cm.example:9620", "", "cm.example:9620"},
		{"sinful", "<127.0.0.1:9620>", "", "127.0.0.1:9620"},
		{"port 0 is ephemeral", "127.0.0.1:0", "", "127.0.0.1:0"},
		{"empty host", ":9620", "", "127.0.0.1:9620"},
		{"no port falls back", "cm.example", "", ":9618"},
		{"condor host", "", "cm.example:9621", "cm.example:9621"},
		{"nothing set", "", "", ":9618"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cfg := config.NewEmpty()
			if c.collectorHost != "" {
				cfg.Set("COLLECTOR_HOST", c.collectorHost)
			}
			if c.condorHost != "" {
				cfg.Set("CONDOR_HOST", c.condorHost)
			}
			if got := collectorListenAddr(cfg, ":9618"); got != c.want {
				t.Errorf("collectorListenAddr = %q, want %q", got, c.want)
			}
		})
	}
}
