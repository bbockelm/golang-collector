package main

import (
	"strings"
	"testing"

	"github.com/htcondor/golang-htcondor/config"
)

// The accountant file never defaults to the C++ negotiator's
// $(SPOOL)/Accountantnew.log, the param table's ACCOUNTANT_DATABASE_FILE.
func TestAccountantLogFile(t *testing.T) {
	for _, tc := range []struct {
		name, conf, want string
	}{
		{"spool only", "SPOOL = /var/spool/condor\n", "/var/spool/condor/GoAccountant.log"},
		{"set", "SPOOL = /var/spool/condor\nACCOUNTANT_DATABASE_FILE = $(SPOOL)/Go.log\n", "/var/spool/condor/Go.log"},
		{"neither", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := config.NewFromReader(strings.NewReader(tc.conf))
			if err != nil {
				t.Fatal(err)
			}
			if tc.conf == "" {
				cfg.Set("SPOOL", "")
			}
			if got := accountantLogFile(cfg); got != tc.want {
				t.Errorf("accountantLogFile = %q, want %q", got, tc.want)
			}
		})
	}
}
