// Package poolkeys loads the pool signing keys that protect a local store's
// data key: the collector's embedded ad store (COLLECTOR_DB_ENCRYPTION) and the
// accountant's embedded store (ACCOUNTANT_DB_ENCRYPTION).
package poolkeys

import (
	"fmt"
	"sort"

	"github.com/PelicanPlatform/classad/db"
	"github.com/htcondor/golang-htcondor"
	"github.com/htcondor/golang-htcondor/config"
)

// Load returns the pool signing keys in SEC_PASSWORD_DIRECTORY, read as root,
// when the boolean setting knob is True (its default), sorted by key name. It
// returns nil when knob is False. With knob True and no key available it is an
// error naming SEC_PASSWORD_DIRECTORY and knob: a store never falls back to an
// unprotected key on its own. what names the store in errors.
func Load(cfg *config.Config, knob, what string) ([]db.KEK, error) {
	if !cfg.GetBool(knob, true) {
		return nil, nil
	}
	raw, err := htcondor.LoadSigningKeys(cfg)
	if err != nil {
		return nil, fmt.Errorf("%s encryption: loading pool signing keys: %w", what, err)
	}
	if len(raw) == 0 {
		return nil, fmt.Errorf("%s encryption is enabled but no pool signing keys are available (set SEC_PASSWORD_DIRECTORY, or %s = False)", what, knob)
	}
	keys := make([]db.KEK, 0, len(raw))
	for id, material := range raw {
		keys = append(keys, db.KEK{ID: id, Material: material})
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].ID < keys[j].ID })
	return keys, nil
}
