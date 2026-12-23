package accountant

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
)

// This file imports the JSON-lines transaction log earlier Go negotiators kept
// their accountant state in (ACCOUNTANT_DATABASE_FILE, by default
// $(SPOOL)/GoAccountant.log). Nothing writes that format any more; a negotiator
// whose store holds no Customer records replays an existing log into it once.
//
// One JSON object per line, each a single mutation applied in order:
//
//	{"op":"set","tbl":1,"key":"alice@pool","attr":"Priority","kind":"f","f":0.5}
//	{"op":"del","tbl":1,"key":"alice@pool"}
//
//	op   : "set" (set one attribute) or "del" (delete an entire record)
//	tbl  : table index (0=Accountant, 1=Customer, 2=Resource)
//	kind : value kind for a "set" -- "i" int64, "f" float64, "s" string
//	i/f/s: the value, whichever matches kind
//
// The writer appended without fsync, so a crash could leave the last line torn;
// a last line that does not parse is ignored.

type goLogEntry struct {
	Op   string  `json:"op"`
	Tbl  int     `json:"tbl"`
	Key  string  `json:"key"`
	Attr string  `json:"attr,omitempty"`
	Kind string  `json:"kind,omitempty"`
	I    int64   `json:"i,omitempty"`
	F    float64 `json:"f,omitempty"`
	S    string  `json:"s,omitempty"`
}

// ImportGoLog replays a Go JSON-lines accountant log and returns its final state
// by full C++ key ("Customer.alice@pool"), in the form ImportAccountantLog
// returns. A torn last line is ignored and reported through torn; a bad line
// anywhere else is an error.
func ImportGoLog(path string) (ads map[string]*ImportedAd, torn bool, err error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, false, err
	}
	defer func() { _ = f.Close() }()

	ads = map[string]*ImportedAd{}
	r := bufio.NewReaderSize(f, 64*1024)
	line := 0
	var pendingErr error // a bad line, fatal unless it turns out to be the last one
	for {
		b, rerr := r.ReadBytes('\n')
		if rerr != nil && !errors.Is(rerr, io.EOF) {
			return nil, false, fmt.Errorf("accountant: reading %s: %w", path, rerr)
		}
		if len(b) == 0 && errors.Is(rerr, io.EOF) {
			break
		}
		line++
		if pendingErr != nil {
			return nil, false, pendingErr
		}
		if err := applyGoLogLine(ads, trimNewline(b)); err != nil {
			pendingErr = fmt.Errorf("accountant: %s line %d: %w", path, line, err)
		}
		if errors.Is(rerr, io.EOF) {
			break
		}
	}
	return ads, pendingErr != nil, nil
}

func trimNewline(b []byte) []byte {
	for len(b) > 0 && (b[len(b)-1] == '\n' || b[len(b)-1] == '\r') {
		b = b[:len(b)-1]
	}
	return b
}

func applyGoLogLine(ads map[string]*ImportedAd, b []byte) error {
	if len(b) == 0 {
		return nil
	}
	var e goLogEntry
	if err := json.Unmarshal(b, &e); err != nil {
		return err
	}
	if e.Tbl < 0 || e.Tbl >= int(numTables) {
		return fmt.Errorf("bad table %d", e.Tbl)
	}
	full := fullKey(table(e.Tbl), e.Key)
	switch e.Op {
	case "del":
		delete(ads, full)
	case "set":
		ad := ads[full]
		if ad == nil {
			ad = &ImportedAd{Key: full, Attrs: map[string]any{}}
			ads[full] = ad
		}
		switch e.Kind {
		case "i":
			ad.Attrs[e.Attr] = e.I
		case "f":
			ad.Attrs[e.Attr] = e.F
		case "s":
			ad.Attrs[e.Attr] = e.S
		default:
			return fmt.Errorf("bad kind %q", e.Kind)
		}
	default:
		return fmt.Errorf("bad op %q", e.Op)
	}
	return nil
}
