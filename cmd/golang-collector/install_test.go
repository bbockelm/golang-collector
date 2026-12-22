package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

// TestInstallSelf: -install copies the running executable, byte for byte and
// executable, over whatever is at the destination.
func TestInstallSelf(t *testing.T) {
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	want, err := os.ReadFile(self)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	dest := filepath.Join(dir, "htc-collector")
	if err := os.WriteFile(dest, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := installSelf(dest); err != nil {
		t.Fatalf("installSelf: %v", err)
	}
	got, err := os.ReadFile(dest)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("installed file differs from the executable (%d bytes vs %d)", len(got), len(want))
	}
	fi, err := os.Stat(dest)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm() != 0o755 {
		t.Errorf("installed mode = %v, want 0755", fi.Mode().Perm())
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Errorf("destination directory holds %d entries, want only the installed file", len(entries))
	}
	if err := installSelf(filepath.Join(dir, "missing", "htc-collector")); err == nil {
		t.Error("installSelf into a missing directory succeeded")
	}
}
