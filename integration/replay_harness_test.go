package integration

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// A daemon that exits without writing the line ends the wait at once, and one
// that writes it and then exits still succeeds.
func TestWaitLogLineDaemonExit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	for _, tc := range []struct {
		name, log string
		wantErr   string
	}{
		{"exited without the line", "starting\n", "exited without"},
		{"wrote the line, then exited", "starting\ncycle complete\n", ""},
		{"wrote the failure, then exited", "starting\ncycle failed\n", "log reports"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "log")
			if err := os.WriteFile(path, []byte(tc.log), 0o644); err != nil {
				t.Fatal(err)
			}
			exited := make(chan struct{})
			close(exited)
			err := waitLogLine(ctx, path, "cycle complete", "cycle failed", exited)
			switch {
			case tc.wantErr == "" && err != nil:
				t.Fatalf("waitLogLine: %v", err)
			case tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)):
				t.Fatalf("waitLogLine: %v, want an error with %q", err, tc.wantErr)
			}
			if ctx.Err() != nil {
				t.Fatal("waitLogLine waited for the context")
			}
		})
	}
}

// A nil exited channel leaves the context as the only bound.
func TestWaitLogLineNilExited(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	path := filepath.Join(t.TempDir(), "log")
	if err := os.WriteFile(path, []byte("starting\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := waitLogLine(ctx, path, "cycle complete", "", nil); err == nil || !strings.Contains(err.Error(), "context canceled") {
		t.Fatalf("waitLogLine: %v, want the context's error", err)
	}
}

func TestSideDeadline(t *testing.T) {
	now := time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name        string
		testDl      time.Time
		hasDeadline bool
		want        time.Time
	}{
		{"no test deadline", time.Time{}, false, now.Add(replaySideTimeout)},
		{"distant test deadline", now.Add(30 * time.Minute), true, now.Add(replaySideTimeout)},
		{"close test deadline", now.Add(60 * time.Second), true, now.Add(60*time.Second - replayStopMargin)},
	} {
		if got := sideDeadline(tc.testDl, tc.hasDeadline, now); !got.Equal(tc.want) {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
	}
}
