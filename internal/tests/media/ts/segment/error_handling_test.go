package tsseg

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPruneFailureIsLoggedAndRetried(t *testing.T) {
	r := newRig(t, Config{ListSize: 1, KeepExtra: 1})
	old := removeSegmentFile
	t.Cleanup(func() { removeSegmentFile = old })
	var logs []string
	r.s.cfg.Logf = func(f string, a ...any) { logs = append(logs, fmt.Sprintf(f, a...)) }
	r.s.written = []segment{{seq: 1}, {seq: 2}, {seq: 3}}
	removeSegmentFile = func(string) error { return os.ErrPermission }
	r.s.prune()
	if len(r.s.written) != 3 || len(logs) != 1 || !strings.Contains(logs[0], "prune") {
		t.Fatalf("prune lost retry: %v %v", r.s.written, logs)
	}
	removeSegmentFile = func(string) error { return os.ErrNotExist }
	r.s.prune()
	if len(r.s.written) != 2 {
		t.Fatal("missing file was not treated as cleaned")
	}
}

func TestSweepReportsRemoveFailures(t *testing.T) {
	r := newRig(t, Config{})
	old := removeSegmentFile
	t.Cleanup(func() { removeSegmentFile = old })
	path := fmt.Sprintf(r.s.cfg.SegPattern, 7)
	if err := os.WriteFile(path, []byte("stale"), 0600); err != nil {
		t.Fatal(err)
	}
	var logs []string
	r.s.cfg.Logf = func(f string, a ...any) { logs = append(logs, fmt.Sprintf(f, a...)) }
	removeSegmentFile = func(string) error { return os.ErrPermission }
	r.s.sweep()
	if len(logs) != 2 || !strings.Contains(strings.Join(logs, "\n"), path) {
		t.Fatalf("sweep errors: %v", logs)
	}
}

func TestAbandonReportsFailedTempCleanup(t *testing.T) {
	r := newRig(t, Config{})
	r.s.open()
	if r.s.f == nil {
		t.Fatal("segment not opened")
	}
	tmp := r.s.f.TempPath()
	if err := os.Remove(tmp); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(tmp, "child"), 0700); err != nil {
		t.Fatal(err)
	}
	logged := false
	r.s.cfg.Logf = func(f string, a ...any) { logged = strings.Contains(f, "abort") }
	r.s.abandon()
	if !logged || r.s.f != nil || r.s.segOpen {
		t.Fatal("abort cleanup failure not reported")
	}
	if _, err := os.Stat(tmp); errors.Is(err, os.ErrNotExist) {
		t.Fatal("failed cleanup fixture disappeared")
	}
}
