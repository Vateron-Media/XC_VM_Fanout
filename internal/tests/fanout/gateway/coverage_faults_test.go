package gateway

import (
	"crypto/rand"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

type failedEntropy struct{}

func (failedEntropy) Read([]byte) (int, error) { return 0, errors.New("entropy source unavailable") }

func TestOwnerRedirectEntropyFailureDefersToPHP(t *testing.T) {
	p := testPolicy()
	p.Redirect["5"] = append(p.Redirect["5"], "http://other.example")
	original := rand.Reader
	rand.Reader = failedEntropy{}
	defer func() { rand.Reader = original }()
	v := JudgeSegment(p, liveTok("5", "12_d1.ts", "198.51.100.7"), "198.51.100.7", testNow, consAll)
	if v.Action != PHP || v.Reason != "rand" {
		t.Fatalf("entropy failure=%+v", v)
	}
}

func TestSpoolCannotCreateFileInReadOnlyLane(t *testing.T) {
	dir := t.TempDir()
	lane := filepath.Join(dir, "p0")
	if err := os.Mkdir(lane, 0500); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(lane, 0700)
	if err := spoolAppend(dir, "p0", "event", nil, time.Now()); err == nil {
		t.Fatal("read-only spool accepted an event")
	}
	entries, err := os.ReadDir(lane)
	if err != nil || len(entries) != 0 {
		t.Fatalf("failed append left files: %v %v", entries, err)
	}
}

func TestSpoolWriteFailureCleansTemporaryFile(t *testing.T) {
	dir := t.TempDir()
	var original syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_FSIZE, &original); err != nil {
		t.Fatal(err)
	}
	limited := original
	limited.Cur = 0
	if err := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &limited); err != nil {
		t.Fatal(err)
	}
	err := spoolAppend(dir, "p0", "event", nil, time.Now())
	restoreErr := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &original)
	if restoreErr != nil {
		t.Fatal(restoreErr)
	}
	if err == nil {
		t.Fatal("file size limit did not reject spool write")
	}
	entries, err := os.ReadDir(filepath.Join(dir, "p0"))
	if err != nil || len(entries) != 0 {
		t.Fatalf("failed write left files: %v %v", entries, err)
	}
}

func TestMissingAgentHeartbeatDoesNotEndViewer(t *testing.T) {
	s := NewServer("", http.NotFoundHandler(), nil)
	if ended, answered := s.env(testPolicy(), time.Now(), false).Heard("viewer"); ended || answered {
		t.Fatal("missing agent ended or answered viewer")
	}
}

func TestSpoolRenameFailureCleansTemporaryFile(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "event.ndjson")
	if err := os.Mkdir(target, 0700); err != nil {
		t.Fatal(err)
	}
	sentinel := filepath.Join(target, "keep")
	if err := os.WriteFile(sentinel, []byte("existing"), 0600); err != nil {
		t.Fatal(err)
	}
	tmp, err := os.CreateTemp(dir, ".gw-*.tmp")
	if err != nil {
		t.Fatal(err)
	}
	if err := writeSpoolFile(tmp, []byte("event\n"), target); err == nil {
		t.Fatal("rename over a directory succeeded")
	}
	if _, err := os.Stat(tmp.Name()); !os.IsNotExist(err) {
		t.Fatalf("temporary event survived failed rename: %v", err)
	}
	if b, err := os.ReadFile(sentinel); err != nil || string(b) != "existing" {
		t.Fatalf("existing event path changed: %q %v", b, err)
	}
}

func TestClockFailureFallsBackToWallTime(t *testing.T) {
	before := time.Now().UnixNano()
	n := clockNS(^uintptr(0))
	after := time.Now().UnixNano()
	if n < before || n > after {
		t.Fatalf("clock fallback=%d outside [%d,%d]", n, before, after)
	}
	if a, b := monotonicNS(), monotonicNS(); a <= 0 || b < a {
		t.Fatalf("monotonic clock=%d,%d", a, b)
	}
}

func TestStreamProcessMetadataReadFailure(t *testing.T) {
	dir := t.TempDir()
	if err := os.Symlink("/bin/producer", filepath.Join(dir, "exe")); err != nil {
		t.Fatal(err)
	}
	cmdline := filepath.Join(dir, "cmdline")
	if err := os.Mkdir(cmdline, 0700); err != nil {
		t.Fatal(err)
	}
	if streamProcessAlive(dir, 12) {
		t.Fatal("unreadable process cmdline reported alive")
	}
	if err := os.Remove(cmdline); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cmdline, []byte("encoder\x00stream12\x00"), 0600); err != nil {
		t.Fatal(err)
	}
	if !streamProcessAlive(dir, 12) || streamProcessAlive(dir, 99) {
		t.Fatal("process command must name the requested stream")
	}
}
