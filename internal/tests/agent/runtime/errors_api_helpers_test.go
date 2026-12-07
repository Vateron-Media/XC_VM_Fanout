package clusteragent

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type errorsAPICloser struct{ err error }

func (c errorsAPICloser) Close() error { return c.err }

func TestErrorsAPIHelpers(t *testing.T) {
	want := errors.New("failure")
	if !errors.Is(runtimeError("write state", want), want) || runtimeError("ok", nil) != nil {
		t.Fatal("operation context lost cause")
	}
	for _, err := range []error{nil, io.EOF, os.ErrNotExist, os.ErrClosed, net.ErrClosed} {
		if got := closeRuntimeResource(errorsAPICloser{err}, "close fixture"); got != nil {
			t.Fatal(got)
		}
	}
	if !errors.Is(closeRuntimeResource(errorsAPICloser{want}, "close fixture"), want) {
		t.Fatal("close failure lost")
	}
	var lines []string
	a := &Agent{Logf: func(format string, args ...any) { lines = append(lines, fmt.Sprintf(format, args...)) }}
	a.logFailure("none", nil)
	a.closeResource(errorsAPICloser{want}, "close file")
	a.logFailure("fetch", fmt.Errorf("outer: %w", &url.Error{Op: "Get", URL: "https://user:password@main/secret?token=abcdef", Err: errors.New("timeout")}))
	a.logFailure("password=verysecret", errors.New(strings.Repeat("x", 2200)))
	if len(lines) != 3 || !strings.Contains(lines[0], "close file") || strings.Contains(strings.Join(lines, "\n"), "abcdef") || strings.Contains(strings.Join(lines, "\n"), "verysecret") || strings.Contains(lines[1], "secret") || len(lines[2]) > 2060 {
		t.Fatal(lines)
	}
	old := log.Writer()
	var out bytes.Buffer
	log.SetOutput(&out)
	defer log.SetOutput(old)
	logRuntimeError(nil, "fixture", want)
	if !strings.Contains(out.String(), "fixture: failure") {
		t.Fatal(out.String())
	}
}

func TestErrorsAPIRegistrySnapshotRetry(t *testing.T) {
	path := filepath.Join(t.TempDir(), "snapshot")
	r := NewRegistry(path, func([]map[string]any) error { return nil }, t.Logf)
	r.conns["viewer"] = map[string]any{"uuid": "viewer", "unsupported": func() {}}
	r.dirty = true
	if err := r.Save(); err == nil || !r.dirty {
		t.Fatal("marshal failure forgot pending snapshot", err)
	}
	delete(r.conns["viewer"], "unsupported")
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	if err := r.Save(); err == nil || !r.dirty {
		t.Fatal("write failure forgot pending snapshot", err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := r.Save(); err != nil || r.dirty {
		t.Fatal("failed snapshot not retried", err)
	}
	if data, err := os.ReadFile(path); err != nil || !bytes.Contains(data, []byte("viewer")) {
		t.Fatal("snapshot content missing", err)
	}
}
