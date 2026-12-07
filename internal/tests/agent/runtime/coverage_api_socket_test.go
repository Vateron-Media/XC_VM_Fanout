package clusteragent

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type coverageAPIFailedListener struct{ closed atomic.Bool }

func (l *coverageAPIFailedListener) Accept() (net.Conn, error) { return nil, os.ErrInvalid }
func (l *coverageAPIFailedListener) Close() error              { l.closed.Store(true); return nil }
func (l *coverageAPIFailedListener) Addr() net.Addr {
	return &net.UnixAddr{Name: "fixture", Net: "unix"}
}

func TestCoverageAPISocketFailures(t *testing.T) {
	a := &Agent{}
	if err := a.ServeSocket(context.Background(), coverageAPIBlockedPath(t)); err == nil {
		t.Fatal("unwritable socket listened")
	}
	oldListen, oldChmod := socketListen, socketChmod
	defer func() { socketListen, socketChmod = oldListen, oldChmod }()
	l := &coverageAPIFailedListener{}
	socketListen = func(string, string) (net.Listener, error) { return l, nil }
	socketChmod = func(string, os.FileMode) error { return os.ErrPermission }
	if err := a.ServeSocket(context.Background(), filepath.Join(t.TempDir(), "socket")); !errors.Is(err, os.ErrPermission) || !l.closed.Load() {
		t.Fatal("chmod failure leaks listener", err)
	}
	l = &coverageAPIFailedListener{}
	socketChmod = func(string, os.FileMode) error { return nil }
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := a.ServeSocket(ctx, filepath.Join(t.TempDir(), "socket")); !errors.Is(err, os.ErrInvalid) || !l.closed.Load() {
		t.Fatal("serve failure lost", err, l.closed.Load())
	}
	_, st := newFake(t)
	a.Client = NewClient(st, "test")
	a.Logf = t.Logf
	request := func(method, path, body string, want int) {
		t.Helper()
		w := httptest.NewRecorder()
		a.socketHandler().ServeHTTP(w, httptest.NewRequest(method, path, strings.NewReader(body)))
		if w.Code != want {
			t.Fatalf("%s %s => %d %s", method, path, w.Code, w.Body.String())
		}
	}
	request("GET", "/v1/status", "", 200)
	request("POST", "/v1/status", "", 405)
	request("POST", "/v1/streams_sync", "{}", 404)
	request("GET", "/v1/conn/uuid", "", 503)
	request("POST", "/v1/main/rtmp_auth", "bad", 400)
	request("POST", "/v1/nonce", "bad", 400)
	a.Client.State.MainURLs = nil
	request("POST", "/v1/main/rtmp_auth", "{}", 502)
	a.Registry = NewRegistry("", func([]map[string]any) error { return nil }, t.Logf)
	request("GET", "/v1/conn/missing", "", 404)
}

func TestCoverageAPIStatusDeletedEntry(t *testing.T) {
	dir := t.TempDir()
	os.Mkdir(filepath.Join(dir, "p0"), 0700)
	path := filepath.Join(dir, "p0", "event.ndjson")
	os.WriteFile(path, []byte("{}"), 0600)
	old := statusSpooled
	defer func() { statusSpooled = old }()
	statusSpooled = func(s *laneSpool) ([]os.DirEntry, error) {
		entries, err := old(s)
		os.Remove(path)
		return entries, err
	}
	a := &Agent{SpoolDir: dir}
	got := a.laneStatus(Lanes[0])
	if got.Files != 0 || got.Bytes != 0 {
		t.Fatal("deleted spool counted", got)
	}
}

func TestCoverageAPISocketBusyCancellation(t *testing.T) {
	f, st := newFake(t)
	st.MainURLs = []string{"http://main/cluster/v1/"}
	c := NewClient(st, "test")
	c.HTTP = ioHTTP(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		nonce := r.Header.Get("X-XCVM-Nonce")
		b, _ := json.Marshal(map[string]any{"reason": "RATE_LIMITED", "lane": "p0", "retry_after_ms": 1, "node": st.NodeUUID, "req_nonce": nonce})
		w.Header().Set("X-XCVM-Panel-Sig", coverageAPIPanelHeader(f.panel, "den", b).Get("X-XCVM-Panel-Sig"))
		w.WriteHeader(503)
		w.Write(b)
	}))
	c.HTTP.Timeout = time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	a := &Agent{Client: c}
	c.OnDenial = func(*Denial) { cancel() }
	var out json.RawMessage
	if err := a.callForSocket(ctx, time.Now(), "rtmp_auth", json.RawMessage(`{}`), &out); err == nil || a.BusyRefusals() != 1 {
		t.Fatal("canceled busy retry continued", err, a.BusyRefusals())
	}
}
