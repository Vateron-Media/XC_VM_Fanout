// SPDX-License-Identifier: AGPL-3.0-or-later
// XC_VM_Fanout — https://github.com/Vateron-Media/XC_VM_Fanout
// See LICENSE and LICENSE-ADDITIONAL-TERMS.md

package server

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"runtime/metrics"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/defaults"
	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/dlog"
	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/puller"
)

func TestStreamModesRatesAndPinnedConfig(t *testing.T) {
	m := NewManager(1<<20, 0, 2, 6, time.Second)
	st := m.GetOrCreate("7")
	st.hlsKey = []byte("invalid")
	if got := st.encryptSegment([]byte("plain")); string(got) != "plain" {
		t.Fatal("failed encryption lost source bytes")
	}
	st.hlsKey = nil
	cs := st.addConn("future")
	cs.since = time.Now().Add(time.Hour)
	if len(st.connRates()) != 0 {
		t.Fatal("future start yielded delivery rate")
	}
	st.removeConn("future")
	if !st.ownsIngestSock() {
		t.Fatal("unstatable socket should be considered owned")
	}
	now := time.Now()
	st.noteRate(0, now.Add(-2*rateSampleEvery))
	st.noteRate(188, now)
	if st.rateOld.bytes != 0 || st.rateNew.bytes != 188 {
		t.Fatalf("rate rollover=%+v,%+v", st.rateOld, st.rateNew)
	}
	st.publishedBytes.Store(0)
	if rate, ok := st.publishRate(now); !ok || rate != 0 {
		t.Fatalf("stopped publish=%d,%v", rate, ok)
	}
	if !st.setConfig(puller.Source{URLs: []string{"http://example.test/x"}}, 188) || st.chunk != 188 {
		t.Fatal("configured chunk ignored")
	}
	if st.modeLocked() != "pull" || orDash("value") != "value" {
		t.Fatal("mode or display value incorrect")
	}
	st.setSourcePath(puller.PathDirectMP2T)
	if st.sourcePathOf() != puller.PathDirectMP2T {
		t.Fatal("source route lost")
	}
	m.SetSourceInsecure(true)
	m.sourceBackend.Store("")
	if m.backend() != defaults.CfgSourceBackend {
		t.Fatal("missing backend fallback")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	m.RunPinned(ctx, "pin", puller.Source{}, 376)
	pin := m.Get("pin")
	if !waitFor(func() bool { pin.mu.Lock(); defer pin.mu.Unlock(); return !pin.running }) {
		t.Fatal("cancelled pinned puller did not finish")
	}
	if pin.chunk != 376 || !pin.cfg.Guarded || pin.cfg.BlockPrivate || !pin.cfg.Insecure {
		t.Fatalf("pinned configuration=%+v chunk=%d", pin.cfg, pin.chunk)
	}
	if got := m.runBytes(st, time.Now()); got <= 0 {
		t.Fatal("invalid run budget")
	}
	m.writeTimeout.Store(0)
	if m.runBytes(st, time.Now()) != joinRunBytes || clampRunBytes(0) != minRunBytes {
		t.Fatal("run clamps incorrect")
	}
}

type stoppedAcceptListener struct {
	conn            net.Conn
	entered, closed chan struct{}
	once            sync.Once
	accepted        bool
}

func (l *stoppedAcceptListener) Accept() (net.Conn, error) {
	if l.accepted {
		return nil, net.ErrClosed
	}
	l.accepted = true
	close(l.entered)
	<-l.closed
	return l.conn, nil
}
func (l *stoppedAcceptListener) Close() error   { l.once.Do(func() { close(l.closed) }); return nil }
func (l *stoppedAcceptListener) Addr() net.Addr { return &net.UnixAddr{Name: "test", Net: "unix"} }

func TestIngestRejectsAcceptAfterStopAndClosesConnection(t *testing.T) {
	m := NewManager(1<<20, 0, 2, 6, time.Second)
	st := m.GetOrCreate("7")
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	ln := &stoppedAcceptListener{conn: a, entered: make(chan struct{}), closed: make(chan struct{})}
	real := listenIngest
	listenIngest = func(_, path string) (net.Listener, error) {
		if err := os.WriteFile(path, nil, 0600); err != nil {
			return nil, err
		}
		return ln, nil
	}
	defer func() { listenIngest = real }()
	st.mu.Lock()
	if err := st.startIngestLocked(filepath.Join(t.TempDir(), "7.sock"), 188); err != nil {
		st.mu.Unlock()
		t.Fatal(err)
	}
	if st.modeLocked() != "ingest" || st.chunk != 188 {
		t.Fatal("ingest mode/chunk wrong")
	}
	st.mu.Unlock()
	<-ln.entered
	st.mu.Lock()
	st.stopIngestLocked()
	st.mu.Unlock()
	_ = b.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := b.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("late producer connection not closed: %v", err)
	}
	st.ingestMu.Lock()
	defer st.ingestMu.Unlock()
	if len(st.ingestConns) != 0 {
		t.Fatal("late connection admitted")
	}
}

func TestRegisterIngestRetriesActualTeardownAndReportsExhaustion(t *testing.T) {
	m := NewManager(1<<20, 0, 2, 6, time.Second)
	m.SetIngestDir(t.TempDir())
	real := getIngestStream
	defer func() { getIngestStream = real }()
	calls := 0
	getIngestStream = func(m *Manager, id string) *Stream { calls++; st := real(m, id); m.Unregister(id); return st }
	if path, err := m.RegisterIngest("7", 188); path != "" || !errors.Is(err, errStreamRemoved) || calls != registerAttempts {
		t.Fatalf("teardown retry=%q,%v attempts=%d", path, err, calls)
	}
	calls = 0
	getIngestStream = func(m *Manager, id string) *Stream {
		calls++
		st := real(m, id)
		if calls == 1 {
			m.Unregister(id)
		}
		return st
	}
	if _, err := m.RegisterIngest("7", 188); err != nil || calls != 2 {
		t.Fatalf("retry after single teardown=%v calls=%d", err, calls)
	}
	m.Unregister("7")
	getIngestStream = real
	blocker := filepath.Join(t.TempDir(), "not-dir")
	if err := os.WriteFile(blocker, nil, 0600); err != nil {
		t.Fatal(err)
	}
	m.SetIngestDir(blocker)
	if path, err := m.RegisterIngest("8", 188); path != "" || err == nil {
		t.Fatalf("listen failure=%q,%v", path, err)
	}
	m.Unregister("8")
}

func TestControlHealthSignalProbeAndMethods(t *testing.T) {
	m := NewManager(1<<20, 0, 2, 6, time.Second)
	h := m.ControlHandler()
	if w := do(m.ClientHandler(), "GET", "/healthz", ""); w.Code != 200 || w.Body.String() != "ok\n" {
		t.Fatal(w.Code, w.Body)
	}
	for _, tc := range []struct {
		method, path string
		want         int
	}{{"DELETE", "/connections/", 400}, {"GET", "/probe/", 404}, {"GET", "/probe/absent", 404}, {"PATCH", "/ingest/7", 405}, {"PATCH", "/streams", 405}} {
		w := do(h, tc.method, tc.path, "")
		if w.Code != tc.want {
			t.Fatal(tc, w.Code, w.Body)
		}
	}
	if w := do(h, "POST", "/signal/viewer", `{"message":"hello","ttl":0}`); w.Code != 204 {
		t.Fatal(w.Code, w.Body)
	}
	sig, ok := m.signals.take("viewer")
	if !ok || time.Until(sig.expires) < 25*time.Second {
		t.Fatal("default signal TTL missing")
	}
	feedStream(m.GetOrCreate("7"))
	if w := do(h, "GET", "/probe/7?wait=999999", ""); w.Code != 200 || !strings.Contains(w.Body.String(), `"has_data":true`) {
		t.Fatal(w.Code, w.Body)
	}
	for _, path := range []string{"/hls/", "/hls/7/noext", "/hls/7/bad.ts"} {
		w := httptest.NewRecorder()
		m.serveHLS(w, httptest.NewRequest("GET", path, nil))
		if w.Code != 404 {
			t.Fatal(path, w.Code)
		}
	}
	m.GetOrCreate("empty")
	w := httptest.NewRecorder()
	m.serveHLS(w, httptest.NewRequest("GET", "/hls/empty/index.m3u8", nil))
	if w.Code != 404 {
		t.Fatal(w.Code, w.Body)
	}
	for _, seq := range []string{"0", "99999"} {
		m.signals.set("viewer", pendingSignal{text: "message"})
		w := httptest.NewRecorder()
		m.serveHLS(w, httptest.NewRequest("GET", "/hls/7/"+seq+".ts?c=viewer", nil))
		if seq == "0" && (w.Code != 200 || w.Body.Len() == 0) {
			t.Fatal(w.Code, w.Body)
		}
		if seq == "99999" && w.Code != 404 {
			t.Fatal(w.Code)
		}
	}
}

func TestDebugMonitorTicksAndScavengerBelowThreshold(t *testing.T) {
	logs := captureDebugLog(t)
	dlog.EnableCats("monitor")
	m, h := supervisingManager(t, true)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m.StartDebugStats(ctx, time.Millisecond)
	if !waitFor(func() bool { return strings.Contains(logs.String(), "supervising no streams") }) {
		t.Fatal("empty supervision snapshot missing")
	}
	if w := do(h, "PUT", "/monitor/7", sleepSpec); w.Code != 204 {
		t.Fatal(w.Code, w.Body)
	}
	if !waitFor(func() bool { return strings.Contains(logs.String(), "id=7 producer=cmd") }) {
		t.Fatal("monitor debug line missing")
	}
	cancel()
	if !waitFor(func() bool { return !statsLoopRunning() }) {
		t.Fatal("monitor debug loop leaked")
	}
	m.StartMemoryScavenger(context.Background(), 0, 1)
	read := readRuntimeMetrics
	ticked := make(chan struct{}, 1)
	readRuntimeMetrics = func(samples []metrics.Sample) {
		read(samples)
		select {
		case ticked <- struct{}{}:
		default:
		}
	}
	defer func() { readRuntimeMetrics = read }()
	ctx, cancel = context.WithCancel(context.Background())
	m.StartMemoryScavenger(ctx, time.Millisecond, ^uint64(0))
	select {
	case <-ticked:
	case <-time.After(time.Second):
		cancel()
		t.Fatal("scavenger did not sample memory")
	}
	cancel()
	if !waitFor(func() bool { return !serverLoopRunning("startMemoryScavenger.func1") }) {
		t.Fatal("memory scavenger outlived context")
	}
}

func serverLoopRunning(name string) bool {
	buf := make([]byte, 64<<10)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			return strings.Contains(string(buf[:n]), name)
		}
		buf = make([]byte, len(buf)*2)
	}
}
