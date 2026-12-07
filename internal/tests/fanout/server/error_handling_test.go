package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/dlog"
)

type failureHTTPWriter struct {
	*httptest.ResponseRecorder
	short bool
}

func (w failureHTTPWriter) Write(p []byte) (int, error) {
	if w.short {
		return 0, nil
	}
	return 0, os.ErrPermission
}
func (w failureHTTPWriter) SetWriteDeadline(time.Time) error { return os.ErrPermission }
func TestResponseAndMonitorFailuresAreReported(t *testing.T) {
	logs := captureDebugLog(t)
	dlog.Enable(false)
	w := httptest.NewRecorder()
	writeJSON(w, "monitor stream=7", make(chan int))
	if w.Code != 500 {
		t.Fatal(w.Code)
	}
	writeResponse(failureHTTPWriter{httptest.NewRecorder(), false}, "stream=7", []byte("x"))
	writeResponse(failureHTTPWriter{httptest.NewRecorder(), true}, "stream=7", []byte("x"))
	oldRandom, oldMarshal, oldExe := eventRandom, marshalFingerprint, monitorExecutable
	defer func() { eventRandom, marshalFingerprint, monitorExecutable = oldRandom, oldMarshal, oldExe }()
	eventRandom = func([]byte) (int, error) { return 0, os.ErrPermission }
	events := newEventLog()
	if events.boot == "" {
		t.Fatal("missing degraded instance ID")
	}
	marshalFingerprint = func(any) ([]byte, error) { return nil, os.ErrPermission }
	if _, err := fingerprint(monitorStateView{}); !errors.Is(err, os.ErrPermission) {
		t.Fatal(err)
	}
	events.observe(map[string]monitorStateView{"7": {}})
	if events.seq != 0 || len(events.latest) != 0 {
		t.Fatal("failed state was published")
	}
	monitorExecutable = func() (string, error) { return "", os.ErrPermission }
	m := NewManager(1<<20, 0, 2, 6, time.Second)
	m.EnableSupervisionWithDrivers("ffmpeg", nil)
	if !strings.Contains(logs.String(), "stream=7") || !strings.Contains(logs.String(), "resolve native") {
		t.Fatal(logs.String())
	}
}
func TestIngestSetupFailuresNeverPublishListener(t *testing.T) {
	oldM, oldR, oldC, oldS := mkdirIngest, removeIngest, chmodIngest, statIngest
	defer func() { mkdirIngest, removeIngest, chmodIngest, statIngest = oldM, oldR, oldC, oldS }()
	for _, operation := range []string{"mkdir", "remove", "chmod", "stat"} {
		t.Run(operation, func(t *testing.T) {
			mkdirIngest, removeIngest, chmodIngest, statIngest = oldM, oldR, oldC, oldS
			switch operation {
			case "mkdir":
				mkdirIngest = func(string, os.FileMode) error { return os.ErrPermission }
			case "remove":
				removeIngest = func(string) error { return os.ErrPermission }
			case "chmod":
				chmodIngest = func(string, os.FileMode) error { return os.ErrPermission }
			case "stat":
				statIngest = func(string) (os.FileInfo, error) { return nil, os.ErrPermission }
			}
			m := NewManager(1<<20, 0, 2, 6, time.Second)
			st := m.GetOrCreate("7")
			path := filepath.Join(t.TempDir(), "in.sock")
			if err := st.startIngestLocked(path, 188); !errors.Is(err, os.ErrPermission) {
				t.Fatal(err)
			}
			if st.ingestLn != nil || st.ingestSock != "" {
				t.Fatal("failed listener published")
			}
			if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("failed listener leaked", err)
			}
		})
	}
	m := NewManager(1<<20, 0, 2, 6, time.Second)
	w := httptest.NewRecorder()
	m.serveIngest(w, httptest.NewRequest("PUT", "/ingest/7", strings.NewReader("{")))
	if w.Code != 400 || m.Get("7") != nil {
		t.Fatal("malformed request accepted", w.Code)
	}
}

type brokenProducer struct {
	net.Conn
	done chan struct{}
}

func (*brokenProducer) Read([]byte) (int, error) { return 0, os.ErrPermission }
func (c *brokenProducer) Close() error {
	select {
	case <-c.done:
	default:
		close(c.done)
	}
	return nil
}

type failingIngestListener struct {
	conn     net.Conn
	accepted bool
}

func (l *failingIngestListener) Accept() (net.Conn, error) {
	if !l.accepted && l.conn != nil {
		l.accepted = true
		return l.conn, nil
	}
	return nil, os.ErrPermission
}
func (*failingIngestListener) Close() error   { return nil }
func (*failingIngestListener) Addr() net.Addr { return &net.UnixAddr{Name: "fixture", Net: "unix"} }
func TestIngestBackgroundFailuresRemainVisible(t *testing.T) {
	logs := captureDebugLog(t)
	dlog.Enable(false)
	old := listenIngest
	defer func() { listenIngest = old }()
	c := &brokenProducer{done: make(chan struct{})}
	listenIngest = func(_, path string) (net.Listener, error) {
		if err := os.WriteFile(path, nil, 0600); err != nil {
			return nil, err
		}
		return &failingIngestListener{conn: c}, nil
	}
	m := NewManager(1<<20, 0, 2, 6, time.Second)
	st := m.GetOrCreate("7")
	if err := st.startIngestLocked(filepath.Join(t.TempDir(), "in.sock"), 188); err != nil {
		t.Fatal(err)
	}
	select {
	case <-c.done:
	case <-time.After(time.Second):
		t.Fatal("producer not closed")
	}
	if !waitFor(func() bool {
		return strings.Contains(logs.String(), "read producer") && strings.Contains(logs.String(), "accept socket")
	}) {
		t.Fatal(logs.String())
	}
	st.stopIngestLocked()
}

type failingSourceBody struct{}

func (failingSourceBody) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }
func TestSourceFailureAbortsCommittedResponse(t *testing.T) {
	logs := captureDebugLog(t)
	dlog.Enable(false)
	old := fileSourceClient
	defer func() { fileSourceClient = old }()
	fileSourceClient = &http.Client{Transport: fileCoverageTransport(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(failingSourceBody{}), Header: make(http.Header), Request: r}, nil
	})}
	m := NewManager(1<<20, 0, 2, 6, time.Second)
	w := failureHTTPWriter{httptest.NewRecorder(), false}
	fw := &fileWriter{ResponseWriter: w, rc: http.NewResponseController(w), m: m, resource: "stream=7"}
	if _, err := fw.Write([]byte("x")); !errors.Is(err, os.ErrPermission) {
		t.Fatal(err)
	}
	rw := httptest.NewRecorder()
	fw = &fileWriter{ResponseWriter: rw, rc: http.NewResponseController(rw), m: m, resource: "stream=7"}
	defer func() {
		if got := recover(); got != http.ErrAbortHandler {
			t.Fatalf("abort=%v", got)
		}
		if !strings.Contains(logs.String(), "write upstream response stream=7") {
			t.Fatal(logs.String())
		}
	}()
	serveSource(fw, httptest.NewRequest("GET", "/", nil), "http://example.test/movie")
}

func TestIngestListenFailureReturnsCause(t *testing.T) {
	old := listenIngest
	defer func() { listenIngest = old }()
	listenIngest = func(string, string) (net.Listener, error) { return nil, os.ErrPermission }
	st := NewManager(1<<20, 0, 2, 6, time.Second).GetOrCreate("7")
	if err := st.startIngestLocked(filepath.Join(t.TempDir(), "in.sock"), 188); !errors.Is(err, os.ErrPermission) {
		t.Fatal(err)
	}
}

type failedLiveDeadline struct {
	*liveCoverageWriter
	deadlines int
	failAt    int
}

func (w *failedLiveDeadline) SetWriteDeadline(time.Time) error {
	w.deadlines++
	if w.deadlines == w.failAt {
		return os.ErrPermission
	}
	return nil
}
func (*failedLiveDeadline) FlushError() error { return nil }
func TestLiveDeadlineFailureDoesNotFallBackToUnboundedWrite(t *testing.T) {
	logs := captureDebugLog(t)
	dlog.Enable(false)
	for _, failAt := range []int{1, 2} {
		m, st := liveCoverageStream()
		w := &failedLiveDeadline{liveCoverageWriter: &liveCoverageWriter{}, failAt: failAt}
		m.serveLive(w, httptest.NewRequest("GET", "/live/coverage-live?c=deadline", nil))
		if w.calls != failAt-1 {
			t.Fatalf("deadline %d failed but body continued: %d writes", failAt, w.calls)
		}
		checkLiveCoverageDetached(t, st)
	}
	if !strings.Contains(logs.String(), "live write deadline") || !strings.Contains(logs.String(), "live run write deadline") {
		t.Fatal(logs.String())
	}
}

func TestEventsOptionalIntegerDefaultsRemainCompatible(t *testing.T) {
	m := NewManager(1<<20, 0, 2, 6, time.Second)
	m.events.observe(map[string]monitorStateView{"7": {}})
	for _, tc := range []struct {
		query string
		reset bool
	}{{"since=bad&wait=bad", false}, {"since=9999999999999999999999999999&wait=0", true}, {"since=1&wait=9999999999999999999999999999", false}} {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		w := httptest.NewRecorder()
		m.serveEvents(w, httptest.NewRequest("GET", "/events?boot="+m.events.boot+"&"+tc.query, nil).WithContext(ctx))
		cancel()
		var out eventsReply
		if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil || out.Reset != tc.reset {
			t.Fatalf("query=%s reply=%s err=%v", tc.query, w.Body, err)
		}
	}
}
