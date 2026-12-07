package clusteragent

import (
	"context"
	"encoding/base64"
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

	cc "github.com/Vateron-Media/XC_VM_Fanout/internal/agent/crypto"
)

type errorsAPIBody struct {
	io.Reader
	err error
}

func (b errorsAPIBody) Close() error { return b.err }

type errorsAPIEntry struct{}

func (errorsAPIEntry) Name() string               { return "bad.ndjson" }
func (errorsAPIEntry) IsDir() bool                { return false }
func (errorsAPIEntry) Type() os.FileMode          { return 0 }
func (errorsAPIEntry) Info() (os.FileInfo, error) { return nil, os.ErrPermission }

type errorsAPIListener struct {
	accept   func() (net.Conn, error)
	closeErr error
}

func (l errorsAPIListener) Accept() (net.Conn, error) { return l.accept() }
func (l errorsAPIListener) Close() error              { return l.closeErr }
func (l errorsAPIListener) Addr() net.Addr            { return &net.UnixAddr{Name: "fixture", Net: "unix"} }

func TestErrorsAPIResponseFailures(t *testing.T) {
	th := newThumbRig(t)
	logs := errorsAPILogs(th.a)
	th.writeMeta(t, 42, 1, 0, 3)
	os.WriteFile(filepath.Join(th.jpgDir, "42_.jpg"), []byte("jpeg"), 0600)
	th.a.serveAdminThumb(&coverageAPIResponseFailure{}, th.req(t, 42))
	if len(*logs) != 1 || !strings.Contains((*logs)[0], "write admin thumbnail") {
		t.Fatal(*logs)
	}
	bad := filepath.Join(t.TempDir(), "policy")
	os.WriteFile(bad, []byte(`{"keys":{},"redirect":123}`), 0600)
	th.a.GatewayPolicyFile = bad
	if _, ok := th.a.adminPolicy(); ok {
		t.Fatal("malformed media policy accepted")
	}
	os.Remove(bad)
	os.Mkdir(bad, 0700)
	if _, ok := th.a.adminPolicy(); ok {
		t.Fatal("policy directory accepted")
	}
	r := NewRegistry("", nil, th.a.Logf)
	r.writeJSON(&coverageAPIResponseFailure{}, map[string]bool{"ok": true})
	lf := &liveFanout{id: "42", running: true, hasData: true, liveBody: []byte("data"), playlist: []byte("#EXTM3U\n0.ts\n")}
	live := newLiveRig(t, lf)
	live.writeStream(t, 0)
	logs = errorsAPILogs(live.a)
	live.a.serveAdminLive(&coverageAPIResponseFailure{}, live.pwdReq(t, "/admin/live?stream=42&password=s3cr3t&odstart=1"))
	lf.mu.Lock()
	lf.running = false
	lf.mu.Unlock()
	live.a.serveAdminLive(&coverageAPIResponseFailure{}, live.pwdReq(t, "/admin/live?stream=42&password=s3cr3t&odstart=1"))
	lf.mu.Lock()
	lf.running = true
	lf.mu.Unlock()
	live.a.serveAdminLiveHLS(&coverageAPIResponseFailure{}, live.pwdReq(t, "/admin/live?stream=42&password=s3cr3t"), adminAdmission{kind: admitPasswordKind, streamID: 42}, "42")
	blob, err := cc.Seal(live.boxPub, relaySealPurpose, relaySealContext(3, 42), make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	live.a.serveAdminLiveTS(&coverageAPIResponseFailure{}, httptest.NewRequest("GET", "/admin/live?rk="+base64.RawURLEncoding.EncodeToString(blob), nil), adminAdmission{kind: admitRelayKind, streamID: 42}, "42")
	if len(*logs) < 4 {
		t.Fatal("missing admin write logs", *logs)
	}
	if !errors.Is(flushCopy(httptest.NewRecorder(), coverageAPIErrorReader{os.ErrPermission}), os.ErrPermission) {
		t.Fatal("relay read error lost")
	}
}

func TestErrorsAPITimeshiftStopsAtFailure(t *testing.T) {
	a := &Agent{}
	logs := errorsAPILogs(a)
	dir := t.TempDir()
	one, two := filepath.Join(dir, "a"), filepath.Join(dir, "b")
	os.WriteFile(one, []byte("AAAA"), 0600)
	os.WriteFile(two, []byte("BBBB"), 0600)
	w := httptest.NewRecorder()
	a.serveTimeshiftConcat(w, httptest.NewRequest("GET", "/concat", nil), []tsSeg{{one, 8}, {two, 4}})
	if w.Body.String() != "AAAA" || len(*logs) != 1 || !strings.Contains((*logs)[0], "unexpected EOF") {
		t.Fatal(w.Body.String(), *logs)
	}
	a.serveTimeshiftConcat(&coverageAPIResponseFailure{}, httptest.NewRequest("GET", "/concat", nil), []tsSeg{{one, 4}, {two, 4}})
	a.serveTimeshiftConcat(w, httptest.NewRequest("GET", "/concat", nil), []tsSeg{{dir, 4}})
	rg := newTSRig(t)
	rg.writeMinutes(t, "AAAA")
	logs = errorsAPILogs(rg.a)
	rg.a.serveAdminTimeshift(&coverageAPIResponseFailure{}, rg.uitokenReq(t, 42, 1, ""))
	if len(*logs) != 1 {
		t.Fatal("playlist write failure hidden", *logs)
	}
	timeshiftStartTimestamp("abcdabcd-1", time.UTC)
}

func TestErrorsAPIStatusAndSocketCleanup(t *testing.T) {
	a := &Agent{SpoolDir: t.TempDir()}
	logs := errorsAPILogs(a)
	old := statusSpooled
	defer func() { statusSpooled = old }()
	statusSpooled = func(*laneSpool) ([]os.DirEntry, error) { return []os.DirEntry{errorsAPIEntry{}}, os.ErrPermission }
	a.laneStatus(Lanes[0])
	state := filepath.Join(a.SpoolDir, Lanes[0].Name+".inflight")
	os.WriteFile(state, []byte(`{`), 0600)
	a.laneStatus(Lanes[0])
	os.Remove(state)
	os.Mkdir(state, 0700)
	a.laneStatus(Lanes[0])
	if len(*logs) < 5 {
		t.Fatal("status failures hidden", *logs)
	}
	path := filepath.Join(t.TempDir(), "socket")
	os.Mkdir(path, 0700)
	os.WriteFile(filepath.Join(path, "child"), nil, 0600)
	if err := a.ServeSocket(context.Background(), path); err == nil {
		t.Fatal("stale socket removal error hidden")
	}
	oldListen, oldChmod := socketListen, socketChmod
	defer func() { socketListen, socketChmod = oldListen, oldChmod }()
	listenErr, closeErr := errors.New("listen failed"), errors.New("close failed")
	socketListen = func(string, string) (net.Listener, error) {
		return errorsAPIListener{accept: func() (net.Conn, error) { return nil, listenErr }, closeErr: closeErr}, nil
	}
	socketChmod = func(string, os.FileMode) error { return os.ErrPermission }
	if err := a.ServeSocket(context.Background(), filepath.Join(t.TempDir(), "s")); !errors.Is(err, os.ErrPermission) || !errors.Is(err, closeErr) {
		t.Fatal("primary/close error lost", err)
	}
	socketChmod = func(string, os.FileMode) error { return nil }
	path = filepath.Join(t.TempDir(), "s")
	socketListen = func(string, string) (net.Listener, error) {
		return errorsAPIListener{accept: func() (net.Conn, error) {
			os.Mkdir(path, 0700)
			os.WriteFile(filepath.Join(path, "child"), nil, 0600)
			return nil, listenErr
		}}, nil
	}
	if err := a.ServeSocket(context.Background(), path); !errors.Is(err, listenErr) || !strings.Contains(err.Error(), "remove local socket") {
		t.Fatal("serve/cleanup error lost", err)
	}
}

func TestErrorsAPIControlCloseFailures(t *testing.T) {
	a := &Agent{FanoutCtl: filepath.Join(t.TempDir(), "cached")}
	want := errors.New("response close failed")
	fanoutClients.Store(a.FanoutCtl, &http.Client{Transport: ioRoundTrip(func(r *http.Request) (*http.Response, error) {
		body := `{"socket":"/tmp/ingest","streams":[]}`
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: errorsAPIBody{Reader: strings.NewReader(body), err: want}}, nil
	})})
	defer fanoutClients.Delete(a.FanoutCtl)
	if _, err := a.registerIngest(context.Background(), 1, "", ""); !errors.Is(err, want) {
		t.Fatal(err)
	}
	if err := a.fanoutMonitorCall(context.Background(), "PUT", 1, nil); !errors.Is(err, want) {
		t.Fatal(err)
	}
	if _, err := a.fanoutRegisteredIDs(context.Background()); !errors.Is(err, want) {
		t.Fatal(err)
	}
	if err := a.fanoutStreamCall(context.Background(), "PUT", 1, nil); !errors.Is(err, want) {
		t.Fatal(err)
	}
	if err := a.dropFanoutViewer(context.Background(), "viewer"); !errors.Is(err, want) {
		t.Fatal(err)
	}
	a.dropFanoutViewers(&fenceDrops{}, "test")
	if err := a.superviseStream(context.Background(), 1, []byte(`{"encrypt":"invalid"}`)); err == nil {
		t.Fatal("malformed encryption spec admitted")
	}
}

func TestErrorsAPIEmptyPlaylistAndForgottenDrop(t *testing.T) {
	a := &Agent{FanoutCtl: filepath.Join(t.TempDir(), "cached"), Registry: NewRegistry("", nil, nil)}
	fanoutClients.Store(a.FanoutCtl, ioHTTP(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("#EXTM3U\n")) })))
	defer fanoutClients.Delete(a.FanoutCtl)
	if _, ok := a.fanoutPlaylistOnce(context.Background(), "42"); ok {
		t.Fatal("playlist with no media accepted")
	}
	a.drops.done = map[string]bool{"stale": true}
	a.dropFenced()
	if len(a.drops.done) != 0 {
		t.Fatal("forgotten viewer retained")
	}
}

func TestErrorsAPIRelayMigrationWriteFailure(t *testing.T) {
	dir := t.TempDir()
	legacy := filepath.Join(dir, RelayKeyFile)
	key := strings.Repeat("a", 22)
	if err := os.WriteFile(legacy, []byte(key), 0600); err != nil {
		t.Fatal(err)
	}
	old := relayKeyWrite
	relayKeyWrite = func(string, []byte, os.FileMode) error { return os.ErrPermission }
	defer func() { relayKeyWrite = old }()
	if _, err := LoadRelayKey(dir); !errors.Is(err, os.ErrPermission) {
		t.Fatal("migration write failure lost", err)
	}
	if b, err := os.ReadFile(legacy); err != nil || string(b) != key {
		t.Fatal("failed migration changed legacy identity", err)
	}
	if _, err := os.Stat(filepath.Join(dir, RelayKeyStore)); !os.IsNotExist(err) {
		t.Fatal("failed migration persisted partial key", err)
	}
}
