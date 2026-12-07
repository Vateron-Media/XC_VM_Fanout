package clusteragent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func errorsAPILogs(a *Agent) *[]string {
	var logs []string
	a.Logf = func(f string, args ...any) { logs = append(logs, fmt.Sprintf(f, args...)) }
	return &logs
}

func TestErrorsAPIEncodingFailures(t *testing.T) {
	_, st := newFake(t)
	a := &Agent{Client: NewClient(st, "test"), FlowsFile: filepath.Join(t.TempDir(), "flows")}
	logs := errorsAPILogs(a)
	old := apiMarshal
	defer func() { apiMarshal = old }()
	want := errors.New("encoding unavailable")
	apiMarshal = func(any) ([]byte, error) { return nil, want }
	a.publish(&Reply{State: "active", Mode: 1})
	if _, err := os.Stat(a.FlowsFile); !os.IsNotExist(err) {
		t.Fatal("failed flows encoding published")
	}
	if ok, _ := a.takeFence(&Command{Args: map[string]any{"reason": "test"}}); ok {
		t.Fatal("failed fence response encoded")
	}
	a.FenceFile = filepath.Join(t.TempDir(), "fence")
	a.fenceTick(time.Now())
	if _, err := os.Stat(a.FenceFile); !os.IsNotExist(err) {
		t.Fatal("failed fence encoding published")
	}
	if ok, _ := a.resync(context.Background(), nil); ok {
		t.Fatal("failed resync response encoded")
	}
	a.floodWrite(filepath.Join(t.TempDir(), "counter"), 0, 1)
	a.MainIdentityPath = filepath.Join(t.TempDir(), "main")
	last := "unchanged"
	at := time.Now()
	a.writeMainDigestN1(&last, &at, at)
	if _, err := a.registerIngest(context.Background(), 1, "secret-key", "secret-iv"); !errors.Is(err, want) {
		t.Fatal("ingest encoding cause lost", err)
	}
	r := NewRegistry("", nil, a.Logf)
	w := httptest.NewRecorder()
	r.writeJSON(w, map[string]string{"secret": "value"})
	if w.Code != 503 || strings.Contains(w.Body.String(), "value") {
		t.Fatal(w.Code, w.Body.String())
	}
	if len(*logs) < 7 {
		t.Fatal("missing operation logs", *logs)
	}
	calls := 0
	apiMarshal = func(v any) ([]byte, error) {
		calls++
		if calls == 2 {
			return nil, want
		}
		return old(v)
	}
	a.writeMainDigestN1(&last, &at, at)
	if last != "unchanged" {
		t.Fatal("failed digest report remembered")
	}
}

func TestErrorsAPIFlowFileFailures(t *testing.T) {
	_, st := newFake(t)
	a := &Agent{Client: NewClient(st, "test"), FlowsFile: filepath.Join(t.TempDir(), "flows")}
	logs := errorsAPILogs(a)
	r := &Reply{State: "active", Mode: 1}
	a.publish(r)
	if err := os.Remove(a.FlowsFile); err != nil {
		t.Fatal(err)
	}
	a.publish(r)
	if a.flowsSeen != "" {
		t.Fatal("missing flow file marked fresh")
	}
	a.publish(r)
	if _, err := os.Stat(a.FlowsFile); err != nil {
		t.Fatal("flow file not recovered", err)
	}
	for _, path := range []*string{&a.FlowsFile, &a.LeaseFile} {
		*path = filepath.Join(t.TempDir(), "dir")
		os.Mkdir(*path, 0700)
		os.WriteFile(filepath.Join(*path, "child"), nil, 0600)
	}
	a.Unpublish()
	if len(*logs) < 3 {
		t.Fatal("flow refresh/removal failures absent", *logs)
	}
	old := readBootID
	readBootID = func(string) ([]byte, error) { return nil, os.ErrPermission }
	defer func() { readBootID = old }()
	if bootID() != "" {
		t.Fatal("unreadable boot ID fabricated")
	}
}

func TestErrorsAPIFloodRetries(t *testing.T) {
	a := &Agent{ReplicaDir: t.TempDir(), FloodDir: t.TempDir(), SpoolDir: coverageAPIBlockedPath(t)}
	logs := errorsAPILogs(a)
	ip := "192.0.2.21"
	counter := filepath.Join(a.FloodDir, ip)
	os.WriteFile(filepath.Join(a.ReplicaDir, "settings.json"), []byte(`{"data":{"flood_limit":1,"flood_seconds":60}}`), 0600)
	writeCounter := func() {
		t.Helper()
		b, _ := json.Marshal(map[string]int64{"requests": 0, "last_request": time.Now().Unix()})
		if err := os.WriteFile(counter, b, 0600); err != nil {
			t.Fatal(err)
		}
	}
	writeCounter()
	a.floodTick(ip)
	if _, err := os.Stat(counter); err != nil {
		t.Fatal("failed security spool discarded retry counter", err)
	}
	if _, err := os.Stat(filepath.Join(a.FloodDir, "block_"+ip)); err != nil {
		t.Fatal("local flood block lost", err)
	}
	a.SpoolDir = t.TempDir()
	a.floodTick(ip)
	if _, err := os.Stat(counter); !os.IsNotExist(err) {
		t.Fatal("successful block did not finish counter", err)
	}
	marker := filepath.Join(a.FloodDir, "block_"+ip)
	os.Remove(marker)
	os.Mkdir(marker, 0700)
	writeCounter()
	a.floodTick(ip)
	if _, err := os.Stat(counter); err != nil {
		t.Fatal("failed block write discarded counter", err)
	}
	os.Remove(marker)
	old := apiRemove
	apiRemove = func(string) error { return os.ErrPermission }
	a.floodTick(ip)
	apiRemove = old
	a.floodWrite(coverageAPIBlockedPath(t), 0, 1)
	os.Remove(counter)
	os.Mkdir(counter, 0700)
	a.floodTick(ip)
	if len(*logs) < 5 {
		t.Fatal("flood write/spool/remove/read logs missing", *logs)
	}
}

func TestErrorsAPIFenceRetriesAndRequests(t *testing.T) {
	_, st := newFake(t)
	a := &Agent{Client: NewClient(st, "test"), Registry: NewRegistry("", nil, nil), SignalsDir: t.TempDir(), FanoutCtl: filepath.Join(t.TempDir(), "socket")}
	logs := errorsAPILogs(a)
	a.Registry.conns["viewer"] = map[string]any{"uuid": "viewer"}
	calls := 0
	fanoutClients.Store(a.FanoutCtl, ioHTTP(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if calls == 1 {
			w.WriteHeader(503)
		} else {
			w.WriteHeader(204)
		}
	})))
	defer fanoutClients.Delete(a.FanoutCtl)
	a.dropFenced()
	if a.drops.done["viewer"] {
		t.Fatal("failed fanout drop remembered")
	}
	a.dropFenced()
	if !a.drops.done["viewer"] || calls != 2 {
		t.Fatal("failed fanout drop not retried")
	}
	old := apiRequest
	apiRequest = func(context.Context, string, string, io.Reader) (*http.Request, error) { return nil, os.ErrInvalid }
	defer func() { apiRequest = old }()
	if err := a.dropFanoutViewer(context.Background(), "viewer"); !errors.Is(err, os.ErrInvalid) {
		t.Fatal(err)
	}
	a.dropFanoutViewers(&fenceDrops{}, "test")
	if len(*logs) < 2 {
		t.Fatal("request failures not logged", *logs)
	}
}

func TestErrorsAPIRemainingRetryFaults(t *testing.T) {
	_, st := newFake(t)
	a := &Agent{Client: NewClient(st, "test"), Registry: NewRegistry("", nil, nil), SignalsDir: t.TempDir(), ReplicaDir: t.TempDir()}
	logs := errorsAPILogs(a)
	a.Registry.conns["viewer"] = map[string]any{"uuid": "viewer"}
	old := apiMarshal
	apiMarshal = func(any) ([]byte, error) { return nil, os.ErrInvalid }
	a.dropFenced()
	apiMarshal = old
	if a.drops.done["viewer"] {
		t.Fatal("unencoded drop marked done")
	}
	a.FanoutCtl = filepath.Join(t.TempDir(), "cached")
	calls := 0
	fanoutClients.Store(a.FanoutCtl, ioHTTP(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "GET" {
			w.Write([]byte(`["viewer"]`))
			return
		}
		calls++
		if calls == 1 {
			w.WriteHeader(503)
		} else {
			w.WriteHeader(204)
		}
	})))
	defer fanoutClients.Delete(a.FanoutCtl)
	drops := &fenceDrops{}
	a.dropFanoutViewers(drops, "test")
	if drops.done["viewer"] {
		t.Fatal("refused drop marked done")
	}
	a.dropFanoutViewers(drops, "test")
	if !drops.done["viewer"] {
		t.Fatal("refused drop not retried")
	}
	fanoutClients.Store(a.FanoutCtl, ioHTTP(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(503); w.Write([]byte(`[]`)) })))
	a.dropFanoutViewers(drops, "test")
	fanoutClients.Store(a.FanoutCtl, &http.Client{Transport: ioRoundTrip(func(*http.Request) (*http.Response, error) { return nil, os.ErrPermission })})
	if err := a.dropFanoutViewer(context.Background(), "viewer"); !errors.Is(err, os.ErrPermission) {
		t.Fatal("drop transport cause lost", err)
	}
	store := a.tickets()
	store.path = coverageAPIBlockedPath(t)
	store.f.Epoch = 2
	a.ticketsAsk()
	if store.f.Epoch != 2 {
		t.Fatal("failed epoch reset lost retry state")
	}
	store.path = filepath.Join(t.TempDir(), "tickets")
	a.ticketsAsk()
	if store.f.Epoch != 0 {
		t.Fatal("epoch reset not retried")
	}
	if len(*logs) < 4 {
		t.Fatal("retry failure logs missing", *logs)
	}
}

func TestErrorsAPIMissingMetadataDiagnostics(t *testing.T) {
	_, st := newFake(t)
	st.path = coverageAPIBlockedPath(t)
	a := &Agent{Client: NewClient(st, "test"), ReplicaDir: t.TempDir()}
	logs := errorsAPILogs(a)
	if a.readAudit() != nil {
		t.Fatal("invalid audit path accepted")
	}
	if len(*logs) == 0 {
		t.Fatal("audit open failure hidden")
	}
	os.WriteFile(streamsDir(a.ReplicaDir), nil, 0600)
	if ids := heldStreams(a.ReplicaDir); len(ids) != 0 {
		t.Fatal(ids)
	}
	os.Remove(streamsDir(a.ReplicaDir))
	os.Mkdir(streamsDir(a.ReplicaDir), 0700)
	os.Mkdir(filepath.Join(streamsDir(a.ReplicaDir), "1.json"), 0700)
	if storedStreamEtag(a.ReplicaDir, 1) != "" {
		t.Fatal("directory metadata accepted")
	}
	if intOf(json.Number("bad")) != 0 {
		t.Fatal("invalid JSON number not zero")
	}
	old := timeshiftOpen
	timeshiftOpen = func(string) (*os.File, error) { return nil, os.ErrPermission }
	a.serveTimeshiftConcat(httptest.NewRecorder(), httptest.NewRequest("GET", "/concat", nil), []tsSeg{{path: "denied", size: 4}})
	timeshiftOpen = old
}
