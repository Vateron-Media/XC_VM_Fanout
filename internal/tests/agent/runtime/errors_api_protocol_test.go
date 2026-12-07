package clusteragent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	cc "github.com/Vateron-Media/XC_VM_Fanout/internal/agent/crypto"
)

func TestErrorsAPIJoinedFailureLogAndRotation(t *testing.T) {
	a := agentProtocolFixture(t)
	logs := errorsAPILogs(a)
	a.logf("request failed: %v", fmt.Errorf("download: %w", errors.Join(&url.Error{Op: "Get", URL: "https://user:password@main/file?token=abcdef", Err: errors.New("offline")}, errors.New("rollback failed"))))
	if len(*logs) != 1 || !strings.Contains((*logs)[0], "rollback failed") || strings.Contains((*logs)[0], "abcdef") || strings.Contains((*logs)[0], "password") {
		t.Fatal(*logs)
	}
	a.Client.State.Epochs = nil
	a.Client.mu.Lock()
	a.Client.sessions = map[uint64]session{}
	a.Client.mu.Unlock()
	agentRefresh = func(*Client, context.Context) (*cc.Token, error) { return &cc.Token{}, nil }
	if ok, _ := a.rotateNow(context.Background()); ok {
		t.Fatal("unusable refreshed token reported active")
	}
}

func TestErrorsAPIStreamTicketDecode(t *testing.T) {
	m, a := newStreamsMain(t)
	m.set(1, `{"tickets":7}`)
	entryRaw, _ := json.Marshal(m.entry(t, 1))
	var entry streamEntry
	json.Unmarshal(entryRaw, &entry)
	s := &streamSync{a: a, dir: a.ReplicaDir}
	if err := s.apply(&streamsReply{Streams: []streamEntry{entry}}); err == nil {
		t.Fatal("invalid ticket slot accepted")
	}
	if _, err := os.Stat(streamFile(a, 1, ".json")); !os.IsNotExist(err) {
		t.Fatal("malformed ticket slot materialized", err)
	}
	old := apiUnmarshal
	apiUnmarshal = func([]byte, any) error { return os.ErrInvalid }
	defer func() { apiUnmarshal = old }()
	if _, err := a.checkStream(entry); !errors.Is(err, os.ErrInvalid) {
		t.Fatal("stream decoding cause lost", err)
	}
}

func TestErrorsAPICorruptStoresAndRelayIdentity(t *testing.T) {
	dir := t.TempDir()
	snap := filepath.Join(dir, "snap")
	os.WriteFile(snap, []byte(`{`), 0600)
	var logs []string
	logger := func(f string, args ...any) { logs = append(logs, fmt.Sprintf(f, args...)) }
	NewRegistry(snap, nil, logger)
	os.Remove(snap)
	os.Mkdir(snap, 0700)
	NewRegistry(snap, nil, logger)
	if len(logs) != 2 {
		t.Fatal("bad registry snapshot failures hidden", logs)
	}
	tickets := filepath.Join(dir, "tickets")
	os.WriteFile(tickets, []byte(`{"streams":{"bad":{}}}`), 0600)
	store := &ticketStore{path: tickets}
	store.load()
	if ids := store.held(); len(ids) != 0 {
		t.Fatal("invalid stream ID indexed", ids)
	}
	os.WriteFile(tickets, []byte(`{"streams":{"1":{}}`), 0600)
	store.load()
	if len(store.f.Streams) != 0 {
		t.Fatal("partially decoded ticket file used")
	}
	os.Remove(tickets)
	os.Mkdir(tickets, 0700)
	store.load()
	store.path = coverageAPIBlockedPath(t)
	store.load()
	keyDir := t.TempDir()
	key := filepath.Join(keyDir, RelayKeyStore)
	os.WriteFile(key, []byte(strings.Repeat("a", 22)), 0000)
	if _, err := LoadRelayKey(keyDir); err == nil {
		t.Fatal("unreadable relay identity replaced")
	}
	os.Chmod(key, 0600)
	if b, err := os.ReadFile(key); err != nil || string(b) != strings.Repeat("a", 22) {
		t.Fatal("relay identity changed", err)
	}
}

func TestErrorsAPIRequestBoundaryFailures(t *testing.T) {
	rig := newRtmpHandlerRig(t)
	logs := errorsAPILogs(rig.a)
	if w := rig.do("addr=192.0.2.9&clientid=7&call=play&name="+strings.Repeat("9", 30)+"&tcurl=rtmp://h/live&app=live&username=u&password=p", nil); w.Code != 404 {
		t.Fatal("overflowed stream ID accepted")
	}
	os.WriteFile(filepath.Join(rig.a.ReplicaDir, "secrets.json"), []byte(`{`), 0600)
	rig.a.secret("key")
	os.Remove(filepath.Join(rig.a.ReplicaDir, "secrets.json"))
	os.Mkdir(filepath.Join(rig.a.ReplicaDir, "secrets.json"), 0700)
	rig.a.secret("key")
	if len(*logs) < 3 {
		t.Fatal("RTMP decode/read failures hidden", *logs)
	}
	a := &Agent{FanoutCtl: filepath.Join(t.TempDir(), "cached")}
	logs = errorsAPILogs(a)
	fanoutClients.Store(a.FanoutCtl, ioHTTP(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(503) })))
	defer fanoutClients.Delete(a.FanoutCtl)
	a.fanoutStreamStatus(context.Background(), "1")
	if len(*logs) != 1 {
		t.Fatal("HTTP status failure hidden", *logs)
	}
	if _, _, ok := a.fanoutStreamStatus(context.Background(), "\x7f"); ok {
		t.Fatal("invalid request accepted")
	}
}

func TestErrorsAPIBusyOwnerReadFailure(t *testing.T) {
	fx, _, _ := xfileFixture(t, 4)
	fx.proxy.client = &http.Client{Transport: ioRoundTrip(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 503, Header: make(http.Header), Body: io.NopCloser(coverageAPIErrorReader{os.ErrPermission})}, nil
	})}
	c := &chunkReader{p: fx.proxy, ctx: context.Background(), owner: 5, ref: "0123456789abcdef0123456789abcdef", base: "http://owner"}
	if _, after, err := c.fetchOnce(0); !errors.Is(err, os.ErrPermission) || after != -1 {
		t.Fatal("failed busy-response read retried", after, err)
	}
}
