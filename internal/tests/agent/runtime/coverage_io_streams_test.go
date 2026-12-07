package clusteragent

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	cc "github.com/Vateron-Media/XC_VM_Fanout/internal/agent/crypto"
)

func ioStreams(t *testing.T) (*streamsMain, *Agent) {
	t.Helper()
	f, st := newFake(t)
	sk, pub, err := cc.NewX25519()
	if err != nil {
		t.Fatal(err)
	}
	st.NodeBoxSk = sk
	st.MainURLs = []string{"http://fixture/cluster/v1/"}
	m := &streamsMain{fakeMain: f, boxPub: pub, data: map[int64]string{}, vers: map[int64]int64{}, head: 1, maxRows: 1000, maxRecs: 200, maxExam: 1000, withhold: map[int64]bool{}, forge: map[int64]bool{}, alter: map[int64]func(string) string{}}
	f.answer = m.answer
	c := NewClient(st, "test")
	c.HTTP = ioHTTP(f)
	a := &Agent{Client: c, ReplicaDir: t.TempDir(), Logf: t.Logf}
	a.flows.Store(FlowStreams)
	return m, a
}

func ioStreamEntry(t *testing.T, m *streamsMain, id int64) streamEntry {
	t.Helper()
	b, err := json.Marshal(m.entry(t, id))
	if err != nil {
		t.Fatal(err)
	}
	var e streamEntry
	if err := json.Unmarshal(b, &e); err != nil {
		t.Fatal(err)
	}
	return e
}

func TestCoverageIOStreamsFileFailures(t *testing.T) {
	dir := t.TempDir()
	a := &Agent{ReplicaDir: dir, Logf: t.Logf}
	for _, doc := range []string{"{", `{}`, `{"since":-1}`} {
		ioWrite(t, filepath.Join(dir, "streams.json"), doc)
		if got := streamsSince(dir); got != -1 {
			t.Fatal(doc, got)
		}
	}
	blocker := filepath.Join(dir, "block")
	ioWrite(t, blocker, "")
	a.flows.Store(FlowStreams)
	if err := a.writeStreamsSince(blocker, 1); err == nil {
		t.Fatal("streams directory failure ignored")
	}
	ioWrite(t, filepath.Join(dir, "streams.json"), `{"since":3}`)
	if err := os.Chmod(dir, 0500); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(dir, 0700)
	logs := 0
	a.Logf = func(string, ...any) { logs++ }
	a.streamsFlow(0)
	if logs != 1 {
		t.Fatal("flow cursor failure not logged")
	}
	a.flows.Store(0)
	if err := a.SyncStreams(context.Background()); err == nil {
		t.Fatal("flow-off cursor write failure ignored")
	}
	a.ReplicaDir = ""
	if err := a.SyncStreams(context.Background()); err != nil {
		t.Fatal(err)
	}
	s := &streamSync{a: a, dir: blocker, cursor: 1}
	a.flows.Store(FlowStreams)
	if err := s.writeSince(); err == nil {
		t.Fatal("cursor write failure ignored")
	}
	if got := storedStreamEtag(dir, 404); got != "" {
		t.Fatal(got)
	}
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(streamsDir(dir), 0700); err != nil {
		t.Fatal(err)
	}
	ioWrite(t, filepath.Join(streamsDir(dir), "1.json"), "{")
	if got := storedStreamEtag(dir, 1); got != "" {
		t.Fatal(got)
	}
	if got := joinIDs([]int64{1, 2, 3}, 1); got != "1, …" {
		t.Fatal(got)
	}
}

func TestCoverageIOStreamsSaveFailures(t *testing.T) {
	old := writeStreamsStateFile
	defer func() { writeStreamsStateFile = old }()
	want := errors.New("state write failed")
	m, a := ioStreams(t)
	ctx := context.Background()
	s := &streamSync{a: a, dir: a.ReplicaDir, cursor: 1}
	writeStreamsStateFile = func(string, []byte, os.FileMode) error { return want }
	m.fakeMain.answer = func(w http.ResponseWriter, r *http.Request, reqCtx, nonce []byte) {
		m.box(w, reqCtx, map[string]any{"ver": 2})
	}
	if _, err := s.deltas(ctx); err != want {
		t.Fatal(err)
	}
	writeStreamsStateFile = old
	s.cursor = 1
	// Advancing the stream state succeeds but its public cursor path is a directory.
	if err := os.Mkdir(filepath.Join(a.ReplicaDir, "streams.json"), 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := s.deltas(ctx); err == nil {
		t.Fatal("cursor publish failure ignored")
	}
	if err := os.Remove(filepath.Join(a.ReplicaDir, "streams.json")); err != nil {
		t.Fatal(err)
	}
	calls := 0
	writeStreamsStateFile = func(path string, b []byte, perm os.FileMode) error {
		calls++
		if calls == 2 {
			return want
		}
		return old(path, b, perm)
	}
	s = &streamSync{a: a, dir: a.ReplicaDir}
	m.fakeMain.answer = func(w http.ResponseWriter, r *http.Request, reqCtx, nonce []byte) {
		m.box(w, reqCtx, map[string]any{"head": 2})
	}
	if err := s.fullPass(ctx); err != want {
		t.Fatal("final cursor state failure", err)
	}
	writeStreamsStateFile = func(string, []byte, os.FileMode) error { return want }
	ioWrite(t, filepath.Join(a.ReplicaDir, "streams.json"), `{"since":2}`)
	// A valid replica state makes SyncStreams request a delta rather than a full walk.
	if err := old(filepath.Join(a.ReplicaDir, "state.json"), []byte(`{"streams_since":2}`), 0600); err != nil {
		t.Fatal(err)
	}
	m.fakeMain.answer = func(w http.ResponseWriter, r *http.Request, reqCtx, nonce []byte) {
		m.box(w, reqCtx, map[string]any{"full": true})
	}
	if err := a.SyncStreams(ctx); err != want {
		t.Fatal("full pass start save failure", err)
	}
}

func TestCoverageIOStreamsWalkErrorsAndLimits(t *testing.T) {
	m, a := ioStreams(t)
	ctx := context.Background()
	s := &streamSync{a: a, dir: a.ReplicaDir}
	for _, next := range []int64{0, MaxStreamID + 2} {
		m.fakeMain.answer = func(w http.ResponseWriter, r *http.Request, reqCtx, nonce []byte) {
			m.box(w, reqCtx, map[string]any{"next": next})
		}
		if err := s.walk(ctx, 0, func(*streamsReply, int64) error { return nil }); err == nil {
			t.Fatal("invalid next cursor accepted")
		}
	}
	want := errors.New("page save failed")
	m.fakeMain.answer = func(w http.ResponseWriter, r *http.Request, reqCtx, nonce []byte) { m.box(w, reqCtx, map[string]any{}) }
	if err := s.walk(ctx, 0, func(*streamsReply, int64) error { return want }); err != want {
		t.Fatal(err)
	}
	m.fakeMain.answer = func(w http.ResponseWriter, r *http.Request, reqCtx, nonce []byte) {
		m.fakeMain.refuse(w, 403, nonce, "NODE_REVOKED", nil)
	}
	if err := s.resync(ctx); err == nil {
		t.Fatal("resync ignored failed walk")
	}
	calls := 0
	m.fakeMain.answer = func(w http.ResponseWriter, r *http.Request, reqCtx, nonce []byte) {
		calls++
		req := m.opened(r, reqCtx)
		from := int64(req["resync"].(map[string]any)["from"].(float64))
		m.box(w, reqCtx, map[string]any{"next": from + 1})
	}
	if err := s.walk(ctx, 0, func(*streamsReply, int64) error { return nil }); err == nil || !strings.Contains(err.Error(), "walk did not end") || calls != 100000 {
		t.Fatal("unbounded walk", calls, err)
	}
	calls = 0
	m.fakeMain.answer = func(w http.ResponseWriter, r *http.Request, reqCtx, nonce []byte) {
		calls++
		m.box(w, reqCtx, map[string]any{"more": true})
	}
	if full, err := s.deltas(ctx); full || err != nil || calls != 1000 {
		t.Fatal("delta rounds unbounded", full, calls, err)
	}
}

func TestCoverageIOStreamsTicketAndRecordFailures(t *testing.T) {
	m, a := ioStreams(t)
	ctx := context.Background()
	s := &streamSync{a: a, dir: a.ReplicaDir}
	if err := s.apply(&streamsReply{Removed: []int64{0}}); err == nil {
		t.Fatal("invalid removal accepted")
	}
	if err := os.Mkdir(filepath.Join(a.ReplicaDir, "streams"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(a.ReplicaDir, "tickets.json"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := s.apply(&streamsReply{Removed: []int64{1}}); err == nil {
		t.Fatal("ticket persist failure ignored")
	}
	m.fakeMain.answer = func(w http.ResponseWriter, r *http.Request, reqCtx, nonce []byte) {
		m.box(w, reqCtx, map[string]any{"tickets": map[string]any{"epoch": 1}})
	}
	if _, err := s.deltas(ctx); err == nil {
		t.Fatal("ticket refresh write failure ignored")
	}
	if err := os.Remove(filepath.Join(a.ReplicaDir, "tickets.json")); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(a.ReplicaDir, "streams")); err != nil {
		t.Fatal(err)
	}
	ioWrite(t, filepath.Join(a.ReplicaDir, "streams"), "block")
	if err := s.apply(&streamsReply{Removed: []int64{1}}); err == nil {
		t.Fatal("stream directory failure ignored")
	}
	if err := os.Remove(filepath.Join(a.ReplicaDir, "streams")); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(a.ReplicaDir, "streams"), 0700); err != nil {
		t.Fatal(err)
	}
	m.set(1, `{"name":"data"}`)
	entry := ioStreamEntry(t, m, 1)
	if err := os.Mkdir(filepath.Join(streamsDir(a.ReplicaDir), "1.json"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := s.apply(&streamsReply{Streams: []streamEntry{entry}}); err == nil {
		t.Fatal("JSON record write failure ignored")
	}
	if err := os.Remove(filepath.Join(streamsDir(a.ReplicaDir), "1.json")); err != nil {
		t.Fatal(err)
	}
	if err := s.apply(&streamsReply{Streams: []streamEntry{entry}}); err != nil {
		t.Fatal(err)
	}
	ioWrite(t, filepath.Join(streamsDir(a.ReplicaDir), "1.json"), `{"etag":"`+strings.Repeat("a", 64)+`"}`)
	a.recheckStreams(a.ReplicaDir)
	if !a.streamsBad[1] {
		t.Fatal("etag mismatch trusted")
	}
	m.alter[1] = func(s string) string { return strings.Replace(s, `"gen":1`, `"gen":2`, 1) }
	if _, err := a.checkStream(ioStreamEntry(t, m, 1)); err == nil {
		t.Fatal("foreign generation accepted")
	}
}

func TestCoverageIOStreamsKickFailuresAndResync(t *testing.T) {
	m, a := ioStreams(t)
	kick := make(chan struct{}, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	kick <- struct{}{}
	m.fakeMain.answer = func(w http.ResponseWriter, r *http.Request, reqCtx, nonce []byte) {
		m.fakeMain.refuse(w, 403, nonce, "NODE_REVOKED", nil)
	}
	logs := 0
	a.Logf = func(string, ...any) { logs++; cancel() }
	a.RunStreams(ctx, kick)
	if logs != 1 {
		t.Fatal("failed sync not logged")
	}
	kick <- struct{}{}
	oldRetries := StreamsBusyRetries
	StreamsBusyRetries = 0
	defer func() { StreamsBusyRetries = oldRetries }()
	// Cancel after RunStreams observes the refusal, rather than while SyncStreams is handling it.
	ctx2, stop := context.WithCancel(context.Background())
	defer stop()
	m.fakeMain.answer = func(w http.ResponseWriter, r *http.Request, reqCtx, nonce []byte) {
		m.fakeMain.refuse(w, 503, nonce, "RATE_LIMITED", map[string]any{"lane": "bulk"})
		kick <- struct{}{}
	}
	a.Client.OnDenial = func(*Denial) {
		if a.busyRefusals.Load() > 0 {
			stop()
		}
	}
	a.RunStreams(ctx2, kick)
	if a.busyRefusals.Load() != 1 {
		t.Fatal("busy refusal not accounted", a.busyRefusals.Load())
	}
	a.Client.OnDenial = nil
	// A resync command is consumed after an ordinary delta leaves the cursor stable.
	ioWrite(t, filepath.Join(a.ReplicaDir, "streams.json"), `{"since":2}`)
	ioWrite(t, filepath.Join(a.ReplicaDir, "state.json"), `{"streams_since":2}`)
	a.streamsResyncWanted.Store(true)
	m.fakeMain.answer = func(w http.ResponseWriter, r *http.Request, reqCtx, nonce []byte) {
		m.box(w, reqCtx, map[string]any{"ver": 2})
	}
	if err := a.SyncStreams(context.Background()); err != nil || a.streamsResyncWanted.Load() {
		t.Fatal(err)
	}
}
