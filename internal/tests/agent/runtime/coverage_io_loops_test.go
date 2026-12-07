package clusteragent

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	cc "github.com/Vateron-Media/XC_VM_Fanout/internal/agent/crypto"
)

func ioFanout(t *testing.T, h http.Handler) string {
	t.Helper()
	sock := filepath.Join(t.TempDir(), "control.sock")
	hc := ioHTTP(h)
	fanoutClients.Store(sock, hc)
	t.Cleanup(func() { fanoutClients.Delete(sock); hc.CloseIdleConnections() })
	return sock
}

func TestCoverageIOFanoutResponses(t *testing.T) {
	for _, body := range []string{"!", `[{},null,1,{"uuid":"good","stream_id":7}]`} {
		sock := ioFanout(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(body)) }))
		got, err := fanoutConnections(sock)
		if body == "!" {
			if err == nil {
				t.Fatal("malformed connection list accepted")
			}
		} else if err != nil || len(got) != 2 || got["good"].StreamID != "7" {
			t.Fatal(got, err)
		}
	}
	sock := ioFanout(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(500) }))
	if _, err := fanoutConnections(sock); err == nil {
		t.Fatal("error status accepted")
	}
	for _, h := range []http.HandlerFunc{func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(404) }, func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("!")) }} {
		if _, err := fanoutPoll(context.Background(), ioHTTP(h), "", 0); err == nil {
			t.Fatal("bad event feed accepted")
		}
	}
	a := &Agent{SpoolDir: t.TempDir()}
	if err := a.spoolMonitor(&fanoutReply{Events: []fanoutEvent{{Type: "monitor", Stream: "1", State: json.RawMessage("{")}}}); err != nil {
		t.Fatal(err)
	}
	r, _, _ := newTestRegistry(t)
	a.Registry = r
	a.flows.Store(FlowConnections)
	if err := a.spoolFanout(&fanoutReply{}); err != nil {
		t.Fatal(err)
	}
	a.SpoolDir = filepath.Join(t.TempDir(), "block")
	ioWrite(t, a.SpoolDir, "")
	if err := a.spoolFanout(&fanoutReply{Events: []fanoutEvent{{Type: "monitor", Stream: "1", State: json.RawMessage(`{}`)}}}); err == nil {
		t.Fatal("spool error ignored")
	}
}

func TestCoverageIOFanoutLoopWaits(t *testing.T) {
	ctx := context.Background()
	a := &Agent{Logf: t.Logf}
	waits := 0
	a.runFanoutEvents(ctx, func(context.Context, time.Duration) bool { waits++; return waits == 1 })
	if waits != 2 {
		t.Fatal("idle loop", waits)
	}
	a.flows.Store(FlowStreams)
	calls := 0
	a.FanoutCtl = ioFanout(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls++; w.WriteHeader(500) }))
	waits = 0
	a.runFanoutEvents(ctx, func(_ context.Context, d time.Duration) bool {
		waits++
		if d != time.Duration(waits)*time.Second {
			t.Fatal("backoff", d, waits)
		}
		return waits == 1
	})
	if calls != 2 {
		t.Fatal("retry calls", calls)
	}
	old := FanoutReconcileEvery
	FanoutReconcileEvery = 0
	defer func() { FanoutReconcileEvery = old }()
	lctx, cancel := context.WithCancel(ctx)
	a.Logf = func(string, ...any) { cancel() }
	a.FanoutCtl = ioFanout(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(`{"boot":"boot","seq":1}`)) }))
	a.runFanoutEvents(lctx, func(context.Context, time.Duration) bool { t.Fatal("successful feed waited"); return false })
	if !a.fanoutLive.Load() {
		t.Fatal("successful feed not followed")
	}
	a.SpoolDir = filepath.Join(t.TempDir(), "block")
	ioWrite(t, a.SpoolDir, "")
	a.Logf = t.Logf
	a.FanoutCtl = ioFanout(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"events":[{"type":"monitor","stream":"1","state":{}}]}`))
	}))
	lctx, cancel = context.WithCancel(ctx)
	defer cancel()
	a.runFanoutEvents(lctx, func(context.Context, time.Duration) bool { cancel(); return false })
	if a.fanoutLive.Load() {
		t.Fatal("failed spool followed feed")
	}
}

func TestCoverageIORebuildAndLocalCloseFailures(t *testing.T) {
	oldProc := ProcDir
	ProcDir = t.TempDir()
	defer func() { ProcDir = oldProc }()
	if err := os.Mkdir(filepath.Join(ProcDir, "1"), 0700); err != nil {
		t.Fatal(err)
	}
	r, s, _ := newTestRegistry(t)
	r.Seed([]map[string]any{withUUID("gone", tsRec(42))}, true)
	s.fail = true
	a := &Agent{Registry: r, Logf: t.Logf}
	a.flows.Store(FlowConnections)
	a.RebuildRegistry(context.Background())
	if r.Get("gone") == nil {
		t.Fatal("failed worker close lost record")
	}
	r.Seed([]map[string]any{withUUID("gone", tsRec(0))}, true)
	a.FanoutCtl = ioFanout(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(`[]`)) }))
	a.RebuildRegistry(context.Background())
	if r.Get("gone") == nil {
		t.Fatal("failed fanout close lost record")
	}
	if ok, _ := a.localExec(DropExec)(context.Background(), &Command{Type: "conn.close", Args: map[string]any{"uuid": "retire_" + strings.Repeat("x", 32)}}, WireCommand{}); ok {
		t.Fatal("registry close failure accepted")
	}
	a.FanoutCtl = ioFanout(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(500) }))
	next := 0
	exec := a.localExec(func(context.Context, *Command, WireCommand) (bool, []byte) { next++; return true, nil })
	if ok, _ := exec(context.Background(), &Command{Type: "conn.drop", Args: map[string]any{"uuid": "gone"}}, WireCommand{}); !ok || next != 1 {
		t.Fatal(ok, next)
	}
}

func ioCommand(f *fakeMain, seq uint64, typ, id string) WireCommand {
	doc, _ := json.Marshal(Command{V: 1, Type: typ, CmdID: id, Seq: seq, NodeUUID: f.uuid, Gen: 1, Exp: time.Now().Unix() + 100})
	return WireCommand{Doc: string(doc), Sig: base64.RawURLEncoding.EncodeToString(ed25519.Sign(f.panel, cc.PanelSigInput("cmd", doc))), Seq: seq}
}

func TestCoverageIOCommandStateFailures(t *testing.T) {
	f, st := newFake(t)
	c := NewClient(st, "a")
	a := &Agent{Client: c, Logf: t.Logf}
	raw := []byte("{")
	w := WireCommand{Doc: string(raw), Sig: base64.RawURLEncoding.EncodeToString(ed25519.Sign(f.panel, cc.PanelSigInput("cmd", raw)))}
	if _, err := c.verifyCommand(w); err == nil || err.Error() != "unreadable" {
		t.Fatal(err)
	}
	st.path = filepath.Join(t.TempDir(), "missing", "state")
	a.aside = make(chan asideJob, 1)
	if fate := a.handleCommand(context.Background(), ioCommand(f, 1, "node.rpc", "id"), DropExec); fate != cmdTaken {
		t.Fatal(fate)
	}
	if a.sendAside(asideJob{}) {
		t.Fatal("full aside queue accepted")
	}
	if fate := a.handleCommand(context.Background(), ioCommand(f, 2, "custom", ""), DropExec); fate != cmdTaken {
		t.Fatal(fate)
	}
}

func TestCoverageIOCommandLoopFailures(t *testing.T) {
	f, st := newFake(t)
	a := &Agent{Client: NewClient(st, "a"), Logf: t.Logf, bgClosed: true}
	ctx := context.Background()
	waits := 0
	a.runCommands(ctx, DropExec, func(context.Context, time.Duration) bool { waits++; return waits == 1 })
	if waits != 2 {
		t.Fatal(waits)
	}
	a.flows.Store(FlowCommands)
	a.Client = NewClient(&State{}, "a")
	waits = 0
	a.runCommands(ctx, DropExec, func(context.Context, time.Duration) bool { waits++; return waits == 1 })
	if waits != 2 {
		t.Fatal(waits)
	}
	a.Client = NewClient(st, "a")
	st.MainURLs = []string{"http://fixture/cluster/v1/"}
	a.Client.HTTP = ioHTTP(f)
	a.Client.LongHTTP = a.Client.HTTP
	for _, busy := range []bool{false, true} {
		waits = 0
		f.answer = func(w http.ResponseWriter, r *http.Request, reqCtx, nonce []byte) {
			reason := "UNKNOWN"
			status := 400
			if busy {
				reason = "STARTING"
				status = 503
			}
			f.refuse(w, status, nonce, reason, map[string]any{"retry_after_ms": 1})
		}
		a.runCommands(ctx, DropExec, func(context.Context, time.Duration) bool { waits++; return busy && waits == 1 })
		if waits != 1+map[bool]int{false: 0, true: 1}[busy] {
			t.Fatal(waits)
		}
	}
	cmds := make([]WireCommand, maxSkipped+1)
	for i := range cmds {
		cmds[i] = WireCommand{Doc: fmt.Sprintf(`{"seq":1,"unique":%d}`, i)}
	}
	st.path = filepath.Join(t.TempDir(), "missing", "state")
	refusals := 0
	a.Logf = func(format string, _ ...any) {
		if strings.Contains(format, "refused") {
			refusals++
		}
	}
	f.answer = func(w http.ResponseWriter, r *http.Request, reqCtx, nonce []byte) {
		f.box(w, reqCtx, map[string]any{"commands": cmds})
	}
	a.runCommands(ctx, DropExec, func(context.Context, time.Duration) bool { return false })
	if refusals != len(cmds) {
		t.Fatal("skip-bound batch not processed", refusals)
	}
}

func TestCoverageIOAsideAckFailure(t *testing.T) {
	f, st := newFake(t)
	c := NewClient(st, "a")
	st.MainURLs = []string{"http://fixture/cluster/v1/"}
	c.HTTP = ioHTTP(f)
	f.answer = func(w http.ResponseWriter, r *http.Request, reqCtx, nonce []byte) {
		f.refuse(w, 403, nonce, "NODE_REVOKED", nil)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	logs := 0
	a := &Agent{Client: c, Logf: func(string, ...any) { logs++; cancel() }}
	jobs := make(chan asideJob, 1)
	jobs <- asideJob{cmd: &Command{CmdID: "id"}}
	a.runAside(ctx, DropExec, jobs)
	if logs != 1 {
		t.Fatal("ack failure not logged", logs)
	}
}

func TestCoverageIOTouchLoopFailures(t *testing.T) {
	a := &Agent{}
	waits := 0
	a.runTouches(context.Background(), func(context.Context, time.Duration) bool { waits++; return waits == 1 })
	if waits != 2 {
		t.Fatal(waits)
	}
	for _, fatal := range []bool{false, true} {
		f, st := newFake(t)
		st.MainURLs = []string{"http://fixture/cluster/v1/"}
		c := NewClient(st, "a")
		c.HTTP = ioHTTP(f)
		r, _, _ := newTestRegistry(t)
		r.pending = map[string]int64{"a": 1}
		r.conns["a"] = rec(1, "ip", 1, 1)
		logs := 0
		a = &Agent{Client: c, Registry: r, Logf: func(string, ...any) { logs++ }}
		a.p2Touch.Store(true)
		f.answer = func(w http.ResponseWriter, r *http.Request, reqCtx, nonce []byte) {
			status, reason := 400, "UNKNOWN"
			if fatal {
				status, reason = 403, "NODE_REVOKED"
			}
			f.refuse(w, status, nonce, reason, nil)
		}
		waits = 0
		a.runTouches(context.Background(), func(context.Context, time.Duration) bool { waits++; return waits == 1 })
		if !fatal && logs != 1 {
			t.Fatal("touch error not logged", logs)
		}
	}
}

func TestCoverageIOTouchBatchBoundAndDrops(t *testing.T) {
	f, st := newFake(t)
	st.MainURLs = []string{"http://fixture/cluster/v1/"}
	c := NewClient(st, "a")
	c.HTTP = ioHTTP(f)
	r, _, _ := newTestRegistry(t)
	r.pending = map[string]int64{"a": 1, "b": 2}
	r.conns["a"] = rec(1, "ip", 1, 1)
	r.conns["b"] = rec(2, "ip", 1, 2)
	logs := 0
	a := &Agent{Client: c, Registry: r, Logf: func(string, ...any) { logs++ }}
	old := MaxBatchBytes
	MaxBatchBytes = 1
	defer func() { MaxBatchBytes = old }()
	f.answer = func(w http.ResponseWriter, r *http.Request, reqCtx, nonce []byte) {
		got := f.opened(r, reqCtx)
		if evs := got["events"].([]any); len(evs) != 1 {
			t.Fatal("byte bound ignored", len(evs))
		}
		f.box(w, reqCtx, map[string]any{"dropped": 1})
	}
	if served, err := a.sendTouchBatch(context.Background()); !served || err != nil {
		t.Fatal(served, err)
	}
	if len(r.pending) != 1 || logs != 1 {
		t.Fatal("touch drop outcome", len(r.pending), logs)
	}
}
