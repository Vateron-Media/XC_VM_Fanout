package clusteragent

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	cc "github.com/Vateron-Media/XC_VM_Fanout/internal/agent/crypto"
)

func coverageAPIBlockedPath(t *testing.T) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(p, nil, 0600); err != nil {
		t.Fatal(err)
	}
	return filepath.Join(p, "blocked")
}

func TestCoverageAPIFenceFailures(t *testing.T) {
	_, st := newFake(t)
	a := &Agent{Client: NewClient(st, "test"), Logf: t.Logf}
	st.path = coverageAPIBlockedPath(t)
	if ok, _ := a.takeFence(&Command{Type: TypeFence, Args: map[string]any{"reason": "test"}}); ok {
		t.Fatal("unpersisted fence acknowledged")
	}
	if ok, _ := a.liftFence("test"); ok {
		t.Fatal("unpersisted unfence acknowledged")
	}
	if ok, _ := a.setQuarantine("test"); ok {
		t.Fatal("unpersisted quarantine acknowledged")
	}
	a.followState("active")
	if st.Quarantine != "" {
		t.Fatal("quarantine not lifted in memory")
	}
	st.path = filepath.Join(t.TempDir(), "state")
	a.FenceFile = filepath.Join(t.TempDir(), "fence")
	if err := os.Mkdir(a.FenceFile, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(a.FenceFile, "child"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if ok, _ := a.liftFence("test"); ok {
		t.Fatal("unremoved fence acknowledged")
	}
	st.Fence = &Fence{Reason: "test", SinceMs: 1}
	a.FenceFile = coverageAPIBlockedPath(t)
	if a.fenceTick(time.Now()) != FenceFenced {
		t.Fatal("fence lost on publish failure")
	}
	if (&Agent{}).quarantined() {
		t.Fatal("nil client quarantined")
	}
	if handled, _, _ := a.controlExec(context.Background(), &Command{Type: "other"}); handled {
		t.Fatal("unknown command handled")
	}
	if ok, _ := a.resync(context.Background(), []any{"config", "streams", "connections", "invalid"}); !ok {
		t.Fatal("empty resync failed")
	}
	a.Registry = NewRegistry("", nil, t.Logf)
	a.SignalsDir = coverageAPIBlockedPath(t)
	const uuid = "0f8fad5b-d9cb-469f-a165-70867728950e"
	a.Registry.conns[uuid] = map[string]any{"uuid": uuid}
	a.dropFenced()
	if a.drops.done[uuid] {
		t.Fatal("failed signal must be retried")
	}
	delete(a.Registry.conns, uuid)
	a.dropFenced()
	if len(a.drops.done) != 0 {
		t.Fatal("stale fence drops retained")
	}
	a.ReplicaDir = t.TempDir()
	a.GatewayPolicyFile = filepath.Join(t.TempDir(), "policy")
	a.mode.Store(1)
	st.Lease = &Lease{Exp: 1}
	a.Client.clock.heard(10000)
	if err := os.WriteFile(filepath.Join(a.ReplicaDir, "settings.json"), []byte(`{"data":{"lb_lease_fence":1,"lb_fence_drain_min":0}}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(a.ReplicaDir, "policy.json"), []byte(`{"data":{}}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := a.writeGatewayPolicy(44); err != nil {
		t.Fatal(err)
	}
	b, _ := os.ReadFile(a.GatewayPolicyFile)
	var doc map[string]any
	json.Unmarshal(b, &doc)
	if doc["serve_until"] != float64(44) {
		t.Fatalf("fenced policy %s", b)
	}
}

func TestCoverageAPILeaseFailures(t *testing.T) {
	f, st := newFake(t)
	a := &Agent{Client: NewClient(st, "test"), Logf: t.Logf, LeaseFile: coverageAPIBlockedPath(t)}
	if acceptLease(st, json.RawMessage(`{"payload":"eA==","sig":"`+base64.StdEncoding.EncodeToString(make([]byte, 64))+`"}`), onMain(1, 1)) {
		t.Fatal("invalid signature accepted")
	}
	// A valid panel signature does not make arbitrary bytes a lease document.
	raw := []byte(`{`)
	sig := coverageAPIPanelHeader(f.panel, "lea", raw)
	encoded, _ := base64.RawURLEncoding.DecodeString(sig.Get(cc.HPanelSig))
	wire, _ := json.Marshal(map[string]string{"payload": base64.StdEncoding.EncodeToString(raw), "sig": base64.StdEncoding.EncodeToString(encoded)})
	if acceptLease(st, wire, onMain(1, 1)) || !strings.Contains(st.LeaseRefused, "not JSON") {
		t.Fatalf("refusal=%q", st.LeaseRefused)
	}
	a.publishLease()
	if a.leaseErr == "" {
		t.Fatal("lease publication failure absent")
	}
	a.LeaseFile = filepath.Join(t.TempDir(), "lease")
	a.publishLease()
	if a.leaseErr != "" {
		t.Fatal("lease publication error not cleared")
	}
	(&Agent{}).kickLease()
	a.kickLease()
	a.kickLease()
	if len(a.leaseKicks()) != 1 {
		t.Fatal("lease kicks not coalesced")
	}
	if _, err := LeaseReport(filepath.Join(t.TempDir(), "missing"), time.Now()); err == nil {
		t.Fatal("missing state reported successfully")
	}
	st.Lease = &Lease{Exp: 1}
	st.path = filepath.Join(t.TempDir(), "state")
	if err := st.Save(); err != nil {
		t.Fatal(err)
	}
	report, err := LeaseReport(st.path, time.Now())
	if err != nil || !strings.Contains(report, "DOES NOT VERIFY") || !strings.Contains(report, "expired") {
		t.Fatalf("%s %v", report, err)
	}
	p := filepath.Join(t.TempDir(), "lease")
	if err := writeLeaseState(p, LeaseState{AnchorMs: 10000, WroteAtMs: 1000}); err != nil {
		t.Fatal(err)
	}
	if got := onMainClock(p, 1, time.UnixMilli(1000)); !strings.Contains(got, "expired") {
		t.Fatal(got)
	}
	a.LeaseFile = ""
	a.RunLeaseState(context.Background())
}

func TestCoverageAPISerializingStateFailures(t *testing.T) {
	oldLease, oldTickets, oldGateway := marshalLeaseState, marshalTicketFile, marshalGatewayPolicy
	defer func() { marshalLeaseState, marshalTicketFile, marshalGatewayPolicy = oldLease, oldTickets, oldGateway }()
	fail := func(any) ([]byte, error) { return nil, os.ErrInvalid }
	marshalLeaseState, marshalTicketFile, marshalGatewayPolicy = fail, fail, fail
	if err := writeLeaseState(filepath.Join(t.TempDir(), "lease"), LeaseState{}); err != os.ErrInvalid {
		t.Fatal(err)
	}
	s := &ticketStore{path: filepath.Join(t.TempDir(), "tickets")}
	if err := s.save(); err != os.ErrInvalid {
		t.Fatal(err)
	}
	a := &Agent{ReplicaDir: t.TempDir(), GatewayPolicyFile: filepath.Join(t.TempDir(), "gateway")}
	os.WriteFile(filepath.Join(a.ReplicaDir, "policy.json"), []byte(`{"data":{}}`), 0600)
	if err := a.writeGatewayPolicy(1); err != os.ErrInvalid {
		t.Fatal(err)
	}
	if _, err := os.Stat(a.GatewayPolicyFile); !os.IsNotExist(err) {
		t.Fatal("failed serialization published policy", err)
	}
	a.GatewayPolicyFile = ""
	if err := a.writeGatewayPolicy(1); err != nil {
		t.Fatal(err)
	}
}

func TestCoverageAPILeaseLoopFailures(t *testing.T) {
	_, st := newFake(t)
	st.path = coverageAPIBlockedPath(t)
	c := NewClient(st, "test")
	c.clock.heard(10000)
	wrote := make(chan struct{}, 8)
	c.now = func() time.Time {
		st.mu.Lock()
		st.HeartbeatSec = 2
		st.mu.Unlock()
		wrote <- struct{}{}
		return time.Now()
	}
	logs := make(chan string, 8)
	a := &Agent{Client: c, Interval: time.Hour, LeaseFile: filepath.Join(t.TempDir(), "lease"), Logf: func(format string, args ...any) { logs <- format }}
	old := ClockSaveEvery
	ClockSaveEvery = -time.Second
	defer func() { ClockSaveEvery = old }()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { a.RunLeaseState(ctx); close(done) }()
	<-wrote
	a.kickLease()
	<-wrote
	cancel()
	<-done
	if len(logs) < 2 {
		t.Fatal("clock save failures not reported", len(logs))
	}
	if _, ok := readLeaseState(a.LeaseFile); !ok {
		t.Fatal("lease publication lost after clock save error")
	}
}

func TestCoverageAPIControlEdges(t *testing.T) {
	_, st := newFake(t)
	a := &Agent{Client: NewClient(st, "test"), Logf: t.Logf}
	a.helloing.Store(true)
	if handled, ok, _ := a.controlExec(context.Background(), &Command{Type: TypePolicy}); !handled || !ok {
		t.Fatal("policy command refused")
	}
	if ok, _ := a.setQuarantine("invalid!"); !ok || st.Quarantine != "main" {
		t.Fatal("invalid quarantine reason not normalized")
	}
	st.Quarantine = ""
	a.Registry = NewRegistry("", nil, t.Logf)
	a.flows.Store(FlowConnections)
	a.snapshotting.Store(true)
	if ok, b := a.resync(context.Background(), []any{"connections"}); !ok || !strings.Contains(string(b), "connections") {
		t.Fatal("connection resync ignored")
	}
	(&Agent{}).publishLease()
	for _, body := range []string{`{`, `["!"]`, `[]`} {
		a.FanoutCtl = coverageAPIUnixHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(body)) }))
		drops := &fenceDrops{done: map[string]bool{"stale": true}}
		a.dropFanoutViewers(drops, "fixture")
		if body == `[]` && len(drops.done) != 0 {
			t.Fatal("forgotten viewer retained")
		}
	}
	a.FanoutCtl = filepath.Join(t.TempDir(), "missing")
	a.dropFanoutViewers(&fenceDrops{}, "fixture")
}

func TestCoverageAPILeaseFenceUnknownClock(t *testing.T) {
	_, st := newFake(t)
	a := &Agent{Client: NewClient(st, "test"), ReplicaDir: t.TempDir()}
	a.mode.Store(1)
	st.Lease = &Lease{Exp: 1}
	os.WriteFile(filepath.Join(a.ReplicaDir, "settings.json"), []byte(`{"data":{"lb_lease_fence":1}}`), 0600)
	if a.refusesNewSessions() {
		t.Fatal("unanchored clock refuses new viewers")
	}
	a.FanoutCtl = coverageAPIUnixHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(`["kept"]`)) }))
	drops := &fenceDrops{done: map[string]bool{"kept": true}}
	a.dropFanoutViewers(drops, "fixture")
	if !drops.done["kept"] {
		t.Fatal("live viewer forgotten")
	}
}
