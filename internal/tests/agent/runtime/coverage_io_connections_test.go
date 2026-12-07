package clusteragent

import (
	"context"
	"crypto/cipher"
	"encoding/base64"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	cc "github.com/Vateron-Media/XC_VM_Fanout/internal/agent/crypto"
)

func TestCoverageIOOpenFileDescriptorErrors(t *testing.T) {
	old := openXfile
	defer func() { openXfile = old }()
	path := filepath.Join(t.TempDir(), "file.ts")
	ioWrite(t, path, "content")
	openXfile = func(path string, flags int, perm os.FileMode) (*os.File, error) {
		f, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		f.Close()
		return f, nil
	}
	if _, _, err := openChunk(path, 0, 1); err == nil {
		t.Fatal("closed descriptor stat accepted")
	}
	openXfile = func(path string, flags int, perm os.FileMode) (*os.File, error) {
		return os.OpenFile(path, os.O_WRONLY, perm)
	}
	if _, _, err := openChunk(path, 0, 1); err == nil {
		t.Fatal("descriptor read failure accepted")
	}
}

func TestCoverageIOXfileFailureResponses(t *testing.T) {
	rg := newOwnerRig(t)
	path, _ := rg.writeContent(t, "movie.ts", 16)
	wire, _ := rg.ticketFor(path)
	req := func(q string) *http.Request { return rg.req(t, wire, "o=0&n=16"+q, freshNonce(t)) }
	if err := os.Chmod(path, 0); err != nil {
		t.Fatal(err)
	}
	if got := rg.do(req("")); got.Code != 404 {
		t.Fatal(got.Code)
	}
	if err := os.Chmod(path, 0600); err != nil {
		t.Fatal(err)
	}
	seed := rg.a.Client.State.NodeSignSeed
	rg.a.Client.State.NodeSignSeed = nil
	if got := rg.do(req("")); got.Code != 503 {
		t.Fatal(got.Code)
	}
	rg.a.Client.State.NodeSignSeed = seed
	if got := rg.do(req("&rk=invalid")); got.Code != 404 {
		t.Fatal(got.Code)
	}
	key := make([]byte, 32)
	sealed, err := cc.Seal(rg.boxPub, relaySealPurpose, fileSealContext(3, xfileTid), key)
	if err != nil {
		t.Fatal(err)
	}
	old := relayNewGCM
	defer func() { relayNewGCM = old }()
	relayNewGCM = func(cipher.Block) (cipher.AEAD, error) { return nil, os.ErrPermission }
	if got := rg.do(req("&rk=" + base64.RawURLEncoding.EncodeToString(sealed))); got.Code != 503 {
		t.Fatal(got.Code, got.Body.String())
	}
}

func TestCoverageIOTouchRegistryEdges(t *testing.T) {
	r, s, now := newTestRegistry(t)
	r.pending = map[string]int64{"same": 1, "a": 2, "b": 3}
	r.lastAny = map[string]int64{"same": 1}
	r.p2At = map[string]time.Time{"a": now.Add(-3 * TouchP2Every), "b": now.Add(-2 * TouchP2Every)}
	due := r.dueTouches(10)
	if len(due) != 2 || due[0].uuid != "a" {
		t.Fatal(due)
	}
	if _, ok := r.pending["same"]; ok {
		t.Fatal("already sent value retained")
	}
	r.touchesSent([]touch{{uuid: "missing", value: 1}})
	if n, err := r.touchesToP0(); n != 0 || err != nil {
		t.Fatal(n, err)
	}
	if err := r.Put("a", rec(1, "ip", 1, 1)); err != nil {
		t.Fatal(err)
	}
	r.lastP0["a"] = 0
	s.fail = true
	if _, err := r.touchesToP0(); err == nil {
		t.Fatal("P0 failure ignored")
	}
	a := &Agent{Registry: r, Logf: t.Logf}
	a.flows.Store(FlowConnections)
	a.p2Touch.Store(true)
	a.setP2(false)
	a.Registry = nil
	a.p2Touch.Store(true)
	a.setP2(false)
}

func TestCoverageIORTMPStoreFailures(t *testing.T) {
	a := &Agent{}
	if a.openRtmpRecord(context.Background(), nil, rtmpAuthReply{}, 1) {
		t.Fatal("record without registry")
	}
	a.closeRtmpRecord("")
	if got, err := a.rtmpAdmissionHeader(rtmpAuthReply{User: rtmpUser{MaxConnections: 1}}, nil, 1); got != "" || err != nil {
		t.Fatal(got)
	}
	_, st := newFake(t)
	a.Client = NewClient(st, "a")
	r, s, _ := newTestRegistry(t)
	s.fail = true
	a.Registry = r
	a.Logf = t.Logf
	n := &rtmpNotify{Addr: "203.0.113.1", ClientID: "42", Call: "play", Name: "100"}
	if a.openRtmpRecord(context.Background(), n, rtmpAuthReply{OK: true, User: rtmpUser{ID: 1}}, 100) {
		t.Fatal("failed registry write admitted")
	}
}

func TestCoverageIOSnapshotAndRebuildNoops(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	a := &Agent{}
	if err := a.SendSnapshot(ctx); err != nil {
		t.Fatal(err)
	}
	a.RebuildRegistry(ctx)
	a.flows.Store(FlowConnections)
	a.RebuildRegistry(ctx)
	r, _, _ := newTestRegistry(t)
	a.Registry = r
	a.snapshotting.Store(true)
	if err := a.SendSnapshot(ctx); err != nil {
		t.Fatal(err)
	}
	oldProc := ProcDir
	ProcDir = t.TempDir()
	defer func() { ProcDir = oldProc }()
	if err := os.MkdirAll(filepath.Join(ProcDir, "1"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(ProcDir, "42", "comm"), 0700); err != nil {
		t.Fatal(err)
	}
	if alive, ok := workerAlive(42); !alive || ok {
		t.Fatal(alive, ok)
	}
	oldTries := RebuildTries
	RebuildTries = 0
	defer func() { RebuildTries = oldTries }()
	a.FanoutCtl = filepath.Join(t.TempDir(), "none")
	a.Logf = t.Logf
	a.RebuildRegistry(context.Background())
	RebuildTries = 1
	a.RebuildRegistry(ctx)
}

func TestCoverageIONodeRootOutcome(t *testing.T) {
	oldRun, oldDelay := nodeRootRun, nodeRootStopDelay
	defer func() { nodeRootRun, nodeRootStopDelay = oldRun, oldDelay }()
	nodeRootRun = func(context.Context, string, ...string) error { return nil }
	nodeRootStopDelay = 0
	a := &Agent{NodeHome: t.TempDir()}
	if ok, _ := a.execNodeRootCmd(context.Background(), &Command{Action: "reload_nginx"}); !ok {
		t.Fatal("successful command failed")
	}
	nodeRootRun = func(context.Context, string, ...string) error { return fmt.Errorf("reboot rejected") }
	done := make(chan struct{})
	a.Logf = func(string, ...any) { close(done) }
	if ok, _ := a.execNodeRootCmd(context.Background(), &Command{Action: "reboot"}); !ok {
		t.Fatal("command not issued")
	}
	<-done
}

func TestCoverageIOXfileInvalidOwnerDigest(t *testing.T) {
	rg := newOwnerRig(t)
	path, _ := rg.writeContent(t, "movie.ts", 16)
	rg.a.Client.State.ServerID = 0
	ref := cc.FileRef(0, path)
	sealed, err := cc.Seal(rg.boxPub, "file", ref, []byte(path))
	if err != nil {
		t.Fatal(err)
	}
	wire := rg.mint(map[string]any{"fetcher_sid": 7, "fetcher_gen": 1, "owner_sid": 0, "ref": ref, "file": "n." + base64.RawURLEncoding.EncodeToString(sealed)})
	if got := rg.do(rg.req(t, wire, "o=0&n=16", freshNonce(t))); got.Code != 503 || got.Header().Get("X-XCVM-File-Digest") != "" {
		t.Fatal(got.Code, got.Body.String())
	}
}
