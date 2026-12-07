package clusteragent

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cc "github.com/Vateron-Media/XC_VM_Fanout/internal/agent/crypto"
)

func agentProtocolFixture(t *testing.T) *Agent {
	t.Helper()
	oldCall, oldRekey, oldRefresh, oldSleep := agentCall, agentRekey, agentRefresh, agentSleep
	t.Cleanup(func() { agentCall = oldCall; agentRekey = oldRekey; agentRefresh = oldRefresh; agentSleep = oldSleep })
	_, st := newFake(t)
	st.Enrolled = true
	c := NewClient(st, "test")
	noNetwork := &http.Client{Transport: ioRoundTrip(func(*http.Request) (*http.Response, error) { return nil, errors.New("fixture has no network") })}
	c.HTTP, c.LongHTTP, c.P0HTTP, c.BulkHTTP = noNetwork, noNetwork, noNetwork, noNetwork
	a := &Agent{Client: c, Interval: time.Millisecond, Logf: t.Logf}
	agentCall = func(_ *Client, _ context.Context, _ string, _ any, out any, _ bool) error {
		if reply, ok := out.(*Reply); ok {
			*reply = Reply{State: "active", Mode: 1}
		}
		return nil
	}
	return a
}

func agentAwait(t *testing.T, what string, ready func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !ready() {
		if time.Now().After(deadline) {
			t.Fatal("timed out: " + what)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestCoverageAgentEnrolAndPublish(t *testing.T) {
	a := agentProtocolFixture(t)
	if releaseArch("arm") != "armv7" || releaseArch("arm64") != "arm64" {
		t.Fatal("release architecture")
	}
	a.publish(nil)
	a.publish(&Reply{})
	a.apply(nil)
	a.Client.State.Enrolled = false
	var ops []string
	agentCall = func(_ *Client, _ context.Context, op string, _ any, out any, sign bool) error {
		ops = append(ops, op)
		if sign != (op == "enrol_complete") {
			t.Errorf("node signature for %s", op)
		}
		if r, ok := out.(*Reply); ok {
			*r = Reply{State: "active", Cursors: &struct {
				P0 int64 `json:"p0"`
				P1 int64 `json:"p1"`
			}{P0: 4, P1: 8}}
		}
		return nil
	}
	if _, err := a.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if strings.Join(ops, ",") != "enrol_complete,hello" || !a.Client.State.Enrolled || a.cursorP0.Load() != 5 || a.cursorP1.Load() != 9 {
		t.Fatalf("enrolment %+v", ops)
	}
	a.Client.State.Enrolled = false
	a.Client.State.path = filepath.Join(t.TempDir(), "state-directory")
	if err := os.Mkdir(a.Client.State.path, 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Start(context.Background()); err == nil {
		t.Fatal("enrol save failure lost")
	}
	a.Client.State.path = filepath.Join(t.TempDir(), "missing", "state")
	a.apply(&Reply{Policy: &Policy{PolicyVer: 1, Transport: "http", MainURLs: []string{"http://fixture.invalid"}}})
	a.FlowsFile = filepath.Join(t.TempDir(), "flows.json")
	a.ReplicaDir = t.TempDir()
	a.publish(&Reply{State: "active", Mode: 1})
	data, err := os.ReadFile(a.FlowsFile)
	if err != nil || !strings.Contains(string(data), FeatureStreamsSync) {
		t.Fatalf("flows %s %v", data, err)
	}
	a.Client.State.path = filepath.Join(t.TempDir(), "gone", "state")
	a.markReached()
}

func TestCoverageAgentRecoveryWaitsAndStops(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		wait time.Duration
	}{
		{"revoked", &Denial{Reason: "NODE_REVOKED"}, 0},
		{"rate limited", &Denial{Status: 429, Reason: "RATE_LIMITED", RetryAfterMs: 2000}, 2 * time.Second},
		{"licence", &Denial{Reason: "LICENCE_INVALID"}, RekeyPoll},
		{"inactive", &Denial{Reason: "NOT_ACTIVE"}, RekeyPoll},
		{"starting", &Denial{Status: 503, Reason: "STARTING", RetryAfterMs: 1000}, time.Second},
		{"transport", ErrTransport, 5 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := agentProtocolFixture(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			agentRekey = func(*Client, context.Context, map[string]any) (*cc.Token, error) { return nil, tc.err }
			waited := false
			agentSleep = func(_ context.Context, d time.Duration) bool {
				waited = true
				if d < tc.wait*7/10 || d > tc.wait*13/10 {
					t.Errorf("wait %s want near %s", d, tc.wait)
				}
				cancel()
				return false
			}
			err := a.recover(ctx)
			if tc.wait == 0 {
				if !errors.Is(err, ErrStop) || waited {
					t.Fatalf("fatal recovery %v", err)
				}
			} else if !errors.Is(err, context.Canceled) || !waited {
				t.Fatal(err)
			}
		})
	}
}

func TestCoverageAgentStartupFailurePolicy(t *testing.T) {
	for _, mode := range []string{"revoked", "licence-cancel", "busy-cancel", "busy-retry", "transport-cancel", "transport-retry", "rekey-fail", "rekey-ok"} {
		t.Run(mode, func(t *testing.T) {
			a := agentProtocolFixture(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			first := true
			var sleeps int
			agentSleep = func(_ context.Context, d time.Duration) bool {
				sleeps++
				if strings.HasSuffix(mode, "retry") {
					return true
				}
				cancel()
				return false
			}
			agentRekey = func(*Client, context.Context, map[string]any) (*cc.Token, error) {
				if mode == "rekey-ok" {
					return &cc.Token{Epoch: 2}, nil
				}
				return nil, &Denial{Reason: "NODE_REVOKED"}
			}
			agentCall = func(_ *Client, _ context.Context, op string, _ any, out any, _ bool) error {
				if first {
					first = false
					switch mode {
					case "revoked":
						return &Denial{Reason: "NODE_REVOKED"}
					case "licence-cancel":
						return &Denial{Reason: "LICENCE_INVALID"}
					case "busy-cancel", "busy-retry":
						return &Denial{Status: 503, Reason: "STARTING"}
					case "transport-cancel", "transport-retry":
						return ErrTransport
					case "rekey-fail", "rekey-ok":
						return ErrNoEpoch
					}
				}
				if op == "heartbeat" {
					cancel()
					return context.Canceled
				}
				if r, ok := out.(*Reply); ok {
					*r = Reply{State: "active"}
				}
				return nil
			}
			err := a.Run(ctx)
			if mode == "revoked" || mode == "rekey-fail" {
				if !errors.Is(err, ErrStop) {
					t.Fatal(err)
				}
			} else if !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			if strings.Contains(mode, "busy") || strings.Contains(mode, "transport") {
				if sleeps != 1 {
					t.Fatalf("sleeps %d", sleeps)
				}
			}
		})
	}
}

func TestCoverageAgentHeartbeatFailurePolicy(t *testing.T) {
	for _, mode := range []string{"revoked", "licence", "busy", "rekey-fail", "rekey-ok", "stop", "policy", "quarantine", "ack-shutdown"} {
		t.Run(mode, func(t *testing.T) {
			a := agentProtocolFixture(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var beats atomic.Int32
			agentSleep = func(context.Context, time.Duration) bool { cancel(); return false }
			agentRekey = func(*Client, context.Context, map[string]any) (*cc.Token, error) {
				if mode == "rekey-ok" {
					return &cc.Token{Epoch: 2}, nil
				}
				return nil, &Denial{Reason: "NODE_REVOKED"}
			}
			agentCall = func(_ *Client, _ context.Context, op string, _ any, out any, _ bool) error {
				if r, ok := out.(*Reply); ok {
					*r = Reply{State: "active"}
				}
				if op != "heartbeat" {
					return nil
				}
				if beats.Add(1) > 1 {
					cancel()
					return context.Canceled
				}
				switch mode {
				case "revoked":
					return &Denial{Reason: "NODE_REVOKED"}
				case "licence":
					return &Denial{Reason: "LICENCE_INVALID"}
				case "busy":
					return &Denial{Status: 503, Reason: "STARTING"}
				case "rekey-fail", "rekey-ok":
					return ErrNoEpoch
				case "stop":
					a.stop(&Denial{Reason: "NODE_REVOKED"})
				case "policy":
					out.(*Reply).PolicyVer = 2
				case "quarantine":
					out.(*Reply).State = "quarantined"
				case "ack-shutdown":
					a.Client.State.mu.Lock()
					a.Client.State.SealedCmds = []SealedCmd{{CmdID: "held", Acked: false}}
					a.Client.State.mu.Unlock()
					a.bgMu.Lock()
					a.bgClosed = true
					a.bgMu.Unlock()
				}
				return nil
			}
			if mode == "policy" {
				a.Interval = 2 * time.Millisecond
			}
			err := a.Run(ctx)
			if mode == "revoked" || mode == "rekey-fail" || mode == "stop" {
				if !errors.Is(err, ErrStop) {
					t.Fatal(err)
				}
			} else if !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			agentAwait(t, "background hello stopped", func() bool { return !a.helloing.Load() })
			if mode == "ack-shutdown" && a.acking.Load() {
				t.Fatal("ack stayed claimed on shutdown")
			}
		})
	}
}

func TestCoverageAgentRefreshAndHelloWorkers(t *testing.T) {
	a := agentProtocolFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	agentRefresh = func(*Client, context.Context) (*cc.Token, error) { return nil, &Denial{Reason: "NODE_REVOKED"} }
	a.stopCh = make(chan error, 1)
	if err := a.refresh(ctx); !fatal(err) {
		t.Fatal(err)
	}
	if !fatal(<-a.stopCh) {
		t.Fatal("fatal refresh not delivered")
	}
	a.stop(errors.New("one"))
	a.stop(errors.New("queue full"))
	<-a.stopCh
	a.stopCh = nil
	a.stop(errors.New("not running"))
	agentRefresh = func(*Client, context.Context) (*cc.Token, error) { return &cc.Token{}, nil }
	if ok, msg := a.rotateNow(ctx); !ok || !strings.Contains(string(msg), "rotated to epoch 1") {
		t.Fatalf("rotate %v %s", ok, msg)
	}
	a.refreshFails.Store(3)
	if err := a.refresh(ctx); err != nil || a.refreshFails.Load() != 0 || a.refreshNotBefore.Load() != 0 {
		t.Fatal(err)
	}
	a.bgClosed = true
	if a.goBg(func() { t.Error("worker after shutdown") }) {
		t.Fatal("worker accepted after shutdown")
	}
	a.bgClosed = false
	for _, mode := range []string{"fatal", "busy", "transport"} {
		a.stopCh = make(chan error, 1)
		agentCall = func(*Client, context.Context, string, any, any, bool) error {
			switch mode {
			case "fatal":
				return &Denial{Reason: "NODE_REVOKED"}
			case "busy":
				return &Denial{Status: 503, Reason: "STARTING"}
			default:
				return ErrTransport
			}
		}
		agentSleep = func(context.Context, time.Duration) bool { return false }
		a.helloLater(ctx, "fixture")
		agentAwait(t, "hello exits", func() bool { return !a.helloing.Load() })
		if mode == "fatal" {
			select {
			case <-a.stopCh:
			default:
				t.Fatal("fatal hello not delivered")
			}
		}
	}
	if jitter(0) != 0 || jitter(-1) != -1 {
		t.Fatal("jitter non-positive duration")
	}
}

func TestCoverageAgentRegistryTick(t *testing.T) {
	a := agentProtocolFixture(t)
	r, _, now := newTestRegistry(t)
	a.Registry = r
	a.flows.Store(FlowConnections)
	if err := r.Put("idle", rec(1, "1.2.3.4", 100, 100)); err != nil {
		t.Fatal(err)
	}
	*now = now.Add(HLSReapAfter + time.Second)
	a.registryTick(5)
	if fmt.Sprint(r.Get("idle")["hls_end"]) != "1" {
		t.Fatal("idle viewer not reaped")
	}
	r.snap = filepath.Join(t.TempDir(), "snapshot-directory")
	if err := os.Mkdir(r.snap, 0700); err != nil {
		t.Fatal(err)
	}
	r.dirty = true
	a.registryTick(1)
}

func TestCoverageAgentWorkerWiring(t *testing.T) {
	a := agentProtocolFixture(t)
	root := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a.Exec = func(context.Context, *Command, WireCommand) (bool, []byte) { return true, nil }
	a.ArtefactDir = filepath.Join(root, "artefacts")
	a.SpoolDir = filepath.Join(root, "spool")
	a.NodeHome = root
	a.TmpRoot = filepath.Join(root, "tmp")
	a.SelfHealRepo = "fixture/repo"
	a.FfmpegRepo = "fixture/repo"
	a.CertbotWebroot = root
	a.SocketPath = filepath.Join(root, "absent", "agent.sock")
	a.RelayAddr = "bad address"
	a.RelayKeyDir = filepath.Join(root, "relay")
	a.FanoutCtl = "http://fixture.invalid"
	a.ReplicaDir = filepath.Join(root, "replica")
	oldDefault := http.DefaultClient
	oldOSRelease := ffmpegReadOSRelease
	ffmpegReadOSRelease = func(string) ([]byte, error) { return []byte("ID=debian\nVERSION_ID=12\n"), nil }
	ffmpegRequested := make(chan struct{})
	var ffmpegRequestOnce sync.Once
	http.DefaultClient = &http.Client{Transport: ioRoundTrip(func(r *http.Request) (*http.Response, error) {
		ffmpegRequestOnce.Do(func() { close(ffmpegRequested) })
		return nil, errors.New("fixture has no network")
	})}
	t.Cleanup(func() { http.DefaultClient = oldDefault; ffmpegReadOSRelease = oldOSRelease })
	var marker func(map[string]any) error
	var once sync.Once
	agentCall = func(_ *Client, _ context.Context, op string, _ any, out any, _ bool) error {
		if op == "hello" {
			a.Client.OnDenial(&Denial{Reason: "HTTPS_REQUIRED"})
			if !a.httpsFailing.Load() {
				t.Error("HTTPS refusal ignored")
			}
			a.Client.OnDenial(&Denial{Reason: "LICENCE_INVALID", CommandsSealed: "malformed"})
		}
		if r, ok := out.(*Reply); ok {
			*r = Reply{State: "active"}
		}
		if op == "heartbeat" {
			once.Do(func() { marker = a.Registry.RetirementMarker })
			select {
			case <-ffmpegRequested:
			case <-time.After(5 * time.Second):
				t.Error("FFmpeg refresh did not start")
			}
			cancel()
		}
		return nil
	}
	if err := a.Run(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if marker == nil || a.Registry.Admit == nil || a.Registry.P2 == nil {
		t.Fatal("registry callbacks not wired")
	}
	if err := a.Registry.Put("spooled", rec(1, "1.2.3.4", 100, 100)); err != nil {
		t.Fatal(err)
	}
	if err := marker(map[string]any{"uuid": "../bad"}); err == nil {
		t.Fatal("bad marker UUID accepted")
	}
	if err := marker(map[string]any{"uuid": "absent", "stream_id": 12}); err != nil {
		t.Fatal(err)
	}
	for _, relative := range []string{"tmp/cons/direct", "tmp/cons/12/nested"} {
		path := filepath.Join(root, relative)
		if err := os.MkdirAll(filepath.Join(path, "child"), 0700); err != nil {
			t.Fatal(err)
		}
		id := "direct"
		sid := 0
		if strings.Contains(relative, "12") {
			id = "nested"
			sid = 12
		}
		if err := marker(map[string]any{"uuid": id, "stream_id": sid}); err == nil {
			t.Fatal("marker remove error ignored")
		}
	}
}
