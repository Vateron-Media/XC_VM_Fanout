package clusteragent

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	cc "github.com/Vateron-Media/XC_VM_Fanout/internal/agent/crypto"
)

func TestCoverageAgentHTTPSAndFanoutFeatures(t *testing.T) {
	a := agentProtocolFixture(t)
	a.Client.httpsAnswered.Store(true)
	if !strings.Contains(strings.Join(a.features(), ","), FeatureHTTPS) {
		t.Fatal("answered HTTPS not advertised")
	}
	a.FlowsFile = filepath.Join(t.TempDir(), "flows.json")
	a.Registry, _, _ = newTestRegistry(t)
	a.fanoutLive.Store(true)
	a.publish(&Reply{State: "active"})
	data, err := os.ReadFile(a.FlowsFile)
	if err != nil || !strings.Contains(string(data), "fanout_events") || !strings.Contains(string(data), "hls_reaper") {
		t.Fatalf("fanout features %s %v", data, err)
	}
}

func TestCoverageAgentRegistryStartupAndPeriodicSave(t *testing.T) {
	a := agentProtocolFixture(t)
	r, _, _ := newTestRegistry(t)
	a.Registry = r
	r.conns["legacy"] = map[string]any{"uuid": "legacy", "container": "ts", "pid": os.Getpid()}
	r.emit = func([]map[string]any) error { return errors.New("spool full") }
	r.snap = filepath.Join(t.TempDir(), "unwritable-snapshot")
	if err := os.Mkdir(r.snap, 0700); err != nil {
		t.Fatal(err)
	}
	r.dirty = true
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var startup, ticked atomic.Bool
	a.Logf = func(format string, args ...any) {
		if strings.Contains(format, "retirement tokens:") {
			startup.Store(true)
		}
		if strings.Contains(format, "saving the connection registry:") {
			ticked.Store(true)
			cancel()
		}
	}
	if err := a.Run(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if !startup.Load() || !ticked.Load() {
		t.Fatal("registry save failures not reported")
	}
}

func TestCoverageAgentIntervalAndAckWorkers(t *testing.T) {
	a := agentProtocolFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	a.Client.State.SealedCmds = []SealedCmd{{CmdID: "held", Acked: false}}
	var beats atomic.Int32
	agentCall = func(_ *Client, _ context.Context, op string, _ any, out any, _ bool) error {
		if r, ok := out.(*Reply); ok {
			*r = Reply{State: "active"}
		}
		if op == "hello" {
			a.Interval = 2 * time.Millisecond
		}
		if op == "heartbeat" {
			out.(*Reply).WantConnSnapshot = true
			if beats.Add(1) >= 2 {
				cancel()
			}
		}
		return nil
	}
	if err := a.Run(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if a.acking.Load() {
		t.Fatal("ack worker was not joined")
	}
}

func TestCoverageAgentSnapshotBusyIsReported(t *testing.T) {
	m, c := newReplayMain(t)
	m.queue("conn_snapshot", 1, http.StatusServiceUnavailable, "RATE_LIMITED", laneBusy("bulk", 1000, "conn_snapshot"))
	old := SnapshotBusyRetries
	SnapshotBusyRetries = 0
	t.Cleanup(func() { SnapshotBusyRetries = old })
	r, _, _ := newTestRegistry(t)
	logged := false
	a := &Agent{Client: c, Registry: r, Logf: func(format string, args ...any) {
		if strings.Contains(format, "MAIN stayed busy") {
			logged = true
		}
	}}
	a.snapshot(context.Background())
	if !logged || m.count("conn_snapshot") != 1 {
		t.Fatal("busy snapshot not reported")
	}
	m.queue("conn_snapshot", 1, http.StatusConflict, "SNAP_GAP", nil)
	logged = false
	a.Logf = func(format string, args ...any) {
		if format == "cluster: connection snapshot: %v" {
			logged = true
		}
	}
	a.snapshot(context.Background())
	if !logged {
		t.Fatal("failed snapshot not reported")
	}
}

func TestCoverageAgentRotationWaitCancellation(t *testing.T) {
	a := agentProtocolFixture(t)
	agentRefresh = func(*Client, context.Context) (*cc.Token, error) { return &cc.Token{}, nil }
	a.refreshing.Store(true)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if ok, msg := a.rotateNow(ctx); ok || !strings.Contains(string(msg), "context canceled") {
		t.Fatalf("cancel %v %s", ok, msg)
	}
	done := make(chan struct{})
	go func() { defer close(done); time.Sleep(120 * time.Millisecond); a.refreshing.Store(false) }()
	if ok, msg := a.rotateNow(context.Background()); !ok {
		t.Fatalf("rotation did not resume: %s", msg)
	}
	<-done
}
