package clusteragent

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestCoverageAPIMainRoleFailures(t *testing.T) {
	if _, err := NewMainAgent(filepath.Join(t.TempDir(), "missing"), "", nil); err == nil {
		t.Fatal("missing MAIN identity loaded")
	}
	a := &Agent{MainIdentityPath: filepath.Join(coverageAPIBlockedPath(t), "main.json"), Logf: t.Logf}
	last := "unchanged"
	at := time.Now()
	a.writeMainDigestN1(&last, &at, at)
	if last != "unchanged" {
		t.Fatal("failed MAIN report cached")
	}
	_, st := newFake(t)
	dir := t.TempDir()
	a = &Agent{Client: NewClient(st, "test"), MainIdentityPath: filepath.Join(dir, "main.json"), RelayKeyDir: dir, RelayAddr: "fixture"}
	id := MainIdentity{V: 1, ServerID: st.ServerID, NodeUUID: st.NodeUUID, Gen: 1, PanelSignPub: st.PanelSignPub, Dataplane: true}
	b, _ := json.Marshal(id)
	if err := os.WriteFile(a.MainIdentityPath, b, 0600); err != nil {
		t.Fatal(err)
	}
	a.Logf = func(format string, args ...any) {
		if strings.Contains(format, "data plane") {
			os.Remove(a.MainIdentityPath)
		}
	}
	oldListen, oldEvery, oldRetry := relayListen, MainIdentityEvery, RelayBindRetryMin
	defer func() { relayListen, MainIdentityEvery, RelayBindRetryMin = oldListen, oldEvery, oldRetry }()
	relayListen = func(string, string) (net.Listener, error) { return &coverageAPIFailedListener{}, nil }
	MainIdentityEvery = time.Nanosecond
	RelayBindRetryMin = time.Hour
	if err := a.RunMain(context.Background()); err == nil || !strings.Contains(err.Error(), "identity is gone") {
		t.Fatal("MAIN identity loss ignored", err)
	}
	if _, err := os.Stat(filepath.Join(dir, MainDigestN1File)); err != nil {
		t.Fatal("MAIN report not written", err)
	}
	if _, err := os.Stat(filepath.Join(dir, RelayKeyFile)); !os.IsNotExist(err) {
		t.Fatal("MAIN proxy key survived identity loss", err)
	}
}

func TestCoverageAPIMainRoleCanceled(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state")
	st := NewState(path)
	if err := st.Save(); err != nil {
		t.Fatal(err)
	}
	if _, err := NewMainAgent(path, "", nil); err == nil {
		t.Fatal("incomplete MAIN signing identity accepted")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	a := &Agent{MainIdentityPath: filepath.Join(t.TempDir(), "main"), RelayKeyDir: t.TempDir(), RelayAddr: "fixture"}
	if err := a.RunMain(ctx); err != nil {
		t.Fatal("ordinary cancellation failed", err)
	}
}
