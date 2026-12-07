package clusteragent

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	cc "github.com/Vateron-Media/XC_VM_Fanout/internal/agent/crypto"
)

func TestCoverageIORefreshReplyAndStore(t *testing.T) {
	f, st := newFake(t)
	c := NewClient(st, "a")
	st.MainURLs = []string{"http://fixture/cluster/v1/"}
	f.answer = func(w http.ResponseWriter, r *http.Request, reqCtx, nonce []byte) {
		if got := f.opened(r, reqCtx); got["eph_pub"] == nil {
			t.Fatal("refresh lacks ephemeral key")
		}
		f.box(w, reqCtx, map[string]any{"token_sealed": "!", "epoch": 2})
	}
	c.HTTP = ioHTTP(f)
	if _, err := c.Refresh(context.Background()); err == nil {
		t.Fatal("bad refresh token accepted")
	}
	epoch := st.Epochs[0]
	st.path = filepath.Join(t.TempDir(), "missing", "state")
	if _, err := c.takeToken(base64.StdEncoding.EncodeToString(epoch.TokenSealed), epoch.Epoch, epoch.EphSk, nil, false, 0); err == nil {
		t.Fatal("token persistence failure ignored")
	}
}

func TestCoverageIOProbeAndMismatchedInstall(t *testing.T) {
	f, st := newFake(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		doc := []byte(`{"healthy":true}`)
		w.Header().Set(cc.HPanelSig, base64.RawURLEncoding.EncodeToString(ed25519.Sign(f.panel, cc.PanelSigInput("hlt", doc))))
		w.Write(doc)
	}))
	defer srv.Close()
	if got, err := Probe(context.Background(), st.PanelSignPub, []string{srv.URL}); err != nil || got != srv.URL {
		t.Fatal(got, err)
	}
	epoch := st.Epochs[0]
	st.PendingEphSk = epoch.EphSk
	st.Epochs = nil
	if err := st.Save(); err != nil {
		t.Fatal(err)
	}
	if err := Install(st.path, InstallData{ServerID: 99, PanelSignPub: st.PanelSignPub, MainURLs: []string{srv.URL}, Epoch: 1, TokenSealed: epoch.TokenSealed}); err == nil {
		t.Fatal("foreign server token installed")
	}
}

func TestCoverageIOSelfHealRemainingErrors(t *testing.T) {
	ctx := context.Background()
	hc := ioResponse(500, bytes.NewReader(nil), 0)
	if _, err := listReleases(ctx, hc, "http://fixture/releases", "stable"); err == nil {
		t.Fatal("HTTP error ignored")
	}
	dir := t.TempDir()
	src := filepath.Join(dir, "binary")
	ioWrite(t, src, "binary")
	if err := installAgentBinary(filepath.Join(dir, "missing", "binary"), src, false); err == nil {
		t.Fatal("rename failure ignored")
	}
}

func TestCoverageIORecorderFailures(t *testing.T) {
	var out bytes.Buffer
	s := newRecordSink(&out)
	if n, err := s.Write([]byte("body")); err != nil || n != 4 || s.status != 200 || out.String() != "body" {
		t.Fatal(n, err, s.status, out.String())
	}
	if err := recorderRun(context.Background(), "sh", "-c", "exit 0"); err != nil {
		t.Fatal(err)
	}
	a := &Agent{Client: NewClient(&State{}, "a")}
	if got := a.captureRecording(nil, recording{Archive: true}, &out); got != 0 {
		t.Fatal(got)
	}
	if _, err := recorderComplete(a, context.Background(), 1, ""); err != ErrNoEpoch {
		t.Fatal(err)
	}
	a.runRecording(context.Background(), recording{})
	oldComplete, oldRun := recorderComplete, recorderRun
	defer func() { recorderComplete, recorderRun = oldComplete, oldRun }()
	recorderComplete = func(*Agent, context.Context, int64, string) (int64, error) { return 0, os.ErrPermission }
	if _, err := a.finalizeRecording(context.Background(), recording{}, ""); err != os.ErrPermission {
		t.Fatal(err)
	}
	recorderComplete = func(*Agent, context.Context, int64, string) (int64, error) { return 7, nil }
	if _, err := a.finalizeRecording(context.Background(), recording{}, ""); err == nil {
		t.Fatal("recording finalized without policy")
	}
	lf := &liveFanout{id: "42", running: true, hasData: true, liveBody: []byte("TS")}
	rg := newLiveRig(t, lf)
	recWithLoopback(t, rg)
	arch, _ := recSetArchivePath(t, rg)
	rg.a.SpoolDir = t.TempDir()
	rg.a.TmpRoot = t.TempDir()
	recorderRun = func(context.Context, string, ...string) error { return nil }
	if _, err := rg.a.finalizeRecording(context.Background(), recording{}, ""); err == nil {
		t.Fatal("missing MP4 accepted")
	}
	now := time.Now().Unix()
	rg.a.runRecording(context.Background(), recording{ID: 1, StreamID: 42, Start: now - 1, End: now + 10})
	if got := spooledRecStates(t, rg.a.SpoolDir); len(got) != 2 || got[1] != 3 {
		t.Fatal(got)
	}
	if err := os.Remove(arch); err != nil {
		t.Fatal(err)
	}
	rg.a.runRecording(context.Background(), recording{ID: 2, StreamID: 42, Start: now - 1, End: now + 10})
	if status, ok := rg.a.localRecordingStatus(2); !ok || status != 3 {
		t.Fatal(status, ok)
	}
}

func TestCoverageIOSnapshotCanceledBackoff(t *testing.T) {
	f, st := newFake(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := NewClient(st, "a")
	st.MainURLs = []string{"http://fixture/cluster/v1/"}
	f.answer = func(w http.ResponseWriter, r *http.Request, reqCtx, nonce []byte) {
		f.refuse(w, 503, nonce, "RATE_LIMITED", map[string]any{"retry_after_ms": 1})
		cancel()
	}
	c.HTTP = ioHTTP(f)
	reg, _, _ := newTestRegistry(t)
	a := &Agent{Client: c, Registry: reg}
	if err := a.SendSnapshot(ctx); err != context.Canceled {
		t.Fatal(err)
	}
}
