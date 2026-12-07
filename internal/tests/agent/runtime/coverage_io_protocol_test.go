package clusteragent

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	cc "github.com/Vateron-Media/XC_VM_Fanout/internal/agent/crypto"
)

type ioRoundTrip func(*http.Request) (*http.Response, error)

func (f ioRoundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type ioBadReader struct{}

func (ioBadReader) Read([]byte) (int, error) { return 0, os.ErrPermission }

func ioHTTP(h http.Handler) *http.Client {
	return &http.Client{Transport: ioRoundTrip(func(r *http.Request) (*http.Response, error) {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w.Result(), nil
	})}
}

func TestCoverageIOEntropyFailures(t *testing.T) {
	oldRandom, oldKey := randomBytes, newEphemeralKey
	t.Cleanup(func() { randomBytes, newEphemeralKey = oldRandom, oldKey })
	want := errors.New("entropy unavailable")
	randomBytes = func([]byte) (int, error) { return 0, want }
	if _, err := randomID(); err != want {
		t.Fatal(err)
	}
	uuid := "0f8fad5b-d9cb-469f-a165-70867728950e"
	if _, err := Keygen(filepath.Join(t.TempDir(), "state"), uuid); err != want {
		t.Fatal(err)
	}
	if _, err := newRequest("a", uuid, "op", octet, 1, func() int64 { return 1 }); err != want {
		t.Fatal(err)
	}
	_, st := newFake(t)
	c := NewClient(st, "a")
	s, _ := c.current()
	if err := c.callOnce(context.Background(), nil, s, "heartbeat", nil, nil, false); err != want {
		t.Fatal(err)
	}
	randomBytes = oldRandom
	for _, failAt := range []int{1, 2} {
		calls := 0
		newEphemeralKey = func() ([]byte, []byte, error) {
			calls++
			if calls == failAt {
				return nil, nil, want
			}
			return oldKey()
		}
		if _, err := Keygen(filepath.Join(t.TempDir(), "state"), uuid); err != want {
			t.Fatal(err)
		}
	}
	newEphemeralKey = oldKey
	calls := 0
	randomBytes = func(b []byte) (int, error) {
		calls++
		if calls == 2 {
			return 0, want
		}
		return oldRandom(b)
	}
	if _, err := Keygen(filepath.Join(t.TempDir(), "state"), uuid); err != want {
		t.Fatal(err)
	}
	randomBytes = oldRandom
	badPath := filepath.Join(t.TempDir(), "state")
	if err := os.Mkdir(badPath, 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := Keygen(badPath, uuid); err == nil {
		t.Fatal("state persistence failure ignored")
	}
	newEphemeralKey = func() ([]byte, []byte, error) { return nil, nil, want }
	if _, err := c.Refresh(context.Background()); err != want {
		t.Fatal(err)
	}
}

func TestCoverageIOClientFailures(t *testing.T) {
	ctx := context.Background()
	c := NewClient(&State{}, "a")
	if err := c.CallP0(ctx, nil, nil); err != ErrNoEpoch {
		t.Fatal(err)
	}
	if _, err := c.Refresh(ctx); err != ErrNoEpoch {
		t.Fatal(err)
	}
	if err := c.saveClock(); err != nil {
		t.Fatal(err)
	}
	if err := c.openEpoch(Epoch{}); err == nil {
		t.Fatal("bad epoch accepted")
	}
	c.failed = map[string]time.Time{"z": time.Now(), "a": time.Now()}
	if out := c.Unreachable(); len(out) != 2 || out[0]["url"] != "a" {
		t.Fatal(out)
	}
	_, st := newFake(t)
	c = NewClient(st, "a")
	s, _ := c.current()
	if err := c.callVia(ctx, c.HTTP, s, "heartbeat", make(chan int), nil, false); err == nil {
		t.Fatal("unmarshalable request accepted")
	}
	if err := c.callOnce(ctx, nil, s, "bad?query", nil, nil, false); err == nil {
		t.Fatal("query in op accepted")
	}
	s.keys.EncUp = nil
	if err := c.callOnce(ctx, nil, s, "heartbeat", nil, nil, false); err == nil {
		t.Fatal("invalid boxing key accepted")
	}
	if _, err := c.Health(ctx, ":bad"); err == nil {
		t.Fatal("bad health URL accepted")
	}
	f, st := newFake(t)
	c = NewClient(st, "a")
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := []byte("{")
		w.Header().Set(cc.HPanelSig, base64.RawURLEncoding.EncodeToString(ed25519.Sign(f.panel, cc.PanelSigInput("hlt", body))))
		w.Write(body)
	})
	c.HTTP = ioHTTP(h)
	if _, err := c.Health(ctx, "http://main"); err == nil {
		t.Fatal("signed malformed health accepted")
	}
	st.path = filepath.Join(t.TempDir(), "missing", "state")
	if _, err := c.Refresh(ctx); err == nil {
		t.Fatal("unsaved pending key used")
	}
}

func TestCoverageIOWireFailures(t *testing.T) {
	ctx := context.Background()
	hc := &http.Client{}
	if _, _, _, err := postWith(ctx, hc, ":bad", nil, nil); err == nil {
		t.Fatal("bad POST URL accepted")
	}
	if _, _, _, err := getSigned(ctx, hc, ":bad"); err == nil {
		t.Fatal("bad GET URL accepted")
	}
	hc = &http.Client{Transport: ioRoundTrip(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(ioBadReader{})}, nil
	})}
	if _, _, _, err := getSigned(ctx, hc, "http://main"); !errors.Is(err, os.ErrPermission) {
		t.Fatal(err)
	}
	if _, err := newRequest("a", "n", "bad?query", octet, 1, func() int64 { return 1 }); err == nil {
		t.Fatal("invalid operation context accepted")
	}
	ctx, cancel := context.WithCancel(ctx)
	cancel()
	d := &Denial{Status: 401, Reason: "REPLAY", RetryAfterMs: 1}
	if err := withReplay(ctx, nil, func() error { return d }); err != d {
		t.Fatal(err)
	}
	if wait, ok := busyWait(&Denial{Status: 503, Reason: "RATE_LIMITED"}); !ok || wait <= 0 {
		t.Fatal(wait, ok)
	}
}

func TestCoverageIOFileTrustEdges(t *testing.T) {
	a := &Agent{ReplicaDir: t.TempDir(), Client: NewClient(&State{}, "a")}
	ioWrite(t, filepath.Join(a.ReplicaDir, "settings.json"), `{"data":{"lb_scan_roots":["/mnt/data",4,"/media/files"]}}`)
	if got := a.allowedRoots(); len(got) != 3 || got[0] != "/mnt/data" || got[1] != "/media/files" {
		t.Fatal(got)
	}
	for _, blob := range []string{"n.!", "n." + base64.RawURLEncoding.EncodeToString([]byte("invalid"))} {
		if _, ok := a.resolveFilePath(blob, "ref"); ok {
			t.Fatal("bad sealed file accepted")
		}
	}
	path := filepath.Join(a.ReplicaDir, "servers.json")
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := a.fetcherRoutes(); err == nil {
		t.Fatal("directory routes accepted")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	ioWrite(t, path, "{")
	if _, err := a.fetcherRoutes(); err == nil {
		t.Fatal("malformed routes accepted")
	}
	rr := httptest.NewRecorder()
	a.serveFileDigest(rr, httptest.NewRequest("POST", "/digest", strings.NewReader(`{"tid":"id","owner_sid":1,"size":0,"sha256":"`+strings.Repeat("a", 64)+`"}`)))
	if rr.Code != 503 {
		t.Fatal(rr.Code, rr.Body.String())
	}
	if got := a.TelemetryWithFanout(func() map[string]any { return nil })(); got["local"] == nil {
		t.Fatal(got)
	}
}

func TestCoverageIOX25519PolicyErrors(t *testing.T) {
	old := x25519Public
	defer func() { x25519Public = old }()
	want := errors.New("X25519 unavailable under crypto policy")
	uuid := "0f8fad5b-d9cb-469f-a165-70867728950e"
	path := filepath.Join(t.TempDir(), "state")
	if _, err := Keygen(path, uuid); err != nil {
		t.Fatal(err)
	}
	for _, failAt := range []int{1, 2} {
		calls := 0
		x25519Public = func(sk []byte) ([]byte, error) {
			calls++
			if calls == failAt {
				return nil, want
			}
			return old(sk)
		}
		if _, err := Keygen(path, uuid); err != want {
			t.Fatal(err)
		}
	}
	x25519Public = func([]byte) ([]byte, error) { return nil, want }
	_, st := newFake(t)
	c := NewClient(st, "a")
	if _, err := c.Refresh(context.Background()); err != want {
		t.Fatal(err)
	}
}
