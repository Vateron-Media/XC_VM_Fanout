package clusteragent

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	cc "github.com/Vateron-Media/XC_VM_Fanout/internal/agent/crypto"
)

func TestCoverageAPIRelayListenerFailures(t *testing.T) {
	oldRandom, oldListen, oldMin := relayRandom, relayListen, RelayBindRetryMin
	defer func() { relayRandom, relayListen, RelayBindRetryMin = oldRandom, oldListen, oldMin }()
	sentinel := errors.New("entropy failure")
	relayRandom = func([]byte) (int, error) { return 0, sentinel }
	if _, err := LoadRelayKey(t.TempDir()); !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
	relayRandom = oldRandom
	if _, err := LoadRelayKey(coverageAPIBlockedPath(t)); err == nil {
		t.Fatal("unpersisted relay identity accepted")
	}
	dir := t.TempDir()
	os.Mkdir(filepath.Join(dir, RelayKeyStore), 0700)
	os.WriteFile(filepath.Join(dir, RelayKeyStore, "child"), nil, 0600)
	os.WriteFile(filepath.Join(dir, RelayKeyFile), []byte(strings.Repeat("a", 22)), 0600)
	if _, err := LoadRelayKey(dir); err == nil {
		t.Fatal("unpersisted legacy key accepted")
	}
	if validKey("abc!") {
		t.Fatal("invalid key accepted")
	}
	a := &Agent{Logf: t.Logf}
	if a.NewRelayProxy("key").client.CheckRedirect(nil, nil) != http.ErrUseLastResponse {
		t.Fatal("relay follows credential-bearing redirects")
	}
	if err := a.ServeRelayProxy(context.Background(), "127.0.0.1:0", coverageAPIBlockedPath(t)); err == nil {
		t.Fatal("bad relay state accepted")
	}
	RelayBindRetryMin = 0
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	calls := 0
	l := &coverageAPIFailedListener{}
	relayListen = func(string, string) (net.Listener, error) {
		calls++
		switch calls {
		case 1:
			return nil, os.ErrPermission
		case 2:
			return l, nil
		default:
			cancel()
			return nil, os.ErrPermission
		}
	}
	if err := a.ServeRelayProxy(ctx, "fixture", t.TempDir()); err != nil || calls != 3 || !l.closed.Load() {
		t.Fatal("listener recovery failed", err, calls, l.closed.Load())
	}
	dir = t.TempDir()
	if _, err := LoadRelayKey(dir); err != nil {
		t.Fatal(err)
	}
	os.Mkdir(filepath.Join(dir, RelayKeyFile), 0700)
	os.WriteFile(filepath.Join(dir, RelayKeyFile, "child"), nil, 0600)
	l = &coverageAPIFailedListener{}
	relayListen = func(string, string) (net.Listener, error) { return l, nil }
	if err := a.ServeRelayProxy(context.Background(), "fixture", dir); err == nil || !l.closed.Load() {
		t.Fatal("publication failure leaked listener", err)
	}
}

func TestCoverageAPIRelayRouteFailures(t *testing.T) {
	fx := newRelayFixture(t)
	for _, path := range []string{"/unknown/k0123456789abcdefghijklm/77.ts", "/relay/k0123456789abcdefghijklm/077.ts", "/relay/k0123456789abcdefghijklm/a.ts", "/xfile/k0123456789abcdefghijklm/bad"} {
		if res := fx.get(path); res.StatusCode != 404 {
			t.Fatal(path, res.StatusCode)
		}
	}
	w := httptest.NewRecorder()
	fx.proxy.ServeHTTP(w, httptest.NewRequest("POST", "/relay/k0123456789abcdefghijklm/77.ts", nil))
	if w.Code != 405 {
		t.Fatal("relay accepted POST")
	}
	wire := fx.ticket("rly", "relay-ticket", map[string]any{"child_sid": 3, "child_gen": 1, "parent_sid": 1, "stream_id": 77})
	fx.a.tickets().setStreams(map[int64]streamTickets{77: {Relay: wire}})
	if res := fx.get("/relay/k0123456789abcdefghijklm/77.ts"); res.StatusCode != 502 {
		t.Fatal("missing parent accepted")
	}
	fx.routes.byID[1] = serverRoute{ip: "127.0.0.1", port: 1, seal: true}
	if res := fx.get("/relay/k0123456789abcdefghijklm/77.ts"); res.StatusCode != 502 {
		t.Fatal("missing seal key accepted")
	}
	fx.routes.byID[1] = serverRoute{ip: "127.0.0.1", port: 1}
	if res := fx.get("/relay/k0123456789abcdefghijklm/77.ts"); res.StatusCode != 502 {
		t.Fatal("offline parent accepted")
	}
	fx.proxy.client = ioHTTP(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("prebuffer") != "1" {
			t.Error("prebuffer request lost")
		}
		w.WriteHeader(403)
	}))
	if res := fx.get("/relay/k0123456789abcdefghijklm/77.ts?prebuffer=1"); res.StatusCode != 502 {
		t.Fatal("parent denial accepted")
	}
	for _, h := range []string{"items=0-1", "bytes=0-1,2-3", "bytes=1", "bytes=-0", "bytes=-bad", "bytes=bad-", "bytes=1-0", "bytes=1-bad"} {
		if _, _, ok := parseRange(h); ok {
			t.Fatal("invalid range accepted", h)
		}
	}
	// The private network is preferred only when both sides have one.
	fx.routes.byID[3] = serverRoute{private: "10.0.0.3"}
	fx.routes.byID[1] = serverRoute{ip: "192.0.2.1", private: "10.0.0.1", port: 80}
	if b, err := fx.proxy.base(1); err != nil || b != "http://10.0.0.1:80" {
		t.Fatal(b, err)
	}
	fx.routes.byID[1] = serverRoute{port: 80}
	if _, err := fx.proxy.base(1); err == nil {
		t.Fatal("addressless parent accepted")
	}
	fx.routes.mainSid = 1
	if pub, node, err := fx.proxy.ownerKey(1); err != nil || node != nil || !bytes.Equal(pub, fx.a.Client.State.PanelSignPub) {
		t.Fatal("MAIN digest key", err)
	}
	fx.proxy.servers = func() (*serverRoutes, error) { return nil, os.ErrInvalid }
	if _, err := fx.proxy.base(1); !errors.Is(err, os.ErrInvalid) {
		t.Fatal(err)
	}
	if _, _, err := fx.proxy.ownerKey(1); !errors.Is(err, os.ErrInvalid) {
		t.Fatal(err)
	}
	p := fx.a.NewRelayProxy("key")
	fx.a.ReplicaDir = t.TempDir()
	os.Mkdir(filepath.Join(fx.a.ReplicaDir, "servers.json"), 0700)
	if _, err := p.serverRoutes(); err == nil {
		t.Fatal("servers directory accepted")
	}
	os.Remove(filepath.Join(fx.a.ReplicaDir, "servers.json"))
	os.WriteFile(filepath.Join(fx.a.ReplicaDir, "servers.json"), []byte(`{`), 0600)
	if _, err := p.serverRoutes(); err == nil {
		t.Fatal("malformed servers accepted")
	}
	flushCopy(&coverageAPIResponseFailure{}, strings.NewReader("body"))
}

type coverageAPIResponseFailure struct{}

func (*coverageAPIResponseFailure) Header() http.Header       { return http.Header{} }
func (*coverageAPIResponseFailure) WriteHeader(int)           {}
func (*coverageAPIResponseFailure) Write([]byte) (int, error) { return 0, os.ErrClosed }

func TestCoverageAPIUpstreamFailures(t *testing.T) {
	fx := newRelayFixture(t)
	ctx := context.Background()
	old := relayRandom
	defer func() { relayRandom = old }()
	relayRandom = func([]byte) (int, error) { return 0, os.ErrPermission }
	if _, _, err := fx.proxy.upstream(ctx, "http://parent", "/live", "ticket", "auth", "wire"); !errors.Is(err, os.ErrPermission) {
		t.Fatal(err)
	}
	relayRandom = old
	now := fx.a.Client.now
	fx.a.Client.now = func() time.Time { return time.Unix(-100000, 0) }
	fx.a.Client.offsetMs.Store(0)
	if _, _, err := fx.proxy.upstream(ctx, "http://parent", "/live", "ticket", "auth", "wire"); err == nil {
		t.Fatal("negative request timestamp accepted")
	}
	fx.a.Client.now = now
	if _, _, err := fx.proxy.upstream(ctx, ":invalid", "/live", "ticket", "auth", "wire"); err == nil {
		t.Fatal("invalid upstream URL accepted")
	}
}

func TestCoverageAPIChunkValidation(t *testing.T) {
	fx := newRelayFixture(t)
	_, key, _ := ed25519.GenerateKey(nil)
	nonce := bytes.Repeat([]byte{7}, 16)
	payload := []byte("data")
	c := &chunkReader{p: fx.proxy, ctx: context.Background(), tid: "ticket", owner: 5, nodePub: key.Public().(ed25519.PublicKey)}
	response := func(total int64, reader io.Reader, sealed bool) *http.Response {
		off := int64(0)
		sum := sha256.Sum256(payload)
		doc, err := cc.FileDigestDoc(c.tid, 5, int64(len(payload)), hex.EncodeToString(sum[:]), fx.now, &off, &total, hex.EncodeToString(nonce))
		if err != nil {
			t.Fatal(err)
		}
		h := http.Header{"X-Xcvm-File-Digest": []string{cc.JoinSigned(doc, cc.SignNode(key, "digest", doc))}}
		if sealed {
			h.Set(relaySealHeader, relaySealVersion)
		}
		return &http.Response{StatusCode: 200, Header: h, Body: io.NopCloser(reader)}
	}
	if _, err := c.check(0, nonce, response(4, coverageAPIErrorReader{os.ErrInvalid}, false), nil); !errors.Is(err, os.ErrInvalid) {
		t.Fatal("body read error lost", err)
	}
	if _, err := c.check(0, nonce, response(4, strings.NewReader("bad frame"), true), bytes.Repeat([]byte{9}, 32)); err == nil {
		t.Fatal("corrupt sealed frame accepted")
	}
	c.seen = true
	c.total = 5
	if _, err := c.check(0, nonce, response(4, bytes.NewReader(payload), false), nil); err == nil || !strings.Contains(err.Error(), "changed") {
		t.Fatal(err)
	}
	c.seen = false
	if _, err := c.check(0, nonce, response(5, bytes.NewReader(payload), false), nil); err == nil || !strings.Contains(err.Error(), "short chunk") {
		t.Fatal(err)
	}
}

func TestCoverageAPIRelayShutdownBranches(t *testing.T) {
	oldListen, oldMin := relayListen, RelayBindRetryMin
	defer func() { relayListen, RelayBindRetryMin = oldListen, oldMin }()
	RelayBindRetryMin = time.Hour
	for _, mode := range []string{"bind", "serve"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			a := &Agent{Logf: func(format string, args ...any) {
				if strings.Contains(format, "listener on") {
					cancel()
				}
			}}
			relayListen = func(string, string) (net.Listener, error) {
				if mode == "bind" {
					cancel()
					return nil, os.ErrPermission
				}
				return &coverageAPIFailedListener{}, nil
			}
			if err := a.ServeRelayProxy(ctx, "fixture", t.TempDir()); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestCoverageAPIXfileEdgePaths(t *testing.T) {
	fx, o, path := xfileFixture(t, cc.FileChunk+50)
	if res := fx.get(path, "Range", "multiple"); res.StatusCode != 416 {
		t.Fatal("malformed range accepted")
	}
	fx.proxy.client = ioHTTP(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("o") != "0" {
			w.WriteHeader(500)
			return
		}
		o.ServeHTTP(w, r)
	}))
	if res := fx.get(path, "Range", "bytes=-10"); res.StatusCode != 502 {
		t.Fatal("failed suffix chunk accepted", res.StatusCode)
	}
	fx.proxy.client = ioHTTP(o)
	fx.proxy.ServeHTTP(&coverageAPIResponseFailure{}, httptest.NewRequest("GET", path, nil))
	fx.proxy.copyXfile(httptest.NewRecorder(), nil, 0, 10, 0, &chunkReader{})
	delete(fx.routes.byID, 5)
	if res := fx.get(path); res.StatusCode != 502 {
		t.Fatal("unknown file owner accepted")
	}
	fx.routes.byID[5] = serverRoute{ip: "127.0.0.1", port: 80}
	fx.proxy.client = ioHTTP(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { t.Fatal("failed seal requested upstream") }))
	route := fx.routes.byID[5]
	route.seal = true
	fx.routes.byID[5] = route
	c := &chunkReader{p: fx.proxy, ctx: context.Background(), owner: 5, ref: "0123456789abcdef0123456789abcdef", base: "http://owner"}
	if _, _, err := c.fetchOnce(0); err == nil {
		t.Fatal("missing file seal key accepted")
	}
	route.seal = false
	fx.routes.byID[5] = route
	fx.proxy.client = &http.Client{Transport: ioRoundTrip(func(*http.Request) (*http.Response, error) { return nil, os.ErrPermission })}
	if _, _, err := c.fetchOnce(0); err == nil {
		t.Fatal("upstream failure accepted")
	}
	c.owner = 9
	if err := c.ticket(); err == nil {
		t.Fatal("ticket owner mismatch accepted")
	}
	c.owner = 5
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c.ctx = ctx
	cancelOnRequest := false
	fx.proxy.client = ioHTTP(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "2")
		w.WriteHeader(503)
		if cancelOnRequest {
			cancel()
		}
	}))
	if _, after, err := c.fetchOnce(0); err == nil || after != 2*time.Second {
		t.Fatal("retry duration lost", after, err)
	}
	cancelOnRequest = true
	if _, err := c.fetch(0); !errors.Is(err, context.Canceled) {
		t.Fatal("canceled busy retry continued", err)
	}
}
