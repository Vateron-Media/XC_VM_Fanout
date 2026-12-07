package puller

import (
	"context"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/dlog"
)

type faultLog struct {
	mu sync.Mutex
	b  strings.Builder
}

func (b *faultLog) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}
func (b *faultLog) String() string { b.mu.Lock(); defer b.mu.Unlock(); return b.b.String() }
func captureFaultLog(t *testing.T) *faultLog {
	b := &faultLog{}
	old := log.Writer()
	log.SetOutput(b)
	dlog.Enable(false)
	t.Cleanup(func() { log.SetOutput(old) })
	return b
}

type failedBridgeListener struct{}

func (failedBridgeListener) Accept() (net.Conn, error) { return nil, os.ErrPermission }
func (failedBridgeListener) Close() error              { return nil }
func (failedBridgeListener) Addr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 12345}
}
func TestBridgeStartupAndResetJarFailures(t *testing.T) {
	logs := captureFaultLog(t)
	oldJar, oldListen := newBridgeJar, listenFetchBridge
	defer func() { newBridgeJar, listenFetchBridge = oldJar, oldListen }()
	newBridgeJar = func(*cookiejar.Options) (*cookiejar.Jar, error) { return nil, os.ErrPermission }
	if b, err := startFetchBridge(context.Background(), Source{Label: "7"}, "http://example.test/x"); b != nil || !errors.Is(err, os.ErrPermission) {
		t.Fatal(b, err)
	}
	jar, err := oldJar(nil)
	if err != nil {
		t.Fatal(err)
	}
	j := &fetchBridgeJar{jar: jar, keys: make(map[string]bool)}
	for i := 0; i < fetchBridgeCookieLimit; i++ {
		j.keys[strings.Repeat("x", i+1)] = true
	}
	u, _ := url.Parse("http://example.test/a")
	j.SetCookies(u, []*http.Cookie{{Name: "new", Value: "v"}})
	if j.jar != jar || len(j.Cookies(u)) != 0 {
		t.Fatal("failed reset discarded previous jar or accepted new cookie")
	}
	newBridgeJar = oldJar
	listenFetchBridge = func(string, string) (net.Listener, error) { return failedBridgeListener{}, nil }
	b, err := startFetchBridge(context.Background(), Source{Label: "7"}, "http://example.test/x")
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	deadline := time.Now().Add(time.Second)
	for !strings.Contains(logs.String(), "serve fetch bridge") && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if !strings.Contains(logs.String(), "serve fetch bridge") || !strings.Contains(logs.String(), "reset fetch bridge cookie jar") {
		t.Fatal(logs.String())
	}
}

type failedBridgeWriter struct {
	*httptest.ResponseRecorder
	deadline bool
}

func (w failedBridgeWriter) Write([]byte) (int, error) { return 0, os.ErrPermission }
func (w failedBridgeWriter) SetWriteDeadline(time.Time) error {
	if w.deadline {
		return os.ErrPermission
	}
	return nil
}
func TestBridgeManifestWriteFailureAbortsResponse(t *testing.T) {
	logs := captureFaultLog(t)
	w := failedBridgeWriter{httptest.NewRecorder(), true}
	if _, err := (fetchBridgeWriter{w}).Write([]byte("x")); !errors.Is(err, os.ErrPermission) {
		t.Fatal(err)
	}
	b, request := bridgeFixture(t, lifecycleTransport(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("#EXTM3U\n#EXT-X-TARGETDURATION:1\n#EXTINF:1,\nsegment.ts\n")), Header: http.Header{"Content-Type": []string{"application/vnd.apple.mpegurl"}}, Request: r}, nil
	}))
	b.src.Label = "7"
	defer func() {
		if got := recover(); got != http.ErrAbortHandler {
			t.Fatalf("abort=%v", got)
		}
		if !strings.Contains(logs.String(), "write rewritten manifest stream=7") {
			t.Fatal(logs.String())
		}
	}()
	b.ServeHTTP(failedBridgeWriter{httptest.NewRecorder(), false}, request("/master.m3u8"))
}
func TestFailedEncoderKillIsNotHidden(t *testing.T) {
	logs := captureFaultLog(t)
	oldGroup, oldKill := killProcessGroup, killPullerProcess
	defer func() { killProcessGroup, killPullerProcess = oldGroup, oldKill }()
	killProcessGroup = func(int) error { return syscall.EPERM }
	killPullerProcess = func(*os.Process) error { return syscall.EPERM }
	// The encoder exits on its own; intercepted kill failures cannot leave a child running.
	err := runFfmpeg(context.Background(), Source{Label: "7", FfmpegBin: "/bin/true"}, "http://example.test/x", time.Second, 188, func([]byte) {})
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, syscall.EPERM) {
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), "kill encoder process group") || !strings.Contains(logs.String(), "kill encoder group:") {
		t.Fatal(logs.String())
	}
}

func TestBridgeReadFailureRefusesUncommittedBody(t *testing.T) {
	b, request := bridgeFixture(t, lifecycleTransport(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(bridgeErrorReader{}), Header: make(http.Header), Request: r}, nil
	}))
	w := httptest.NewRecorder()
	b.ServeHTTP(w, request("/root.ts"))
	if w.Code != 502 || !strings.Contains(w.Body.String(), "source body refused") {
		t.Fatal(w.Code, w.Body)
	}
}
