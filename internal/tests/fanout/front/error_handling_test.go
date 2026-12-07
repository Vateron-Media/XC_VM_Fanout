package front

import (
	"bytes"
	"context"
	"errors"
	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/dlog"
	"io/fs"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestProgressFailuresAreReportedAndFailHTTP(t *testing.T) {
	oldMarshal, oldWrite := marshalProgress, writeProgress
	defer func() { marshalProgress, writeProgress = oldMarshal, oldWrite }()
	var logs bytes.Buffer
	oldLog := log.Writer()
	log.SetOutput(&logs)
	defer log.SetOutput(oldLog)
	dlog.Enable(false)
	for _, operation := range []string{"encode", "write"} {
		t.Run(operation, func(t *testing.T) {
			marshalProgress, writeProgress = oldMarshal, oldWrite
			if operation == "encode" {
				marshalProgress = func(any) ([]byte, error) { return nil, errors.New("encoding unavailable") }
			} else {
				writeProgress = func(string, []byte, fs.FileMode) error { return os.ErrPermission }
			}
			s := &Server{streams: t.TempDir()}
			r := httptest.NewRequest(http.MethodPost, "http://front/progress?stream_id=7", strings.NewReader("frame=1"))
			r.RemoteAddr = "127.0.0.1:1234"
			w := httptest.NewRecorder()
			s.serveProgress(w, r)
			if w.Code != 500 || !strings.Contains(logs.String(), "stream=7") {
				t.Fatalf("status=%d logs=%s", w.Code, &logs)
			}
		})
	}
}

type frontErrorWriter struct{}

func (frontErrorWriter) Header() http.Header       { return make(http.Header) }
func (frontErrorWriter) WriteHeader(int)           {}
func (frontErrorWriter) Write([]byte) (int, error) { return 0, os.ErrPermission }

type frontErrorListener struct{ closeError bool }

func (frontErrorListener) Accept() (net.Conn, error) { return nil, os.ErrPermission }
func (l frontErrorListener) Close() error {
	if l.closeError {
		return os.ErrPermission
	}
	return nil
}
func (frontErrorListener) Addr() net.Addr { return &net.TCPAddr{Port: 7} }

type frontErrorLog struct {
	mu sync.Mutex
	b  strings.Builder
}

func (b *frontErrorLog) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}
func (b *frontErrorLog) String() string { b.mu.Lock(); defer b.mu.Unlock(); return b.b.String() }

func TestListenerFailuresAreVisibleAndCleanupKeepsRootCause(t *testing.T) {
	oldListen, oldShutdown := listenFront, shutdownFront
	defer func() { listenFront, shutdownFront = oldListen, oldShutdown }()
	logs := &frontErrorLog{}
	oldLog := log.Writer()
	log.SetOutput(logs)
	defer log.SetOutput(oldLog)
	listenFront = func(*net.ListenConfig, context.Context, string, string) (net.Listener, error) {
		return frontErrorListener{}, nil
	}
	shutdownFront = func(*http.Server, context.Context) error { return context.DeadlineExceeded }
	mgr := NewManager(http.NotFoundHandler(), nil, time.Millisecond)
	mgr.entries[1] = &listenerEntry{ln: frontErrorListener{closeError: true}, srv: &http.Server{}}
	if err := mgr.Reconcile([]ListenSpec{{Port: 2}}); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("listener close error lost: %v", err)
	}
	deadline := time.Now().Add(time.Second)
	for !strings.Contains(logs.String(), "serve port=2") && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if !strings.Contains(logs.String(), "serve port=2") {
		t.Fatal("background Serve error hidden", logs.String())
	}
	mgr.drainInBackground(&listenerEntry{srv: &http.Server{}, spec: ListenSpec{Port: 7}})
	if err := mgr.Shutdown(context.Background()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("shutdown cause lost", err)
	}
	root := t.TempDir()
	httpPath := filepath.Join(root, "http.conf")
	os.WriteFile(httpPath, []byte("listen 0;"), 0600)
	_, stop, err := (&Server{}).ServeManaged(&CertReloader{}, httpPath, filepath.Join(root, "absent"), time.Hour, time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	stop()
	deadline = time.Now().Add(time.Second)
	for !strings.Contains(logs.String(), "drain port=7") && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if !strings.Contains(logs.String(), "drain port=7") || !strings.Contains(logs.String(), "shutdown listeners") {
		t.Fatal(logs.String())
	}
}

func TestPortAndTrustedProxyReadFailures(t *testing.T) {
	root := t.TempDir()
	missing := filepath.Join(root, "missing")
	if _, err := loadListenSet(root, missing); err == nil {
		t.Fatal("HTTP include directory accepted")
	}
	if _, err := loadListenSet(missing, root); err == nil {
		t.Fatal("HTTPS include directory accepted")
	}
	// A symlink loop reports a non-NotExist open failure; an open directory fails scanning.
	loop := filepath.Join(root, "loop")
	if err := os.Symlink(loop, loop); err != nil {
		t.Fatal(err)
	}
	LoadTrustedProxies(loop, root)
	r := httptest.NewRequest("GET", "http://front/nginx_status", nil)
	r.RemoteAddr = "127.0.0.1:1234"
	(&Server{}).ServeHTTP(frontErrorWriter{}, r)
}
