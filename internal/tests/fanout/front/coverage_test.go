package front

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"
)

type failedControl struct{ err error }

func (f failedControl) Control(func(uintptr)) error    { return f.err }
func (f failedControl) Read(func(uintptr) bool) error  { return f.err }
func (f failedControl) Write(func(uintptr) bool) error { return f.err }

func TestReusePortControlError(t *testing.T) {
	want := errors.New("closed raw connection")
	if err := reusePort("tcp", "", failedControl{want}); !errors.Is(err, want) {
		t.Fatalf("error=%v", err)
	}
	// A closed descriptor reports the setsockopt failure separately from Control.
	if err := reusePort("tcp", "", rawDescriptor{}); !errors.Is(err, syscall.EBADF) {
		t.Fatalf("setsockopt error=%v", err)
	}
}

type rawDescriptor struct{}

func (rawDescriptor) Control(f func(uintptr)) error  { f(^uintptr(0)); return nil }
func (rawDescriptor) Read(func(uintptr) bool) error  { return nil }
func (rawDescriptor) Write(func(uintptr) bool) error { return nil }

func TestCertificateMalformedRenewalKeepsGoodCertificate(t *testing.T) {
	dir := t.TempDir()
	cp, kp := filepath.Join(dir, "cert"), filepath.Join(dir, "key")
	writeSelfSigned(t, cp, kp, "good.example")
	cr, err := NewCertReloader(cp, kp)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cp, []byte("torn certificate"), 0600); err != nil {
		t.Fatal(err)
	}
	later := time.Now().Add(time.Hour)
	if err := os.Chtimes(cp, later, later); err != nil {
		t.Fatal(err)
	}
	cert, err := cr.GetCertificate(nil)
	if err != nil || leafCN(t, cert) != "good.example" {
		t.Fatalf("renewal discarded good certificate: %v", err)
	}
	if _, err := NewCertReloader(cp, kp); err == nil {
		t.Fatal("malformed initial cert accepted")
	}
}

func TestListenWhitespaceAndWatchInvalidInitialSet(t *testing.T) {
	set, err := ParseListenSet("listen   ;\nlisten 81;", "")
	if err != nil || !reflect.DeepEqual(set, []ListenSpec{{Port: 81}}) {
		t.Fatalf("set=%v err=%v", set, err)
	}
	dir := t.TempDir()
	hp, sp := filepath.Join(dir, "http"), filepath.Join(dir, "https")
	calls := make(chan []ListenSpec, 2)
	stop := WatchPorts(hp, sp, time.Millisecond, func(s []ListenSpec) { calls <- s })
	defer stop()
	select {
	case s := <-calls:
		t.Fatalf("invalid initial set applied: %v", s)
	default:
	}
	writePorts(t, hp, sp, []int{81}, nil)
	select {
	case s := <-calls:
		if len(s) != 1 || s[0].Port != 81 {
			t.Fatalf("set=%v", s)
		}
	case <-time.After(time.Second):
		t.Fatal("valid replacement never applied")
	}
}

func TestManagerSortsPortsAndReportsShutdownTimeout(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	mgr := NewManager(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { close(started); <-release }), nil, time.Second)
	p1, p2 := freePort(t), freePort(t)
	if p1 == p2 {
		t.Fatal("free port reuse")
	}
	if err := mgr.Reconcile([]ListenSpec{{Port: p1}, {Port: p2}}); err != nil {
		t.Fatal(err)
	}
	ports := mgr.Ports()
	if len(ports) != 2 || ports[0].Port >= ports[1].Port {
		t.Fatalf("not sorted: %v", ports)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/", p1))
		if err == nil {
			resp.Body.Close()
		}
	}()
	<-started
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := mgr.Shutdown(ctx)
	close(release)
	<-done
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("shutdown error=%v", err)
	}
}

func TestManagedFailurePaths(t *testing.T) {
	dir := t.TempDir()
	cp, kp := filepath.Join(dir, "cert"), filepath.Join(dir, "key")
	writeSelfSigned(t, cp, kp, "managed.example")
	certs, err := NewCertReloader(cp, kp)
	if err != nil {
		t.Fatal(err)
	}
	hp, sp := filepath.Join(dir, "http"), filepath.Join(dir, "https")
	s := NewServer(okHandler(), nil, dir, nil)
	if mgr, stop, err := s.ServeManaged(certs, hp, sp, time.Millisecond, time.Second); err == nil || mgr != nil || stop != nil {
		t.Fatal("empty ports accepted")
	}
	held, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	port := held.Addr().(*net.TCPAddr).Port
	writePorts(t, hp, sp, []int{port}, nil)
	if mgr, stop, err := s.ServeManaged(certs, hp, sp, time.Millisecond, time.Second); err == nil || mgr != nil || stop != nil {
		t.Fatal("all occupied ports accepted")
	}
	// WatchPorts immediately applies the initial set; a partially occupied set
	// exercises the reconcile error while the healthy listener remains available.
	free := freePort(t)
	writePorts(t, hp, sp, []int{port, free}, nil)
	mgr, stop, err := s.ServeManaged(certs, hp, sp, time.Millisecond, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	if len(mgr.Ports()) != 1 || mgr.Ports()[0].Port != free {
		t.Fatalf("surviving ports=%v", mgr.Ports())
	}
	if err := s.ListenAndServe(held.Addr().String(), certs); err == nil {
		t.Fatal("HTTPS bind unexpectedly succeeded")
	}
}

func TestFrontHelperAndFallbackPaths(t *testing.T) {
	for _, tc := range []struct {
		input string
		want  int
	}{{" +12suffix", 12}, {"-12tail", -12}, {strings.Repeat("9", 100), 0}} {
		if got := atoiPrefix(tc.input); got != tc.want {
			t.Errorf("atoiPrefix(%q)=%d", tc.input, got)
		}
	}
	req := httptest.NewRequest("GET", "/", nil)
	req.RemoteAddr = "2001:db8::1"
	if got := clientIP(req); got != req.RemoteAddr {
		t.Fatalf("clientIP=%q", got)
	}
	trusted := &TrustedProxies{}
	trusted.add("2001:db8::1")
	if !trusted.trusted(net.ParseIP("2001:db8::1")) || trusted.trusted(net.ParseIP("2001:db8::2")) {
		t.Fatal("bare IPv6 trust is not host-scoped")
	}
	s := NewServer(okHandler(), nil, t.TempDir(), nil)
	if s.WithAgentSocket("") != s || s.agentProxy != nil {
		t.Fatal("empty socket configured proxy")
	}
	req = httptest.NewRequest("POST", "/progress?stream_id=+12", strings.NewReader("broken\nframe=23"))
	req.RemoteAddr = "127.0.0.1:123"
	rec := httptest.NewRecorder()
	s.serveProgress(rec, req)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("unconfigured progress=%d", rec.Code)
	}
	s.WithStreams(t.TempDir())
	rec = httptest.NewRecorder()
	s.serveProgress(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("progress=%d", rec.Code)
	}
	s.WithAgentSocket(filepath.Join(t.TempDir(), "absent.sock"))
	s.limiter = newRateLimiter(0, 0)
	rec = httptest.NewRecorder()
	s.serveAdmin(rec, httptest.NewRequest("GET", "/admin", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("limited admin=%d", rec.Code)
	}
}

func TestInterceptorStreamsAndSuppressesDeferredWrites(t *testing.T) {
	rec := httptest.NewRecorder()
	i := &interceptor{rw: rec, header: make(http.Header)}
	i.header.Set("X-Custom", "kept")
	i.Flush()
	i.WriteHeader(201)
	i.WriteHeader(500)
	i.Flush()
	if rec.Code != 201 || rec.Header().Get("X-Custom") != "kept" || !rec.Flushed {
		t.Fatalf("response=%+v", rec)
	}
	rec = httptest.NewRecorder()
	i = &interceptor{rw: rec, header: make(http.Header)}
	i.header.Set("X-Accel-Redirect", "/php")
	i.WriteHeader(200)
	i.WriteHeader(404)
	n, err := i.Write([]byte("secret"))
	if n != 6 || err != nil || rec.Body.Len() != 0 || !i.toPHP() {
		t.Fatalf("defer leaked body: %d %v %q", n, err, rec.Body.String())
	}
	rec = httptest.NewRecorder()
	i = &interceptor{rw: rec, header: make(http.Header)}
	i.header.Set("X-Empty", "yes")
	if i.toPHP() || rec.Code != 200 || rec.Header().Get("X-Empty") != "yes" {
		t.Fatal("empty response headers lost")
	}
}
