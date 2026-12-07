package nativesrc

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

type errorSourceBody struct {
	io.Reader
	readErr, closeErr error
}

func (b errorSourceBody) Read(p []byte) (int, error) {
	if b.readErr != nil {
		return 0, b.readErr
	}
	return b.Reader.Read(p)
}
func (b errorSourceBody) Close() error { return b.closeErr }

func TestSourceCleanupFailuresAreVisible(t *testing.T) {
	writer := log.Writer()
	var logs bytes.Buffer
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(writer) })
	want := errors.New("close http://host/live/user/secret/7.ts?token=hidden: IO failure")
	closeSourceLogged(errorSourceBody{closeErr: want}, "close upstream")
	if !strings.Contains(logs.String(), "IO failure") || strings.Contains(logs.String(), "secret") || strings.Contains(logs.String(), "hidden") {
		t.Fatal(logs.String())
	}
	for _, normal := range []error{os.ErrClosed, net.ErrClosed, io.EOF} {
		if err := closeSource(errorSourceBody{closeErr: normal}); err != nil {
			t.Fatal(err)
		}
	}
	old := closeHLSPipe
	t.Cleanup(func() { closeHLSPipe = old })
	closeHLSPipe = func(*io.PipeWriter, error) error { return errors.New("pipe close failed") }
	(&hlsPuller{}).fail(io.EOF)
	if !strings.Contains(logs.String(), "pipe close failed") {
		t.Fatal("HLS pipe close failure not logged")
	}
}

func TestAdoptHTTPPreservesCleanupErrors(t *testing.T) {
	want := errors.New("body close failed")
	for _, mode := range []string{"status", "proxy", "read", "format"} {
		t.Run(mode, func(t *testing.T) {
			body := errorSourceBody{Reader: strings.NewReader("not a supported stream"), closeErr: want}
			req, _ := http.NewRequest("GET", "http://fixture.invalid/media", nil)
			resp := &http.Response{StatusCode: 200, Body: body, Request: req, Header: make(http.Header)}
			opt := Options{}
			switch mode {
			case "status":
				resp.StatusCode = 503
			case "proxy":
				opt.Proxy = "%"
			case "read":
				body.readErr = io.ErrUnexpectedEOF
				body.Reader = nil
				resp.Body = errorSourceBody{readErr: errors.New("read failed"), closeErr: want}
			}
			if rc, err := AdoptHTTP(context.Background(), resp, opt); rc != nil || !errors.Is(err, want) {
				t.Fatalf("cleanup cause missing: %v %v", rc, err)
			}
		})
	}
}

func TestAdoptPlaylistCloseFailureReturnsNoReader(t *testing.T) {
	for _, manifest := range []string{"bad playlist", "#EXTM3U\n#EXT-X-TARGETDURATION:1\n#EXTINF:1,\ns.ts\n#EXT-X-ENDLIST\n"} {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		want := errors.New("playlist close failed")
		rc, err := adoptHLS(ctx, coverageURL("http://fixture.invalid/list.m3u8"), Options{}, nil, errorSourceBody{Reader: strings.NewReader(manifest), closeErr: want})
		if rc != nil || !errors.Is(err, want) {
			t.Fatalf("reader escaped failed close: %v %v", rc, err)
		}
	}
}

func TestHLSBodyCloseFailuresAreNotSuccess(t *testing.T) {
	want := errors.New("response close failed")
	for _, status := range []int{200, 503} {
		client := &http.Client{Transport: coverageTransport(func(req *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: status, Body: errorSourceBody{Reader: bytes.NewReader(tsSegment(0)), closeErr: want}, Request: req, Header: make(http.Header)}, nil
		})}
		u := coverageURL("http://fixture.invalid/segment.ts")
		if data, final, err := hlsFetch(context.Background(), u, Options{}, client); data != nil || final != nil || !errors.Is(err, want) {
			t.Fatalf("playlist cleanup %v %v %v", data, final, err)
		}
		pr, pw := io.Pipe()
		if err := pr.Close(); err != nil {
			t.Fatal(err)
		}
		defer pw.Close()
		p := &hlsPuller{ctx: context.Background(), client: client, pw: pw}
		if err := p.streamSegment(hlsSegment{URI: u}, 0); !errors.Is(err, want) || errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("segment published before close completed: %v", err)
		}
	}
}

func TestLocalSourceCloseFailuresAreReturned(t *testing.T) {
	old := sourceFileClose
	t.Cleanup(func() { sourceFileClose = old })
	want := errors.New("local close failed")
	sourceFileClose = func(f *os.File) error { return errors.Join(f.Close(), want) }
	path := filepath.Join(t.TempDir(), "unsupported")
	if err := os.WriteFile(path, []byte("unsupported source"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{path, t.TempDir()} {
		if _, err := openFile(path); !errors.Is(err, want) {
			t.Fatal(err)
		}
	}
}

type errorUDPConn struct {
	net.Conn
	err error
}

func (c errorUDPConn) SetReadDeadline(time.Time) error { return c.err }
func (c errorUDPConn) Close() error                    { return c.err }

func TestUDPDeadlineFailureStopsBeforeRead(t *testing.T) {
	want := errors.New("UDP deadline failed")
	r := &udpReader{conn: errorUDPConn{err: want}}
	if n, err := r.Read(make([]byte, 188)); n != 0 || !errors.Is(err, want) {
		t.Fatalf("unbounded UDP read: %d %v", n, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r.ctx = ctx
	r.done = make(chan struct{})
	r.watch()
}

func TestMulticastFileCloseFailureClosesConvertedSocket(t *testing.T) {
	oldFile, oldPacket := sourceFileClose, multicastPacketConn
	t.Cleanup(func() { sourceFileClose = oldFile; multicastPacketConn = oldPacket })
	want := errors.New("multicast descriptor close failed")
	sourceFileClose = func(f *os.File) error { return errors.Join(f.Close(), want) }
	pc := &coveragePacketConn{}
	multicastPacketConn = func(*os.File) (net.PacketConn, error) { return pc, nil }
	if _, err := listenMulticastGroup4(&net.UDPAddr{IP: net.IPv4(239, 1, 1, 1)}, ""); !errors.Is(err, want) || !pc.closed {
		t.Fatalf("converted socket leaked: %v closed=%v", err, pc.closed)
	}
}

func TestMulticastSetupPreservesRawCloseFailure(t *testing.T) {
	oldReuse, oldClose := multicastReuseAddr, closeMulticastFD
	t.Cleanup(func() { multicastReuseAddr = oldReuse; closeMulticastFD = oldClose })
	primary, cleanup := errors.New("multicast setup failed"), errors.New("raw descriptor close failed")
	multicastReuseAddr = func(int, int, int, int) error { return primary }
	closeMulticastFD = func(fd int) error { return errors.Join(syscall.Close(fd), cleanup) }
	if _, err := listenMulticastGroup4(&net.UDPAddr{IP: net.IPv4(239, 1, 1, 1)}, ""); !errors.Is(err, primary) || !errors.Is(err, cleanup) {
		t.Fatal(err)
	}
}

func TestInvalidHLSDurationsAreRejected(t *testing.T) {
	for _, duration := range []string{"invalid", "NaN", "+Inf", "-1"} {
		if _, err := parseHLSPlaylist([]byte("#EXTM3U\n#EXTINF:"+duration+",\ns.ts\n"), coverageURL("http://fixture.invalid/list.m3u8")); !errors.Is(err, ErrFormat) {
			t.Fatalf("duration %q accepted: %v", duration, err)
		}
	}
}
