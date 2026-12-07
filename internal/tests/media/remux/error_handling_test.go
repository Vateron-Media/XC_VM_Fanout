package remux

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	nativesrc "github.com/Vateron-Media/XC_VM_Fanout/internal/media/source"
	tsseg "github.com/Vateron-Media/XC_VM_Fanout/internal/media/ts/segment"
	"github.com/Vateron-Media/XC_VM_Fanout/internal/testkit/tsfixture"
)

type errorIngestConn struct {
	net.Conn
	err error
}

func (c errorIngestConn) SetWriteDeadline(time.Time) error { return c.err }
func (c errorIngestConn) Close() error                     { return c.err }

func TestIngestDeadlineAndCloseFailuresAreVisible(t *testing.T) {
	want := errors.New("ingest IO unavailable")
	var logs []string
	w := newIngestWriter("stream-12.sock", func(f string, a ...any) { logs = append(logs, fmt.Sprintf(f, a...)) })
	if err := w.write(context.Background(), errorIngestConn{err: want}, []byte("data")); !errors.Is(err, want) {
		t.Fatal(err)
	}
	w.closeConnection(errorIngestConn{err: want})
	if len(logs) != 1 || !strings.Contains(logs[0], "stream-12.sock") || !strings.Contains(logs[0], want.Error()) {
		t.Fatal(logs)
	}
	w.closeConnection(errorIngestConn{err: net.ErrClosed})
	if len(logs) != 1 {
		t.Fatal("normal shutdown logged as failure")
	}
}

func TestProgressReturnsWriteAndCloseErrors(t *testing.T) {
	oldWrite, oldClose := progressWrite, progressClose
	t.Cleanup(func() { progressWrite = oldWrite; progressClose = oldClose })
	writeErr, closeErr := errors.New("disk full"), errors.New("close failure")
	progressWrite = func(*os.File, string) (int, error) { return 0, writeErr }
	progressClose = func(f *os.File) error { return errors.Join(f.Close(), closeErr) }
	p := newProgress(filepath.Join(t.TempDir(), "12.progress"))
	err := p.report(tsseg.Stats{}, false)
	if !errors.Is(err, writeErr) || !errors.Is(err, closeErr) || !strings.Contains(err.Error(), p.path) {
		t.Fatal(err)
	}
}

func TestProgressFailureLogsWithoutDroppingMedia(t *testing.T) {
	oldWriter := log.Writer()
	var logs bytes.Buffer
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(oldWriter) })
	dir := t.TempDir()
	seg, err := tsseg.New(tsseg.Config{Playlist: filepath.Join(dir, "list.m3u8"), SegPattern: filepath.Join(dir, "12_%d.ts")})
	if err != nil {
		t.Fatal(err)
	}
	defer seg.Close()
	p := newProgress(dir)
	body := tsfixture.Concat(tsfixture.PAT(0x100), tsfixture.PMT(0x100, 0x101), tsfixture.Keyframe(0x101, 0), tsfixture.Fill(0x101))
	if err := pump(context.Background(), bytes.NewReader(body), seg, nil, p, nil); !errors.Is(err, ErrSourceEnded) {
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), "progress report") || !strings.Contains(logs.String(), "final progress report") {
		t.Fatal(logs.String())
	}
}

type remuxCloseFailure struct {
	io.Reader
	err error
}

func (r remuxCloseFailure) Close() error { return r.err }

func TestRunPreservesSourceAndCleanupErrors(t *testing.T) {
	old := openRemuxSource
	t.Cleanup(func() { openRemuxSource = old })
	want := errors.New("source close failed")
	openRemuxSource = func(context.Context, string, nativesrc.Options) (io.ReadCloser, error) {
		return remuxCloseFailure{Reader: strings.NewReader(""), err: want}, nil
	}
	dir := t.TempDir()
	err := Run(context.Background(), Config{Input: "http://fixture.invalid", Seg: tsseg.Config{Playlist: filepath.Join(dir, "list"), SegPattern: filepath.Join(dir, "12_%d.ts")}})
	if !errors.Is(err, want) || !errors.Is(err, ErrSourceEnded) {
		t.Fatal(err)
	}
}

func TestCancelledRunIgnoresNormalSourceCloseResults(t *testing.T) {
	old := openRemuxSource
	t.Cleanup(func() { openRemuxSource = old })
	for _, normal := range []error{io.EOF, os.ErrClosed, net.ErrClosed} {
		openRemuxSource = func(context.Context, string, nativesrc.Options) (io.ReadCloser, error) {
			return remuxCloseFailure{Reader: strings.NewReader(""), err: normal}, nil
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		dir := t.TempDir()
		if err := Run(ctx, Config{Input: "http://fixture.invalid", Seg: tsseg.Config{Playlist: filepath.Join(dir, "list"), SegPattern: filepath.Join(dir, "12_%d.ts")}}); err != nil {
			t.Fatalf("normal cancelled source close %v: %v", normal, err)
		}
	}
}
