package dlog

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

type failedCloser struct{ err error }

func (c failedCloser) Close() error { return c.err }
func TestOperationalErrorsAreVisibleWithoutDebug(t *testing.T) {
	out := captureLog(t)
	Enable(false)
	Errorf("ingest", "stream=%s read: %v", "7", io.ErrUnexpectedEOF)
	if !strings.Contains(out.String(), "[error ingest]") || !strings.Contains(out.String(), "stream=7") {
		t.Fatal(out.String())
	}
	out.Reset()
	for _, err := range []error{nil, io.EOF, net.ErrClosed, os.ErrClosed} {
		Close("test", "socket", failedCloser{err})
	}
	if out.Len() != 0 {
		t.Fatal("normal cleanup logged", out.String())
	}
	Close("test", "stream=7", failedCloser{errors.New("disk failed")})
	if !strings.Contains(out.String(), "close stream=7: disk failed") {
		t.Fatal(out.String())
	}
	root := t.TempDir()
	Remove("test", filepath.Join(root, "missing"))
	dir := filepath.Join(root, "held")
	os.Mkdir(dir, 0700)
	os.WriteFile(filepath.Join(dir, "file"), nil, 0600)
	Remove("test", dir)
	if !strings.Contains(out.String(), "remove "+dir) {
		t.Fatal(out.String())
	}
}

func TestExpectedViewerDisconnectIsQuiet(t *testing.T) {
	out := captureLog(t)
	Enable(false)
	for _, err := range []error{net.ErrClosed, context.Canceled, io.EOF, io.ErrClosedPipe, syscall.EPIPE, syscall.ECONNRESET} {
		WriteError("http", "stream=7", errors.Join(errors.New("response"), err))
	}
	if out.Len() != 0 {
		t.Fatal("normal channel changes logged as errors", out.String())
	}
	WriteError("http", "stream=7", os.ErrPermission)
	if !strings.Contains(out.String(), "[error http]") {
		t.Fatal("real writer failure hidden", out.String())
	}
	out.Reset()
	Enable(true)
	WriteError("http", "http://viewer:secret@example.test/live/user/pass/7.ts?token=hidden", syscall.EPIPE)
	if strings.Contains(out.String(), "secret") || strings.Contains(out.String(), "hidden") || strings.Contains(out.String(), "/user/pass/") {
		t.Fatal("debug disconnect exposed credentials", out.String())
	}
	Enable(false)
}
