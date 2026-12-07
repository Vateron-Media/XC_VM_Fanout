// SPDX-License-Identifier: AGPL-3.0-or-later
// XC_VM_Fanout — https://github.com/Vateron-Media/XC_VM_Fanout
// See LICENSE and LICENSE-ADDITIONAL-TERMS.md

package puller

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/testkit/tsfixture"
)

type lifecycleBody struct{ closed bool }

func (b *lifecycleBody) Read([]byte) (int, error) { return 0, io.EOF }
func (b *lifecycleBody) Close() error             { b.closed = true; return nil }

type lifecycleTransport func(*http.Request) (*http.Response, error)

func (f lifecycleTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestTailRedactionAndMalformedHeaders(t *testing.T) {
	b := &tailBuffer{max: 4}
	n, err := b.Write([]byte("123456"))
	if n != 6 || err != nil || b.String() != "3456" {
		t.Fatalf("bounded tail=%q, %d, %v", b.String(), n, err)
	}
	if scrubTail(Source{}, "", "") != "" {
		t.Fatal("empty tail changed")
	}
	for _, raw := range []string{"", "://bad", "%zz", "/relative"} {
		got := scrubTail(Source{URLs: []string{raw}}, raw, "normal error")
		if got != "normal error" {
			t.Fatalf("malformed URL corrupted text: %q", got)
		}
	}
	if got := maskURLsIn("prefix ://bad +.-scheme://host/live/user/pass/1.ts"); !strings.HasPrefix(got, "prefix ://bad +.-scheme://host/live/") || strings.Contains(got, "/pass/") {
		t.Fatalf("mixed malformed/scheme redaction=%q", got)
	}
	if (Source{UserAgent: "chosen"}).ua() != "chosen" {
		t.Fatal("configured UA ignored")
	}
	req := httptest.NewRequest("GET", "http://example.test/", nil)
	applyHeaders(req, []string{"no-colon", ": empty", " X-Test: value"})
	if len(req.Header) != 1 || req.Header.Get("X-Test") != "value" {
		t.Fatalf("headers=%v", req.Header)
	}
	if got := ffmpegHeaderBlock(Source{Headers: []string{"invalid", ": invalid", " X-Test: value"}}); got != "X-Test: value\r\n" {
		t.Fatalf("ffmpeg headers=%q", got)
	}
	for _, raw := range []string{"%zz", "udp://239.1.1.1:1234", "rtp://239.1.1.1:1234", "file:///tmp/media.ts"} {
		want := raw != "%zz"
		if nativeOnlyScheme(raw) != want {
			t.Errorf("nativeOnlyScheme(%q)", raw)
		}
	}
	if isHTTPScheme("%zz") {
		t.Fatal("malformed HTTP URL accepted")
	}
}

func TestProbeRejectsBadURLAndTransmitsCookie(t *testing.T) {
	if _, err := probe(context.Background(), http.DefaultClient, Source{}, "%zz"); err == nil {
		t.Fatal("bad request URL accepted")
	}
	body := &lifecycleBody{}
	client := &http.Client{Transport: lifecycleTransport(func(req *http.Request) (*http.Response, error) {
		if req.Header.Get("Cookie") != "session=private" {
			t.Errorf("cookie=%q", req.Header.Get("Cookie"))
		}
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: body}, nil
	})}
	resp, err := probe(context.Background(), client, Source{Cookie: "session=private"}, "http://example.test/a")
	if err != nil {
		t.Fatal(err)
	}
	closeBody(resp)
	closeBody(nil)
	if !body.closed {
		t.Fatal("response resource not closed")
	}
	if err := pullOnce(context.Background(), client, Source{}, 188, func([]byte) {}); err == nil || err.Error() != "no source urls" {
		t.Fatalf("empty URLs error=%v", err)
	}
	if err := pullOnce(context.Background(), client, Source{URLs: []string{"file:///etc/passwd"}, Guarded: true}, 188, func([]byte) { t.Fatal("unsafe source published") }); err == nil {
		t.Fatal("guarded unsafe source accepted")
	}
}

func TestRunStopsImmediatelyAfterPublicationCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	payload := tsfixture.Concat(tsfixture.PAT(0x100), tsfixture.Keyframe(0x101, 0))
	srv := serveTS("video/mp2t", payload)
	defer srv.Close()
	calls := 0
	Run(ctx, Source{URLs: []string{srv.URL}}, 188, func([]byte) { calls++; cancel() })
	if calls == 0 || ctx.Err() == nil {
		t.Fatal("stream never published/cancelled")
	}
	stopped, stop := context.WithCancel(context.Background())
	stop()
	if waitBackoff(stopped, time.Hour) || !waitBackoff(context.Background(), time.Nanosecond) {
		t.Fatal("backoff expiry or cancellation wrong")
	}
}

func TestFfmpegStartupFailureAndPipeFailure(t *testing.T) {
	if err := runFfmpeg(context.Background(), Source{Guarded: true}, "file:///etc/passwd", time.Second, 188, func([]byte) { t.Fatal("unsafe input published") }); err == nil {
		t.Fatal("unsafe guarded input accepted")
	}
	if err := runFfmpeg(context.Background(), Source{Guarded: true, Proxy: "http://%"}, "http://example.test/x", time.Second, 188, func([]byte) {}); err == nil {
		t.Fatal("invalid bridge proxy accepted")
	}
	t.Setenv("PATH", t.TempDir())
	if err := runFfmpeg(context.Background(), Source{}, "http://example.test/x", time.Second, 188, func([]byte) {}); err == nil {
		t.Fatal("missing default ffmpeg not reported")
	}
	real := ffmpegCommand
	defer func() { ffmpegCommand = real }()
	ffmpegCommand = func(ctx context.Context, bin string, args ...string) *exec.Cmd {
		cmd := real(ctx, bin, args...)
		cmd.Stdout = io.Discard
		return cmd
	}
	if err := runFfmpeg(context.Background(), Source{FfmpegBin: "/bin/true"}, "http://example.test/x", time.Second, 188, func([]byte) {}); err == nil || !strings.Contains(err.Error(), "Stdout already set") {
		t.Fatalf("stdout setup error=%v", err)
	}
}

func TestGuardedDatagramFfmpegArguments(t *testing.T) {
	bin, args := argRecorder(t)
	err := runFfmpeg(context.Background(), Source{Guarded: true, FfmpegBin: bin}, "udp://239.1.2.3:1234", time.Second, 188, func([]byte) {})
	if err != nil && !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	got := args()
	if !hasArg(got, "udp,rtp") || hasArg(got, "-user_agent") {
		t.Fatalf("guarded datagram args=%v", got)
	}
}

func TestFfmpegKillFailuresAndSilentExit(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "encoder")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\nexit 9\n"), 0700); err != nil {
		t.Fatal(err)
	}
	real := killProcessGroup
	defer func() { killProcessGroup = real }()
	for _, failure := range []error{syscall.ESRCH, syscall.EPERM} {
		called := false
		killProcessGroup = func(pid int) error {
			called = true
			if errors.Is(failure, syscall.ESRCH) {
				_ = real(pid)
			}
			return failure
		}
		err := runFfmpeg(context.Background(), Source{FfmpegBin: bin}, "http://example.test/x", time.Second, 188, func([]byte) {})
		if !called || err == nil || !strings.Contains(err.Error(), "exit status 9") {
			t.Fatalf("silent failing child=%v, kill=%v", err, called)
		}
	}
}
