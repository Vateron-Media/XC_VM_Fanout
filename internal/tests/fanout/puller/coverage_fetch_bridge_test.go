// SPDX-License-Identifier: AGPL-3.0-or-later
// XC_VM_Fanout — https://github.com/Vateron-Media/XC_VM_Fanout
// See LICENSE and LICENSE-ADDITIONAL-TERMS.md

package puller

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
)

type bridgeErrorReader struct{}

func (bridgeErrorReader) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }

func TestBridgeStartupErrorsDoNotStartServer(t *testing.T) {
	for _, tc := range []struct {
		src Source
		raw string
	}{{Source{}, "%zz"}, {Source{Proxy: "http://%"}, "http://example.test/x"}, {Source{}, "file:///tmp/x"}} {
		if b, err := startFetchBridge(context.Background(), tc.src, tc.raw); err == nil || b != nil {
			if b != nil {
				b.Close()
			}
			t.Fatalf("invalid bridge started: %v,%v", b, err)
		}
	}
	realRandom := rand.Reader
	rand.Reader = bridgeErrorReader{}
	b, err := startFetchBridge(context.Background(), Source{}, "http://example.test/x")
	rand.Reader = realRandom
	if b != nil || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("entropy error=%v,%v", b, err)
	}
	realListen := listenFetchBridge
	listenFetchBridge = func(string, string) (net.Listener, error) { return nil, io.ErrClosedPipe }
	defer func() { listenFetchBridge = realListen }()
	if b, err := startFetchBridge(context.Background(), Source{}, "http://example.test/x"); b != nil || !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("listen error=%v,%v", b, err)
	}
}

func bridgeFixture(t *testing.T, transport lifecycleTransport) (*fetchBridge, func(string) *http.Request) {
	t.Helper()
	root, _ := url.Parse("http://upstream.test/root.ts")
	b := &fetchBridge{root: root, nonce: "nonce", origins: make(map[string]*url.URL), ids: make(map[string]string), work: make(chan struct{}, 8), client: &http.Client{Transport: transport}}
	return b, func(path string) *http.Request {
		u := *root
		u.Path = path
		mapped, err := b.mapURL(&u)
		if err != nil {
			t.Fatal(err)
		}
		return httptest.NewRequest("GET", mapped, nil)
	}
}

func TestBridgeAuthorityTemplatesAndMalformedAuthority(t *testing.T) {
	b := &fetchBridge{nonce: "n", origins: make(map[string]*url.URL), ids: make(map[string]string)}
	if _, err := b.mapURL(&url.URL{Scheme: "http", Host: "[broken"}); err == nil {
		t.Fatal("malformed authority accepted")
	}
	origin := &url.URL{Scheme: "https", Host: "$RepresentationID$.cdn.test:8080"}
	for _, query := range []string{"__n_repr=%zz&__n_query=false&", "__n_repr=&__n_query=false&", "__n_repr=" + strings.Repeat("a", 254) + "&__n_query=false&", "__n_repr=v&", "__n_repr=v&wrong=false&", "__n_repr=v&__n_query=notbool&"} {
		remote := &url.URL{RawQuery: query}
		if err := b.expandHost(remote, origin); err == nil {
			t.Fatalf("invalid authority query accepted: %s", query)
		}
	}
	unresolved := &url.URL{Host: "$RepresentationID$.$Unknown$.test"}
	remote := &url.URL{RawQuery: "__n_repr=v&__n_query=false&"}
	if b.expandHost(remote, unresolved) == nil {
		t.Fatal("unresolved template accepted")
	}
	remote = &url.URL{RawQuery: "__n_repr=v&__n_query=true&token=x"}
	if err := b.expandHost(remote, origin); err != nil || remote.Host != "v.cdn.test:8080" || remote.RawQuery != "token=x" || !remote.ForceQuery {
		t.Fatalf("templated explicit port=%+v,%v", remote, err)
	}
}

func TestBridgeRefusesBadAuthoritySaturationAndRedirect(t *testing.T) {
	b, request := bridgeFixture(t, lifecycleTransport(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("segment")), Header: make(http.Header), Request: &http.Request{URL: &url.URL{Scheme: "file", Path: "/etc/passwd"}}}, nil
	}))
	for _, modify := range []func(*http.Request){func(r *http.Request) { r.URL.Scheme = "https" }, func(r *http.Request) { r.URL.User = url.User("bad") }, func(r *http.Request) { r.URL.Host += ":81" }} {
		req := request("/segment.ts")
		modify(req)
		w := httptest.NewRecorder()
		b.ServeHTTP(w, req)
		if w.Code != 403 {
			t.Fatalf("bad authority status=%d", w.Code)
		}
	}
	req := request("/segment.ts")
	for len(b.work) < cap(b.work) {
		b.work <- struct{}{}
	}
	w := httptest.NewRecorder()
	b.ServeHTTP(w, req)
	if w.Code != 503 {
		t.Fatalf("saturated bridge=%d", w.Code)
	}
	for len(b.work) > 0 {
		<-b.work
	}
	req = request("/segment.ts")
	req.URL.Host = ""
	req.Host = "0.nonce.invalid"
	w = httptest.NewRecorder()
	b.ServeHTTP(w, req)
	if w.Code != 502 || !strings.Contains(w.Body.String(), "redirect refused") {
		t.Fatalf("unsafe redirect=%d,%s", w.Code, w.Body)
	}
	origin := &url.URL{Scheme: "http", Host: "$RepresentationID$.test"}
	mapped, err := b.mapURL(origin)
	if err != nil {
		t.Fatal(err)
	}
	req = httptest.NewRequest("GET", mapped, nil)
	req.URL.RawQuery = ""
	w = httptest.NewRecorder()
	b.ServeHTTP(w, req)
	if w.Code != 403 || !strings.Contains(w.Body.String(), "template refused") {
		t.Fatalf("missing template=%d,%s", w.Code, w.Body)
	}
	if _, err := b.fetch(httptest.NewRequest("GET", "http://example.test/", nil), &url.URL{Scheme: "http", Host: "bad host"}, false); err == nil {
		t.Fatal("invalid upstream request accepted")
	}
}

func TestBridgeHeadRangeAndRejectedManifestResponses(t *testing.T) {
	for _, tc := range []struct {
		name, body, mime string
		first, second    int
		want             int
	}{{"head", "ignored", "video/mp2t", 206, 0, 206}, {"range", "#EXTM3U\n", "application/vnd.apple.mpegurl", 206, 206, 502}, {"too-large", strings.Repeat("x", fetchBridgeManifestLimit+1), "application/dash+xml", 200, 0, 502}, {"not-mpd", "<html/>", "application/dash+xml", 200, 0, 502}} {
		t.Run(tc.name, func(t *testing.T) {
			count := 0
			b, request := bridgeFixture(t, lifecycleTransport(func(req *http.Request) (*http.Response, error) {
				count++
				status := tc.first
				if count == 2 {
					status = tc.second
				}
				return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(tc.body)), Header: http.Header{"Content-Type": []string{tc.mime}, "Etag": []string{"value"}}, Request: req}, nil
			}))
			req := request("/segment.ts")
			if tc.name == "head" {
				req.Method = "HEAD"
			}
			w := httptest.NewRecorder()
			b.ServeHTTP(w, req)
			if w.Code != tc.want {
				t.Fatalf("status=%d,body=%s", w.Code, w.Body)
			}
			if tc.name == "head" && (w.Body.Len() != 0 || w.Header().Get("ETag") != "value") {
				t.Fatalf("HEAD=%s, headers=%v", w.Body, w.Header())
			}
			if tc.name == "range" && count != 2 {
				t.Fatalf("range request not retried: %d", count)
			}
		})
	}
	b, request := bridgeFixture(t, lifecycleTransport(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 206, Body: io.NopCloser(strings.NewReader("TS payload")), Header: http.Header{"Content-Type": []string{"video/mp2t"}, "Content-Range": []string{"bytes 0-9/20"}}, Request: req, ContentLength: 10}, nil
	}))
	w := httptest.NewRecorder()
	b.ServeHTTP(w, request("/segment.ts"))
	if w.Code != 206 || w.Body.String() != "TS payload" || w.Header().Get("Content-Range") != "bytes 0-9/20" {
		t.Fatalf("segment range=%d,%v,%q", w.Code, w.Header(), w.Body.String())
	}
}

type bridgeRepeatReader struct{}

func (bridgeRepeatReader) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = 'x'
	}
	return len(p), nil
}

type bridgeCountWriter struct {
	header http.Header
	status int
	bytes  int64
	fail   bool
}

func (w *bridgeCountWriter) Header() http.Header    { return w.header }
func (w *bridgeCountWriter) WriteHeader(status int) { w.status = status }
func (w *bridgeCountWriter) Write(p []byte) (int, error) {
	if w.fail {
		return 0, io.ErrClosedPipe
	}
	w.bytes += int64(len(p))
	return len(p), nil
}

func TestBridgeSegmentLimitsAndClientWriteFailureReleaseResources(t *testing.T) {
	for _, tc := range []struct {
		name          string
		size, length  int64
		fail, aborted bool
	}{{"declared-too-big", fetchBridgeSegmentLimit + 1, fetchBridgeSegmentLimit + 1, false, false}, {"exact-boundary", fetchBridgeSegmentLimit, -1, false, false}, {"streamed-overflow", fetchBridgeSegmentLimit + 1, -1, false, true}, {"client-disconnect", 1024, 1024, true, true}} {
		t.Run(tc.name, func(t *testing.T) {
			closed := false
			b, request := bridgeFixture(t, lifecycleTransport(func(req *http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: 200, Header: make(http.Header), Request: req, ContentLength: tc.length, Body: &bridgeTrackedBody{Reader: io.LimitReader(bridgeRepeatReader{}, tc.size), close: func() { closed = true }}}, nil
			}))
			w := &bridgeCountWriter{header: make(http.Header), fail: tc.fail}
			aborted := false
			func() {
				defer func() {
					if r := recover(); r != nil {
						if r != http.ErrAbortHandler {
							panic(r)
						}
						aborted = true
					}
				}()
				b.ServeHTTP(w, request("/segment.ts"))
			}()
			if aborted != tc.aborted || !closed || len(b.work) != 0 {
				t.Fatalf("abort=%v want%v closed=%v occupied=%d", aborted, tc.aborted, closed, len(b.work))
			}
			if tc.name == "declared-too-big" && w.status != 502 {
				t.Fatalf("oversized declared segment=%d", w.status)
			}
			if tc.name == "exact-boundary" && w.bytes != fetchBridgeSegmentLimit {
				t.Fatalf("boundary copied=%d", w.bytes)
			}
		})
	}
}

type bridgeTrackedBody struct {
	io.Reader
	close func()
}

func (b *bridgeTrackedBody) Close() error { b.close(); return nil }

type bridgeStalledBody struct {
	prefix *strings.Reader
	done   chan struct{}
	once   sync.Once
}

func (b *bridgeStalledBody) Read(p []byte) (int, error) {
	if b.prefix.Len() > 0 {
		return b.prefix.Read(p)
	}
	<-b.done
	return 0, io.ErrClosedPipe
}
func (b *bridgeStalledBody) Close() error { b.once.Do(func() { close(b.done) }); return nil }

func TestBridgeManifestTimeoutClosesBody(t *testing.T) {
	real := fetchBridgeFetchTimeout
	fetchBridgeFetchTimeout = 20 * time.Millisecond
	defer func() { fetchBridgeFetchTimeout = real }()
	body := &bridgeStalledBody{prefix: strings.NewReader("#EXTM3U\n#" + strings.Repeat("x", 512)), done: make(chan struct{})}
	b, request := bridgeFixture(t, lifecycleTransport(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"application/vnd.apple.mpegurl"}}, Body: body, Request: req}, nil
	}))
	w := httptest.NewRecorder()
	b.ServeHTTP(w, request("/segment.m3u8"))
	if w.Code != 502 || !strings.Contains(w.Body.String(), "exceeds limits") {
		t.Fatalf("timed out manifest=%d,%s", w.Code, w.Body)
	}
	select {
	case <-body.done:
	default:
		t.Fatal("timed out upstream not closed")
	}
}

func TestBridgeCookieDeletionReleasesTrackedSlots(t *testing.T) {
	jar, _ := cookiejar.New(nil)
	j := &fetchBridgeJar{jar: jar, keys: make(map[string]bool)}
	u, _ := url.Parse("https://example.test/a/x")
	for _, c := range []*http.Cookie{{Name: "age", Value: "v"}, {Name: "expiry", Value: "v"}} {
		j.SetCookies(u, []*http.Cookie{c})
	}
	j.SetCookies(u, []*http.Cookie{{Name: "age", MaxAge: -1}, {Name: "expiry", Expires: time.Now().Add(-time.Hour)}})
	if len(j.keys) != 0 || len(j.Cookies(u)) != 0 {
		t.Fatalf("deleted cookies retained keys=%v,cookies=%v", j.keys, j.Cookies(u))
	}
}
