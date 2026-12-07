// SPDX-License-Identifier: AGPL-3.0-or-later
// XC_VM_Fanout — https://github.com/Vateron-Media/XC_VM_Fanout
// See LICENSE and LICENSE-ADDITIONAL-TERMS.md

package puller

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/dlog"
)

func bridgeTestClient(t *testing.T, bridge *fetchBridge) *http.Client {
	t.Helper()
	proxy, err := url.Parse(bridge.proxy)
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(proxy)}, Timeout: 5 * time.Second}
	t.Cleanup(client.CloseIdleConnections)
	return client
}

func TestStrictFfmpegUsesGuardedFetchBridge(t *testing.T) {
	for _, blockPrivate := range []bool{false, true} {
		t.Run(fmt.Sprint("block_private=", blockPrivate), func(t *testing.T) {
			bin, args := argRecorder(t)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = runFfmpeg(ctx, Source{
				FfmpegBin: bin, Guarded: true, BlockPrivate: blockPrivate, Cookie: "sid=SECRET", Headers: []string{"X-Token: TOKEN"},
				Proxy: "http://proxy-user:proxy-password@127.0.0.1:9",
			}, "https://provider.example/live/user/password/42.m3u8?token=TOKEN", time.Second, 12032, func([]byte) {})
			got := args()
			input, err := url.Parse(argValue(t, got, "-i"))
			if err != nil || input.Scheme != "http" || !strings.HasSuffix(input.Hostname(), ".invalid") || input.User != nil {
				t.Fatalf("unguarded child input %q: %v", input, err)
			}
			proxy, err := url.Parse(argValue(t, got, "-http_proxy"))
			if err != nil || proxy.Scheme != "http" || proxy.Hostname() != "127.0.0.1" || proxy.User != nil {
				t.Fatalf("child proxy %q: %v", proxy, err)
			}
			if hasArg(got, "-headers") || strings.Contains(strings.Join(got, " "), "proxy-password") {
				t.Fatal("provider headers or upstream proxy credentials reached ffmpeg")
			}
			if argValue(t, got, "-protocol_whitelist") != "http,tcp,crypto" || !hasArg(got, "-format_whitelist") {
				t.Fatal("strict child has no protocol/demuxer limits")
			}
		})
	}
}

func TestFetchBridgeScopesCredentialsAndRewritesRanges(t *testing.T) {
	var mu sync.Mutex
	var ranges []string
	var foreignCredential bool
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.URL.Path == "/dir/master.m3u8" {
			ranges = append(ranges, r.Header.Get("Range"))
			if r.Header.Get("Cookie") != "sid=SECRET" || r.Header.Get("X-Provider-Token") != "TOKEN" {
				t.Error("configured source credentials were lost")
			}
			body := "#EXTM3U\n#EXT-X-TARGETDURATION:1\n#EXTINF:1.0,\nhttp://1.1.1.1/a.ts\n#EXT-X-ENDLIST\n"
			w.Header().Set("Content-Type", "application/vnd.apple.mpegurl")
			if r.Header.Get("Range") != "" {
				w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", len(body)-1, len(body)))
				w.WriteHeader(http.StatusPartialContent)
			}
			_, _ = io.WriteString(w, body)
			return
		}
		foreignCredential = r.Header.Get("Cookie") != "" || r.Header.Get("X-Provider-Token") != "" || r.Header.Get("Authorization") != ""
		_, _ = io.WriteString(w, "segment")
	}))
	defer proxy.Close()
	bridge, err := startFetchBridge(context.Background(), Source{
		BlockPrivate: true, Proxy: proxy.URL, Cookie: "sid=SECRET", Headers: []string{"X-Provider-Token: TOKEN"},
	}, "http://user:password@8.8.8.8/dir/master.m3u8")
	if err != nil {
		t.Fatal(err)
	}
	defer bridge.Close()
	client := bridgeTestClient(t, bridge)
	req, _ := http.NewRequest(http.MethodGet, bridge.input, nil)
	req.Header.Set("Range", "bytes=0-")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil || resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Range") != "" {
		t.Fatalf("rewritten manifest status=%d, range=%q, body=%q, err=%v", resp.StatusCode, resp.Header.Get("Content-Range"), manifest, err)
	}
	var segment string
	for _, line := range strings.Split(string(manifest), "\n") {
		if strings.HasPrefix(line, "http://") {
			segment = line
		}
	}
	if segment == "" || strings.Contains(segment, "1.1.1.1") || strings.Contains(segment, "password") {
		t.Fatalf("segment URL was not mapped: %q", segment)
	}
	resp, err = client.Get(segment)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil || string(body) != "segment" {
		t.Fatalf("segment %q: %v", body, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(ranges) != 2 || ranges[0] != "bytes=0-" || ranges[1] != "" || foreignCredential {
		t.Fatalf("upstream ranges=%v, foreign credentials=%v", ranges, foreignCredential)
	}
}

func TestFetchBridgeRefusesUnregisteredPrivateAndUnsafeRequests(t *testing.T) {
	bridge, err := startFetchBridge(context.Background(), Source{BlockPrivate: true}, "http://8.8.8.8/source.ts")
	if err != nil {
		t.Fatal(err)
	}
	defer bridge.Close()
	private, _ := url.Parse("http://127.0.0.1:1/private.ts")
	mapped, err := bridge.mapURL(private)
	if err != nil {
		t.Fatal(err)
	}
	client := bridgeTestClient(t, bridge)
	for _, tc := range []struct {
		method, target string
		status         int
	}{
		{http.MethodGet, mapped, http.StatusBadGateway},
		{http.MethodGet, "http://8.8.8.8/escape.ts", http.StatusForbidden},
		{http.MethodConnect, bridge.input, http.StatusMethodNotAllowed},
		{http.MethodPost, bridge.input, http.StatusMethodNotAllowed},
	} {
		req, _ := http.NewRequest(tc.method, tc.target, nil)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != tc.status {
			t.Errorf("%s %s: %d, want %d", tc.method, tc.target, resp.StatusCode, tc.status)
		}
	}
	for _, raw := range []string{"file:///etc/passwd", "data:text/plain,secret", "ftp://8.8.8.8/x"} {
		u, _ := url.Parse(raw)
		if _, err := bridge.mapURL(u); err == nil {
			t.Errorf("unsafe URL mapped: %s", raw)
		}
	}
	for i := 0; i < fetchBridgeOriginLimit; i++ {
		u, _ := url.Parse(fmt.Sprintf("http://source-%d.example/x", i))
		_, _ = bridge.mapURL(u)
	}
	if len(bridge.origins) != fetchBridgeOriginLimit {
		t.Fatalf("origin registry size=%d", len(bridge.origins))
	}
	if _, err := bridge.mapURL(&url.URL{Scheme: "http", Host: "one-more.example"}); err == nil {
		t.Fatal("origin registry overflow accepted")
	}
}

func TestFetchBridgeTerminatesTLSInParent(t *testing.T) {
	var upgradedCredentials atomic.Bool
	origin := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Cookie") == "sid=SECRET" && r.Header.Get("X-Provider-Token") == "TOKEN" {
			upgradedCredentials.Store(true)
		}
		_, _ = io.WriteString(w, "media")
	}))
	defer origin.Close()
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect {
			http.Error(w, "CONNECT expected", http.StatusBadRequest)
			return
		}
		upstream, err := net.Dial("tcp", origin.Listener.Addr().String())
		if err != nil {
			http.Error(w, "fixture unavailable", http.StatusBadGateway)
			return
		}
		client, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			upstream.Close()
			return
		}
		_, _ = io.WriteString(client, "HTTP/1.1 200 Connection Established\r\n\r\n")
		go func() { _, _ = io.Copy(upstream, client); upstream.Close() }()
		_, _ = io.Copy(client, upstream)
		client.Close()
	}))
	defer proxy.Close()
	for _, insecure := range []bool{false, true} {
		bridge, err := startFetchBridge(context.Background(), Source{BlockPrivate: true, Proxy: proxy.URL, Insecure: insecure}, "https://8.8.8.8/media.ts")
		if err != nil {
			t.Fatal(err)
		}
		resp, err := bridgeTestClient(t, bridge).Get(bridge.input)
		if err != nil {
			bridge.Close()
			t.Fatal(err)
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		bridge.Close()
		want := http.StatusBadGateway
		if insecure {
			want = http.StatusOK
		}
		if resp.StatusCode != want || (insecure && (err != nil || string(body) != "media")) {
			t.Fatalf("insecure=%v: status=%d body=%q err=%v", insecure, resp.StatusCode, body, err)
		}
	}
	bridge, err := startFetchBridge(context.Background(), Source{BlockPrivate: true, Proxy: proxy.URL, Insecure: true, Cookie: "sid=SECRET", Headers: []string{"X-Provider-Token: TOKEN"}}, "http://8.8.8.8/media.ts")
	if err != nil {
		t.Fatal(err)
	}
	defer bridge.Close()
	secure, _ := url.Parse("https://8.8.8.8/media.ts")
	mapped, err := bridge.mapURL(secure)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := bridgeTestClient(t, bridge).Get(mapped)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !upgradedCredentials.Load() {
		t.Fatal("same-host HTTP to HTTPS upgrade lost configured credentials")
	}
}

func TestFetchBridgeConfiguredCredentialsNeverDowngrade(t *testing.T) {
	var leaked atomic.Bool
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		leaked.Store(r.Header.Get("Cookie") != "" || r.Header.Get("X-Provider-Token") != "")
		_, _ = io.WriteString(w, "media")
	}))
	defer proxy.Close()
	bridge, err := startFetchBridge(context.Background(), Source{BlockPrivate: true, Proxy: proxy.URL, Cookie: "sid=SECRET", Headers: []string{"X-Provider-Token: TOKEN"}}, "https://8.8.8.8/media.ts")
	if err != nil {
		t.Fatal(err)
	}
	defer bridge.Close()
	plain, _ := url.Parse("http://8.8.8.8/media.ts")
	mapped, err := bridge.mapURL(plain)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := bridgeTestClient(t, bridge).Get(mapped)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if leaked.Load() {
		t.Fatal("HTTPS credentials reached a same-host plain HTTP child")
	}
}

func TestRealFfmpegBridgeExpandsDASHAuthorityTemplates(t *testing.T) {
	bin, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("no real ffmpeg")
	}
	dir := t.TempDir()
	mpd := filepath.Join(dir, "index.mpd")
	if out, err := exec.Command(bin, "-nostdin", "-hide_banner", "-loglevel", "error", "-f", "lavfi", "-i", "testsrc=size=64x64:rate=5:duration=2", "-c:v", "mpeg4", "-bf", "0", "-g", "5", "-f", "dash", "-seg_duration", "1", "-use_template", "1", "-use_timeline", "0", mpd).CombinedOutput(); err != nil {
		t.Skipf("no DASH fixture encoder: %v: %s", err, out)
	}
	data, err := os.ReadFile(mpd)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"1.1.1.1", "2001:4860:4860::8888", "127.0.0.1"} {
		t.Run(id, func(t *testing.T) {
			body := strings.Replace(string(data), `<Representation id="0"`, `<Representation id="`+id+`"`, 1)
			body = strings.ReplaceAll(body, `initialization="init-stream$RepresentationID$.m4s"`, `initialization="http://$RepresentationID$/init-stream0.m4s?sig=a%2Bb%2f%3D&amp;x=1&amp;x=2"`)
			body = strings.ReplaceAll(body, `media="chunk-stream$RepresentationID$-$Number%05d$.m4s"`, `media="http://$RepresentationID$/chunk-stream0-$Number%05d$.m4s?sig=a%2Bb%2f%3D&amp;x=1&amp;x=2"`)
			var privateGets, signedGets atomic.Int64
			var changedSignature atomic.Bool
			proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, ".mpd") {
					w.Header().Set("Content-Type", "application/dash+xml")
					_, _ = io.WriteString(w, body)
					return
				}
				if r.URL.Hostname() == "127.0.0.1" {
					privateGets.Add(1)
				}
				signedGets.Add(1)
				if r.URL.RawQuery != "sig=a%2Bb%2f%3D&x=1&x=2" {
					changedSignature.Store(true)
				}
				payload, err := os.ReadFile(filepath.Join(dir, filepath.Base(r.URL.Path)))
				if err != nil {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				_, _ = w.Write(payload)
			}))
			defer proxy.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			var count int
			err := runFfmpeg(ctx, Source{BlockPrivate: true, FfmpegBin: bin, Proxy: proxy.URL}, "http://8.8.8.8/index.mpd", 3*time.Second, 12032, func(p []byte) { count += len(p) })
			if id == "127.0.0.1" {
				if privateGets.Load() != 0 || count != 0 || err == nil || err == io.EOF {
					t.Fatalf("private template escaped: fetches=%d bytes=%d err=%v", privateGets.Load(), count, err)
				}
			} else if (err != nil && err != io.EOF) || count == 0 || signedGets.Load() == 0 || changedSignature.Load() {
				t.Fatalf("authority template failed: bytes=%d signed fetches=%d signature changed=%v err=%v", count, signedGets.Load(), changedSignature.Load(), err)
			}
		})
	}
}

func TestFetchBridgeAuthorityExpansionRejectsInjection(t *testing.T) {
	bridge := &fetchBridge{nonce: "fixture", origins: make(map[string]*url.URL), ids: make(map[string]string)}
	origin, _ := url.Parse("http://$RepresentationID$/resource?sig=a%2Bb%2f&x=1&x=2")
	mapped, err := bridge.mapURL(origin)
	if err != nil {
		t.Fatal(err)
	}
	for _, value := range []string{"x/y", "x@y", "x?y", "x#y", "x\\y", "x\ny", "$Number$", "host:123"} {
		local, _ := url.Parse(mapped)
		local.RawQuery = strings.Replace(local.RawQuery, "$RepresentationID$", url.QueryEscape(value), 1)
		if err := bridge.expandHost(local, origin); err == nil {
			t.Errorf("host injection accepted: %q", value)
		}
	}
	local, _ := url.Parse(mapped)
	local.RawQuery = "sig=a%2Bb%2f&x=1&x=2"
	if err := bridge.expandHost(local, origin); err == nil {
		t.Fatal("missing template metadata accepted")
	}
	local, _ = url.Parse(mapped)
	local.RawQuery = strings.Replace(local.RawQuery, "$RepresentationID$", "1.1.1.1", 1)
	if err := bridge.expandHost(local, origin); err != nil || local.Host != "1.1.1.1" || local.RawQuery != "sig=a%2Bb%2f&x=1&x=2" {
		t.Fatalf("safe expansion changed signed query: %s %v", local, err)
	}
}

func TestFetchBridgeCookiesDoNotCrossPorts(t *testing.T) {
	var foreign atomic.Bool
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Port() == "81" {
			foreign.Store(r.Header.Get("Cookie") != "")
		} else {
			http.SetCookie(w, &http.Cookie{Name: "session", Value: "SECRET", Path: "/"})
		}
		_, _ = io.WriteString(w, "media")
	}))
	defer proxy.Close()
	bridge, err := startFetchBridge(context.Background(), Source{BlockPrivate: true, Proxy: proxy.URL}, "http://8.8.8.8:80/source.ts")
	if err != nil {
		t.Fatal(err)
	}
	defer bridge.Close()
	client := bridgeTestClient(t, bridge)
	resp, err := client.Get(bridge.input)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	other, _ := url.Parse("http://8.8.8.8:81/other.ts")
	mapped, err := bridge.mapURL(other)
	if err != nil {
		t.Fatal(err)
	}
	resp, err = client.Get(mapped)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if foreign.Load() {
		t.Fatal("an upstream Set-Cookie crossed to another port")
	}
	if len(bridge.client.Jar.Cookies(other)) != 0 {
		t.Fatal("another port retained an upstream cookie")
	}
	secure, _ := url.Parse("https://8.8.8.8:80/source.ts")
	if len(bridge.client.Jar.Cookies(secure)) != 0 {
		t.Fatal("another scheme retained an upstream cookie")
	}
}

func TestFetchBridgeKeepsRedirectedRelativeBase(t *testing.T) {
	var leaked atomic.Bool
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Hostname() == "8.8.8.8" {
			http.Redirect(w, r, "http://1.1.1.1/new/path/master.m3u8", http.StatusFound)
			return
		}
		if r.Header.Get("Cookie") != "" {
			leaked.Store(true)
		}
		if r.URL.Path == "/new/a.ts" {
			_, _ = io.WriteString(w, "segment")
			return
		}
		w.Header().Set("Content-Type", "application/vnd.apple.mpegurl")
		_, _ = io.WriteString(w, "#EXTM3U\n#EXT-X-TARGETDURATION:1\n#EXTINF:1.0,\n../a.ts\n#EXT-X-ENDLIST\n")
	}))
	defer proxy.Close()
	bridge, err := startFetchBridge(context.Background(), Source{BlockPrivate: true, Proxy: proxy.URL, Cookie: "sid=SECRET"}, "http://8.8.8.8/old.m3u8")
	if err != nil {
		t.Fatal(err)
	}
	defer bridge.Close()
	client := bridgeTestClient(t, bridge)
	resp, err := client.Get(bridge.input)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil || resp.StatusCode != http.StatusOK || resp.Request.URL.Path != "/new/path/master.m3u8" {
		t.Fatalf("redirect base=%s status=%d err=%v", resp.Request.URL, resp.StatusCode, err)
	}
	var segment string
	for _, line := range strings.Split(string(body), "\n") {
		if strings.HasPrefix(line, "http://") {
			segment = line
		}
	}
	resp, err = client.Get(segment)
	if err != nil {
		t.Fatal(err)
	}
	body, err = io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil || string(body) != "segment" || leaked.Load() {
		t.Fatalf("relative segment=%q, leaked cookie=%v, err=%v", body, leaked.Load(), err)
	}
}

func TestFetchBridgeRewritesGenericDASHAfterLongWhitespace(t *testing.T) {
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = io.WriteString(w, strings.Repeat(" ", 513)+`<MPD xmlns="urn:mpeg:dash:schema:mpd:2011"><BaseURL>http://1.1.1.1/media/</BaseURL><Period/></MPD>`)
	}))
	defer proxy.Close()
	bridge, err := startFetchBridge(context.Background(), Source{BlockPrivate: true, Proxy: proxy.URL}, "http://8.8.8.8/generic")
	if err != nil {
		t.Fatal(err)
	}
	defer bridge.Close()
	resp, err := bridgeTestClient(t, bridge).Get(bridge.input)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil || resp.StatusCode != http.StatusOK || strings.Contains(string(body), "1.1.1.1") || !strings.Contains(string(body), ".invalid") {
		t.Fatalf("generic DASH was not rewritten: status=%d, body=%q, err=%v", resp.StatusCode, body, err)
	}
}

func TestFetchBridgeCloseCancelsUpstreamFetch(t *testing.T) {
	started, stopped := make(chan struct{}), make(chan struct{})
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		close(started)
		<-r.Context().Done()
		close(stopped)
	}))
	defer proxy.Close()
	bridge, err := startFetchBridge(context.Background(), Source{BlockPrivate: true, Proxy: proxy.URL}, "http://8.8.8.8/stream.ts")
	if err != nil {
		t.Fatal(err)
	}
	defer bridge.Close()
	client := bridgeTestClient(t, bridge)
	done := make(chan struct{})
	go func() {
		resp, _ := client.Get(bridge.input)
		if resp != nil {
			resp.Body.Close()
		}
		close(done)
	}()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("upstream fetch never started")
	}
	bridge.Close()
	select {
	case <-stopped:
	case <-time.After(3 * time.Second):
		t.Fatal("upstream fetch survived bridge closure")
	}
	<-done
}

func TestFetchBridgeCookieJarIsBoundedAndOriginScoped(t *testing.T) {
	jar, _ := cookiejar.New(nil)
	j := &fetchBridgeJar{jar: jar, keys: make(map[string]bool)}
	u, _ := url.Parse("https://provider.example.com/source")
	j.SetCookies(u, []*http.Cookie{{Name: "foreign", Value: "SECRET", Domain: ".com"}})
	if len(j.Cookies(u)) != 0 {
		t.Fatal("superdomain cookie accepted")
	}
	for i := 0; i < 2*fetchBridgeCookieLimit; i++ {
		j.SetCookies(u, []*http.Cookie{{Name: fmt.Sprintf("session-%d", i), Value: "TOKEN", Path: "/"}})
		if len(j.keys) > fetchBridgeCookieLimit || len(j.Cookies(u)) > fetchBridgeCookieLimit {
			t.Fatal("upstream cookie jar grew beyond its limit")
		}
	}
	other, _ := url.Parse("http://provider.example.com/source")
	if len(j.Cookies(other)) != 0 {
		t.Fatal("upstream cookies crossed schemes")
	}
}

func TestFetchBridgeRegistryRetainsOnlyAuthority(t *testing.T) {
	bridge := &fetchBridge{nonce: "fixture", origins: make(map[string]*url.URL), ids: make(map[string]string)}
	u, _ := url.Parse("https://user:password@8.8.8.8/" + strings.Repeat("p", 8192) + "?token=" + strings.Repeat("q", 8192) + "#fragment%2F")
	if _, err := bridge.mapURL(u); err != nil {
		t.Fatal(err)
	}
	for _, origin := range bridge.origins {
		if origin.Path != "" || origin.RawPath != "" || origin.RawQuery != "" || origin.Fragment != "" || origin.RawFragment != "" {
			t.Fatal("origin registry retained path, query or fragment fields")
		}
		if origin.String() != "https://user:password@8.8.8.8" || bridge.authorityBytes != len(origin.String()) {
			t.Fatal("origin registry budget does not match stored authority")
		}
	}
}

func TestFetchBridgeCookiesRejectOversizedDefaultPathAndRaw(t *testing.T) {
	jar, _ := cookiejar.New(nil)
	j := &fetchBridgeJar{jar: jar, keys: make(map[string]bool)}
	u, _ := url.Parse("https://provider.example/" + strings.Repeat("x", 4097) + "/file")
	j.SetCookies(u, []*http.Cookie{{Name: "session", Value: "TOKEN"}})
	if len(j.Cookies(u)) != 0 || len(j.keys) != 0 {
		t.Error("short cookie retained an oversized default path")
	}
	u, _ = url.Parse("https://provider.example/")
	j.SetCookies(u, []*http.Cookie{{Name: "raw", Value: "TOKEN", Raw: strings.Repeat("x", 4097)}})
	if len(j.Cookies(u)) != 0 {
		t.Error("short cookie retained oversized raw header storage")
	}
}

func TestFetchBridgeFailedRangeRefetchReturnsCleanError(t *testing.T) {
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") == "" {
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				conn.Close()
			}
			return
		}
		w.Header().Set("Content-Type", "application/vnd.apple.mpegurl")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = io.WriteString(w, "#EXTM3U\n#EXT-X-TARGETDURATION:1\n#EXTINF:1.0,\na.ts\n#EXT-X-ENDLIST\n")
	}))
	defer proxy.Close()
	bridge, err := startFetchBridge(context.Background(), Source{BlockPrivate: true, Proxy: proxy.URL}, "http://8.8.8.8/master.m3u8")
	if err != nil {
		t.Fatal(err)
	}
	defer bridge.Close()
	req, _ := http.NewRequest(http.MethodGet, bridge.input, nil)
	req.Header.Set("Range", "bytes=0-")
	resp, err := bridgeTestClient(t, bridge).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, err = io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil || resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("failed range refetch: status=%d err=%v", resp.StatusCode, err)
	}
}

func TestRealFfmpegBridgeBlocksPrivateTLSAndCredentialEscapes(t *testing.T) {
	bin, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("no real ffmpeg")
	}
	segment, err := exec.Command(bin, "-nostdin", "-hide_banner", "-loglevel", "error", "-f", "lavfi", "-i", "testsrc=size=64x64:rate=5:duration=2", "-c:v", "mpeg2video", "-f", "mpegts", "-").Output()
	if err != nil {
		t.Skipf("no fixture encoder: %v", err)
	}
	logs := captureLog(t)
	dlog.EnableCats("puller")
	defer dlog.Enable(false)
	for _, kind := range []string{"cross-origin", "private", "tls-default", "tls-optout"} {
		t.Run(kind, func(t *testing.T) {
			var rootGets, privateGets, tlsGets, connects atomic.Int64
			var foreignCredential atomic.Bool
			victim := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				privateGets.Add(1)
				w.WriteHeader(http.StatusNotFound)
			}))
			defer victim.Close()
			tlsOrigin := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				tlsGets.Add(1)
				if r.Header.Get("Cookie") != "" || r.Header.Get("Authorization") != "" || r.Header.Get("X-Provider-Token") != "" {
					foreignCredential.Store(true)
				}
				if strings.HasSuffix(r.URL.Path, ".ts") {
					w.Header().Set("Content-Type", "video/mp2t")
					_, _ = w.Write(segment)
					return
				}
				w.Header().Set("Content-Type", "application/vnd.apple.mpegurl")
				_, _ = io.WriteString(w, "#EXTM3U\n#EXT-X-TARGETDURATION:2\n#EXTINF:2.0,\na.ts\n#EXT-X-ENDLIST\n")
			}))
			defer tlsOrigin.Close()
			proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodConnect {
					connects.Add(1)
					upstream, err := net.Dial("tcp", tlsOrigin.Listener.Addr().String())
					if err != nil {
						w.WriteHeader(http.StatusBadGateway)
						return
					}
					client, _, err := w.(http.Hijacker).Hijack()
					if err != nil {
						upstream.Close()
						return
					}
					_, _ = io.WriteString(client, "HTTP/1.1 200 Connection Established\r\n\r\n")
					go func() { _, _ = io.Copy(upstream, client); upstream.Close() }()
					_, _ = io.Copy(client, upstream)
					client.Close()
					return
				}
				if r.URL.Hostname() == "127.0.0.1" {
					privateGets.Add(1)
					w.WriteHeader(http.StatusNotFound)
					return
				}
				if strings.HasSuffix(r.URL.Path, ".ts") {
					if r.Header.Get("Cookie") != "" || r.Header.Get("Authorization") != "" || r.Header.Get("X-Provider-Token") != "" {
						foreignCredential.Store(true)
					}
					w.Header().Set("Content-Type", "video/mp2t")
					_, _ = w.Write(segment)
					return
				}
				rootGets.Add(1)
				w.Header().Set("Content-Type", "application/vnd.apple.mpegurl")
				if kind == "cross-origin" {
					_, _ = io.WriteString(w, "#EXTM3U\n#EXT-X-TARGETDURATION:2\n#EXTINF:2.0,\nhttp://1.1.1.1/a.ts\n#EXT-X-ENDLIST\n")
				} else {
					target := "https://1.1.1.1/secure.m3u8"
					if kind == "private" {
						target = victim.URL + "/private.m3u8"
					}
					_, _ = fmt.Fprintf(w, "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1000000\n%s\n", target)
				}
			}))
			defer proxy.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			var output []byte
			err := runFfmpeg(ctx, Source{
				BlockPrivate: true, FfmpegBin: bin, Proxy: proxy.URL, Insecure: kind == "tls-optout",
				Cookie: "sid=SECRET", Headers: []string{"X-Provider-Token: TOKEN"},
			}, "http://user:password@8.8.8.8/master.m3u8", 3*time.Second, 12032, func(p []byte) { output = append(output, p...) })
			positive := kind == "cross-origin" || kind == "tls-optout"
			if positive && ((err != nil && err != io.EOF) || len(output) == 0) {
				t.Fatalf("guarded %s failed: %v, bytes=%d\n%s", kind, err, len(output), logs.String())
			}
			if !positive && (err == nil || err == io.EOF || len(output) != 0) {
				t.Fatalf("guarded %s escaped: err=%v, bytes=%d", kind, err, len(output))
			}
			if rootGets.Load() == 0 || privateGets.Load() != 0 || foreignCredential.Load() {
				t.Fatalf("root=%d private=%d leaked credentials=%v", rootGets.Load(), privateGets.Load(), foreignCredential.Load())
			}
			if strings.HasPrefix(kind, "tls-") && (connects.Load() == 0 || (kind == "tls-default" && tlsGets.Load() != 0)) {
				t.Fatalf("TLS child was not verified: CONNECT=%d, TLS GET=%d", connects.Load(), tlsGets.Load())
			}
		})
	}
}

func TestRealFfmpegBridgeServesDASH(t *testing.T) {
	bin, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("no real ffmpeg")
	}
	dir := t.TempDir()
	manifest := filepath.Join(dir, "index.mpd")
	if out, err := exec.Command(bin, "-nostdin", "-hide_banner", "-loglevel", "error", "-f", "lavfi", "-i", "testsrc=size=64x64:rate=5:duration=4", "-c:v", "mpeg4", "-bf", "0", "-g", "5", "-f", "dash", "-seg_duration", "1", "-use_template", "1", "-use_timeline", "0", manifest).CombinedOutput(); err != nil {
		t.Skipf("no DASH fixture encoder: %v: %s", err, out)
	}
	logs := captureLog(t)
	dlog.EnableCats("puller")
	defer dlog.Enable(false)
	manifestBody, err := os.ReadFile(manifest)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	var escaped atomic.Bool
	accepted := make(chan struct{})
	go func() {
		conn, err := listener.Accept()
		if err == nil {
			escaped.Store(true)
			conn.Close()
		}
		close(accepted)
	}()
	unsafe := strings.Replace(string(manifestBody), `<Representation id="0"`, `<Representation id="tcp://`+listener.Addr().String()+`/escape"`, 1)
	if unsafe == string(manifestBody) {
		t.Fatal("DASH fixture has no expected representation")
	}
	unsafe = regexp.MustCompile(`media="[^"]*"`).ReplaceAllLiteralString(unsafe, `media="$RepresentationID$"`)
	unsafe = regexp.MustCompile(`initialization="[^"]*"`).ReplaceAllString(unsafe, `initialization="http://8.8.8.8/dash/init-stream0.m4s"`)
	var initGets atomic.Int64
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/unsafe.mpd") {
			w.Header().Set("Content-Type", "application/dash+xml")
			_, _ = io.WriteString(w, unsafe)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/init-stream0.m4s") {
			initGets.Add(1)
		}
		body, err := os.ReadFile(filepath.Join(dir, filepath.Base(r.URL.Path)))
		if err != nil {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if strings.HasSuffix(r.URL.Path, ".mpd") {
			w.Header().Set("Content-Type", "application/dash+xml")
		}
		_, _ = w.Write(body)
	}))
	defer proxy.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var output []byte
	err = runFfmpeg(ctx, Source{BlockPrivate: true, FfmpegBin: bin, Proxy: proxy.URL}, "http://8.8.8.8/dash/index.mpd", 3*time.Second, 12032, func(p []byte) { output = append(output, p...) })
	if (err != nil && err != io.EOF) || len(output) == 0 || output[0] != 0x47 {
		t.Fatalf("guarded DASH delivered %d bytes: %v\n%s", len(output), err, logs.String())
	}
	previousInit := initGets.Load()
	output = nil
	_ = runFfmpeg(ctx, Source{BlockPrivate: true, FfmpegBin: bin, Proxy: proxy.URL}, "http://8.8.8.8/dash/unsafe.mpd", time.Second, 12032, func(p []byte) { output = append(output, p...) })
	listener.Close()
	<-accepted
	if escaped.Load() {
		t.Fatal("DASH template substitution opened a raw TCP connection")
	}
	if initGets.Load() <= previousInit {
		t.Fatalf("unsafe DASH representation never reached its valid init segment\n%s", logs.String())
	}
}

func TestRealFfmpegUsesGuardedFetchBridge(t *testing.T) {
	logs := captureLog(t)
	dlog.EnableCats("puller")
	defer dlog.Enable(false)
	bin, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("no real ffmpeg")
	}
	segment, err := exec.Command(bin, "-nostdin", "-hide_banner", "-loglevel", "error", "-f", "lavfi", "-i", "testsrc=size=64x64:rate=5:duration=2", "-c:v", "mpeg2video", "-f", "mpegts", "-").Output()
	if err != nil {
		t.Skipf("no fixture encoder: %v", err)
	}
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/a.ts") {
			w.Header().Set("Content-Type", "video/mp2t")
			_, _ = w.Write(segment)
			return
		}
		w.Header().Set("Content-Type", "application/vnd.apple.mpegurl")
		_, _ = io.WriteString(w, "#EXTM3U\n#EXT-X-TARGETDURATION:2\n#EXTINF:2.0,\na.ts\n#EXT-X-ENDLIST\n")
	}))
	defer proxy.Close()
	t.Setenv("no_proxy", "*")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var output []byte
	err = runFfmpeg(ctx, Source{BlockPrivate: true, FfmpegBin: bin, Proxy: proxy.URL}, "http://8.8.8.8/dir/master.m3u8", 3*time.Second, 12032, func(p []byte) { output = append(output, p...) })
	if (err != nil && err != io.EOF) || len(output) == 0 || output[0] != 0x47 {
		t.Fatalf("guarded real ffmpeg delivered %d bytes: %v\n%s", len(output), err, logs.String())
	}

	output = nil
	err = runFfmpeg(ctx, Source{Guarded: true, FfmpegBin: bin}, proxy.URL+"/dir/master.m3u8", 3*time.Second, 12032, func(p []byte) { output = append(output, p...) })
	if (err != nil && err != io.EOF) || len(output) == 0 || output[0] != 0x47 {
		t.Fatalf("guarded local ffmpeg delivered %d bytes: %v\n%s", len(output), err, logs.String())
	}
}
