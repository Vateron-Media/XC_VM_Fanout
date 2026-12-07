package netguard

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestResolverFailuresAndPinnedDial(t *testing.T) {
	old := lookupSourceIPs
	t.Cleanup(func() { lookupSourceIPs = old })
	sentinel := errors.New("DNS unavailable")
	for _, tc := range []struct {
		name string
		ips  []net.IPAddr
		err  error
	}{
		{"lookup error", nil, sentinel}, {"empty answer", nil, nil},
		{"private answer", []net.IPAddr{{IP: net.ParseIP("127.0.0.1")}}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lookupSourceIPs = func(context.Context, string) ([]net.IPAddr, error) { return tc.ips, tc.err }
			if _, err := publicIPs(context.Background(), "fixture.invalid"); err == nil {
				t.Fatal("invalid DNS answer accepted")
			}
		})
	}
	lookupSourceIPs = func(context.Context, string) ([]net.IPAddr, error) {
		return []net.IPAddr{{IP: net.ParseIP("8.8.8.8")}, {IP: net.ParseIP("1.1.1.1")}}, nil
	}
	var dialled []string
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	dial := PublicDialContext(func(_ context.Context, _ string, address string) (net.Conn, error) {
		dialled = append(dialled, address)
		if len(dialled) == 1 {
			return nil, sentinel
		}
		return a, nil
	})
	if conn, err := dial(context.Background(), "tcp", "fixture.invalid:443"); err != nil || conn != a || strings.Join(dialled, ",") != "8.8.8.8:443,1.1.1.1:443" {
		t.Fatalf("pinned dial: %v %v %v", conn, err, dialled)
	}
	dial = PublicDialContext(func(context.Context, string, string) (net.Conn, error) { return nil, sentinel })
	if _, err := dial(context.Background(), "tcp", "fixture.invalid:80"); !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
	if _, err := dial(context.Background(), "tcp", "malformed"); err == nil {
		t.Fatal("bad authority accepted")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := PublicDialContext(nil)(ctx, "tcp", "fixture.invalid:80"); err == nil {
		t.Fatal("cancelled dial succeeded")
	}
	if err := CheckURL(context.Background(), &url.URL{Scheme: "https", Host: "fixture.invalid"}, true); err != nil {
		t.Fatal(err)
	}
	if public(nil) {
		t.Fatal("invalid IP considered public")
	}
	guard := &Transport{}
	if ips, err := guard.resolvePublic(context.Background(), "fixture.invalid"); err != nil || len(ips) != 2 {
		t.Fatalf("default lookup: %v %v", ips, err)
	}
	for _, tc := range []struct {
		ips []net.IP
		err error
	}{{nil, sentinel}, {nil, nil}, {[]net.IP{net.ParseIP("127.0.0.1")}, nil}} {
		guard.lookupIP = func(context.Context, string) ([]net.IP, error) { return tc.ips, tc.err }
		if _, err := guard.resolvePublic(context.Background(), "fixture.invalid"); err == nil {
			t.Fatal("unsafe lookup accepted")
		}
	}
}

func TestTransportValidationAndDefaults(t *testing.T) {
	old := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = old })
	called := false
	http.DefaultTransport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		called = true
		return &http.Response{StatusCode: 204, Body: http.NoBody}, nil
	})
	r, _ := http.NewRequest("GET", "http://example.invalid", nil)
	if _, err := (&Transport{}).RoundTrip(r); err != nil || !called {
		t.Fatal(err)
	}
	if _, err := (&Transport{}).RoundTrip(&http.Request{}); err == nil {
		t.Fatal("nil URL accepted")
	}
	proxyErr := errors.New("proxy configuration")
	base := &http.Transport{Proxy: func(*http.Request) (*url.URL, error) { return nil, proxyErr }}
	guard := &Transport{Base: base, BlockPrivate: true}
	if _, err := guard.RoundTrip(r); !errors.Is(err, proxyErr) {
		t.Fatal(err)
	}
	base.Proxy = http.ProxyURL(&url.URL{Scheme: "http", Host: "proxy.invalid"})
	guard.lookupIP = func(context.Context, string) ([]net.IP, error) { return nil, proxyErr }
	if _, err := guard.RoundTrip(r); !errors.Is(err, proxyErr) {
		t.Fatal(err)
	}
	guard.Base = roundTripFunc(func(*http.Request) (*http.Response, error) { t.Fatal("private request forwarded"); return nil, nil })
	r, _ = http.NewRequest("GET", "http://127.0.0.1", nil)
	if _, err := guard.RoundTrip(r); err == nil {
		t.Fatal("private address accepted")
	}
	if err := CheckRedirect(false)(r, make([]*http.Request, MaxRedirects+1)); err == nil {
		t.Fatal("redirect loop accepted")
	}
	r, _ = http.NewRequest("GET", "http://example.invalid", nil)
	if err := CheckRedirect(false)(r, nil); err != nil {
		t.Fatal(err)
	}
}

func TestProxyIdentityAndCacheReuse(t *testing.T) {
	r, _ := http.NewRequest("GET", "http://provider.invalid", nil)
	r.Host = ""
	pinned, _ := pinProxyRequest(r, net.ParseIP("2606:4700:4700::1111"))
	if pinned.Host != "provider.invalid" || pinned.URL.Host != "[2606:4700:4700::1111]" || r.URL.Host != "provider.invalid" {
		t.Fatalf("identity %v", pinned)
	}
	if got := pinnedAddress(r.URL, net.ParseIP("8.8.8.8")); got != "8.8.8.8:80" {
		t.Fatal(got)
	}
	guard := &Transport{}
	defer guard.CloseIdleConnections()
	base := &http.Transport{TLSClientConfig: &tls.Config{ServerName: "old"}}
	proxy := &url.URL{Scheme: "http", Host: "proxy.invalid"}
	if guard.forwardProxyTransport(base, proxy) != guard.forwardProxyTransport(base, proxy) {
		t.Fatal("forward transport not reused")
	}
	socks := guard.socksTransport(base, proxy, "socks", "provider.invalid")
	if socks != guard.socksTransport(base, proxy, "socks", "provider.invalid") || base.TLSClientConfig.ServerName != "old" {
		t.Fatal("SOCKS transport cache or TLS clone")
	}
	a, err := guard.proxyTransport(base, "connect", proxy, "8.8.8.8:443")
	if err != nil {
		t.Fatal(err)
	}
	b, err := guard.proxyTransport(base, "connect", proxy, "8.8.8.8:443")
	if err != nil || a != b {
		t.Fatal("CONNECT transport not reused")
	}
	if _, err := guard.proxyTransport(base, "bad", &url.URL{Scheme: "ftp"}, "8.8.8.8:443"); err == nil {
		t.Fatal("unsupported proxy accepted")
	}
}

func TestForwardProxyRetriesOnlyReplayableRequests(t *testing.T) {
	for _, code := range []int{502, 504} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			calls := 0
			proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				if calls == 1 {
					w.WriteHeader(code)
				} else {
					w.WriteHeader(204)
				}
			}))
			defer proxy.Close()
			proxyURL, _ := url.Parse(proxy.URL)
			guard := &Transport{Base: &http.Transport{Proxy: http.ProxyURL(proxyURL)}, BlockPrivate: true, lookupIP: func(context.Context, string) ([]net.IP, error) {
				return []net.IP{net.ParseIP("8.8.8.8"), net.ParseIP("1.1.1.1")}, nil
			}}
			defer guard.CloseIdleConnections()
			r, _ := http.NewRequest("GET", "http://provider.invalid", nil)
			resp, err := guard.RoundTrip(r)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != 204 || calls != 2 {
				t.Fatalf("retry: status=%d calls=%d", resp.StatusCode, calls)
			}
		})
	}
	for _, method := range []string{"POST", "GET"} {
		t.Run(method, func(t *testing.T) {
			calls := 0
			base := &http.Transport{Proxy: http.ProxyURL(&url.URL{Scheme: "http", Host: "proxy.invalid"}), DialContext: func(context.Context, string, string) (net.Conn, error) {
				calls++
				return nil, errors.New("dial refused")
			}}
			guard := &Transport{Base: base, BlockPrivate: true, lookupIP: func(context.Context, string) ([]net.IP, error) {
				return []net.IP{net.ParseIP("8.8.8.8"), net.ParseIP("1.1.1.1")}, nil
			}}
			defer guard.CloseIdleConnections()
			var body io.Reader
			if method == "GET" {
				body = strings.NewReader("payload")
			}
			r, _ := http.NewRequest(method, "http://provider.invalid", body)
			if _, err := guard.RoundTrip(r); err == nil || calls != 1 {
				t.Fatalf("unsafe retry: %v calls=%d", err, calls)
			}
		})
	}
}

func TestConnectFailuresCloseTheConnection(t *testing.T) {
	for _, response := range []string{"malformed\r\n\r\n", "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n"} {
		proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			c, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				return
			}
			defer c.Close()
			io.WriteString(c, response)
		}))
		u, _ := url.Parse(proxy.URL)
		if conn, err := proxyTunnelDial(&http.Transport{}, u, "8.8.8.8:443")(context.Background(), "tcp", ""); err == nil {
			conn.Close()
			t.Fatal("bad CONNECT response accepted")
		}
		proxy.Close()
	}
	for _, scheme := range []string{"http", "https"} {
		var address string
		base := &http.Transport{DialContext: func(_ context.Context, _ string, a string) (net.Conn, error) {
			address = a
			return nil, io.ErrClosedPipe
		}}
		if _, err := proxyTunnelDial(base, &url.URL{Scheme: scheme, Host: "proxy.invalid"}, "8.8.8.8:443")(context.Background(), "tcp", ""); !errors.Is(err, io.ErrClosedPipe) {
			t.Fatal(err)
		}
		want := "proxy.invalid:80"
		if scheme == "https" {
			want = "proxy.invalid:443"
		}
		if address != want {
			t.Fatal(address)
		}
	}
	a, b := net.Pipe()
	b.Close()
	defer a.Close()
	base := &http.Transport{DialContext: func(context.Context, string, string) (net.Conn, error) { return a, nil }}
	if _, err := proxyTunnelDial(base, &url.URL{Scheme: "http", Host: "proxy.invalid"}, "8.8.8.8:443")(context.Background(), "tcp", ""); err == nil {
		t.Fatal("write to closed tunnel succeeded")
	}
}

func TestHTTPSProxyAuthenticatesBeforeConnect(t *testing.T) {
	proxy := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "CONNECT" {
			t.Errorf("method %s", r.Method)
		}
		if user, password, ok := r.BasicAuth(); ok || user != "" || password != "" || r.Header.Get("Proxy-Authorization") != "Basic Zml4dHVyZTpzZWNyZXQ=" {
			t.Errorf("proxy credentials %q", r.Header.Get("Proxy-Authorization"))
		}
		c, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		defer c.Close()
		io.WriteString(c, "HTTP/1.1 200 Connection Established\r\n\r\nverified")
	}))
	defer proxy.Close()
	old := proxyTLSClient
	t.Cleanup(func() { proxyTLSClient = old })
	proxyTLSClient = func(c net.Conn, cfg *tls.Config) *tls.Conn {
		if cfg.InsecureSkipVerify || cfg.ServerName != "127.0.0.1" {
			t.Errorf("proxy verification config %+v", cfg)
		}
		cfg.RootCAs = proxy.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs
		return tls.Client(c, cfg)
	}
	u, _ := url.Parse(proxy.URL)
	u.User = url.UserPassword("fixture", "secret")
	conn, err := proxyTunnelDial(&http.Transport{TLSHandshakeTimeout: time.Second}, u, "8.8.8.8:443")(context.Background(), "tcp", "")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	data, err := io.ReadAll(conn)
	if err != nil || string(data) != "verified" {
		t.Fatalf("tunnel %q %v", data, err)
	}
}
