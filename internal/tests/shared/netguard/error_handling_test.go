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
	"testing"
	"time"
)

type deadlineFailureConn struct {
	net.Conn
	failAt, calls         int
	deadlineErr, closeErr error
	closed                bool
}

func (c *deadlineFailureConn) SetDeadline(t time.Time) error {
	c.calls++
	if c.calls == c.failAt {
		return c.deadlineErr
	}
	return c.Conn.SetDeadline(t)
}

func (c *deadlineFailureConn) Close() error {
	c.closed = true
	return errors.Join(c.Conn.Close(), c.closeErr)
}

func TestProxyDeadlineFailuresReturnErrorAndClose(t *testing.T) {
	for _, tc := range []struct {
		name               string
		tls                bool
		failAt             int
		handshake, headers time.Duration
		closeFails         bool
	}{
		{"TLS handshake deadline", true, 1, time.Second, 0, false},
		{"TLS deadline clear", true, 2, time.Second, 0, false},
		{"response deadline", false, 1, 0, time.Second, false},
		{"CONNECT deadline clear", false, 1, 0, 0, false},
		{"deadline and close", false, 1, 0, time.Second, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
			var server *httptest.Server
			if tc.tls {
				server = httptest.NewTLSServer(handler)
			} else {
				server = httptest.NewServer(handler)
			}
			defer server.Close()
			oldTLS := proxyTLSClient
			t.Cleanup(func() { proxyTLSClient = oldTLS })
			if tc.tls {
				proxyTLSClient = func(c net.Conn, cfg *tls.Config) *tls.Conn {
					cfg.RootCAs = server.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs
					return tls.Client(c, cfg)
				}
			}
			want, closeErr := errors.New("deadline unavailable"), errors.New("close unavailable")
			var observed *deadlineFailureConn
			base := &http.Transport{TLSHandshakeTimeout: tc.handshake, ResponseHeaderTimeout: tc.headers, DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
				c, err := (&net.Dialer{}).DialContext(ctx, network, address)
				if err != nil {
					return nil, err
				}
				observed = &deadlineFailureConn{Conn: c, failAt: tc.failAt, deadlineErr: want}
				if tc.closeFails {
					observed.closeErr = closeErr
				}
				return observed, nil
			}}
			u, _ := url.Parse(server.URL)
			conn, err := proxyTunnelDial(base, u, "8.8.8.8:443")(context.Background(), "tcp", "")
			if conn != nil || !errors.Is(err, want) || observed == nil || !observed.closed {
				t.Fatalf("deadline failure %v %v %+v", conn, err, observed)
			}
			if tc.closeFails && !errors.Is(err, closeErr) {
				t.Fatalf("close cause lost: %v", err)
			}
		})
	}
}

func TestRetryResponseCloseFailureStopsRetry(t *testing.T) {
	calls := 0
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls++; w.WriteHeader(http.StatusBadGateway) }))
	defer proxy.Close()
	u, _ := url.Parse(proxy.URL)
	guard := &Transport{Base: &http.Transport{Proxy: http.ProxyURL(u)}, BlockPrivate: true, lookupIP: func(context.Context, string) ([]net.IP, error) {
		return []net.IP{net.ParseIP("8.8.8.8"), net.ParseIP("1.1.1.1")}, nil
	}}
	defer guard.CloseIdleConnections()
	old := closeProxyBody
	t.Cleanup(func() { closeProxyBody = old })
	want := errors.New("response close failed")
	closeProxyBody = func(body io.ReadCloser) error { return errors.Join(body.Close(), want) }
	r, _ := http.NewRequest("GET", "http://fixture.invalid", nil)
	if resp, err := guard.RoundTrip(r); resp != nil || !errors.Is(err, want) || calls != 1 {
		t.Fatalf("close failure ignored: %v %v calls=%d", resp, err, calls)
	}
}
