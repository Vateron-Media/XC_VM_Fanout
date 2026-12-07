package mitm

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

type failedBody struct{}

func (failedBody) Read([]byte) (int, error) { return 0, errors.New("body failed") }

type failingTransport func(*http.Request) (*http.Response, error)

func (f failingTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestProxyFailuresAndReset(t *testing.T) {
	p := New("http://upstream.test")
	w := httptest.NewRecorder()
	p.ServeHTTP(w, httptest.NewRequest("POST", "/", failedBody{}))
	if w.Code != 502 || len(p.Log()) != 0 {
		t.Fatal("bad request body forwarded or logged", w.Code)
	}
	for _, mode := range []string{"URL", "network", "body"} {
		p = New("http://upstream.test")
		if mode == "URL" {
			p.Upstream = "://bad"
		} else {
			p.Client = &http.Client{Transport: failingTransport(func(*http.Request) (*http.Response, error) {
				if mode == "network" {
					return nil, errors.New("network failed")
				}
				return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(failedBody{})}, nil
			})}
		}
		w = httptest.NewRecorder()
		p.ServeHTTP(w, httptest.NewRequest("GET", "/", nil))
		if w.Code != 502 {
			t.Fatal(mode, w.Code)
		}
		if _, err := p.Replay(context.Background(), Exchange{Method: "GET", Path: "/"}, nil); err == nil {
			t.Fatal(mode, "replay ignored failure")
		}
	}
	p = New("unused")
	if _, ok := p.Last("missing"); ok {
		t.Fatal("empty log matched")
	}
	p.Set(Refuse(403), nil)
	w = httptest.NewRecorder()
	p.ServeHTTP(w, httptest.NewRequest("GET", "/", nil))
	if len(p.Log()) != 1 {
		t.Fatal("refusal was not logged")
	}
	p.Reset()
	if len(p.Log()) != 0 {
		t.Fatal("reset retained log")
	}
	for old, want := range map[string]string{"b": "a", "B": "A", "a": "9", "A": "9", "0": "1", "Z": "[", "": ""} {
		h := http.Header{"Token": []string{old}}
		if got := FlipHeader(h, "Token").Get("Token"); got != want || h.Get("Token") != old {
			t.Fatalf("flip %s=%s want %s", old, got, want)
		}
	}
}
