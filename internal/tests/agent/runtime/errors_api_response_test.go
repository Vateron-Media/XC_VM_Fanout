package clusteragent

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type errorsAPIResponseWriter struct {
	*httptest.ResponseRecorder
	err    error
	short  bool
	writes int
}

func (w *errorsAPIResponseWriter) Write(b []byte) (int, error) {
	w.writes++
	if w.err != nil {
		return 0, w.err
	}
	if w.short {
		return w.ResponseRecorder.Write(b[:len(b)-1])
	}
	return w.ResponseRecorder.Write(b)
}

func TestErrorsAPIResponseWriteFailures(t *testing.T) {
	for _, route := range []struct{ path, operation, body string }{
		{"/v1/streams_sync", "write streams sync response", `{"synced":true}`},
		{"/v1/main/rtmp_auth", "write local socket response for rtmp_auth", `{"ok":true,"token":"private-secret"}`},
	} {
		t.Run(route.path, func(t *testing.T) {
			for _, mode := range []string{"success", "error", "short"} {
				t.Run(mode, func(t *testing.T) {
					f, st := newFake(t)
					st.MainURLs = []string{"http://main/cluster/v1/"}
					f.answer = func(w http.ResponseWriter, r *http.Request, reqCtx, nonce []byte) {
						f.box(w, reqCtx, map[string]any{"ok": true, "token": "private-secret"})
					}
					a := &Agent{Client: NewClient(st, "test"), ReplicaDir: t.TempDir()}
					a.Client.HTTP = ioHTTP(f)
					logs := errorsAPILogs(a)
					wantErr := errors.New("response write failed")
					w := &errorsAPIResponseWriter{ResponseRecorder: httptest.NewRecorder(), short: mode == "short"}
					if mode == "error" {
						w.err = wantErr
					}
					a.socketHandler().ServeHTTP(w, httptest.NewRequest(http.MethodPost, route.path, strings.NewReader(`{}`)))
					if w.writes != 1 || w.Code != http.StatusOK || w.Header().Get("Content-Type") != "application/json" {
						t.Fatalf("response changed: writes=%d status=%d headers=%v", w.writes, w.Code, w.Header())
					}
					joined := strings.Join(*logs, "\n")
					if mode == "success" {
						if w.Body.String() != route.body || joined != "" {
							t.Fatalf("normal response %q logs %q", w.Body.String(), joined)
						}
						return
					}
					reason := wantErr.Error()
					if mode == "short" {
						reason = io.ErrShortWrite.Error()
					}
					if !strings.Contains(joined, route.operation) || !strings.Contains(joined, reason) || strings.Contains(joined, "private-secret") {
						t.Fatalf("failure not safely logged: %q", joined)
					}
					if mode == "short" && w.Body.String() != route.body[:len(route.body)-1] {
						t.Fatalf("unexpected partial body %q", w.Body.String())
					}
				})
			}
		})
	}
}
