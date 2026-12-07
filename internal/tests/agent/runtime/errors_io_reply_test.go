package clusteragent

import (
	"bytes"
	"errors"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type errorsIOReplyWriter struct {
	*httptest.ResponseRecorder
	short  bool
	err    error
	writes int
}

func (w *errorsIOReplyWriter) Write(b []byte) (int, error) {
	w.writes++
	if w.short {
		return len(b) - 1, nil
	}
	return 0, w.err
}

func TestErrorsIOJSONResponseEncodesBeforeHeaders(t *testing.T) {
	var logs bytes.Buffer
	old := log.Writer()
	log.SetOutput(&logs)
	defer log.SetOutput(old)
	w := httptest.NewRecorder()
	replyJSON(w, map[string]any{"invalid": func() {}})
	if w.Code != http.StatusInternalServerError || w.Header().Get("Content-Type") == "application/json" || strings.Contains(w.Body.String(), "invalid") {
		t.Fatal("encoding error committed a successful/private response", w.Code, w.Header(), w.Body.String())
	}
	if !strings.Contains(logs.String(), "encode JSON response") {
		t.Fatal("encoding failure not logged", logs.String())
	}
	success := httptest.NewRecorder()
	replyJSON(success, map[string]any{"ok": true})
	if success.Code != http.StatusOK || success.Header().Get("Content-Type") != "application/json" || success.Body.String() != "{\"ok\":true}\n" {
		t.Fatal(success.Code, success.Header(), success.Body.String())
	}
}

func TestErrorsIOJSONResponseWriteFailures(t *testing.T) {
	for _, short := range []bool{false, true} {
		t.Run(map[bool]string{false: "failure", true: "short"}[short], func(t *testing.T) {
			var logs bytes.Buffer
			old := log.Writer()
			log.SetOutput(&logs)
			defer log.SetOutput(old)
			w := &errorsIOReplyWriter{ResponseRecorder: httptest.NewRecorder(), short: short, err: errors.New("connection failed")}
			replyJSON(w, map[string]any{"ok": true})
			expected := "connection failed"
			if short {
				expected = "short write"
			}
			if w.writes != 1 || !strings.Contains(logs.String(), "write JSON response") || !strings.Contains(logs.String(), expected) {
				t.Fatal(w.writes, logs.String())
			}
		})
	}
}
