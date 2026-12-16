package gateway

import (
	"bytes"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestNoPolicyLogsOnceUntilRecovery(t *testing.T) {
	var buf bytes.Buffer
	old := log.Writer()
	log.SetOutput(&buf)
	defer log.SetOutput(old)
	path := filepath.Join(t.TempDir(), "policy.json")
	s := NewServer(path, http.NotFoundHandler(), nil)
	t0 := time.Unix(1_700_000_000, 0)
	s.now = func() time.Time { return t0 }
	request := func() {
		t.Helper()
		r := httptest.NewRequest("GET", "/x", nil)
		r.Header.Set("X-XC-Original-URI", "/auth/test")
		w := httptest.NewRecorder()
		s.serve(w, r)
		if w.Header().Get("X-Accel-Redirect") != "@gw_live_php" {
			t.Fatalf("PHP fallback lost: %v", w.Header())
		}
	}
	for i := 0; i < 2000; i++ {
		request()
		t0 = t0.Add(time.Minute)
	}
	r := httptest.NewRequest("GET", "/x", nil)
	r.Header.Set("X-XC-Original-URI", "/live/u/p/1.m3u8")
	w := httptest.NewRecorder()
	s.serve(w, r)
	if w.Header().Get("X-Accel-Redirect") != "@gw_segment_php" || s.Stats()["other php mode"] != 1 {
		t.Fatalf("unexpected fallback for unrecognized URI: %v %v", w.Header(), s.Stats())
	}
	if n := strings.Count(buf.String(), "no policy loaded"); n != 1 {
		t.Fatalf("want 1 warning throughout the outage, got %d", n)
	}
	if !strings.Contains(buf.String(), path) {
		t.Fatal("warning does not identify the policy path")
	}
	writePolicy(t, path, t0.Unix(), PolicyVersion)
	request()
	t0 = t0.Add(time.Second)
	request()
	if n := strings.Count(buf.String(), "policy restored"); n != 1 {
		t.Fatalf("want 1 recovery message, got %d: %q", n, buf.String())
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	t0 = t0.Add(time.Second)
	request()
	request()
	if n := strings.Count(buf.String(), "no policy loaded"); n != 2 {
		t.Fatalf("want a new warning after recovery, got %d: %q", n, buf.String())
	}
}
