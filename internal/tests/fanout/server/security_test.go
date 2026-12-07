package server

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestPullerPanicIsContainedToStream(t *testing.T) {
	s := &Stream{id: "7", running: true, pullGen: 1}
	func() {
		defer s.finishPuller(1)
		panic("hostile input")
	}()
	if s.running || s.cancel != nil {
		t.Fatal("panicked puller remained running")
	}
}

func TestSourceEncoderUsesStartupAllowlist(t *testing.T) {
	m := NewManager(1<<20, 0, 2, 6, 0)
	m.EnableSupervisionWithDrivers("/trusted/ffmpeg", nil, map[string]string{"gpu": "/trusted/gpu/ffmpeg"})
	for _, tc := range []struct{ requested, want string }{
		{"", "/trusted/ffmpeg"},
		{"ffmpeg", "/trusted/ffmpeg"},
		{"/trusted/gpu/ffmpeg", "/trusted/gpu/ffmpeg"},
		{"/tmp/ffmpeg", ""},
	} {
		body := `{"urls":["http://provider.example/live.ts"],"ffmpeg":"` + tc.requested + `"}`
		req := httptest.NewRequest(http.MethodPut, "/streams/7", strings.NewReader(body))
		rec := httptest.NewRecorder()
		m.ControlHandler().ServeHTTP(rec, req)
		if tc.want == "" {
			if rec.Code != http.StatusBadRequest {
				t.Errorf("untrusted source executable accepted: %d", rec.Code)
			}
			continue
		}
		if rec.Code != http.StatusNoContent {
			t.Fatalf("trusted source executable rejected: %d", rec.Code)
		}
		st := m.Get("7")
		st.mu.Lock()
		got := st.cfg.FfmpegBin
		st.mu.Unlock()
		if got != tc.want {
			t.Errorf("source executable = %q, want trusted %q", got, tc.want)
		}
	}
}

func TestControlBodyIsBounded(t *testing.T) {
	m := NewManager(1<<20, 0, 2, 6, 0)
	m.EnableSupervision("/bin/true")
	body := append([]byte(`{"padding":"`), bytes.Repeat([]byte("x"), maxControlBody+1)...)
	body = append(body, []byte(`"}`)...)
	req := httptest.NewRequest(http.MethodPost, "/monitor/7", bytes.NewReader(body))
	rec := httptest.NewRecorder()
	m.ControlHandler().ServeHTTP(rec, req)
	if rec.Code >= 200 && rec.Code < 300 {
		t.Fatalf("oversize control body accepted: %d", rec.Code)
	}
}
