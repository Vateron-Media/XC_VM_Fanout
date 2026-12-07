package gateway

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/server"
)

type responseTransport func(*http.Request) (*http.Response, error)

func (f responseTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestAgentResponseFailures(t *testing.T) {
	for _, tc := range []struct {
		name    string
		status  int
		body    string
		network bool
	}{
		{"bad-json", 200, "{", false}, {"null", 200, "null", false}, {"server-error", 503, "down", false}, {"missing", 404, "", false}, {"network", 0, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &http.Client{Transport: responseTransport(func(r *http.Request) (*http.Response, error) {
				if r.URL.Host != "agent" || !strings.HasPrefix(r.URL.Path, "/v1/conn/") {
					t.Errorf("request=%v", r.URL)
				}
				if tc.network {
					return nil, errors.New("connection reset")
				}
				return &http.Response{StatusCode: tc.status, Body: io.NopCloser(strings.NewReader(tc.body)), Header: make(http.Header)}, nil
			})}
			a := &AgentConns{client: client, admit: client}
			if _, found, answered := a.Get("viewer"); found || answered != (tc.status == 404 && !tc.network) {
				t.Fatalf("Get found=%v answered=%v", found, answered)
			}
			if _, found, answered := a.Oldest(41); found || answered != (tc.status == 404 && !tc.network) {
				t.Fatalf("Oldest found=%v answered=%v", found, answered)
			}
			if _, ok := a.Peek("viewer"); ok != (tc.status == 404 || tc.status == 200 && tc.body == "null") {
				t.Fatalf("Peek answered=%v", ok)
			}
			if stored, refused := a.Register("viewer", nil, "claim"); stored != (tc.status == 200 && !tc.network) || refused {
				t.Fatalf("Register=%v,%v", stored, refused)
			}
		})
	}
	client := &http.Client{Transport: responseTransport(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 403, Body: io.NopCloser(strings.NewReader("broken")), Header: make(http.Header)}, nil
	})}
	a := &AgentConns{client: client, admit: client}
	if stored, refused := a.Register("viewer", nil, "claim"); stored || refused {
		t.Fatal("malformed refusal became authoritative")
	}
	for _, method := range []string{"Get", "Peek", "Put"} {
		t.Run(method+" invalid path", func(t *testing.T) {
			switch method {
			case "Get":
				if _, _, ok := a.Get("%invalid"); ok {
					t.Fatal("invalid URL accepted")
				}
			case "Peek":
				if _, ok := a.Peek("%invalid"); ok {
					t.Fatal("invalid URL accepted")
				}
			case "Put":
				if a.Put("%invalid", nil) {
					t.Fatal("invalid URL accepted")
				}
			}
		})
	}
	if a.Put("viewer", map[string]json.RawMessage{"broken": json.RawMessage("{")}) {
		t.Fatal("invalid record accepted")
	}
}

func TestPHPValueConversions(t *testing.T) {
	for raw, want := range map[string]bool{"broken": false, " null ": false, " false ": false, " true ": true, "0.0": false, "2.5": true, `{"a":0}`: true, ` { } `: false} {
		if got := phpNonEmpty(json.RawMessage(raw)); got != want {
			t.Errorf("phpNonEmpty(%q)=%v", raw, got)
		}
	}
	for _, tc := range []struct {
		raw, want string
		ok        bool
	}{{"true", "1", true}, {"false", "", true}, {"[]", "", false}} {
		if got, ok := phpString(json.RawMessage(tc.raw)); got != tc.want || ok != tc.ok {
			t.Errorf("phpString(%q)=%q,%v", tc.raw, got, ok)
		}
	}
	if isAllDigits("") {
		t.Fatal("empty string is digits")
	}
}

func TestPolicyInvalidKeysAndReadFailure(t *testing.T) {
	for _, raw := range []string{"{", `{"v":1,"keys":{"viewer":[{"hex":"zz"},{"hex":"x"}]}}`} {
		if p, err := ParsePolicy([]byte(raw)); err == nil || p != nil {
			t.Fatalf("policy accepted: %s", raw)
		}
	}
	p, err := ParsePolicy([]byte(`{"v":1,"keys":{"viewer":[{"hex":"6162","until":42}]}}`))
	if err != nil || p.Keys.Viewer[0].Until != 42 || string(p.Keys.Viewer[0].Value) != "ab" {
		t.Fatalf("key expiry not read: %+v %v", p, err)
	}
	f := NewPolicyFile(t.TempDir())
	f.reload()
	if f.cur != nil {
		t.Fatal("directory became policy")
	}
}

func TestPlaylistFailurePaths(t *testing.T) {
	now := time.Unix(testNow, 0)
	p := testPolicy()
	p.Keys = Keys{}
	ref := &Refresh{Stream: 12, Playlist: "#EXTM3U\n0.ts\n"}
	if _, err := Tokenize(p, ref, "198.51.100.7", now); err == nil {
		t.Fatal("segment minted without keys")
	}
	p.EncryptHLS = true
	p.Paths.Streams = t.TempDir() + "/"
	if err := os.WriteFile(p.Paths.Streams+"12_.iv", []byte("iv"), 0600); err != nil {
		t.Fatal(err)
	}
	ref.Playlist = "#EXTM3U\n"
	if _, err := Tokenize(p, ref, "198.51.100.7", now); err == nil {
		t.Fatal("key link minted without keys")
	}
	ref.Parts = []server.FilePart{{Path: "minute.ts"}}
	if _, err := timeshiftPlaylist(p, ref, "198.51.100.7"); err == nil {
		t.Fatal("archive minted without keys")
	}
	if _, err := sealRandom([]byte("payload"), []byte("key"), nil, strings.NewReader("short")); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("nonce error=%v", err)
	}
	if seq := liveSequence("", 12, 4, 10, now); seq != testNow/10 {
		t.Fatalf("no state floor=%d", seq)
	}
	if seq := liveSequence(filepath.Join(t.TempDir(), "absent")+"/", 12, 4, 10, now); seq != testNow/10 {
		t.Fatalf("unwritable state floor=%d", seq)
	}
}

func TestShadowBookBoundsAndEmptyPHP(t *testing.T) {
	b := NewShadowBook("")
	b.PHP("", "live", "serve")
	b.PHP("id", "live", "")
	if len(b.pending) != 0 {
		t.Fatal("empty report stored")
	}
	now := time.Now()
	b.now = func() time.Time { return now }
	b.expiredAt = now
	for i := 0; i < shadowPendingMax; i++ {
		b.pending[itoa(int64(i))] = &shadowSide{at: now}
	}
	b.Gateway("overflow", "live", verdict(Serve, "playlist"))
	if len(b.pending) != shadowPendingMax || b.State().Unmatched != 1 {
		t.Fatal("shadow pending bound not enforced")
	}
	s := NewServer("", http.NotFoundHandler(), &fakeFiles{})
	s.KeepShadowIn(filepath.Join(t.TempDir(), "shadow.json"))
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, httptest.NewRequest("GET", "/unknown", nil))
	if rec.Code != 404 {
		t.Fatalf("unknown route=%d", rec.Code)
	}
}

func TestSpoolEncodingFailureAndHMACLimit(t *testing.T) {
	dir := t.TempDir()
	if err := spoolAppend(dir, "p0", "conn.limit", map[string]any{"value": make(chan int)}, time.Now()); err == nil {
		t.Fatal("non-JSON event accepted")
	}
	entries, err := os.ReadDir(filepath.Join(dir, "p0"))
	if err != nil || len(entries) != 0 {
		t.Fatalf("bad event left files=%v %v", entries, err)
	}
	d := connLimit(&Refresh{HMAC: "7", Identifier: "box", MaxConns: 2, UUID: "u"}, "ip")
	if d["hmac_id"] != int64(7) || d["hmac_identifier"] != "box" || d["max_connections"] != int64(2) || d["user_id"] != nil {
		t.Fatalf("HMAC limit=%v", d)
	}
}
