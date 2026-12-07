package clusteragent

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestCoverageAPIRegistryErrors(t *testing.T) {
	const uuid = "0f8fad5b-d9cb-469f-a165-70867728950e"
	sentinel := errors.New("fixture spool failure")
	r := NewRegistry(filepath.Join(t.TempDir(), "snapshot"), func([]map[string]any) error { return nil }, t.Logf)
	if err := r.Save(); err != nil {
		t.Fatal(err)
	}
	old := registryRandom
	registryRandom = func([]byte) (int, error) { return 0, sentinel }
	defer func() { registryRandom = old }()
	if err := r.Put(uuid, map[string]any{}); !errors.Is(err, sentinel) || r.Get(uuid) != nil {
		t.Fatalf("entropy failure changes registry: %v", err)
	}
	registryRandom = old
	r.Seed([]map[string]any{{"uuid": uuid, "container": "hls"}}, false)
	delete(r.readAt, uuid)
	if got := r.Reap(time.Second); got != 0 || r.readAt[uuid].IsZero() {
		t.Fatal("restored viewer reaped before first clock")
	}
	stale := r.Get(uuid)
	delete(r.conns, uuid)
	if rec, err := r.touchRead(uuid, 3, stale); err != nil || rec != nil {
		t.Fatalf("deleted lifecycle returned %v %v", rec, err)
	}
	stale["retire_token"] = strings.Repeat("a", 32)
	current := clone(stale)
	current["retire_token"] = strings.Repeat("b", 32)
	current["date_start"] = 2
	r.conns[uuid] = current
	if rec, err := r.touchRead(uuid, 3, stale); err != nil || rec["retire_token"] != current["retire_token"] {
		t.Fatalf("new lifecycle overwritten %v %v", rec, err)
	}
	if n, err := r.FanoutClosed([]string{"missing"}); n != 0 || err != nil {
		t.Fatal(n, err)
	}
	if ok, err := r.Retire("invalid"); ok || err == nil {
		t.Fatal("invalid retirement ticket accepted")
	}
	if err := r.EnsureRetirementTokens(); err != nil {
		t.Fatal(err)
	}
	delete(r.conns[uuid], "retire_token")
	r.emit = func([]map[string]any) error { return sentinel }
	if err := r.EnsureRetirementTokens(); !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
	if _, ok := r.conns[uuid]["retire_token"]; ok {
		t.Fatal("unspooled token persisted")
	}
	r.emit = func([]map[string]any) error { return nil }
	if err := r.EnsureRetirementTokens(); err != nil {
		t.Fatal(err)
	}
	r.conns[uuid]["unsupported"] = func() {}
	r.dirty = true
	if r.Save() == nil {
		t.Fatal("unsupported JSON snapshot accepted")
	}
	for _, c := range []struct {
		v any
		n int64
	}{{json.Number("42"), 42}, {true, 1}, {false, 0}} {
		if intOf(c.v) != c.n {
			t.Fatalf("intOf(%v)", c.v)
		}
	}
	for _, spool := range []func(string, []map[string]any) error{spoolP0, spoolP1} {
		if spool(t.TempDir(), []map[string]any{{"bad": func() {}}}) == nil {
			t.Fatal("unsupported event accepted")
		}
		if spool(coverageAPIBlockedPath(t), nil) == nil {
			t.Fatal("unwritable spool accepted")
		}
	}
}

func TestCoverageAPIRegistryHTTPFailures(t *testing.T) {
	const uuid = "0f8fad5b-d9cb-469f-a165-70867728950e"
	sentinel := errors.New("spool unavailable")
	r := NewRegistry("", func([]map[string]any) error { return sentinel }, t.Logf)
	request := func(method, path, body string, want int) {
		t.Helper()
		w := httptest.NewRecorder()
		r.connHandler(w, httptest.NewRequest(method, "/v1/conn/"+path, strings.NewReader(body)))
		if w.Code != want {
			t.Fatalf("%s %s => %d %s", method, path, w.Code, w.Body.String())
		}
	}
	request(http.MethodPost, "find", `{}`, 400)
	request(http.MethodPut, uuid, `{`, 400)
	request(http.MethodPut, uuid, `{}`, 503)
	request(http.MethodPatch, uuid, "", 405)
	r.conns[uuid] = map[string]any{"uuid": uuid, "container": "hls", "retire_token": strings.Repeat("a", 32), "hls_end": 1}
	request(http.MethodDelete, uuid, "", 503)
	r.RetirementMarker = func(map[string]any) error { return sentinel }
	request(http.MethodPost, "retire_"+strings.Repeat("a", 32)+"/close", `{"remove":true}`, 503)
	if r.Get(uuid) == nil {
		t.Fatal("failed retirement removed viewer")
	}
	r.RetirementMarker = nil
	request(http.MethodPost, uuid+"/close", `{"remove":true}`, 204)
	request(http.MethodPost, uuid+"/touch", `{"hls_last_read":2}`, 404)
}
