// SPDX-License-Identifier: AGPL-3.0-or-later
// XC_VM_Fanout — https://github.com/Vateron-Media/XC_VM_Fanout
// See LICENSE and LICENSE-ADDITIONAL-TERMS.md

package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/config"
)

func supervisingManager(t *testing.T, on bool) (*Manager, http.Handler) {
	t.Helper()
	m := NewManager(1<<20, 0, 2, 6, time.Second)
	v := config.Defaults()
	v.Supervise = on
	m.ApplyConfig(v)
	m.EnableSupervision("sleep")
	t.Cleanup(func() { m.sup.ReleaseAll() })
	return m, m.ControlHandler()
}

func do(h http.Handler, method, path, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(method, path, strings.NewReader(body)))
	return rec
}

const sleepSpec = `{"sources":[{"label":"src","cmd":"sleep 30"}],"policy":{"start_timeout_sec":30}}`

func TestMonitorRefusesUnsupportedCommandsBeforeHandOver(t *testing.T) {
	for _, source := range []string{
		`{"cmd":"php console.php source:run 7"}`,
		`{"cmd":"sleep 30","fallback_cmd":"php console.php source:run 7"}`,
		`{"cmd":"sleep 30","probe_cmd":"php console.php source:probe 7"}`,
	} {
		t.Run(source, func(t *testing.T) {
			m, h := supervisingManager(t, true)
			if rec := do(h, http.MethodPut, "/monitor/7", `{"sources":[`+source+`]}`); rec.Code != http.StatusBadRequest {
				t.Fatalf("unsupported source = %d %s, want 400 so PHP can keep its monitor", rec.Code, rec.Body)
			}
			if m.sup.State("7").Supervised {
				t.Fatal("an unsupported source was handed over")
			}
		})
	}
}

func TestMonitorRefusedUpdateLeavesRunningEncoder(t *testing.T) {
	m, h := supervisingManager(t, true)
	if rec := do(h, http.MethodPut, "/monitor/7", sleepSpec); rec.Code != http.StatusNoContent {
		t.Fatalf("initial hand-over = %d %s", rec.Code, rec.Body)
	}
	if !waitFor(func() bool { return m.sup.State("7").Running }) {
		t.Fatal("initial encoder did not start")
	}
	before := m.sup.State("7")
	bad := `{"sources":[{"cmd":"php console.php source:run 7"}]}`
	if rec := do(h, http.MethodPut, "/monitor/7", bad); rec.Code != http.StatusBadRequest {
		t.Fatalf("unsupported replacement = %d %s, want 400", rec.Code, rec.Body)
	}
	if after := m.sup.State("7"); !after.Running || after.PID != before.PID {
		t.Fatalf("refused replacement changed running encoder: before=%+v after=%+v", before, after)
	}
}

// TestHandOverRefusedWhileSuperviseOff: with supervise off a hand-over is a 501,
// which the panel reads as "run it yourself" — and nothing is started.
func TestHandOverRefusedWhileSuperviseOff(t *testing.T) {
	m, h := supervisingManager(t, false)
	if rec := do(h, http.MethodPut, "/monitor/7", sleepSpec); rec.Code != http.StatusNotImplemented {
		t.Fatalf("PUT with supervise off = %d, want 501", rec.Code)
	}
	if ids := m.sup.IDs(); len(ids) != 0 {
		t.Errorf("a refused hand-over is being supervised: %v", ids)
	}
}

// TestSuperviseIsLive: turning supervise on in config.json takes effect on the
// next reload, with no restart; turning it off stops NEW hand-overs but leaves
// the streams already handed over running — dropping them would kill every
// encoder on the node at once.
func TestSuperviseIsLive(t *testing.T) {
	m, h := supervisingManager(t, false)
	v := config.Defaults()
	v.Supervise = true
	m.ApplyConfig(v)
	if rec := do(h, http.MethodPut, "/monitor/7", sleepSpec); rec.Code != http.StatusNoContent {
		t.Fatalf("PUT after enabling = %d %s, want 204", rec.Code, rec.Body)
	}
	v.Supervise = false
	m.ApplyConfig(v)
	if rec := do(h, http.MethodPut, "/monitor/8", sleepSpec); rec.Code != http.StatusNotImplemented {
		t.Errorf("PUT after disabling = %d, want 501", rec.Code)
	}
	if !m.sup.State("7").Supervised {
		t.Error("disabling supervise dropped a stream that was already handed over")
	}
	// The panel can still see and release it.
	if rec := do(h, http.MethodGet, "/monitor/7", ""); rec.Code != http.StatusOK {
		t.Errorf("GET of a supervised stream = %d", rec.Code)
	}
	if rec := do(h, http.MethodDelete, "/monitor/7", ""); rec.Code != http.StatusNoContent {
		t.Errorf("DELETE = %d", rec.Code)
	}
}

// TestMonitorStatesIsOneCall: the panel's reconcile reads every supervised
// stream from one response, with the daemon pid it records as monitor_pid.
func TestMonitorStatesIsOneCall(t *testing.T) {
	_, h := supervisingManager(t, true)
	for _, id := range []string{"7", "9"} {
		if rec := do(h, http.MethodPut, "/monitor/"+id, sleepSpec); rec.Code != http.StatusNoContent {
			t.Fatalf("PUT %s = %d", id, rec.Code)
		}
	}
	rec := do(h, http.MethodGet, "/monitors/state", "")
	var body struct {
		Accepting bool     `json:"accepting"`
		DaemonPID int      `json:"daemon_pid"`
		Features  []string `json:"features"`
		Streams   map[string]struct {
			Supervised bool `json:"supervised"`
			DaemonPID  int  `json:"daemon_pid"`
		} `json:"streams"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("bad body %q: %v", rec.Body, err)
	}
	if !body.Accepting || body.DaemonPID <= 0 || len(body.Streams) != 2 {
		t.Fatalf("state = %+v, want accepting with both streams", body)
	}
	for id, st := range body.Streams {
		if !st.Supervised || st.DaemonPID <= 0 {
			t.Errorf("stream %s: %+v", id, st)
		}
	}
	// The panel reads this to decide whether it may compose a `xc_fanout remux`
	// command for this daemon; without it a half-upgraded node writes one an
	// older binary cannot run.
	var hasRemux bool
	for _, f := range body.Features {
		hasRemux = hasRemux || f == "remux"
	}
	if !hasRemux {
		t.Errorf("features = %v, want the native remuxer advertised", body.Features)
	}
}
