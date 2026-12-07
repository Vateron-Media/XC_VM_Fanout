// SPDX-License-Identifier: AGPL-3.0-or-later
// XC_VM_Fanout — https://github.com/Vateron-Media/XC_VM_Fanout
// See LICENSE and LICENSE-ADDITIONAL-TERMS.md

package server

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"runtime/metrics"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/supervisor"
	tsmeta "github.com/Vateron-Media/XC_VM_Fanout/internal/media/ts/meta"
)

type controlCoverageProcess struct {
	done chan struct{}
	once sync.Once
}

func (p *controlCoverageProcess) Pid() int    { return 99 }
func (p *controlCoverageProcess) Wait() error { <-p.done; return nil }
func (p *controlCoverageProcess) Kill()       { p.once.Do(func() { close(p.done) }) }

func TestMonitorHTTPValidationAndForcedSources(t *testing.T) {
	m, h := supervisingManager(t, true)
	m.sup = supervisor.New(func(context.Context, string, string) (supervisor.Process, error) {
		p := &controlCoverageProcess{done: make(chan struct{})}
		t.Cleanup(p.Kill)
		return p, nil
	}, nil)
	for _, tc := range []struct {
		method, path, body string
		status             int
	}{{"GET", "/monitor/7/unknown", "", 404}, {"GET", "/monitor/", "", 404}, {"PUT", "/monitor/7", "{", 400}, {"GET", "/monitor/missing", "", 404}, {"PATCH", "/monitor/7", "", 405}, {"GET", "/monitor/7/source", "", 405}, {"POST", "/monitor/7/source", "{", 400}, {"POST", "/monitor/missing/source", `{"index":0}`, 400}} {
		w := do(h, tc.method, tc.path, tc.body)
		if w.Code != tc.status {
			t.Fatalf("%s %s=%d %s", tc.method, tc.path, w.Code, w.Body)
		}
	}
	if w := do(h, "PUT", "/monitor/7", `{"sources":[{"cmd":"sleep 30","label":"a"},{"cmd":"sleep 30","label":"b"}]}`); w.Code != 204 {
		t.Fatal(w.Code, w.Body)
	}
	m.GetOrCreate("7")
	if got := m.monitorState("7", m.sup.State("7")); got.Meta == nil {
		t.Fatal("registered stream metadata missing from state")
	}
	if w := do(h, "POST", "/monitor/7/source", `{"index":1}`); w.Code != 204 {
		t.Fatal(w.Code, w.Body)
	}
	if w := do(h, "GET", "/monitors", ""); w.Code != 200 || !strings.Contains(w.Body.String(), `"7"`) {
		t.Fatal(w.Code, w.Body)
	}
	if m.DetachSupervision() != 1 || m.sup.State("7").Supervised {
		t.Fatal("detach did not release supervision")
	}
	bare := NewManager(1<<20, 0, 2, 6, time.Second)
	for _, path := range []string{"/monitor/7", "/monitor/7/source"} {
		method := "GET"
		if strings.HasSuffix(path, "/source") {
			method = "POST"
		}
		if w := do(bare.ControlHandler(), method, path, `{"index":0}`); w.Code != 501 {
			t.Fatal(path, w.Code)
		}
	}
	if w := do(bare.ControlHandler(), "GET", "/monitors", ""); w.Code != 200 || strings.TrimSpace(w.Body.String()) != "[]" {
		t.Fatal(w.Code, w.Body)
	}
	if bare.DetachSupervision() != 0 {
		t.Fatal("bare detach returned streams")
	}
}

func TestEventsWatcherFingerprintAndCancellation(t *testing.T) {
	meta := &StreamMeta{VideoCodec: "h264", BitrateKbps: 100}
	a := monitorStateView{State: supervisor.State{UptimeMS: 10}, Meta: meta}
	b := a
	b.UptimeMS = 999
	b.Meta = &StreamMeta{VideoCodec: "h264", BitrateKbps: 999}
	fa, errA := fingerprint(a)
	fb, errB := fingerprint(b)
	if errA != nil || errB != nil || fa != fb || meta.BitrateKbps != 100 {
		t.Fatal("moving counters changed fingerprint or mutated metadata")
	}
	bare := NewManager(1<<20, 0, 2, 6, time.Second)
	if len(bare.supervisedStates()) != 0 {
		t.Fatal("bare manager has supervised states")
	}
	if w := do(bare.ControlHandler(), "POST", "/events", ""); w.Code != 405 {
		t.Fatal(w.Code)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	w := httptest.NewRecorder()
	req := httptest.NewRequest("GET", "/events?boot="+bare.events.boot+"&wait=25", nil).WithContext(ctx)
	bare.serveEvents(w, req)
	if w.Body.Len() != 0 {
		t.Fatal("cancelled long poll wrote response")
	}
	m, h := supervisingManager(t, true)
	if w := do(h, "PUT", "/monitor/7", sleepSpec); w.Code != 204 {
		t.Fatal(w.Code, w.Body)
	}
	real := EventsWatch
	EventsWatch = time.Millisecond
	defer func() { EventsWatch = real }()
	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
	m.StartEvents(ctx)
	if !waitFor(func() bool { m.events.mu.Lock(); defer m.events.mu.Unlock(); return len(m.events.latest) == 1 }) {
		t.Fatal("watcher did not publish supervision state")
	}
	cancel()
	if !waitFor(func() bool { return !serverLoopRunning("StartEvents.func1") }) {
		t.Fatal("events watcher outlived context")
	}
	if states := m.supervisedStates(); !states["7"].Supervised {
		t.Fatal("supervised state missing")
	}
}

func TestMemoryReportBoundsAndUnknownMetrics(t *testing.T) {
	m := NewManager(1<<20, 0, 2, 6, time.Second)
	for _, id := range []string{"0", "1", "2", "3", "4", "5", "6", "7", "8", "9", "10"} {
		feedStream(m.GetOrCreate(id))
	}
	real := readRuntimeMetrics
	readRuntimeMetrics = func(s []metrics.Sample) {
		for i := range s {
			s[i].Name = "/unknown/metric"
		}
		real(s)
	}
	defer func() { readRuntimeMetrics = real }()
	w := httptest.NewRecorder()
	m.serveMemory(w, httptest.NewRequest("GET", "/memory", nil))
	var got memoryView
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Streams != 11 || len(got.Largest) != memoryReportTop || got.RingBytes <= 0 || got.HeapInUseBytes != 0 {
		t.Fatalf("memory report=%+v", got)
	}
}

func TestMetadataReleaseDuringParseAndDimensions(t *testing.T) {
	m := NewManager(1<<20, 0, 2, 6, time.Second)
	m.GetOrCreate("7")
	if _, ok := m.StreamMetadata("7"); ok {
		t.Fatal("metadata enabled without cache")
	}
	m.meta = newMetaCache()
	real := parseStreamMetadata
	defer func() { parseStreamMetadata = real }()
	parseStreamMetadata = func(b []byte) tsmeta.Info { m.meta.forget("7"); return real(b) }
	if _, ok := m.StreamMetadata("7"); ok {
		t.Fatal("released cache entry recreated by stale parse")
	}
	parseStreamMetadata = real
	st := m.Get("7")
	st.Publish(realMpegTS(t, systemFFmpeg(t)))
	got, ok := m.StreamMetadata("7")
	if !ok || got.Width != 128 || got.Height != 72 {
		t.Fatalf("real stream dimensions=%+v,%v", got, ok)
	}
}

func TestVitalsFastPollAndMissingAudio(t *testing.T) {
	m := NewManager(1<<20, 0, 2, 6, time.Second)
	m.vitals = newVitalsSampler()
	if _, ok := m.sample("missing"); ok {
		t.Fatal("unknown stream has vitals")
	}
	st := m.GetOrCreate("7")
	publishProgram(st)
	publishAV(st, 2)
	if _, ok := m.sample("7"); !ok {
		t.Fatal("known stream missing")
	}
	before := *m.vitals.samples["7"]
	publishAV(st, 2)
	m.sample("7")
	after := m.vitals.samples["7"]
	if !after.at.Equal(before.at) || after.videoFrames != before.videoFrames || after.audioPkts != before.audioPkts {
		t.Fatal("fast poll reset measurement window")
	}
	blank := m.GetOrCreate("silent")
	_ = blank
	if got, ok := m.sample("silent"); !ok || !got.LastAudio.IsZero() {
		t.Fatalf("video-only audio=%+v,%v", got, ok)
	}
}
