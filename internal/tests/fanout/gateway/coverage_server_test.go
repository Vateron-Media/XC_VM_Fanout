package gateway

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/server"
)

func TestServerEnvironmentFilesystemAndMissingAgent(t *testing.T) {
	dir := t.TempDir()
	p := testPolicy()
	p.Paths.Streams = dir + "/"
	p.Paths.Flows = filepath.Join(dir, "flows")
	node := &fakeFiles{playlists: map[string]string{"12": "playlist"}}
	s := NewServer("", http.NotFoundHandler(), node)
	now := time.Now()
	env := s.liveEnv(p, now)
	if _, found, answered := env.Record("u"); found || answered {
		t.Fatal("missing agent answered record")
	}
	if _, found, answered := env.Oldest(41); found || answered {
		t.Fatal("missing agent answered oldest")
	}
	if _, ok := s.env(p, now, false).Mtime(filepath.Join(dir, "absent")); ok {
		t.Fatal("absent path has mtime")
	}
	if env.StreamAlive(12, json.RawMessage("1")) {
		t.Fatal("init is stream producer")
	}
	if isStreamAlive(1, 12) {
		t.Fatal("init is alive stream")
	}
	if env.OnDisk(12) || env.Fed(13) || env.Serveable(13) || env.Playlist(12) != "playlist" {
		t.Fatal("node wrappers")
	}
	if _, present := env.FileSize(dir); present {
		t.Fatal("directory is a file")
	}
	pth := filepath.Join(dir, "minute.ts")
	if err := os.WriteFile(pth, []byte("abc"), 0600); err != nil {
		t.Fatal(err)
	}
	if size, present := env.FileSize(pth); !present || size != 3 {
		t.Fatalf("size=%d present=%v", size, present)
	}
	if got := env.Offset(pth); got != 0 {
		t.Fatalf("missing offset=%d", got)
	}
	for _, tc := range []struct {
		body string
		want int64
	}{{strings.Repeat("9", 33), 0}, {" 188\n", 188}} {
		if err := os.WriteFile(pth+".offset", []byte(tc.body), 0600); err != nil {
			t.Fatal(err)
		}
		if got := env.Offset(pth); got != tc.want {
			t.Fatalf("offset=%d want %d", got, tc.want)
		}
	}
	a := &fakeAgent{records: map[string]map[string]any{"viewer": {"user_id": 41, "user_ip": "198.51.100.7", "date_start": 1, "hls_end": 0}}}
	p.Paths.AgentSock = startAgent(t, a)
	if ip, found, answered := s.liveEnv(p, now).Oldest(41); !found || !answered || ip != "198.51.100.7" {
		t.Fatalf("oldest=%s,%v,%v", ip, found, answered)
	}
	if !serves("segments+playlist+thumb+subtitle+vod+timeshift", "vod") {
		t.Fatal("top level omitted VOD")
	}
}

func TestServeThumbnailAndSubtitleFailureAndHeaders(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "file")
	if err := os.WriteFile(path, []byte("payload"), 0600); err != nil {
		t.Fatal(err)
	}
	future := time.Now().Add(time.Hour)
	if err := os.Chtimes(path, future, future); err != nil {
		t.Fatal(err)
	}
	p := testPolicy()
	p.Headers.Server = "xc"
	p.Headers.Protection = true
	p.Headers.AltsvcPort = 443
	s := NewServer("", http.NotFoundHandler(), nil)
	req := httptest.NewRequest("GET", "/", nil)
	for _, tc := range []struct {
		name string
		call func(http.ResponseWriter, *http.Request, *Policy, Verdict) string
	}{
		{"thumb", func(w http.ResponseWriter, r *http.Request, p *Policy, v Verdict) string {
			return s.serveThumb(w, r, p, v, time.Now())
		}},
		{"subtitle", s.serveSubtitle},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, bad := range []string{filepath.Join(dir, "absent"), dir} {
				if why := tc.call(httptest.NewRecorder(), req, p, Verdict{Path: bad}); why != "stale" {
					t.Fatalf("%s: reason=%q", bad, why)
				}
			}
			rec := httptest.NewRecorder()
			if why := tc.call(rec, req, p, Verdict{Path: path, Stream: 12, Seq: 1}); why != "" {
				t.Fatal(why)
			}
			if rec.Body.String() != "payload" || rec.Header().Get("Server") != "xc" || rec.Header().Get("X-XSS-Protection") != "0" || rec.Header().Get("X-Content-Type-Options") != "nosniff" || rec.Header().Get("Alt-Svc") == "" {
				t.Fatalf("headers=%v body=%q", rec.Header(), rec.Body.String())
			}
			if tc.name == "thumb" && rec.Header().Get("Age") != "0" {
				t.Fatal("future thumbnail age must be zero")
			}
		})
	}
	for _, bad := range []string{filepath.Join(dir, "absent"), dir} {
		if s.serveOffAir(httptest.NewRecorder(), req, bad) {
			t.Fatal("invalid clip served")
		}
	}
}

func TestServeConnectionFailuresAndHeaders(t *testing.T) {
	dir := t.TempDir()
	a := &fakeAgent{records: map[string]map[string]any{}}
	sock := startAgent(t, a)
	p := testPolicy()
	p.Paths.AgentSock = sock
	p.Paths.Cons = dir
	p.Paths.Spool = filepath.Join(dir, "spool")
	p.Headers.Server = "xc"
	p.Headers.Protection = true
	p.Headers.AltsvcPort = 443
	s := NewServer("", http.NotFoundHandler(), &fakeFiles{hoRefuse: true})
	req := httptest.NewRequest("GET", "/", nil)
	req.Header.Set("X-XC-Client-IP", "198.51.100.7")
	ref := func() *Refresh {
		return &Refresh{New: true, UUID: testUUID, Stream: 12, ServerID: json.RawMessage("3"), Record: map[string]json.RawMessage{"uuid": json.RawMessage(`"` + testUUID + `"`)}}
	}
	for _, kind := range []string{"live", "file"} {
		t.Run(kind, func(t *testing.T) {
			call := func(w http.ResponseWriter, r *Refresh) string {
				if kind == "live" {
					return s.serveLive(w, req, p, r, time.Now())
				}
				return s.serveFileConn(w, req, p, r, time.Now(), json.RawMessage("0"))
			}
			a.refuse = "LIMIT"
			r := ref()
			r.Admission = "claim"
			if why := call(httptest.NewRecorder(), r); why != "refused" {
				t.Fatalf("refusal=%q", why)
			}
			a.refuse = ""
			a.down = true
			if why := call(httptest.NewRecorder(), ref()); why != "agent-put" {
				t.Fatalf("register failure=%q", why)
			}
			r = ref()
			r.New = false
			if why := call(httptest.NewRecorder(), r); why != "agent-put" {
				t.Fatalf("refresh failure=%q", why)
			}
			a.down = false
			blocker := filepath.Join(dir, "blocker")
			if err := os.WriteFile(blocker, []byte("keep"), 0600); err != nil {
				t.Fatal(err)
			}
			p.Paths.Spool = blocker
			r = ref()
			r.Limit = true
			if why := call(httptest.NewRecorder(), r); why != "spool" {
				t.Fatalf("spool failure=%q", why)
			}
			p.Paths.Spool = filepath.Join(dir, "spool")
			r = ref()
			r.TS = true
			r.Adaptive = true
			r.New = false
			r.ProxyID = json.RawMessage("9")
			r.TS = kind == "file"
			rec := httptest.NewRecorder()
			if why := call(rec, r); why != "" {
				t.Fatal(why)
			}
			if rec.Header().Get("Server") != "xc" || rec.Header().Get("X-XSS-Protection") != "0" || rec.Header().Get("X-Content-Type-Options") != "nosniff" || rec.Header().Get("Alt-Svc") == "" {
				t.Fatalf("headers=%v", rec.Header())
			}
		})
	}
	// Failures propagate from the shared connection lead before file handover.
	a.down = true
	if why := s.serveVOD(httptest.NewRecorder(), req, p, ref(), time.Now()); why != "agent-put" {
		t.Fatalf("VOD lead=%s", why)
	}
	if why := s.serveTimeshift(httptest.NewRecorder(), req, p, ref(), time.Now()); why != "agent-put" {
		t.Fatalf("timeshift lead=%s", why)
	}
	a.down = false
	if why := s.serveVOD(httptest.NewRecorder(), req, p, ref(), time.Now()); why != "handover" {
		t.Fatalf("VOD handover=%s", why)
	}
	if why := s.serveTimeshift(httptest.NewRecorder(), req, p, ref(), time.Now()); why != "handover" {
		t.Fatalf("timeshift handover=%s", why)
	}
	r := ref()
	r.ContentType = "application/x-mpegurl"
	r.Parts = []server.FilePart{{Path: "minute.ts"}}
	p.Keys = Keys{}
	if why := s.serveTimeshift(httptest.NewRecorder(), req, p, r, time.Now()); why != "mint" {
		t.Fatalf("playlist mint failure=%s", why)
	}
	r = ref()
	r.Playlist = "#EXTM3U\n0.ts\n"
	if why := s.serveLive(httptest.NewRecorder(), req, p, r, time.Now()); why != "tokenize" {
		t.Fatalf("live mint failure=%s", why)
	}
}

func TestServeRejectsFilesThatDisappearAfterJudgement(t *testing.T) {
	for _, kind := range []string{"thumb", "subtitle", "off-air"} {
		t.Run(kind, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "12_.jpg")
			uriPrefix := "/thauth/"
			now := time.Now()
			token := tok(`{"expires":` + itoa(now.Unix()+60) + `,"stream":12}`)
			if kind == "subtitle" {
				path = filepath.Join(dir, "12_1.srt")
				uriPrefix = "/subauth/"
				token = tok(`{"expires":` + itoa(now.Unix()+60) + `,"stream_id":12,"sub_id":1}`)
			}
			if kind == "off-air" {
				path = filepath.Join(dir, "offline.ts")
				uriPrefix = "/auth/"
				token = liveTokenJSON(func(m map[string]any) { m["video_path"] = path })
			}
			if err := os.WriteFile(path, []byte("payload"), 0600); err != nil {
				t.Fatal(err)
			}
			pp := writeServePolicy(t, dir, "segments+playlist+thumb+subtitle", func(m map[string]any) {
				paths := m["paths"].(map[string]any)
				paths["streams"] = dir + "/"
				paths["vod"] = dir + "/"
				if kind == "off-air" {
					m["serve_only"] = true
					m["conn_store"] = "agent"
				}
			})
			s := NewServer(pp, http.NotFoundHandler(), &fakeFiles{})
			calls := 0
			s.now = func() time.Time {
				calls++
				if calls == 2 {
					if err := os.Remove(path); err != nil {
						t.Fatal(err)
					}
				}
				return now
			}
			rec := serveReq(s, uriPrefix+token, "198.51.100.7")
			if kind == "off-air" {
				if rec.Code != 404 || s.Stats()["live deny off-air-stale"] != 1 {
					t.Fatalf("clip race: %d %v", rec.Code, s.Stats())
				}
			} else if rec.Header().Get("X-Accel-Redirect") == "" || s.Stats()[kind+" php stale"] != 1 {
				t.Fatalf("file race: %d %v %v", rec.Code, rec.Header(), s.Stats())
			}
		})
	}
}

func TestServeBootstrapFloodRefusal(t *testing.T) {
	dir := t.TempDir()
	ip := "198.51.100.7"
	if err := os.WriteFile(filepath.Join(dir, "block_"+ip), nil, 0600); err != nil {
		t.Fatal(err)
	}
	s := NewServer(writeServePolicy(t, dir, "segments", func(m map[string]any) { m["paths"].(map[string]any)["flood"] = dir + "/" }), http.NotFoundHandler(), nil)
	rec := serveReq(s, "/key/"+tok(ip+"/12"), ip)
	if rec.Header().Get("X-Accel-Redirect") != "@gw_key_php" || s.Stats()["key php blocked"] != 1 {
		t.Fatalf("flood response=%v stats=%v", rec.Header(), s.Stats())
	}
}

func TestServeFileHandoverFailuresReachPHP(t *testing.T) {
	for _, kind := range []string{"vod", "timeshift", "live"} {
		t.Run(kind, func(t *testing.T) {
			dir := t.TempDir()
			for _, d := range []string{"cons", "streams", "vod", "archive/12"} {
				if err := os.MkdirAll(filepath.Join(dir, d), 0700); err != nil {
					t.Fatal(err)
				}
			}
			now := time.Now()
			start := now.Unix() - 180
			if err := os.WriteFile(filepath.Join(dir, "vod/12.mp4"), []byte("movie"), 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "archive/12", gmdateMinute(start)+".ts"), []byte("minute"), 0600); err != nil {
				t.Fatal(err)
			}
			rec := vodEnv().rec
			token := vodToken(func(m map[string]any) { m["activity_start"] = now.Unix() })
			prefix := "/vauth/"
			if kind == "timeshift" {
				rec = tsEnv().rec
				prefix = "/tsauth/"
				token = tsToken(func(m map[string]any) { m["start"] = itoa(start); m["activity_start"] = now.Unix() })
			}
			if kind == "live" {
				rec = goodLiveEnv().rec
				prefix = "/auth/"
				token = liveTokenJSON(nil)
				startProducer(t, filepath.Join(dir, "streams"))
			}
			uuid := testUUID
			if kind == "live" {
				uuid = liveUUID()
			}
			a := &fakeAgent{records: map[string]map[string]any{uuid: rec}}
			sock := startAgent(t, a)
			pp := writeServePolicy(t, dir, "segments+playlist+thumb+subtitle+vod+timeshift", func(m map[string]any) {
				m["conn_store"] = "agent"
				m["live"] = map[string]any{"use_buffer": true}
				paths := m["paths"].(map[string]any)
				paths["vod"] = dir + "/vod/"
				paths["streams"] = dir + "/streams/"
				paths["agent_sock"] = sock
				paths["flows"] = filepath.Join(dir, "flows")
			})
			if err := os.WriteFile(filepath.Join(dir, "flows"), []byte("{}"), 0600); err != nil {
				t.Fatal(err)
			}
			node := &fakeFiles{hoRefuse: true, playlists: map[string]string{"12": "#EXTM3U\n0.ts\n"}}
			s := NewServer(pp, http.NotFoundHandler(), node)
			calls := 0
			s.now = func() time.Time {
				calls++
				if kind == "live" && calls == 2 {
					a.mu.Lock()
					a.down = true
					a.mu.Unlock()
				}
				return now
			}
			req := httptest.NewRequest("GET", "/stream/segment", nil)
			req.Header.Set("X-XC-Original-URI", prefix+token)
			req.Header.Set("X-XC-Client-IP", "198.51.100.7")
			req.Header.Set("User-Agent", testUA)
			rr := httptest.NewRecorder()
			s.ServeHTTP(rr, req)
			why := "handover"
			if kind == "live" {
				why = "agent-put"
			}
			if rr.Header().Get("X-Accel-Redirect") == "" || s.Stats()[kind+" php "+why] != 1 {
				t.Fatalf("%s failed serve: %v %v", kind, rr.Header(), s.Stats())
			}
		})
	}
}

func TestServeOffAirClipThroughPublicHandler(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "offline.ts")
	if err := os.WriteFile(path, []byte("clip"), 0600); err != nil {
		t.Fatal(err)
	}
	s := NewServer(writeServePolicy(t, dir, "segments+playlist", func(m map[string]any) { m["serve_only"] = true; m["conn_store"] = "agent" }), http.NotFoundHandler(), &fakeFiles{})
	rec := serveReq(s, "/auth/"+liveTokenJSON(func(m map[string]any) { m["video_path"] = path }), "198.51.100.7")
	if rec.Code != 200 || rec.Body.String() != "clip" || rec.Header().Get("Content-Type") != "video/mp2t" {
		t.Fatalf("off-air response: %d %q %v", rec.Code, rec.Body.String(), rec.Header())
	}
}
