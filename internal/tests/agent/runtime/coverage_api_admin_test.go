package clusteragent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/shared/viewertoken"
)

func TestCoverageAPIAdminValidation(t *testing.T) {
	for _, c := range []struct{ ext, mime string }{{"mkv", "video/x-matroska"}, {"avi", "video/x-msvideo"}, {"3gp", "video/3gpp"}, {"flv", "video/x-flv"}, {"wmv", "video/x-ms-wmv"}, {"mov", "video/quicktime"}, {"ts", "video/mp2t"}, {"unknown", "application/octet-stream"}} {
		if containerMimeType(c.ext) != c.mime {
			t.Fatal(c.ext)
		}
	}
	a := &Agent{ReplicaDir: t.TempDir()}
	if a.passwordAllowed("127.0.0.1") {
		t.Fatal("missing servers admitted password")
	}
	os.WriteFile(filepath.Join(a.ReplicaDir, "servers.json"), []byte(`{`), 0600)
	if a.passwordAllowed("127.0.0.1") {
		t.Fatal("malformed servers admitted password")
	}
	if a.admitLoopback(42, "lb1-wrong", "127.0.0.1", 1) {
		t.Fatal("unset loopback key admitted")
	}
	a.LoopbackKeyFile = filepath.Join(t.TempDir(), "missing")
	if a.admitLoopback(42, "lb1-wrong", "127.0.0.1", 1) {
		t.Fatal("missing loopback key admitted")
	}
	if _, ok := a.adminPolicy(); ok {
		t.Fatal("unset policy accepted")
	}
	a.GatewayPolicyFile = filepath.Join(t.TempDir(), "policy")
	if _, ok := a.adminPolicy(); ok {
		t.Fatal("missing policy accepted")
	}
	os.WriteFile(a.GatewayPolicyFile, []byte(`{`), 0600)
	if _, ok := a.adminPolicy(); ok {
		t.Fatal("malformed policy accepted")
	}
	req := httptest.NewRequest("GET", "/admin/live?uitoken=bad", nil)
	if _, ok := a.admitAdmin(42, req, "127.0.0.1", true, 1000); ok {
		t.Fatal("unconfigured token admitted")
	}
	req = httptest.NewRequest("GET", "/admin/live?password=lb1-wrong", nil)
	if _, ok := a.admitAdmin(42, req, "127.0.0.1", true, 1000); ok {
		t.Fatal("bad loopback token admitted")
	}
	os.MkdirAll(streamsDir(a.ReplicaDir), 0700)
	os.WriteFile(filepath.Join(streamsDir(a.ReplicaDir), "42.json"), []byte(`{`), 0600)
	if _, ok := a.streamMeta("42"); ok {
		t.Fatal("malformed stream metadata accepted")
	}
	keys := viewertoken.Keys{Viewer: []viewertoken.Key{{Value: []byte("0123456789abcdef0123456789abcdef")}}, Context: []viewertoken.Key{{Value: []byte("ctx")}}}
	tok := viewertoken.Seal([]byte(`{`), keys.Viewer[0].Value, keys.Context[0].Value, make([]byte, viewertoken.NonceLen))
	if _, ok := decodeAdminToken(tok, keys, false, 1); ok {
		t.Fatal("malformed token payload accepted")
	}
}

func TestCoverageAPIAdminMissingPolicyAndMedia(t *testing.T) {
	lf := &liveFanout{id: "42", running: true, hasData: true}
	rg := newLiveRig(t, lf)
	rg.a.GatewayPolicyFile = ""
	for path, fn := range map[string]func(http.ResponseWriter, *http.Request){"/admin/thumb?stream=42": rg.a.serveAdminThumb, "/admin/vod?stream=42.mp4": rg.a.serveAdminVOD, "/admin/timeshift?stream=42": rg.a.serveAdminTimeshift} {
		w := httptest.NewRecorder()
		fn(w, rg.relayReq(t, path))
		if w.Code != 404 {
			t.Fatal(path, w.Code)
		}
	}
	v := newVodRig(t)
	os.Remove(filepath.Join(streamsDir(v.a.ReplicaDir), "42.json"))
	w := httptest.NewRecorder()
	v.a.serveAdminVOD(w, v.req(t, 42, "mp4", ""))
	if w.Code != 404 {
		t.Fatal("missing VOD metadata", w.Code)
	}
	v = newVodRig(t)
	os.Mkdir(filepath.Join(v.vodDir, "42.mp4"), 0700)
	w = httptest.NewRecorder()
	v.a.serveAdminVOD(w, v.req(t, 42, "mp4", ""))
	if w.Code != 404 {
		t.Fatal("VOD directory served", w.Code)
	}
	b, _ := os.ReadFile(v.a.GatewayPolicyFile)
	var doc map[string]any
	json.Unmarshal(b, &doc)
	doc["paths"] = map[string]string{"vod": "/"}
	b, _ = json.Marshal(doc)
	os.WriteFile(v.a.GatewayPolicyFile, b, 0600)
	w = httptest.NewRecorder()
	v.a.serveAdminVOD(w, v.req(t, 42, "mp4", ""))
	if w.Code != 404 {
		t.Fatal("root containment failed", w.Code)
	}
	th := newThumbRig(t)
	th.writeMeta(t, 42, 1, 0, 8)
	w = httptest.NewRecorder()
	th.a.serveAdminThumb(w, th.req(t, 42))
	if w.Code != 404 {
		t.Fatal("unknown thumbnail owner", w.Code)
	}
}

func TestCoverageAPIAdminLiveFailures(t *testing.T) {
	if hlsHasSegment([]byte("#EXTM3U\n")) {
		t.Fatal("playlist without segments ready")
	}
	a := &Agent{FanoutCtl: filepath.Join(t.TempDir(), "missing")}
	if _, err := a.fanoutRequest(context.Background(), "bad method", "/"); err == nil {
		t.Fatal("invalid method accepted")
	}
	if a.adminLiveReady(context.Background(), "42", false) {
		t.Fatal("missing fanout ready")
	}
	if _, ok := a.fanoutPlaylistOnce(context.Background(), "42"); ok {
		t.Fatal("missing playlist accepted")
	}
	old := adminHLSWait
	adminHLSWait = -time.Second
	defer func() { adminHLSWait = old }()
	if _, ok := a.adminHLSPlaylist(context.Background(), "42"); ok {
		t.Fatal("empty playlist accepted")
	}
	for _, fn := range []func(http.ResponseWriter, *http.Request, adminAdmission, string){a.serveAdminLiveTS, a.serveAdminLiveHLS} {
		w := httptest.NewRecorder()
		fn(w, httptest.NewRequest("GET", "/admin/live?segment=1", nil), adminAdmission{}, "42")
		if w.Code != 404 {
			t.Fatal(w.Code)
		}
	}
	w := httptest.NewRecorder()
	a.serveAdminLiveHLS(w, httptest.NewRequest("GET", "/admin/live", nil), adminAdmission{}, "42")
	if w.Code != 404 {
		t.Fatal(w.Code)
	}
	if isAllDigits("") {
		t.Fatal("empty sequence accepted")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	adminHLSWait = time.Minute
	if _, ok := a.adminHLSPlaylist(ctx, "42"); ok {
		t.Fatal("canceled playlist accepted")
	}
	lf := &liveFanout{id: "42", running: true, hasData: true, playlist: []byte("#EXTM3U\n0.ts\n")}
	rg := newLiveRig(t, lf)
	rg.writeStream(t, 0)
	w = httptest.NewRecorder()
	rg.a.serveAdminLive(w, rg.pwdReq(t, "/admin/live?stream=42&password=s3cr3t&extension=m3u8&segment=1"))
	if w.Code != 404 {
		t.Fatal("missing HLS segment served", w.Code)
	}
	w = httptest.NewRecorder()
	rg.a.serveAdminLiveTS(w, httptest.NewRequest("GET", "/admin/live?rk=invalid", nil), adminAdmission{kind: admitRelayKind, streamID: 42}, "42")
	if w.Code != 404 {
		t.Fatal("invalid relay seal served", w.Code)
	}
}

func TestCoverageAPITimeshiftFailures(t *testing.T) {
	for _, s := range []string{"1-2", "2026-10-21:bad"} {
		if timeshiftStartTimestamp(s, time.UTC) != 0 {
			t.Fatal("bad date accepted", s)
		}
	}
	rg := newTSRig(t)
	rg.writeMinutes(t, "AAAA", "BBBB")
	for _, seg := range []string{"%2F", "missing.ts", "directory"} {
		if seg == "directory" {
			os.Mkdir(filepath.Join(rg.archiveDir, seg), 0700)
		}
		w := httptest.NewRecorder()
		rg.a.serveAdminTimeshift(w, rg.uitokenReq(t, 42, 2, "&segment="+seg))
		if w.Code != 404 {
			t.Fatal(seg, w.Code)
		}
	}
	w := httptest.NewRecorder()
	r := httptest.NewRequest("HEAD", "/concat", nil)
	rg.a.serveTimeshiftConcat(w, r, []tsSeg{{path: "missing", size: 4}})
	if w.Code != 200 || w.Body.Len() != 0 {
		t.Fatal("HEAD wrote body")
	}
	w = httptest.NewRecorder()
	rg.a.serveTimeshiftConcat(w, httptest.NewRequest("GET", "/concat", nil), []tsSeg{{path: "missing", size: 4}})
	if w.Body.Len() != 0 {
		t.Fatal("missing segment wrote bytes")
	}
	w = httptest.NewRecorder()
	r = httptest.NewRequest("GET", "/concat", nil)
	r.Header.Set("Range", "bytes=0-1")
	rg.a.serveTimeshiftConcat(w, r, []tsSeg{{path: filepath.Join(rg.archiveDir, rg.minuteName(0)), size: 4}, {path: "missing", size: 4}})
	if w.Code != 206 || w.Body.String() != "AA" {
		t.Fatal(w.Code, w.Body.String())
	}
	if !strings.Contains(sanitizeSegmentName("a%ZZ/b"), "%ZZ") {
		t.Fatal("invalid URL escape lost")
	}
}

func coverageAPIUnixHTTP(t *testing.T, h http.Handler) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "ca-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	path := filepath.Join(dir, "s")
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: h}
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })
	return path
}

func TestCoverageAPIAdminReadErrors(t *testing.T) {
	rg := newThumbRig(t)
	rg.writeMeta(t, 42, 1, 0, 3)
	p := filepath.Join(rg.jpgDir, "42_.jpg")
	if err := os.WriteFile(p, []byte("jpeg"), 0000); err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	rg.a.serveAdminThumb(w, rg.req(t, 42))
	if w.Code != 404 {
		t.Fatal("unreadable thumbnail served", w.Code)
	}
	var calls atomic.Int32
	a := &Agent{FanoutCtl: coverageAPIUnixHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(404)
			return
		}
		io.WriteString(w, "#EXTM3U\n0.ts\n")
	}))}
	oldPoll := adminHLSPoll
	adminHLSPoll = 0
	defer func() { adminHLSPoll = oldPoll }()
	if b, ok := a.adminHLSPlaylist(context.Background(), "42"); !ok || !hlsHasSegment(b) || calls.Load() != 2 {
		t.Fatal("playlist recovery failed", string(b), calls.Load())
	}
	a.FanoutCtl = coverageAPIUnixHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "100")
		io.WriteString(w, "x")
	}))
	if _, ok := a.fanoutPlaylistOnce(context.Background(), "42"); ok {
		t.Fatal("truncated playlist accepted")
	}
	a.FanoutCtl = coverageAPIUnixHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(404) }))
	w = httptest.NewRecorder()
	a.serveAdminLiveTS(w, httptest.NewRequest("GET", "/live", nil), adminAdmission{}, "42")
	if w.Code != 404 {
		t.Fatal("refused live body served")
	}
	live := newLiveRig(t, &liveFanout{id: "42", running: true, hasData: true})
	live.writeStream(t, 0)
	w = httptest.NewRecorder()
	live.a.serveAdminLive(w, live.pwdReq(t, "/admin/live?stream=999&password=s3cr3t"))
	if w.Code != 404 {
		t.Fatal("missing live metadata served")
	}
	w = httptest.NewRecorder()
	live.a.serveAdminLive(w, live.relayReq(t, "/admin/live?stream=42&extension=m3u8"))
	if w.Code != 404 {
		t.Fatal("relay playlist admitted")
	}
}

func TestCoverageAPITimeshiftRetentionRace(t *testing.T) {
	rg := newTSRig(t)
	rg.writeMinutes(t, "AAAA")
	w := httptest.NewRecorder()
	rg.a.serveAdminTimeshift(w, httptest.NewRequest("GET", "/admin/timeshift?uitoken=invalid", nil))
	if w.Code != 404 {
		t.Fatal("invalid timeshift admission")
	}
	w = httptest.NewRecorder()
	rg.a.serveAdminTimeshift(w, rg.uitokenReq(t, 42, 1, "&segment=.."))
	if w.Code != 404 {
		t.Fatal("archive traversal served")
	}
	oldStat, oldOpen := timeshiftStat, timeshiftOpen
	defer func() { timeshiftStat, timeshiftOpen = oldStat, oldOpen }()
	calls := 0
	timeshiftStat = func(path string) (os.FileInfo, error) {
		calls++
		if calls == 2 {
			return nil, os.ErrNotExist
		}
		return oldStat(path)
	}
	w = httptest.NewRecorder()
	rg.a.serveAdminTimeshift(w, rg.uitokenReq(t, 42, 1, ""))
	if w.Code != 404 {
		t.Fatal("empty retention-raced queue served", w.Code)
	}
	timeshiftStat = oldStat
	rd, wr, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer wr.Close()
	defer rd.Close()
	timeshiftOpen = func(string) (*os.File, error) { return rd, nil }
	w = httptest.NewRecorder()
	rg.a.serveTimeshiftConcat(w, httptest.NewRequest("GET", "/concat", nil), []tsSeg{{path: "pipe", size: 4}})
	if w.Body.Len() != 0 {
		t.Fatal("unseekable archive wrote bytes")
	}
	if _, err := rd.Stat(); !errors.Is(err, os.ErrClosed) {
		t.Fatal("unseekable archive leaked descriptor", err)
	}
}

func TestCoverageAPITimeshiftRemainingEdges(t *testing.T) {
	rg := newTSRig(t)
	rg.writeMinutes(t, "AAAA", "BBBB")
	w := httptest.NewRecorder()
	rg.a.serveAdminTimeshift(w, rg.uitokenReq(t, 42, 0, ""))
	if w.Code != 404 {
		t.Fatal("zero duration served")
	}
	r := httptest.NewRequest("GET", fmt.Sprintf("/admin/timeshift?stream=42&password=s3cr3t&extension=m3u8&start=%d&duration=2", rg.ts), nil)
	r.Header.Set("X-XC-Client-IP", rg.clientIP)
	w = httptest.NewRecorder()
	rg.a.serveAdminTimeshift(w, r)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "password=s3cr3t") {
		t.Fatal("password playlist invalid", w.Code, w.Body.String())
	}
	for _, rng := range []string{"bytes=0-1,2-3", "bytes=4-5"} {
		w = httptest.NewRecorder()
		r = httptest.NewRequest("GET", "/concat", nil)
		r.Header.Set("Range", rng)
		rg.a.serveTimeshiftConcat(w, r, []tsSeg{{path: filepath.Join(rg.archiveDir, rg.minuteName(0)), size: 4}, {path: filepath.Join(rg.archiveDir, rg.minuteName(1)), size: 4}})
		if rng == "bytes=4-5" {
			if w.Code != 206 || w.Body.String() != "BB" {
				t.Fatal(w.Code, w.Body.String())
			}
		} else if w.Code != 416 {
			t.Fatal("multiple ranges accepted")
		}
	}
	os.Remove(filepath.Join(streamsDir(rg.a.ReplicaDir), "42.json"))
	w = httptest.NewRecorder()
	rg.a.serveAdminTimeshift(w, rg.uitokenReq(t, 42, 1, ""))
	if w.Code != 404 {
		t.Fatal("missing timeshift metadata served")
	}
}
