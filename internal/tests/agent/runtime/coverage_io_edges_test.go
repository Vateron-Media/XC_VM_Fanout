package clusteragent

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func ioWrite(t *testing.T, path, body string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
}

func TestCoverageIOArchiveErrors(t *testing.T) {
	dir := t.TempDir()
	if err := pruneArchive(filepath.Join(dir, "absent"), 1); err == nil {
		t.Fatal("missing archive accepted")
	}
	if seg, err := lastPlaylistSeg(filepath.Join(dir, "absent")); seg != -1 || err != nil {
		t.Fatal("missing playlist accepted")
	}
	now := time.Now()
	w := newMinuteWriter(dir, func() time.Time { return now })
	if err := w.write(nil); err != nil {
		t.Fatal(err)
	}
	w.dir = filepath.Join(dir, "absent")
	if err := w.write([]byte("data")); err == nil {
		t.Fatal("missing directory accepted")
	}
	w.dir = dir
	if err := w.write([]byte("data")); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, w.curName)+".offset", 0700); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Minute)
	if err := w.write([]byte("later")); err == nil {
		t.Fatal("rotation ignored offset failure")
	}
	f, err := os.Create(filepath.Join(dir, "empty"))
	if err != nil {
		t.Fatal(err)
	}
	w.cur, w.curName, w.curBytes = f, "empty", 0
	if err := w.closeCur(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "empty")); !os.IsNotExist(err) {
		t.Fatal("empty file retained")
	}
	j := &archiveJob{}
	if err := j.appendSegment(filepath.Join(dir, "absent"), w); err != nil {
		t.Fatal(err)
	}
	if err := j.appendSegment(dir, w); err == nil {
		t.Fatal("directory read error ignored")
	}
	src := filepath.Join(dir, "segment")
	ioWrite(t, src, "payload")
	w.dir = filepath.Join(dir, "absent")
	if err := j.appendSegment(src, w); err == nil {
		t.Fatal("destination error ignored")
	}
	blocker := filepath.Join(dir, "blocker")
	ioWrite(t, blocker, "")
	if err := (&archiveJob{archiveDir: filepath.Join(blocker, "archive")}).run(context.Background()); err == nil {
		t.Fatal("mkdir error ignored")
	}
	j = &archiveJob{archiveDir: dir, streamsDir: t.TempDir()}
	if err := j.run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !j.running() {
		t.Fatal("default running false")
	}
	j.logf("test")
	streams := t.TempDir()
	ioWrite(t, filepath.Join(streams, "0_.m3u8"), "#EXTM3U")
	calls := 0
	j = &archiveJob{archiveDir: dir, streamsDir: streams, stall: time.Nanosecond, now: func() time.Time { calls++; return time.Unix(int64(calls)*7200, 0) }}
	if err := j.run(context.Background()); err != nil {
		t.Fatal(err)
	}
	ioWrite(t, filepath.Join(streams, "0_0.ts"), "payload")
	ioWrite(t, filepath.Join(streams, "0_1.ts"), "next")
	bad := filepath.Join(dir, archiveMinuteName(0))
	if err := os.Mkdir(bad, 0700); err != nil {
		t.Fatal(err)
	}
	j = &archiveJob{archiveDir: dir, streamsDir: streams, now: func() time.Time { return time.Unix(0, 0) }}
	if err := j.run(context.Background()); err == nil {
		t.Fatal("append error ignored")
	}
}

func TestCoverageIOCertbot(t *testing.T) {
	for _, s := range []string{"a..b", "-bad.example", "bad-.example", strings.Repeat("a", 64) + ".example"} {
		if validHostname(s) {
			t.Fatalf("accepted %q", s)
		}
	}
	ctx := context.Background()
	a := &Agent{}
	if err := a.certbotRefresh(ctx); err != nil {
		t.Fatal(err)
	}
	a.CertbotWebroot = "enabled"
	a.ReplicaDir = t.TempDir()
	if err := a.certbotRefresh(ctx); err != nil {
		t.Fatal(err)
	}
	ioWrite(t, filepath.Join(a.ReplicaDir, "node.json"), `{"data":{"domain_name":"example.com"}}`)
	oldSudo, oldHelper, oldEvery := certbotSudo, certbotHelper, certbotEvery
	t.Cleanup(func() { certbotSudo, certbotHelper, certbotEvery = oldSudo, oldHelper, oldEvery })
	certbotSudo = "/definitely-missing-sudo"
	certbotHelper = "irrelevant"
	if _, err := runCertbot(ctx, []string{"example.com"}); err == nil {
		t.Fatal("missing sudo accepted")
	}
	certbotSudo = ""
	certbotHelper = "/definitely-missing-certbot"
	certbotEvery = time.Nanosecond
	loop, cancel := context.WithCancel(ctx)
	logs := 0
	a.Logf = func(string, ...any) {
		logs++
		if logs == 2 {
			cancel()
		}
	}
	a.RunCertbot(loop)
	if logs < 2 {
		t.Fatal("renew loop did not tick")
	}
}

func TestCoverageIOCommandExecutor(t *testing.T) {
	script := filepath.Join(t.TempDir(), "php")
	if err := os.WriteFile(script, []byte("#!/bin/sh\ncat\nprintf 'err' >&2\nexit 0\n"), 0700); err != nil {
		t.Fatal(err)
	}
	ok, out := ExecViaPHP(script, "console", time.Second)(context.Background(), nil, WireCommand{Doc: "doc", Sig: "sig"})
	if !ok || !bytes.Contains(out, []byte(`"doc":"doc"`)) {
		t.Fatalf("executor %v %q", ok, out)
	}
	ok, out = ExecViaPHP("/missing/php", "console", time.Second)(context.Background(), nil, WireCommand{})
	if ok || !bytes.Contains(out, []byte("cluster:exec:")) {
		t.Fatalf("executor failure %v %q", ok, out)
	}
	b := limitedBuffer{max: 3}
	for _, s := range []string{"ab", "cdef", "ghi"} {
		if n, err := b.Write([]byte(s)); n != len(s) || err != nil {
			t.Fatal(n, err)
		}
	}
	if b.String() != "abc" {
		t.Fatal(b.String())
	}
	if ok, out := DropExec(context.Background(), nil, WireCommand{}); !ok || !bytes.Contains(out, []byte("no PHP")) {
		t.Fatal(ok, string(out))
	}
}

func TestCoverageIOSmallPaths(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state")
	if _, err := LoadState(path); err == nil {
		t.Fatal("missing state accepted")
	}
	ioWrite(t, path, "{")
	if _, err := loadRaw(path); err == nil {
		t.Fatal("malformed state accepted")
	}
	a := &Agent{ReplicaDir: dir, TmpRoot: dir}
	if got := a.streamRecordings("42"); got != nil {
		t.Fatal(got)
	}
	if err := os.MkdirAll(streamsDir(dir), 0700); err != nil {
		t.Fatal(err)
	}
	ioWrite(t, filepath.Join(streamsDir(dir), "42.json"), "{")
	if got := a.streamRecordings("42"); got != nil {
		t.Fatal(got)
	}
	ioWrite(t, filepath.Join(dir, "recordings"), "block")
	a.markRecordingStatus(1, 2)
	if err := os.Remove(filepath.Join(dir, "recordings")); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, "recordings"), 0700); err != nil {
		t.Fatal(err)
	}
	ioWrite(t, filepath.Join(dir, "recordings", "1"), "bad")
	if _, ok := a.localRecordingStatus(1); ok {
		t.Fatal("malformed status accepted")
	}
	if err := a.reconcileArchiveWorkers(context.Background()); err != nil {
		t.Fatal(err)
	}
	lock := cronLockPath(a.cronsDir(), `XcVm\Cli\CronJobs\VodCronJob`)
	release, ok := acquireCronLock(lock)
	if !ok {
		t.Fatal("lock")
	}
	defer release()
	if err := a.scheduleRecordings(context.Background()); err != nil {
		t.Fatal(err)
	}
	if st := a.FanoutStatus(); st == nil {
		t.Fatal("nil fanout status")
	}
	if _, ok := parseXfileUint(""); ok {
		t.Fatal("empty integer")
	}
	if _, ok := parseXfileUint("12345678901234567"); ok {
		t.Fatal("long integer")
	}
	if _, ok := parseXfileUint("1a"); ok {
		t.Fatal("invalid integer")
	}
	if pathAllowed("/definitely/missing", []string{dir}) {
		t.Fatal("missing path allowed")
	}
	if _, _, err := openChunk(dir, 0, 1); err == nil {
		t.Fatal("directory chunk accepted")
	}
	if err := Install(filepath.Join(dir, "missing"), InstallData{}); err == nil {
		t.Fatal("missing install state accepted")
	}
	ioWrite(t, path, `{}`)
	if err := Install(path, InstallData{}); err == nil {
		t.Fatal("no pending state accepted")
	}
	ioWrite(t, path, `{"pending_eph_sk":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="}`)
	if err := Install(path, InstallData{}); err == nil {
		t.Fatal("incomplete install accepted")
	}
	blocker := filepath.Join(dir, "block")
	ioWrite(t, blocker, "")
	if _, err := Keygen(filepath.Join(blocker, "state"), "12345678-1234-1234-1234-123456789abc"); err == nil {
		t.Fatal("mkdir error ignored")
	}
}

func TestCoverageIOPHPLogValues(t *testing.T) {
	for _, v := range []any{false, []any{}, map[string]any{}} {
		if !phpEmpty(v) {
			t.Fatal(v)
		}
	}
	if phpEmpty(struct{}{}) {
		t.Fatal("struct empty")
	}
	for _, v := range []any{float64(1), "1.5"} {
		if !isNumeric(v) {
			t.Fatal(v)
		}
	}
	if isNumeric(false) || isNumeric("bad") {
		t.Fatal("nonnumeric accepted")
	}
	if coalesceStr("a", "b") != "a" {
		t.Fatal("coalesce")
	}
	for _, v := range []any{int64(3), int(3), "3"} {
		if logInt(v) != 3 {
			t.Fatal(v)
		}
	}
	if logInt(nil) != 0 || logStr(float64(1.5)) != "1.5" || logStr(true) != "1" {
		t.Fatal("log conversions")
	}
}

func TestCoverageIOCronLocks(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "lock")
	if cronLockPinnedHeld(path) {
		t.Fatal("missing pinned lock")
	}
	ioWrite(t, path, "")
	if cronLockHeld(path) {
		t.Fatal("empty lock")
	}
	ioWrite(t, path, strconv.Itoa(os.Getpid()))
	if !cronLockHeld(path) || cronLockPinnedHeld(path) {
		t.Fatal("legacy lock")
	}
	old := time.Now().Add(-time.Hour)
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatal(err)
	}
	if cronLockHeld(path) {
		t.Fatal("old legacy lock held")
	}
	if _, _, ok := procStat(-1); ok {
		t.Fatal("invalid process stat")
	}
	ioWrite(t, path, "block")
	if _, ok := acquireCronLock(filepath.Join(path, "child")); ok {
		t.Fatal("parent is file")
	}
	if _, ok := acquireCronLock(dir); ok {
		t.Fatal("lock is directory")
	}
}

func TestCoverageIOBanFailures(t *testing.T) {
	oldExec, oldHave, oldPriv, oldStage := banExec, banHaveIpset, privEscalate, stageDir
	t.Cleanup(func() { banExec, banHaveIpset, privEscalate, stageDir = oldExec, oldHave, oldPriv, oldStage })
	if out, err := banExec(context.Background(), "payload", "sh", "-c", "cat"); err != nil || string(out) != "payload" {
		t.Fatal(string(out), err)
	}
	if _, err := banExec(context.Background(), "", "sh", "-c", "exit 0"); err != nil {
		t.Fatal(err)
	}
	_ = banHaveIpset()
	banHaveIpset = func() bool { return false }
	(&Agent{}).flushBans(context.Background())
	banHaveIpset = func() bool { return true }
	want := errors.New("ban command failed")
	banExec = func(context.Context, string, string, ...string) ([]byte, error) { return nil, want }
	a := &Agent{ReplicaDir: t.TempDir(), NodeRootGo: true}
	logs := 0
	a.Logf = func(string, ...any) { logs++ }
	a.syncBans(context.Background())
	if logs != 1 {
		t.Fatal("sync failure not reported")
	}
	if err := a.applyBanSets(context.Background(), nil); !errors.Is(err, want) {
		t.Fatal(err)
	}
	for _, failInsert := range []bool{false, true} {
		banExec = func(_ context.Context, _ string, _ string, args ...string) ([]byte, error) {
			if args[0] == "-C" || (failInsert && args[0] == "-I") {
				return nil, want
			}
			return nil, nil
		}
		err := applyBanFamily(context.Background(), banSet4, "inet", "iptables", nil)
		if (err != nil) != failInsert {
			t.Fatal("insert result", err)
		}
	}
	marker := filepath.Join(a.ReplicaDir, "marker")
	ioWrite(t, marker, "hash\nnot-a-number")
	if banMarkerFresh(marker, "hash") {
		t.Fatal("bad marker timestamp")
	}
	privEscalate = true
	stageDir = filepath.Join(t.TempDir(), "block")
	ioWrite(t, stageDir, "")
	if err := a.applyBanSets(context.Background(), nil); err == nil {
		t.Fatal("staging failure ignored")
	}
}

func TestCoverageIODataplaneRoutes(t *testing.T) {
	a := &Agent{Client: NewClient(&State{}, "t")}
	for _, path := range []string{"/xfile", "/stream/rtmp", "/admin/thumb", "/admin/vod", "/admin/timeshift"} {
		rr := httptest.NewRecorder()
		if !a.dataPlaneHandler(rr, httptest.NewRequest("GET", path, nil)) {
			t.Fatal("route missing", path)
		}
	}
	rr := httptest.NewRecorder()
	a.serveNonce(rr, httptest.NewRequest("POST", "/nonce", strings.NewReader("{")))
	if rr.Code != 400 {
		t.Fatal(rr.Code)
	}
	nonce := strings.Repeat("a", 32)
	rr = httptest.NewRecorder()
	a.serveNonce(rr, httptest.NewRequest("POST", "/nonce", strings.NewReader(fmt.Sprintf(`{"nonce":%q}`, nonce))))
	if rr.Code != 200 || !strings.Contains(rr.Body.String(), "true") {
		t.Fatal(rr.Code, rr.Body.String())
	}
}
