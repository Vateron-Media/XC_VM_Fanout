package clusteragent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type errorsIODirEntry struct {
	os.DirEntry
	failure error
}

func (e errorsIODirEntry) Info() (os.FileInfo, error) { return nil, e.failure }

type errorsIOBody struct {
	io.Reader
	failure error
}

func (b errorsIOBody) Close() error { return b.failure }
func errorsIOHTTP(code int, body string, closeErr error) *http.Client {
	return &http.Client{Transport: ioRoundTrip(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: code, Header: http.Header{}, Body: errorsIOBody{strings.NewReader(body), closeErr}}, nil
	})}
}

func TestErrorsIOArchivePreservesFailures(t *testing.T) {
	syncErr, closeErr := errors.New("sync failed"), errors.New("close failed")
	oldSync, oldClose, oldRemove, oldRead := syncArchiveFile, closeArchiveFile, removeRuntimePath, archiveReadDir
	defer func() {
		syncArchiveFile, closeArchiveFile, removeRuntimePath, archiveReadDir = oldSync, oldClose, oldRemove, oldRead
	}()
	dir := t.TempDir()
	w := newMinuteWriter(dir, time.Now)
	if err := w.write([]byte("retained")); err != nil {
		t.Fatal(err)
	}
	syncArchiveFile = func(*os.File) error { return syncErr }
	closeArchiveFile = func(f *os.File) error {
		if err := oldClose(f); err != nil {
			t.Fatal(err)
		}
		return closeErr
	}
	if err := w.close(); !errors.Is(err, syncErr) || !errors.Is(err, closeErr) {
		t.Fatal("lost durability errors", err)
	}
	syncArchiveFile, closeArchiveFile = oldSync, oldClose
	name := writeSeg(t, dir, "old.ts", 1, time.Unix(1, 0))
	removeRuntimePath = func(p string) error {
		if strings.HasSuffix(p, name) {
			return os.ErrPermission
		}
		return oldRemove(p)
	}
	if err := pruneArchive(dir, 0); !errors.Is(err, os.ErrPermission) {
		t.Fatal(err)
	}
	if !fileExists(filepath.Join(dir, name+".offset")) {
		t.Fatal("offset removed while its segment could not be removed")
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	archiveReadDir = func(string) ([]os.DirEntry, error) {
		return []os.DirEntry{errorsIODirEntry{entries[0], os.ErrPermission}}, nil
	}
	if err := pruneArchive(dir, 0); !errors.Is(err, os.ErrPermission) {
		t.Fatal(err)
	}
	archiveReadDir = func(string) ([]os.DirEntry, error) { return nil, os.ErrPermission }
	streams := t.TempDir()
	ioWrite(t, filepath.Join(streams, "0_.m3u8"), "#EXTM3U")
	ticks := 0
	j := &archiveJob{streamsDir: streams, archiveDir: dir, now: func() time.Time { ticks++; return time.Unix(int64(ticks)*7200, 0) }}
	if err := j.run(context.Background()); !errors.Is(err, os.ErrPermission) {
		t.Fatal("pruning failure hidden", err)
	}
}

func TestErrorsIOCleanupAndInflightState(t *testing.T) {
	sentinel := errors.New("remove failed")
	old := removeRuntimePath
	defer func() { removeRuntimePath = old }()
	if err := removeRuntimeFile(filepath.Join(t.TempDir(), "absent")); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	ls := &laneSpool{dir: dir, state: filepath.Join(dir, "inflight")}
	ioWrite(t, filepath.Join(dir, "event"), "data")
	ioWrite(t, ls.state, "state")
	removeRuntimePath = func(path string) error {
		if filepath.Base(path) == "event" {
			return sentinel
		}
		return old(path)
	}
	if err := ls.finish(&inflight{Files: []string{"event"}}); !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
	if !fileExists(ls.state) || !fileExists(filepath.Join(dir, "event")) {
		t.Fatal("failed cleanup lost retry state")
	}
	removeRuntimePath = old
	if err := ls.finish(&inflight{Files: []string{"event"}}); err != nil || fileExists(ls.state) {
		t.Fatal(err)
	}
}

func TestErrorsIOHTTPResponseClose(t *testing.T) {
	sentinel := errors.New("response close failed")
	ctx := context.Background()
	if _, _, _, err := postWith(ctx, errorsIOHTTP(200, "body", sentinel), "http://fixture", nil, nil); !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
	if _, _, _, err := getSigned(ctx, errorsIOHTTP(200, "body", sentinel), "http://fixture"); !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
	if _, err := listReleases(ctx, errorsIOHTTP(200, "[]", sentinel), "http://fixture", "stable"); !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
	if _, err := ghGet(ctx, errorsIOHTTP(500, "", sentinel), "http://user:secret@fixture/?token=hidden"); !errors.Is(err, sentinel) || strings.Contains(err.Error(), "secret") {
		t.Fatal(err)
	}
	if _, err := fanoutPoll(ctx, errorsIOHTTP(200, "{}", sentinel), "", 0); !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
	sock := filepath.Join(t.TempDir(), "fixture")
	fanoutClients.Store(sock, errorsIOHTTP(200, "[]", sentinel))
	defer fanoutClients.Delete(sock)
	if _, err := fanoutConnections(sock); !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
	a := &Agent{FanoutCtl: sock}
	ok, result := a.localExec(DropExec)(ctx, &Command{Type: "conn.drop", Args: map[string]any{"uuid": "valid"}}, WireCommand{})
	if ok || !strings.Contains(string(result), "response close failed") {
		t.Fatal(ok, string(result))
	}
}

func TestErrorsIOFanoutRequestBuild(t *testing.T) {
	sentinel := errors.New("request builder failed")
	old := fanoutRequest
	defer func() { fanoutRequest = old }()
	fanoutRequest = func(context.Context, string, string, io.Reader) (*http.Request, error) { return nil, sentinel }
	if _, err := fanoutPoll(context.Background(), nil, "", 0); !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
	if _, err := fanoutConnections("unused"); !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
	a := &Agent{FanoutCtl: "unused"}
	if ok, result := a.localExec(DropExec)(context.Background(), &Command{Type: "conn.drop", Args: map[string]any{"uuid": "valid"}}, WireCommand{}); ok || !strings.Contains(string(result), "build fanout disconnect") {
		t.Fatal(ok, string(result))
	}
}

func TestErrorsIOEncodingRestoredForPersistence(t *testing.T) {
	sentinel := errors.New("encode failed")
	oldReplica, oldCompact, oldInflight, oldIndex, oldCrons := marshalReplicaJSON, compactMarshal, marshalInflight, marshalFfmpegIndex, marshalNodeCrons
	defer func() {
		marshalReplicaJSON, compactMarshal, marshalInflight, marshalFfmpegIndex, marshalNodeCrons = oldReplica, oldCompact, oldInflight, oldIndex, oldCrons
	}()
	fail := func(any) ([]byte, error) { return nil, sentinel }
	marshalReplicaJSON, compactMarshal, marshalInflight, marshalNodeCrons = fail, fail, fail, fail
	marshalFfmpegIndex = func(any, string, string) ([]byte, error) { return nil, sentinel }
	a := &Agent{ReplicaDir: t.TempDir()}
	if err := a.saveReplicaState(a.ReplicaDir, ReplicaState{}); !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
	if err := a.saveStreamsState(a.ReplicaDir, ReplicaState{}); !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
	ls := &laneSpool{dir: t.TempDir(), state: filepath.Join(t.TempDir(), "state")}
	if err := ls.saveInflight(&inflight{}); !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
	if err := ls.commit(&compactManifest{}); !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
	if err := writeSkip(t.TempDir(), 1, "tag"); !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
	if err := writeFfmpegIndex("unused", nil); !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
	logs := ""
	a.Logf = func(format string, args ...any) { logs += fmt.Sprintf(format, args...) }
	a.NodeCronsFile = "unused"
	a.flows.Store(FlowLogs)
	a.touchNodeCrons()
	if !strings.Contains(logs, "encode node cron marker") {
		t.Fatal(logs)
	}
	calls := 0
	compactMarshal = func(v any) ([]byte, error) {
		calls++
		if calls == 2 {
			return nil, sentinel
		}
		return json.Marshal(v)
	}
	if _, err := withPart([]byte("{\"d\":{\"state\":{}}}"), "state", nil); !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
}

func TestErrorsIOFFmpegRollbackAndCleanup(t *testing.T) {
	dir := t.TempDir()
	archive := filepath.Join(t.TempDir(), "build.tar.gz")
	writeFfmpegTarGz(t, archive, "#!/bin/sh\necho 'ffmpeg version 7.1-test'\n", "#!/bin/sh\nexit 0\n")
	if err := placeFfmpeg(archive, dir, "7.1"); err != nil {
		t.Fatal(err)
	}
	installErr, rollbackErr := errors.New("install failed"), errors.New("rollback failed")
	oldRename, oldRemove, oldChmod, oldOutput := ffmpegRename, removeRuntimeTree, chmodRuntimePath, ffmpegVersionOutput
	defer func() {
		ffmpegRename, removeRuntimeTree, chmodRuntimePath, ffmpegVersionOutput = oldRename, oldRemove, oldChmod, oldOutput
	}()
	calls := 0
	ffmpegRename = func(src, dst string) error {
		calls++
		if calls == 2 {
			return installErr
		}
		if calls == 3 {
			return rollbackErr
		}
		return oldRename(src, dst)
	}
	if err := placeFfmpeg(archive, dir, "7.1"); !errors.Is(err, installErr) || !errors.Is(err, rollbackErr) {
		t.Fatal("rollback error hidden", err)
	}
	ffmpegRename = oldRename
	chmodRuntimePath = func(string, os.FileMode) error { return os.ErrPermission }
	if err := placeFfmpeg(archive, dir, "7.1"); !errors.Is(err, os.ErrPermission) {
		t.Fatal(err)
	}
	chmodRuntimePath = oldChmod
	ffmpegVersionOutput = func(string) ([]byte, error) { return nil, installErr }
	if err := placeFfmpeg(archive, dir, "7.1"); !errors.Is(err, installErr) {
		t.Fatal(err)
	}
	ffmpegVersionOutput = oldOutput
	removeRuntimeTree = func(path string) error { err := oldRemove(path); return errors.Join(err, rollbackErr) }
	if err := placeFfmpeg(archive, dir, "7.1"); !errors.Is(err, rollbackErr) {
		t.Fatal("cleanup failure hidden", err)
	}
}

func TestErrorsIOFFmpegEntropyAndReadFailures(t *testing.T) {
	sentinel := errors.New("entropy failed")
	old := randomBytes
	defer func() { randomBytes = old }()
	randomBytes = func([]byte) (int, error) { return 0, sentinel }
	if _, err := randHex(); !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
	if err := placeFfmpeg("unused", t.TempDir(), "7.1"); !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
	asset := "ffmpeg_7.1_debian_12.tar.gz"
	if _, err := refreshLabel(context.Background(), ioResponse(200, strings.NewReader(strings.Repeat("a", 32)+"  "+asset+"\n"), -1), "http://fixture", "http://fixture/hashes", "1", "7.1", "debian_12", t.TempDir(), true); !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
	randomBytes = old
	path := filepath.Join(t.TempDir(), "index")
	ioWrite(t, path, "{")
	if got := readFfmpegIndex(path); len(got) != 0 {
		t.Fatal(got)
	}
	if got := readFfmpegIndex(filepath.Dir(path)); len(got) != 0 {
		t.Fatal(got)
	}
	if ffmpegDistro("debian", "invalid") != "" {
		t.Fatal("invalid distribution accepted")
	}
	if compareVersions("invalid", "0") != 0 || compareVersions("0", "invalid") != 0 {
		t.Fatal("invalid version comparison")
	}
}
