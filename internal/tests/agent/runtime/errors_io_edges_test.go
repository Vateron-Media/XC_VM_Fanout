package clusteragent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestErrorsIOCapAndCollectionFailures(t *testing.T) {
	oldRead, oldRemove := readLaneSpool, removeRuntimePath
	defer func() { readLaneSpool, removeRuntimePath = oldRead, oldRemove }()
	dir := t.TempDir()
	name := writeSpool(t, dir, 1, "invalid")
	ls := &laneSpool{dir: dir, lane: Lane{Name: "p1", Cap: 0}}
	readLaneSpool = func(string) ([]json.RawMessage, int, error) { return nil, 0, os.ErrNotExist }
	if files, _, err := ls.collect(); err != nil || len(files) != 0 {
		t.Fatal(files, err)
	}
	readLaneSpool = oldRead
	removeRuntimePath = func(string) error { return os.ErrPermission }
	if _, _, err := ls.collect(); !errors.Is(err, os.ErrPermission) {
		t.Fatal(err)
	}
	removeRuntimePath = oldRemove
	p := filepath.Join(dir, name)
	ioWrite(t, p, "{\"type\":\"event\"}\n")
	if err := os.Chmod(p, 0); err != nil {
		t.Fatal(err)
	}
	ls.enforceCap(nil)
	if !fileExists(p) {
		t.Fatal("unreadable event silently discarded")
	}
	if err := os.Chmod(p, 0600); err != nil {
		t.Fatal(err)
	}
	removeRuntimePath = func(string) error { return os.ErrPermission }
	ls.enforceCap(nil)
	if !fileExists(p) {
		t.Fatal("failed cleanup lost event")
	}
}

func TestErrorsIOFFmpegSecondEntropyAndCleanup(t *testing.T) {
	oldRandom, oldTree := randomBytes, removeRuntimeTree
	defer func() { randomBytes, removeRuntimeTree = oldRandom, oldTree }()
	dir := t.TempDir()
	archive := filepath.Join(t.TempDir(), "archive")
	writeFfmpegTarGz(t, archive, "#!/bin/sh\necho 'ffmpeg version 7.1-test'\n", "#!/bin/sh\nexit 0\n")
	calls := 0
	randomBytes = func(b []byte) (int, error) {
		calls++
		if calls == 2 {
			return 0, os.ErrPermission
		}
		return oldRandom(b)
	}
	if err := placeFfmpeg(archive, dir, "7.1"); !errors.Is(err, os.ErrPermission) {
		t.Fatal(err)
	}
	randomBytes = oldRandom
	if err := placeFfmpeg(archive, dir, "7.1"); err != nil {
		t.Fatal(err)
	}
	removeRuntimeTree = func(p string) error {
		err := oldTree(p)
		if strings.Contains(p, ".old.") {
			return errors.Join(err, os.ErrPermission)
		}
		return err
	}
	if err := placeFfmpeg(archive, dir, "7.1"); !errors.Is(err, os.ErrPermission) {
		t.Fatal(err)
	}
	if !fileExists(filepath.Join(dir, "7.1", "ffmpeg")) {
		t.Fatal("cleanup failure removed new installed build")
	}
}

func TestErrorsIOSysctlWriteAndStageFailures(t *testing.T) {
	oldFile, oldStage, oldPriv := sysctlPath, stageDir, privEscalate
	defer func() { sysctlPath, stageDir, privEscalate = oldFile, oldStage, oldPriv }()
	dir := t.TempDir()
	sysctlPath = filepath.Join(dir, "sysctl")
	ioWrite(t, sysctlPath, "old")
	run := func(context.Context, string, ...string) error { return nil }
	if err := os.Chmod(sysctlPath, 0400); err != nil {
		t.Fatal(err)
	}
	if err := setSysctl(context.Background(), run, map[string]any{"data": "new"}); !errors.Is(err, os.ErrPermission) {
		t.Fatal(err)
	}
	if err := os.Chmod(sysctlPath, 0600); err != nil {
		t.Fatal(err)
	}
	sysctlPath = filepath.Join(dir, "new")
	stageDir = filepath.Join(dir, "block")
	ioWrite(t, stageDir, "file")
	privEscalate = true
	if err := setSysctl(context.Background(), run, map[string]any{"data": "new"}); err == nil {
		t.Fatal("staging failure ignored")
	}
}

func TestErrorsIORecordingParseWorkerAndCaptureClose(t *testing.T) {
	a := &Agent{ReplicaDir: t.TempDir(), Logf: t.Logf}
	if err := os.MkdirAll(streamsDir(a.ReplicaDir), 0700); err != nil {
		t.Fatal(err)
	}
	ioWrite(t, filepath.Join(streamsDir(a.ReplicaDir), "invalid.json"), "{}")
	if got := a.streamRecordings("invalid"); got != nil {
		t.Fatal(got)
	}
	rg := newSchedRig(t, &liveFanout{id: "42", running: true, hasData: true, liveBody: []byte("captured")})
	recWriteArchiveStream(t, rg, 3)
	recKeepArchiveAlive(t, rg)
	pol, ok := rg.a.adminPolicy()
	if !ok {
		t.Fatal("policy")
	}
	ioWrite(t, filepath.Join(pol.archivePath, "42"), "block")
	logged := make(chan string, 1)
	rg.a.Logf = func(format string, args ...any) {
		if strings.Contains(format, "cluster: %s") {
			logged <- fmt.Sprintf(format, args...)
		}
	}
	if err := rg.a.reconcileArchiveWorkers(context.Background()); err != nil {
		t.Fatal(err)
	}
	select {
	case message := <-logged:
		if !strings.Contains(message, "archive stream 42") {
			t.Fatal(message)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("archive worker failure not logged")
	}
	_, workers := rg.a.recSets()
	archiveWaitFor(t, func() bool { return !workers.has(42) }, time.Second)
	oldClose := closeRecordingFile
	defer func() { closeRecordingFile = oldClose }()
	closeRecordingFile = func(f *os.File) error { err := oldClose(f); return errors.Join(err, os.ErrPermission) }
	logs := ""
	rg.a.Logf = func(format string, args ...any) { logs += fmt.Sprintf(format, args...) }
	now := time.Now().Unix()
	rg.a.runRecording(context.Background(), recording{ID: 99, StreamID: 42, Start: now - 1, End: now + 5})
	if status, ok := rg.a.localRecordingStatus(99); !ok || status != 3 || !strings.Contains(logs, "close recording capture") {
		t.Fatal(status, ok, logs)
	}
}

func TestErrorsIOReplicaSyncDirectoryAndCleanup(t *testing.T) {
	m, a := newReplicaMain(t)
	dir := filepath.Join(a.ReplicaDir, "blocklist.d")
	ioWrite(t, dir, "not a directory")
	if _, err := a.syncReplica(context.Background()); err == nil {
		t.Fatal("delta directory failure ignored")
	}
	if err := os.Remove(dir); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0300); err != nil {
		t.Fatal(err)
	}
	if _, err := a.syncReplica(context.Background()); !errors.Is(err, os.ErrPermission) {
		t.Fatal("unreadable delta directory", err)
	}
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	// An unchanged section still has to remove obsolete delta files safely.
	etag := etagOf("fixture")
	section := m.section(t, m.uuid, 1, etag)["section"].(map[string]any)
	if err := a.storeSection(a.ReplicaDir, dir, etag, section["sealed"].(string), 1); err != nil {
		t.Fatal(err)
	}
	st := ReplicaState{BlocklistEtag: etag, BlocklistSeq: 1, FullAt: time.Now().Unix()}
	if err := a.saveReplicaState(a.ReplicaDir, st); err != nil {
		t.Fatal(err)
	}
	ioWrite(t, filepath.Join(dir, "obsolete"), "data")
	oldRemove := removeRuntimePath
	defer func() { removeRuntimePath = oldRemove }()
	removeRuntimePath = func(p string) error {
		if filepath.Dir(p) == dir {
			return os.ErrPermission
		}
		return oldRemove(p)
	}
	m.fakeMain.answer = func(w http.ResponseWriter, r *http.Request, ctx, nonce []byte) {
		m.box(w, ctx, map[string]any{"blocklist": map[string]any{"seq": 1, "etag": etag, "unchanged": true}})
	}
	if _, err := a.syncReplica(context.Background()); !errors.Is(err, os.ErrPermission) {
		t.Fatal(err)
	}
}

func TestErrorsIOArchiveWorkerChecksSourceBeforeCancel(t *testing.T) {
	rg := newSchedRig(t, &liveFanout{id: "42", running: true, hasData: true})
	recWriteArchiveStream(t, rg, 3)
	recKeepArchiveAlive(t, rg)
	pol, ok := rg.a.adminPolicy()
	if !ok {
		t.Fatal("policy")
	}
	ioWrite(t, filepath.Join(pol.streamsPath, "42_0.ts"), "captured")
	ioWrite(t, filepath.Join(pol.streamsPath, "42_1.ts"), "next")
	oldSync := syncArchiveFile
	syncArchiveFile = func(*os.File) error { return os.ErrPermission }
	defer func() { syncArchiveFile = oldSync }()
	logged := make(chan string, 1)
	rg.a.Logf = func(format string, args ...any) { logged <- fmt.Sprintf(format, args...) }
	started := make(chan struct{})
	calls := 0
	original, _ := fanoutClients.Load(rg.a.FanoutCtl)
	fanoutClients.Store(rg.a.FanoutCtl, ioHTTP(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.Write([]byte("{\"running\":true,\"has_data\":true}"))
		if calls == 3 {
			close(started)
		}
	})))
	defer func() {
		if original == nil {
			fanoutClients.Delete(rg.a.FanoutCtl)
		} else {
			fanoutClients.Store(rg.a.FanoutCtl, original)
		}
	}()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := rg.a.reconcileArchiveWorkers(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("archive worker did not inspect source")
	}
	cancel()
	_, workers := rg.a.recSets()
	archiveWaitFor(t, func() bool { return !workers.has(42) }, time.Second)
	select {
	case message := <-logged:
		if !strings.Contains(message, "sync archive minute") {
			t.Fatal(message)
		}
	case <-time.After(time.Second):
		t.Fatal("shutdown discarded sync failure because context was canceled")
	}
}

func TestErrorsIOBanFlushCommandReportsFailure(t *testing.T) {
	oldExec, oldHave, oldPriv := banExec, banHaveIpset, privEscalate
	defer func() { banExec, banHaveIpset, privEscalate = oldExec, oldHave, oldPriv }()
	first, second := errors.New("IPv4 flush failed"), errors.New("IPv6 flush failed")
	banHaveIpset = func() bool { return true }
	privEscalate = false
	banExec = func(_ context.Context, _ string, _ string, args ...string) ([]byte, error) {
		if args[1] == banSet4 {
			return nil, first
		}
		return nil, second
	}
	a := &Agent{Logf: t.Logf}
	if err := a.flushBans(context.Background()); !errors.Is(err, first) || !errors.Is(err, second) {
		t.Fatal(err)
	}
	if ok, result := a.execNodeRootCmd(context.Background(), &Command{Action: "flush"}); ok || !strings.Contains(string(result), "IPv4 flush failed") || !strings.Contains(string(result), "IPv6 flush failed") {
		t.Fatal("failed kernel action acknowledged success", ok, string(result))
	}
}
