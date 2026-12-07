package clusteragent

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestErrorsIOUnsentLogsSurvive(t *testing.T) {
	a := newDrainAgent(t)
	a.SpoolDir = filepath.Join(t.TempDir(), "blocked")
	ioWrite(t, a.SpoolDir, "file")
	paths := []string{filepath.Join(a.logsTmpDir(), "stream_log.log"), filepath.Join(a.logsTmpDir(), "client_request.log.import")}
	ioWrite(t, paths[0], streamLogLine(1, "start", "source", "1"))
	ioWrite(t, paths[1], b64line(map[string]any{"action": "play"}))
	if err := a.drainStreamLogs(); err == nil {
		t.Fatal("failed stream spool reported success")
	}
	if err := a.drainLinesLogs(); err == nil {
		t.Fatal("failed client spool reported success")
	}
	for _, p := range paths {
		if !fileExists(p) {
			t.Fatal("unsent log removed", p)
		}
	}
	a.node.streams = t.TempDir()
	streamError := filepath.Join(a.node.streams, "1.errors")
	ioWrite(t, streamError, "decoder failed")
	ioWrite(t, filepath.Join(a.ReplicaDir, "settings.json"), "{\"data\":{\"stream_logs_save\":1}}")
	if err := a.drainErrors(); err == nil || !fileExists(streamError) {
		t.Fatal("unsent stream errors lost", err)
	}
}

func TestErrorsIOActivityAndErrorCleanup(t *testing.T) {
	a := newDrainAgent(t)
	p := filepath.Join(a.logsTmpDir(), "activity.import")
	ioWrite(t, p, b64line(validActivity()))
	if err := os.Mkdir(p+".rest", 0700); err != nil {
		t.Fatal(err)
	}
	oldSpool, oldRemove := activitySpool, removeRuntimePath
	defer func() { activitySpool, removeRuntimePath = oldSpool, oldRemove }()
	var logs string
	a.Logf = func(format string, args ...any) { logs += fmt.Sprintf(format, args...) }
	activitySpool = func(*Agent, []map[string]any) error { return os.ErrPermission }
	if a.drainActivityFile(p) || !fileExists(p) || !strings.Contains(logs, "write refused activity suffix") {
		t.Fatal(logs)
	}
	activitySpool = func(*Agent, []map[string]any) error { return nil }
	removeRuntimePath = func(string) error { return os.ErrPermission }
	if a.drainActivityFile(p) || !strings.Contains(logs, "remove imported activity log") {
		t.Fatal(logs)
	}
	removeRuntimePath = oldRemove
	a.node.streams = filepath.Join(t.TempDir(), "file")
	ioWrite(t, a.node.streams, "file")
	if err := a.drainErrors(); err == nil {
		t.Fatal("invalid stream error directory ignored")
	}
	a.node.streams = t.TempDir()
	p = filepath.Join(a.node.streams, "1.errors")
	ioWrite(t, p, "decoder failed")
	if err := os.Chmod(p, 0); err != nil {
		t.Fatal(err)
	}
	if err := a.drainErrors(); !errors.Is(err, os.ErrPermission) {
		t.Fatal(err)
	}
	if err := os.Chmod(p, 0600); err != nil {
		t.Fatal(err)
	}
	removeRuntimePath = func(path string) error {
		if path == p {
			return os.ErrPermission
		}
		return oldRemove(path)
	}
	if err := a.drainErrors(); !errors.Is(err, os.ErrPermission) {
		t.Fatal(err)
	}
	removeRuntimePath = oldRemove
	if err := os.Remove(p); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(t.TempDir(), "gone"), p); err != nil {
		t.Fatal(err)
	}
	if err := a.drainErrors(); err != nil {
		t.Fatal("vanished error log", err)
	}
	if logInt("overflow") != 0 || leadingInt(strings.Repeat("9", 30)) != 0 {
		t.Fatal("invalid integer accepted")
	}
}

func TestErrorsIOTemporaryDirectoryFailures(t *testing.T) {
	old := tmpReadDir
	defer func() { tmpReadDir = old }()
	a := &Agent{TmpRoot: t.TempDir(), ReplicaDir: t.TempDir(), PlaylistDir: t.TempDir()}
	tmpReadDir = func(string) ([]os.DirEntry, error) { return nil, os.ErrPermission }
	if err := a.sweepTmp(); !errors.Is(err, os.ErrPermission) {
		t.Fatal(err)
	}
	ioWrite(t, filepath.Join(a.ReplicaDir, "settings.json"), "{\"data\":{\"cache_playlists\":0}}")
	logs := ""
	a.Logf = func(format string, args ...any) { logs += fmt.Sprintf(format, args...) }
	a.prunePlaylists(time.Now())
	if !strings.Contains(logs, "list playlist cache") {
		t.Fatal(logs)
	}
	dir := t.TempDir()
	ioWrite(t, filepath.Join(dir, "entry"), "data")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	tmpReadDir = func(string) ([]os.DirEntry, error) {
		return []os.DirEntry{errorsIODirEntry{entries[0], os.ErrPermission}}, nil
	}
	if err := a.sweepTmp(); !errors.Is(err, os.ErrPermission) {
		t.Fatal(err)
	}
	a.prunePlaylists(time.Now())
	if !strings.Contains(logs, "stat playlist cache entry") {
		t.Fatal(logs)
	}
}

func TestErrorsIOArchiveAndCompactionFailures(t *testing.T) {
	dir := t.TempDir()
	playlist := filepath.Join(dir, "playlist")
	ioWrite(t, playlist, "_999999999999999999999999999.ts")
	if seg, err := lastPlaylistSeg(playlist); seg != -1 || err == nil {
		t.Fatal("overflow segment accepted")
	}
	p := filepath.Join(dir, "source")
	ioWrite(t, p, "data")
	if err := os.Chmod(p, 0); err != nil {
		t.Fatal(err)
	}
	if err := (&archiveJob{}).appendSegment(p, newMinuteWriter(dir, time.Now)); !errors.Is(err, os.ErrPermission) {
		t.Fatal(err)
	}
	parent := t.TempDir()
	ls := &laneSpool{dir: filepath.Join(parent, "lane")}
	if err := os.Mkdir(ls.dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(parent, 0500); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(parent, 0700)
	if _, _, err := ls.stage([]string{"unused"}); !errors.Is(err, os.ErrPermission) {
		t.Fatal(err)
	}
	if err := os.Chmod(parent, 0700); err != nil {
		t.Fatal(err)
	}
	name := writeSpool(t, ls.dir, 1, "{\"type\":\"stream.state\",\"d\":{\"stream_id\":1}}")
	oldRandom, oldTree := randomBytes, removeRuntimeTree
	defer func() { randomBytes, removeRuntimeTree = oldRandom, oldTree }()
	randomBytes = func([]byte) (int, error) { return 0, os.ErrPermission }
	if _, _, err := ls.stage([]string{name}); !errors.Is(err, os.ErrPermission) {
		t.Fatal(err)
	}
	randomBytes = oldRandom
	if err := os.Chmod(p, 0600); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(p)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	cw := &chunkWriter{f: f, w: bufio.NewWriterSize(f, 16)}
	if err := cw.write([]byte(strings.Repeat("x", 16))); err == nil {
		t.Fatal("newline flush failed silently")
	}
	removeRuntimeTree = func(string) error { return os.ErrPermission }
	if err := ls.rollForward(&compactManifest{}); !errors.Is(err, os.ErrPermission) {
		t.Fatal(err)
	}
}

func TestErrorsIOArtefactInstallationLogs(t *testing.T) {
	for _, mode := range []string{"directory", "installed", "sync"} {
		t.Run(mode, func(t *testing.T) {
			m, a, _, _ := newArtefactAgent(t)
			h := extraHeldArtefact(t, m, a)
			oldChmod, oldSync := chmodRuntimePath, syncDir
			defer func() { chmodRuntimePath, syncDir = oldChmod, oldSync }()
			logs := ""
			a.Logf = func(format string, args ...any) { logs += fmt.Sprintf(format, args...) }
			chmodRuntimePath = func(path string, perm os.FileMode) error {
				if (mode == "directory" && path == a.ArtefactDir) || (mode == "installed" && filepath.Base(path) == h.CmdID) {
					return os.ErrPermission
				}
				return oldChmod(path, perm)
			}
			if mode == "sync" {
				syncDir = func(string) error { return os.ErrPermission }
			}
			if ok, _ := a.download(context.Background(), h); ok || !strings.Contains(logs, "permission denied") {
				t.Fatal("install fault hidden", ok, logs)
			}
		})
	}
}

func TestErrorsIOReplicaMalformedStateAndCleanup(t *testing.T) {
	dir := t.TempDir()
	ioWrite(t, filepath.Join(dir, "state.json"), "{")
	if got := LoadReplicaState(dir); got.BlocklistSeq != 0 {
		t.Fatal(got)
	}
	if changed, err := dropDeltas(filepath.Join(dir, "absent")); changed || err != nil {
		t.Fatal(changed, err)
	}
	block := filepath.Join(dir, "file")
	ioWrite(t, block, "data")
	if _, err := dropDeltas(block); err == nil {
		t.Fatal("invalid delta directory accepted")
	}
	if err := os.Rename(block, filepath.Join(dir, "blocklist.d")); err != nil {
		t.Fatal(err)
	}
	if got := ReplicaDeltas(dir); len(got) != 0 {
		t.Fatal(got)
	}
	m, a := newReplicaMain(t)
	etag := etagOf("section")
	section := m.section(t, m.uuid, 1, etag)["section"].(map[string]any)
	if err := a.storeSection(a.ReplicaDir, filepath.Join(a.ReplicaDir, "blocklist.d"), etag, section["sealed"].(string), 1); err != nil {
		t.Fatal(err)
	}
	old := marshalReplicaJSON
	defer func() { marshalReplicaJSON = old }()
	for _, failAt := range []int{1, 2} {
		calls := 0
		marshalReplicaJSON = func(v any) ([]byte, error) {
			calls++
			if calls == failAt {
				return nil, os.ErrPermission
			}
			return json.Marshal(v)
		}
		if err := a.materialise(a.ReplicaDir, ReplicaState{BlocklistEtag: etag}); !errors.Is(err, os.ErrPermission) {
			t.Fatal(err)
		}
	}
	marshalReplicaJSON = old
	deltaDir := filepath.Join(a.ReplicaDir, "blocklist.d")
	if err := os.Mkdir(deltaDir, 0700); err != nil {
		t.Fatal(err)
	}
	ioWrite(t, filepath.Join(deltaDir, "held"), "data")
	oldRemove := removeRuntimePath
	defer func() { removeRuntimePath = oldRemove }()
	removeRuntimePath = func(string) error { return os.ErrPermission }
	if _, err := dropDeltas(deltaDir); !errors.Is(err, os.ErrPermission) {
		t.Fatal(err)
	}
}

func TestErrorsIOSelfHealRestartAndPreviousMode(t *testing.T) {
	oldStop, oldChmod := stopInstalledFanout, chmodRuntimePath
	defer func() { stopInstalledFanout, chmodRuntimePath = oldStop, oldChmod }()
	// Only a missing process (pkill exit 1) is an expected restart outcome.
	exitOne := exec.Command("sh", "-c", "exit 1").Run()
	stopInstalledFanout = func() error { return exitOne }
	dir := t.TempDir()
	staged := filepath.Join(dir, "staged")
	ioWrite(t, staged, "binary")
	if err := installFanout(dir, staged); err != nil {
		t.Fatal(err)
	}
	stopInstalledFanout = func() error { return os.ErrPermission }
	ioWrite(t, staged, "binary")
	if err := installFanout(dir, staged); !errors.Is(err, os.ErrPermission) {
		t.Fatal(err)
	}
	target := filepath.Join(dir, "agent")
	ioWrite(t, target, "old")
	ioWrite(t, staged, "new")
	chmodRuntimePath = func(string, os.FileMode) error { return os.ErrPermission }
	if err := installAgentBinary(target, staged, false); !errors.Is(err, os.ErrPermission) {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(target); err != nil || string(b) != "old" {
		t.Fatal("unproven binary replaced agent", err)
	}
}

func TestErrorsIOSelfHealRestartCommandNoProcess(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "pkill"), []byte("#!/bin/sh\nexit 1\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir)
	err := stopInstalledFanout()
	var exited *exec.ExitError
	if !errors.As(err, &exited) || exited.ExitCode() != 1 {
		t.Fatal(err)
	}
}
