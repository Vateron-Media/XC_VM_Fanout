package clusteragent

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

type ioBadEntry struct{ os.DirEntry }

func (e ioBadEntry) Info() (os.FileInfo, error) { return nil, os.ErrNotExist }

func TestCoverageIODirectoryEntryDisappears(t *testing.T) {
	dir := t.TempDir()
	ioWrite(t, filepath.Join(dir, "entry"), "payload")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	oldArchive, oldTmp := archiveReadDir, tmpReadDir
	t.Cleanup(func() { archiveReadDir, tmpReadDir = oldArchive, oldTmp })
	bad := []os.DirEntry{ioBadEntry{entries[0]}}
	archiveReadDir = func(string) ([]os.DirEntry, error) { return bad, nil }
	if err := pruneArchive(dir, 0); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(filepath.Join(dir, "entry")); err != nil || string(b) != "payload" {
		t.Fatal("disappeared stat destroyed entry", err)
	}
	a := &Agent{TmpRoot: dir, ReplicaDir: t.TempDir(), PlaylistDir: dir}
	tmpReadDir = func(string) ([]os.DirEntry, error) { return bad, nil }
	if err := a.sweepTmp(); err != nil {
		t.Fatal(err)
	}
	a.prunePlaylists(time.Now()) // missing setting leaves playlist alone
	ioWrite(t, filepath.Join(a.ReplicaDir, "settings.json"), `{"data":{"cache_playlists":0}}`)
	a.prunePlaylists(time.Now()) // disappearing playlist metadata is skipped
	tmpReadDir = os.ReadDir
	a.PlaylistDir = filepath.Join(dir, "absent")
	a.prunePlaylists(time.Now())
	a.PlaylistDir = dir
	if err := os.Mkdir(filepath.Join(dir, "subdir"), 0700); err != nil {
		t.Fatal(err)
	}
	a.prunePlaylists(time.Now())
}

func TestCoverageIOProcessStatMalformed(t *testing.T) {
	old := procStatRead
	t.Cleanup(func() { procStatRead = old })
	for _, body := range []string{"broken", "1 (comm)", "1 (comm) R 1", "1 (comm) R " + strings.Repeat("0 ", 18) + "invalid"} {
		procStatRead = func(string) ([]byte, error) { return []byte(body), nil }
		if _, _, ok := procStat(os.Getpid()); ok {
			t.Fatalf("accepted %q", body)
		}
	}
	path := filepath.Join(t.TempDir(), "lock")
	ioWrite(t, path, strconv.Itoa(os.Getpid())+" 123")
	procStatRead = func(string) ([]byte, error) { return nil, os.ErrPermission }
	if !cronLockHeld(path) {
		t.Fatal("unreadable stat must trust live pid")
	}
	release, ok := acquireCronLock(filepath.Join(filepath.Dir(path), "other"))
	if !ok {
		t.Fatal("unreadable stat blocked acquisition")
	}
	release()
	procStatRead = func(string) ([]byte, error) { return []byte("1 (comm) Z " + strings.Repeat("0 ", 18) + "123"), nil }
	if cronLockHeld(path) {
		t.Fatal("zombie held lock")
	}
}

func TestCoverageIONodeRootFailures(t *testing.T) {
	oldFstab, oldSysctl, oldStage, oldOutput, oldPriv := fstabPath, sysctlPath, stageDir, nodeRootOutput, privEscalate
	t.Cleanup(func() {
		fstabPath, sysctlPath, stageDir, nodeRootOutput, privEscalate = oldFstab, oldSysctl, oldStage, oldOutput, oldPriv
	})
	ctx := context.Background()
	dir := t.TempDir()
	want := fmt.Errorf("failed command")
	fail := func(context.Context, string, ...string) error { return want }
	okRun := func(context.Context, string, ...string) error { return nil }
	if err := nodeRootRun(ctx, "sh", "-c", "exit 0"); err != nil {
		t.Fatal(err)
	}
	if out, err := nodeRootOutput(ctx, "sh", "-c", "printf output"); err != nil || string(out) != "output" {
		t.Fatal(string(out), err)
	}
	for _, action := range []string{"reboot", "stop_services", "restart_services", "unknown"} {
		if err := execNodeRoot(ctx, fail, dir, action, nil); err == nil {
			t.Fatal(action)
		}
	}
	if err := execNodeRoot(ctx, okRun, dir, "set_governor", nil); err != nil {
		t.Fatal(err)
	}
	if err := execNodeRoot(ctx, okRun, dir, "set_port", nil); err != nil {
		t.Fatal(err)
	}
	fstabPath = filepath.Join(dir, "fstab")
	if err := setRamdisk(ctx, okRun, dir, true); err == nil {
		t.Fatal("missing fstab accepted")
	}
	ioWrite(t, fstabPath, "fstab")
	if err := os.Chmod(fstabPath, 0400); err != nil {
		t.Fatal(err)
	}
	if err := setRamdisk(ctx, okRun, dir, true); err == nil {
		t.Fatal("readonly fstab accepted")
	}
	if err := os.Chmod(fstabPath, 0600); err != nil {
		t.Fatal(err)
	}
	for _, enable := range []bool{false, true} {
		if err := setRamdisk(ctx, fail, dir, enable); err != want {
			t.Fatal(err)
		}
	}
	if err := setSysctl(ctx, okRun, nil); err != nil {
		t.Fatal(err)
	}
	sysctlPath = dir
	if err := setSysctl(ctx, okRun, map[string]any{"data": "setting"}); err == nil {
		t.Fatal("sysctl write failure ignored")
	}
	stageDir = filepath.Join(dir, "stage")
	ioWrite(t, stageDir, "")
	privEscalate = true
	if err := setSysctl(ctx, okRun, map[string]any{"data": "setting"}); err == nil {
		t.Fatal("stage failure ignored")
	}
	if err := reloadNginxRtmp(ctx, okRun, dir); err == nil {
		t.Fatal("missing nginx accepted")
	}
	privEscalate = false
	nodeRootOutput = func(_ context.Context, _ string, args ...string) ([]byte, error) {
		if args[0] == "-g" {
			return []byte("performance"), nil
		}
		return []byte("malformed"), nil
	}
	if err := setGovernor(ctx, fail, map[string]any{"data": "performance"}); err != want {
		t.Fatal(err)
	}
	if curGovernor("bad") != "" {
		t.Fatal("malformed governor")
	}
	if toPorts(123) != nil || argInt(4) != 4 || argInt(false) != 0 {
		t.Fatal("port argument conversions")
	}
	for _, typ := range []int{0, 2} {
		if err := setPort(ctx, okRun, dir, map[string]any{"type": typ}); err != nil {
			t.Fatal(err)
		}
		if err := setPort(ctx, okRun, dir, map[string]any{"type": typ, "ports": []any{float64(8080)}}); err == nil {
			t.Fatal("missing ports directory accepted")
		}
	}
	if err := os.MkdirAll(filepath.Join(dir, "bin/nginx/conf/ports"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := setPort(ctx, okRun, dir, map[string]any{"type": 0, "ports": []any{float64(8080)}}); err == nil {
		t.Fatal("missing live config directory accepted")
	}
	if err := os.MkdirAll(filepath.Join(dir, "bin/nginx_rtmp/conf"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := setPort(ctx, fail, dir, map[string]any{"type": 2, "ports": []any{float64(1935)}, "reload": true}); err != want {
		t.Fatal(err)
	}
	oldRun := nodeRootRun
	t.Cleanup(func() { nodeRootRun = oldRun })
	nodeRootRun = fail
	a := &Agent{Logf: t.Logf, NodeHome: dir}
	if ok, b := a.execNodeRootCmd(ctx, &Command{Action: "reload_nginx"}); ok || len(b) == 0 {
		t.Fatal(ok, string(b))
	}
	oldBan := banHaveIpset
	banHaveIpset = func() bool { return false }
	defer func() { banHaveIpset = oldBan }()
	if ok, _ := a.execNodeRootCmd(ctx, &Command{Action: "flush"}); !ok {
		t.Fatal("flush failed")
	}
}

func TestCoverageIOFfmpegBuildEdges(t *testing.T) {
	dir := t.TempDir()
	big := strings.Repeat("9", 30)
	for _, label := range []string{big + ".1", "1." + big} {
		if got := resolveFfmpegBuild(dir, label, "ffmpeg", true); got != "" {
			t.Fatal(got)
		}
	}
	if got := resolveFfmpegBuild(filepath.Join(dir, "absent"), "1.1", "ffmpeg", true); got != "" {
		t.Fatal(got)
	}
	for _, label := range []string{big + ".1", "1." + big, "1.1-a", "1.1-b", "1.2"} {
		addSelectedBuild(t, dir, label)
	}
	if got := resolveFfmpegBuild(dir, "1.1-c", "ffmpeg", true); got != filepath.Join(dir, "1.1-a", "ffmpeg") {
		t.Fatal(got)
	}
}
