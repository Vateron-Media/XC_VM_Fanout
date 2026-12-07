package clusteragent

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestErrorsIOUnreadableMetadataNeverReplacesBinary(t *testing.T) {
	for _, mode := range []string{"trial", "previous", "target", "ffmpeg"} {
		t.Run(mode, func(t *testing.T) {
			dir, protected := t.TempDir(), t.TempDir()
			staged := filepath.Join(dir, "new")
			ioWrite(t, staged, "new")
			hidden := filepath.Join(protected, "agent")
			ioWrite(t, hidden, "proven")
			target := filepath.Join(dir, "agent")
			switch mode {
			case "trial":
				target = hidden
			case "previous":
				ioWrite(t, target+".trial", "pending")
				if err := os.Symlink(hidden, target+".prev"); err != nil {
					t.Fatal(err)
				}
			case "target":
				if err := os.Symlink(hidden, target); err != nil {
					t.Fatal(err)
				}
			case "ffmpeg":
				if err := os.Symlink(hidden, filepath.Join(dir, "7.1")); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.Chmod(protected, 0000); err != nil {
				t.Fatal(err)
			}
			defer os.Chmod(protected, 0700)
			if mode == "ffmpeg" {
				archive := filepath.Join(t.TempDir(), "archive")
				writeFfmpegTarGz(t, archive, "#!/bin/sh\necho 'ffmpeg version 7.1-test'\n", "#!/bin/sh\nexit 0\n")
				if err := placeFfmpeg(archive, dir, "7.1"); !errors.Is(err, os.ErrPermission) {
					t.Fatal(err)
				}
			} else if err := installAgentBinary(target, staged, false); !errors.Is(err, os.ErrPermission) {
				t.Fatal(err)
			}
			if fileExists(hidden) {
				t.Fatal("unreadable file reported readable")
			}
			if err := os.Chmod(protected, 0700); err != nil {
				t.Fatal(err)
			}
			if b, err := os.ReadFile(hidden); err != nil || string(b) != "proven" {
				t.Fatal("metadata failure replaced proven binary", err)
			}
		})
	}
}

func TestErrorsIOCompactionMetadataAndSpace(t *testing.T) {
	oldRead, oldFree := readSpoolDirectory, freeSpace
	defer func() { readSpoolDirectory, freeSpace = oldRead, oldFree }()
	dir := t.TempDir()
	name := writeSpool(t, dir, 1, "{\"type\":\"event\"}")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	ls := &laneSpool{dir: dir, lane: Lane{Name: "p0", Compact: 1}}
	readSpoolDirectory = func(string) ([]os.DirEntry, error) {
		return []os.DirEntry{errorsIODirEntry{entries[0], os.ErrPermission}}, nil
	}
	if _, err := ls.compactTail(nil); !errors.Is(err, os.ErrPermission) {
		t.Fatal(err)
	}
	ls.enforceCap(nil)
	readSpoolDirectory = func(string) ([]os.DirEntry, error) {
		return []os.DirEntry{errorsIODirEntry{entries[0], os.ErrNotExist}}, nil
	}
	if _, err := ls.compactTail(nil); err != nil {
		t.Fatal("vanished spool metadata", err)
	}
	readSpoolDirectory = oldRead
	freeSpace = func(string) (int64, error) { return 0, os.ErrPermission }
	if _, err := ls.compactTail(nil); !errors.Is(err, os.ErrPermission) || !fileExists(filepath.Join(dir, name)) {
		t.Fatal("free-space failure removed original data", err)
	}
	if ls.retryAt.IsZero() {
		t.Fatal("missing compaction retry")
	}
}
