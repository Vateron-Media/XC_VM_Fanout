package clusteragent

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestErrorsIOLogClaimsPreserveInputs(t *testing.T) {
	for _, kind := range []string{"client", "activity"} {
		for _, mode := range []string{"claim-stat", "source-stat", "rename"} {
			t.Run(kind+"/"+mode, func(t *testing.T) {
				a := newDrainAgent(t)
				file := "client_request.log"
				drain := a.drainLinesLogs
				if kind == "activity" {
					file = "activity"
					drain = a.drainActivity
				}
				path := filepath.Join(a.logsTmpDir(), file)
				switch mode {
				case "claim-stat":
					if err := os.Chmod(a.logsTmpDir(), 0000); err != nil {
						t.Fatal(err)
					}
					defer os.Chmod(a.logsTmpDir(), 0700)
				case "source-stat":
					protected := t.TempDir()
					hidden := filepath.Join(protected, "data")
					ioWrite(t, hidden, "log")
					if err := os.Symlink(hidden, path); err != nil {
						t.Fatal(err)
					}
					if err := os.Chmod(protected, 0000); err != nil {
						t.Fatal(err)
					}
					defer os.Chmod(protected, 0700)
				case "rename":
					ioWrite(t, path, "log")
					old := claimLogFile
					claimLogFile = func(string, string) error { return os.ErrPermission }
					defer func() { claimLogFile = old }()
				}
				if err := drain(); !errors.Is(err, os.ErrPermission) {
					t.Fatal("claim fault reported success", err)
				}
				if mode == "rename" && !fileExists(path) {
					t.Fatal("failed claim removed input")
				}
			})
		}
	}
}

func TestErrorsIOArchivePlaylistReadFailsPromptly(t *testing.T) {
	for _, mode := range []string{"initial", "refresh"} {
		t.Run(mode, func(t *testing.T) {
			streams, archive := t.TempDir(), t.TempDir()
			playlist := filepath.Join(streams, "0_.m3u8")
			ioWrite(t, playlist, "#EXTM3U")
			job := &archiveJob{streamsDir: streams, archiveDir: archive, now: time.Now}
			if mode == "initial" {
				if err := os.Chmod(playlist, 0000); err != nil {
					t.Fatal(err)
				}
			} else {
				job.running = func() bool {
					if err := os.Chmod(playlist, 0000); err != nil {
						t.Fatal(err)
					}
					return true
				}
			}
			defer os.Chmod(playlist, 0600)
			if err := job.run(context.Background()); !errors.Is(err, os.ErrPermission) {
				t.Fatal("playlist read failure hidden", err)
			}
			entries, err := os.ReadDir(archive)
			if err != nil || len(entries) != 0 {
				t.Fatal("unreadable source created recording", entries, err)
			}
		})
	}
}
