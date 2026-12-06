// SPDX-License-Identifier: AGPL-3.0-or-later
// XC_VM_Fanout — https://github.com/Vateron-Media/XC_VM_Fanout
// See LICENSE and LICENSE-ADDITIONAL-TERMS.md

package supervisor

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func TestLaunchClearsOldSegments(t *testing.T) {
	for _, reason := range []string{"exit", "ffmpeg_error", "source_switch", "spec_change", "auto_restart"} {
		t.Run(reason, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "streams[1]")
			if err := os.Mkdir(dir, 0o755); err != nil {
				t.Fatal(err)
			}
			h := newHarness(t)
			h.setData(true)
			h.sup.healthTick = 5 * time.Millisecond
			fixed := time.Date(2026, 9, 10, 4, 29, 15, 0, time.UTC)
			var clock atomic.Int64
			clock.Store(fixed.UnixNano())
			h.sup.now = func() time.Time { return time.Unix(0, clock.Load()).UTC() }
			vit := &vitalsStub{}
			vit.set(Vitals{LastData: fixed})
			h.sup.WithVitals(vit.get)

			spec := baseSpec(dir)
			spec.Sources = append(spec.Sources, Source{Label: "backup", Cmd: "ffmpeg -i backup"})
			if reason == "ffmpeg_error" {
				spec.Health.StallSec = 1
			}
			if reason == "auto_restart" {
				spec.Health.AutoRestart = &AutoRestart{Days: []string{"Thursday"}, At: "04:30"}
			}
			old := []string{"5_14133.ts", "5_14156.ts"}
			keep := []string{"6_14133.ts", "50_14133.ts", "15_14133.ts", "5_.m3u8", "5_.key", "5_.iv", "5.errors", "5_14133.ts.enc"}
			writeOld := func() {
				t.Helper()
				for _, name := range old {
					if err := os.WriteFile(filepath.Join(dir, name), []byte("old segment"), 0o644); err != nil {
						t.Fatal(err)
					}
				}
			}
			writeOld()
			for _, name := range keep {
				if err := os.WriteFile(filepath.Join(dir, name), []byte("keep"), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.Mkdir(filepath.Join(dir, "5_directory.ts"), 0o755); err != nil {
				t.Fatal(err)
			}
			keep = append(keep, "5_directory.ts")

			launch := h.sup.launch
			h.sup.launch = func(ctx context.Context, cmd, stderr string) (Process, error) {
				for _, name := range old {
					if _, err := os.Stat(filepath.Join(dir, name)); !errors.Is(err, os.ErrNotExist) {
						t.Errorf("old segment %s still exists when launching encoder: %v", name, err)
					}
				}
				if err := os.WriteFile(filepath.Join(dir, "5_0.ts"), []byte("new segment"), 0o644); err != nil {
					return nil, err
				}
				return launch(ctx, cmd, stderr)
			}
			if err := h.sup.Supervise("5", spec); err != nil {
				t.Fatal(err)
			}
			first := h.nextProcess(t)
			waitFor(t, "first start", func() bool { return h.sup.State("5").Confirmed })
			writeOld()

			switch reason {
			case "exit":
				first.exit <- errors.New("ffmpeg died")
			case "ffmpeg_error":
				clock.Store(fixed.Add(2 * time.Second).UnixNano())
			case "source_switch":
				if err := h.sup.ForceSource("5", 1); err != nil {
					t.Fatal(err)
				}
			case "spec_change":
				spec.Sources = spec.Sources[1:]
				if err := h.sup.Supervise("5", spec); err != nil {
					t.Fatal(err)
				}
			case "auto_restart":
				clock.Store(fixed.Add(time.Minute).UnixNano())
			}
			second := h.nextProcess(t)
			waitFor(t, "replacement start", func() bool {
				st := h.sup.State("5")
				return st.Confirmed && st.PID == second.Pid()
			})
			for _, name := range append(keep, "5_0.ts") {
				if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
					t.Errorf("file %s should survive: %v", name, err)
				}
			}
		})
	}
}
