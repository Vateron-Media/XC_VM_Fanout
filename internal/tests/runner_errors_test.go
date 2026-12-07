package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"log"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestRunnerEncodingErrors(t *testing.T) {
	root := runnerFixture(t)
	runnerChdir(t, root)
	old := runnerMarshal
	t.Cleanup(func() { runnerMarshal = old })
	want := errors.New("overlay encoding failure")
	runnerMarshal = func(any) ([]byte, error) { return nil, want }
	if err := run(nil); !errors.Is(err, want) || !strings.Contains(err.Error(), "encode test overlay") {
		t.Fatal(err)
	}
}

func TestVetConfigurationEncodingErrors(t *testing.T) {
	dir := t.TempDir()
	vet := filepath.Join(dir, "vet")
	cfg := filepath.Join(dir, "vet.cfg")
	mapping := filepath.Join(dir, "overlay.json")
	for path, data := range map[string]string{vet: "#!/bin/sh\nexit 0\n", cfg: `{"GoFiles":["source.go"]}`, mapping: `{"Replace":{}}`} {
		if err := os.WriteFile(path, []byte(data), 0700); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("FANOUT_TEST_OVERLAY", mapping)
	oldMarshal, oldExec := runnerMarshal, toolExec
	t.Cleanup(func() { runnerMarshal = oldMarshal; toolExec = oldExec })
	toolExec = func(string, []string, []string) error { t.Error("tool executed after encoding failure"); return nil }
	for _, failAt := range []int{1, 2} {
		calls := 0
		want := errors.New("configuration encoding failure")
		runnerMarshal = func(value any) ([]byte, error) {
			calls++
			if calls == failAt {
				return nil, want
			}
			return json.Marshal(value)
		}
		if err := runTool([]string{vet, cfg}); !errors.Is(err, want) {
			t.Fatalf("encoding stage%d: %v", failAt, err)
		}
	}
}

func TestRunnerReportsCleanupFailureWithoutLosingExitCode(t *testing.T) {
	root := runnerFixture(t)
	runnerChdir(t, root)
	fakeGo := filepath.Join(root, "go")
	if err := os.WriteFile(fakeGo, []byte("#!/bin/sh\nexit 7\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GO", fakeGo)
	old, writer := runnerRemoveAll, log.Writer()
	t.Cleanup(func() { runnerRemoveAll = old; log.SetOutput(writer) })
	want := errors.New("overlay cleanup unavailable")
	var temp string
	runnerRemoveAll = func(path string) error { temp = path; return want }
	t.Cleanup(func() {
		if temp != "" {
			if err := os.RemoveAll(temp); err != nil {
				t.Error(err)
			}
		}
	})
	var logs bytes.Buffer
	log.SetOutput(&logs)
	err := run(nil)
	if !errors.Is(err, want) || runExitCode(err) != 7 || !strings.Contains(logs.String(), "overlay cleanup unavailable") {
		t.Fatalf("cleanup failure missing: %v %s", err, &logs)
	}
}

func TestRunnerProcessGroupErrorsAreReturned(t *testing.T) {
	for _, forward := range []bool{false, true} {
		t.Run(map[bool]string{false: "cleanup", true: "forward signal"}[forward], func(t *testing.T) {
			root := runnerFixture(t)
			runnerChdir(t, root)
			fakeGo := filepath.Join(root, "go")
			script := "#!/bin/sh\nprintf ready > ready\nsleep 0.1\nexit 0\n"
			if err := os.WriteFile(fakeGo, []byte(script), 0700); err != nil {
				t.Fatal(err)
			}
			t.Setenv("GO", fakeGo)
			old := runnerKill
			t.Cleanup(func() { runnerKill = old })
			want := errors.New("process group signal denied")
			runnerKill = func(pid int, sig syscall.Signal) error {
				if (sig == syscall.SIGTERM) == forward {
					return want
				}
				return syscall.Kill(pid, sig)
			}
			var sent chan error
			if forward {
				sent = make(chan error, 1)
				go func() {
					deadline := time.Now().Add(5 * time.Second)
					for time.Now().Before(deadline) {
						if data, err := os.ReadFile(filepath.Join(root, "ready")); err == nil && string(data) == "ready" {
							sent <- syscall.Kill(os.Getpid(), syscall.SIGTERM)
							return
						}
						time.Sleep(time.Millisecond)
					}
					sent <- errors.New("driver did not start")
				}()
			}
			if err := run(nil); !errors.Is(err, want) {
				t.Fatal(err)
			}
			if sent != nil {
				if err := <-sent; err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
