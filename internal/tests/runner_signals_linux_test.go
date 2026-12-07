//go:build linux

package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// The fake Go command is a real Go process with a real descendant. Like cmd/go,
// it handles SIGINT itself and relies on the test process receiving it too.
func TestRunnerSignalHelper(t *testing.T) {
	mode := os.Getenv("FANOUT_SIGNAL_TEST_MODE")
	if mode == "" {
		return
	}
	root := os.Getenv("FANOUT_SIGNAL_TEST_ROOT")
	write := func(name, value string) {
		if err := os.WriteFile(filepath.Join(root, name), []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
	}
	switch mode {
	case "runner":
		os.Args = []string{"tests", "test", "./..."}
		main()
	case "go":
		signal.Notify(make(chan os.Signal, 1), os.Interrupt)
		write("driver-pid", strconv.Itoa(os.Getpid()))
		write("overlay-path", os.Getenv("FANOUT_TEST_OVERLAY"))
		child := signalHelperCommand(t, "child", root)
		if err := child.Start(); err != nil {
			t.Fatal(err)
		}
		if os.Getenv("FANOUT_SIGNAL_DRIVER_EXIT") == "1" {
			signalWaitFile(t, filepath.Join(root, "heartbeat"))
			os.Exit(0)
		}
		if err := child.Wait(); err != nil {
			os.Exit(1)
		}
		os.Exit(0)
	case "child":
		if os.Getenv("FANOUT_SIGNAL_CHILD_STUBBORN") == "1" {
			signal.Notify(make(chan os.Signal, 2), os.Interrupt, syscall.SIGTERM)
		}
		write("child-pid", strconv.Itoa(os.Getpid()))
		for n := 0; ; n++ {
			write("heartbeat", strconv.Itoa(n))
			time.Sleep(10 * time.Millisecond)
		}
	default:
		t.Fatal("unexpected helper mode")
	}
}

func signalHelperCommand(t *testing.T, mode, root string) *exec.Cmd {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestRunnerSignalHelper$", "-test.paniconexit0=false")
	// os.Args is replaced only in the runner helper; descendants use the saved executable.
	if exe := os.Getenv("FANOUT_SIGNAL_TEST_BINARY"); exe != "" {
		cmd.Path, cmd.Args[0] = exe, exe
	}
	cmd.Env = append(os.Environ(), "FANOUT_SIGNAL_TEST_MODE="+mode, "FANOUT_SIGNAL_TEST_ROOT="+root)
	if cover := flag.Lookup("test.gocoverdir"); cover != nil && cover.Value.String() != "" {
		cmd.Args = append(cmd.Args, "-test.gocoverdir="+cover.Value.String())
		cmd.Env = append(cmd.Env, "GOCOVERDIR="+cover.Value.String())
	}
	return cmd
}

func signalWaitFile(t *testing.T, path string) string {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if data, err := os.ReadFile(path); err == nil && len(data) > 0 {
			return string(data)
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("helper did not create %s", path)
	return ""
}

func signalProcessRunning(pid int) bool {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if errors.Is(err, os.ErrNotExist) {
		return false
	}
	if err != nil {
		return true
	}
	// An orphaned zombie has exited and cannot perform more IO while init reaps it.
	_, state, ok := strings.Cut(string(data), ") ")
	return !ok || len(state) == 0 || state[0] != 'Z'
}

func TestRunnerSignalsStopDescendants(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		sig                  syscall.Signal
		stubborn, driverExit bool
	}{
		{name: "SIGINT", sig: syscall.SIGINT},
		{name: "SIGTERM", sig: syscall.SIGTERM},
		{name: "SIGTERM with resistant descendant", sig: syscall.SIGTERM, stubborn: true},
		{name: "normal driver exit", driverExit: true, stubborn: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := runnerFixture(t)
			fakeGo := filepath.Join(root, "fake-go")
			script := `#!/bin/sh
FANOUT_SIGNAL_TEST_MODE=go exec "$FANOUT_SIGNAL_TEST_BINARY" -test.run=^TestRunnerSignalHelper$ -test.paniconexit0=false
`
			if err := os.WriteFile(fakeGo, []byte(script), 0700); err != nil {
				t.Fatal(err)
			}
			exe, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			cmd := signalHelperCommand(t, "runner", root)
			cmd.Dir = root
			cmd.Env = append(cmd.Env, "GO="+fakeGo, "FANOUT_SIGNAL_TEST_BINARY="+exe, fmt.Sprintf("FANOUT_SIGNAL_CHILD_STUBBORN=%d", boolInt(tc.stubborn)), fmt.Sprintf("FANOUT_SIGNAL_DRIVER_EXIT=%d", boolInt(tc.driverExit)))
			logPath := filepath.Join(root, "helper.log")
			log, err := os.Create(logPath)
			if err != nil {
				t.Fatal(err)
			}
			defer log.Close()
			cmd.Stdout, cmd.Stderr = log, log
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			finished := false
			done := make(chan error, 1)
			go func() { done <- cmd.Wait() }()
			childPID, driverPID := 0, 0
			t.Cleanup(func() {
				if childPID > 0 {
					_ = syscall.Kill(childPID, syscall.SIGKILL)
				}
				if driverPID > 0 {
					_ = syscall.Kill(driverPID, syscall.SIGKILL)
				}
				if !finished {
					_ = cmd.Process.Kill()
					<-done
				}
			})
			childPID, err = strconv.Atoi(signalWaitFile(t, filepath.Join(root, "child-pid")))
			if err != nil {
				t.Fatal(err)
			}
			driverPID, err = strconv.Atoi(signalWaitFile(t, filepath.Join(root, "driver-pid")))
			if err != nil {
				t.Fatal(err)
			}
			overlayPath := signalWaitFile(t, filepath.Join(root, "overlay-path"))
			signalWaitFile(t, filepath.Join(root, "heartbeat"))
			if !tc.driverExit {
				if err := cmd.Process.Signal(tc.sig); err != nil {
					t.Fatal(err)
				}
			}
			select {
			case err := <-done:
				finished = true
				if tc.driverExit && err != nil {
					t.Fatalf("normal driver exit: %v", err)
				}
				if !tc.driverExit && err == nil {
					t.Fatal("interrupted runner reported success")
				}
			case <-time.After(3 * time.Second):
				t.Errorf("runner did not exit after %s; descendant still running=%t", tc.name, signalProcessRunning(childPID))
			}
			deadline := time.Now().Add(500 * time.Millisecond)
			for signalProcessRunning(childPID) && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			if signalProcessRunning(childPID) {
				t.Errorf("descendant %d survived %s", childPID, tc.name)
			}
			if _, err := os.Stat(overlayPath); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("overlay survived %s: %v", tc.name, err)
			}
		})
	}
}

func boolInt(v bool) int {
	if v {
		return 1
	}
	return 0
}
