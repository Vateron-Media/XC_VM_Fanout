//go:build unix

// SPDX-License-Identifier: AGPL-3.0-or-later
// XC_VM_Fanout — https://github.com/Vateron-Media/XC_VM_Fanout
// See LICENSE and LICENSE-ADDITIONAL-TERMS.md

package supervisor

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"
)

// These exercise the REAL launcher against real processes. Every other test in
// this package supplies an in-process fake, which is what makes the restart
// logic testable — but it means the code that actually spawns, signals and reaps
// an encoder is only covered here. It is unix-only for the same reason the
// launcher is.

// TestShellLauncherRunsAndReaps: the basic contract — a command runs, its pid is
// real, and Wait returns when it ends.
func TestShellLauncherRunsAndReaps(t *testing.T) {
	proc, err := shellLauncher(context.Background(), "true", "")
	if err != nil {
		t.Fatalf("launch: %v", err)
	}
	if proc.Pid() <= 0 {
		t.Fatalf("Pid() = %d, want a real pid", proc.Pid())
	}
	done := make(chan error, 1)
	go func() { done <- proc.Wait() }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Wait never returned for a command that exits immediately")
	}
}

// TestShellLauncherPidIsTheEncoderNotTheShell is why the launcher runs
// `sh -c "exec …"`. Without exec, the daemon's child is the shell and the real
// process is its grandchild: the pid published to the panel would be the
// shell's, and killing it would orphan the encoder still holding the source.
func TestShellLauncherPidIsTheEncoderNotTheShell(t *testing.T) {
	// `sleep` is a real binary, so with exec the child IS sleep.
	proc, err := shellLauncher(context.Background(), "sleep 30", "")
	if err != nil {
		t.Fatalf("launch: %v", err)
	}
	defer proc.Kill()

	// Until the shell's own `exec` lands, /proc/<pid>/cmdline is the shell's
	// ("/bin/sh -c exec sleep 30") or reads empty mid-execve. Give it a moment,
	// and require argv[0] to BE sleep: the shell's line contains the word too,
	// so a substring test cannot tell the two apart.
	var (
		cmdline string
		alive   bool
	)
	for deadline := time.Now().Add(2 * time.Second); ; {
		cmdline, alive = findProcess(proc.Pid())
		if !alive || strings.HasPrefix(cmdline, "sleep") || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !alive {
		t.Fatal("the launched process is not alive")
	}
	if !strings.HasPrefix(cmdline, "sleep") {
		t.Errorf("pid %d is running %q, want the command itself — `exec` did not replace the shell",
			proc.Pid(), cmdline)
	}
}

// TestShellLauncherKillStopsIt, and Wait then reports the death rather than
// hanging. A Kill that does not actually stop the encoder means a stream can
// never be restarted.
func TestShellLauncherKillStopsIt(t *testing.T) {
	proc, err := shellLauncher(context.Background(), "sleep 60", "")
	if err != nil {
		t.Fatalf("launch: %v", err)
	}
	pid := proc.Pid()

	done := make(chan error, 1)
	go func() { done <- proc.Wait() }()

	proc.Kill()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Wait did not return after Kill")
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, alive := findProcess(pid); !alive {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("pid %d survived Kill", pid)
}

// TestShellLauncherKillsTheWholeGroup: an encoder that spawned children must not
// leave them behind holding the source. That is what Setpgid plus the negative
// kill is for.
func TestShellLauncherKillsTheWholeGroup(t *testing.T) {
	dir := t.TempDir()
	marker := filepath.Join(dir, "child.pid")
	// The shell backgrounds a child, records its pid, then waits.
	cmd := "sh -c 'sleep 60 & echo $! > " + marker + "; wait'"
	proc, err := shellLauncher(context.Background(), cmd, "")
	if err != nil {
		t.Fatalf("launch: %v", err)
	}

	var childPID int
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && childPID == 0 {
		childPID = readPID(marker)
		time.Sleep(20 * time.Millisecond)
	}
	if childPID == 0 {
		proc.Kill()
		t.Skip("the child never recorded its pid; nothing to assert about")
	}

	proc.Kill()
	_ = proc.Wait()

	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, alive := findProcess(childPID); !alive {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Errorf("child pid %d outlived its group's kill and is still holding whatever it had open", childPID)
}

// TestShellLauncherWritesStderrWhereThePanelLooks: buildLive used to redirect
// ffmpeg's stderr into the stream's .errors file, and ops tooling reads it. The
// daemon took over the redirect, so it has to keep landing in the same place.
func TestShellLauncherWritesStderrWhereThePanelLooks(t *testing.T) {
	dir := t.TempDir()
	errPath := filepath.Join(dir, "5.errors")

	proc, err := shellLauncher(context.Background(), "sh -c 'echo something\\ broke 1>&2'", errPath)
	if err != nil {
		t.Fatalf("launch: %v", err)
	}
	_ = proc.Wait()

	b, err := os.ReadFile(errPath)
	if err != nil {
		t.Fatalf("errors file not written: %v", err)
	}
	if !strings.Contains(string(b), "something broke") {
		t.Errorf("errors file = %q, want the command's stderr", string(b))
	}
}

func TestCommandLauncherUsesTrustedExecutableAndRejectsShell(t *testing.T) {
	dir := t.TempDir()
	trusted := filepath.Join(dir, "ffmpeg")
	marker := filepath.Join(dir, "ran")
	if err := os.WriteFile(trusted, []byte("#!/bin/sh\nprintf ran > \""+marker+"\"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	launch := CommandLauncher(trusted, "/trusted/xc_fanout")
	proc, err := launch(context.Background(), trusted+" -i source", "")
	if err != nil {
		t.Fatalf("trusted launch: %v", err)
	}
	_ = proc.Wait()
	if _, err := os.Stat(marker); err != nil {
		t.Fatal("configured executable was not run")
	}
	if _, err := launch(context.Background(), "sh -c bad", ""); err == nil {
		t.Fatal("caller-selected executable accepted")
	}
	if _, err := launch(context.Background(), "/attacker/ffmpeg -i source", ""); err == nil {
		t.Fatal("caller-selected encoder path accepted by basename")
	}
	if _, err := launch(context.Background(), "ffmpeg -i x; touch /tmp/no", ""); err == nil {
		t.Fatal("shell operator accepted")
	}
}

func TestCommandLauncherAllowsConfiguredEncoderPath(t *testing.T) {
	dir := t.TempDir()
	cpu := filepath.Join(dir, "cpu", "ffmpeg")
	gpu := filepath.Join(dir, "gpu", "ffmpeg")
	marker := filepath.Join(dir, "selected")
	for _, path := range []string{cpu, gpu} {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(cpu, []byte("#!/bin/sh\nprintf cpu > \""+marker+"\"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(gpu, []byte("#!/bin/sh\nprintf gpu > \""+marker+"\"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	proc, err := CommandLauncher(cpu, "/trusted/xc_fanout", gpu)(context.Background(), gpu+" -i source", "")
	if err != nil {
		t.Fatal(err)
	}
	_ = proc.Wait()
	if got, _ := os.ReadFile(marker); string(got) != "gpu" {
		t.Fatalf("selected encoder = %q, want gpu", got)
	}
}

func TestCommandLauncherNativeDispatch(t *testing.T) {
	if os.Getenv("XCVM_TEST_NATIVE_LAUNCH") == "1" {
		if filepath.Base(os.Args[0]) != "xc_fanout" || os.Args[len(os.Args)-1] != "remux" {
			os.Exit(19)
		}
		os.Exit(0)
	}
	t.Setenv("XCVM_TEST_NATIVE_LAUNCH", "1")
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	launch := CommandLauncher("/trusted/ffmpeg", exe)
	for _, requested := range []string{"xc_fanout", exe} {
		line := strconv.Quote(requested) + " -test.run=^TestCommandLauncherNativeDispatch$ -- remux"
		proc, err := launch(context.Background(), line, "")
		if err != nil {
			t.Errorf("native launch via %s: %v", requested, err)
			continue
		}
		if err := proc.Wait(); err != nil {
			t.Errorf("native dispatch via %s: %v", requested, err)
		}
	}
}

func TestSplitCommandPreservesQuotedArguments(t *testing.T) {
	for _, tc := range []struct {
		line string
		want []string
	}{
		{`ffmpeg -metadata '' -headers "" -i input`, []string{"ffmpeg", "-metadata", "", "-headers", "", "-i", "input"}},
		{`ffmpeg -vf "drawtext=text=a\:b\,c"`, []string{"ffmpeg", "-vf", `drawtext=text=a\:b\,c`}},
		{`ffmpeg "a\\b\"c\$d"`, []string{"ffmpeg", `a\b"c$d`}},
		{"ffmpeg \\\n -i input", []string{"ffmpeg", "-i", "input"}},
	} {
		got, err := splitCommand(tc.line)
		if err != nil || !reflect.DeepEqual(got, tc.want) {
			t.Errorf("splitCommand(%q) = %#v, %v; want %#v", tc.line, got, err, tc.want)
		}
	}
}

func TestDriverLauncherUsesAllowlistedPath(t *testing.T) {
	dir := t.TempDir()
	trusted := filepath.Join(dir, "driver")
	marker := filepath.Join(dir, "argv")
	if err := os.WriteFile(trusted, []byte("#!/bin/sh\nprintf '%s' \"$1\" > \""+marker+"\"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	launch := CommandDriverLauncher(map[string]string{"acme": trusted})
	proc, err := launch(context.Background(), "acme", []string{"structured-value"}, "")
	if err != nil {
		t.Fatal(err)
	}
	_ = proc.Wait()
	if got, _ := os.ReadFile(marker); string(got) != "structured-value" {
		t.Fatalf("driver argv = %q", got)
	}
	if _, err := launch(context.Background(), "unknown", nil, ""); err == nil {
		t.Fatal("unknown driver accepted")
	}
}

// TestShellLauncherSurvivesItsContext pins the fix that makes adoption possible.
// The launcher must NOT tie the encoder's life to the context: that context dies
// with the supervisor, so binding to it means a daemon shutdown kills every
// encoder on the node and there is nothing left for the next daemon to adopt.
func TestShellLauncherSurvivesItsContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	proc, err := shellLauncher(ctx, "sleep 30", "")
	if err != nil {
		t.Fatalf("launch: %v", err)
	}
	defer proc.Kill()

	cancel()
	time.Sleep(300 * time.Millisecond)

	if _, alive := findProcess(proc.Pid()); !alive {
		t.Fatal("cancelling the context killed the encoder; a daemon shutdown would take every channel " +
			"on the node off air and adoption could never fire")
	}
}

// TestFindProcessDistinguishesLiveFromDead underpins adoption: a wrong answer
// here either duplicates encoders or abandons them.
func TestFindProcessDistinguishesLiveFromDead(t *testing.T) {
	proc, err := shellLauncher(context.Background(), "sleep 30", "")
	if err != nil {
		t.Fatalf("launch: %v", err)
	}
	pid := proc.Pid()
	if _, alive := findProcess(pid); !alive {
		t.Error("a running process was reported dead")
	}

	proc.Kill()
	_ = proc.Wait()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, alive := findProcess(pid); !alive {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if _, alive := findProcess(pid); alive {
		t.Error("a killed process was still reported alive")
	}
	if _, alive := findProcess(0); alive {
		t.Error("pid 0 reported alive")
	}
	if _, alive := findProcess(-1); alive {
		t.Error("a negative pid reported alive")
	}
}
