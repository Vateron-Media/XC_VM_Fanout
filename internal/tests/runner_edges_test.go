package main

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"
)

func runnerFixture(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	dir := filepath.Join(root, "internal/tests/example")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "example_test.go"), []byte("package example"), 0600); err != nil {
		t.Fatal(err)
	}
	return root
}

func runnerChdir(t *testing.T, dir string) {
	t.Helper()
	old, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(dir); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.Chdir(old); err != nil {
			t.Error(err)
		}
	})
}

func TestOverlayFilesystemFailures(t *testing.T) {
	if _, err := testOverlay(filepath.Join(t.TempDir(), "absent")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	root := runnerFixture(t)
	source := filepath.Join(root, "internal/example/example_test.go")
	if err := os.MkdirAll(filepath.Dir(source), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(source, source); err != nil {
		t.Fatal(err)
	}
	if _, err := testOverlay(root); !errors.Is(err, syscall.ELOOP) {
		t.Fatal(err)
	}
}

func TestGoCommandUsesPathByDefault(t *testing.T) {
	t.Setenv("GO", "")
	cmd := goCommand(t.TempDir(), []string{"test", "./..."}, "overlay.json", "runner")
	if cmd.Args[0] != "go" {
		t.Fatalf("default Go command: %v", cmd.Args)
	}
}

func TestVetToolConfigurationAndFailures(t *testing.T) {
	dir := t.TempDir()
	vet := filepath.Join(dir, "vet")
	if err := os.WriteFile(vet, []byte("#!/bin/sh\nexit 0\n"), 0700); err != nil {
		t.Fatal(err)
	}
	cfg := filepath.Join(dir, "vet.cfg")
	mapping := filepath.Join(dir, "overlay.json")
	t.Setenv("FANOUT_TEST_OVERLAY", mapping)
	old := toolExec
	t.Cleanup(func() { toolExec = old })
	called := false
	sentinel := errors.New("exec boundary")
	toolExec = func(path string, args, env []string) error {
		called = true
		if path != vet || !reflect.DeepEqual(args, []string{vet, cfg}) || len(env) == 0 {
			t.Errorf("exec args %q %q", path, args)
		}
		return sentinel
	}
	write := func(path, contents string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := runTool(nil); err == nil {
		t.Fatal("missing tool accepted")
	}
	if err := runTool([]string{filepath.Join(dir, "missing")}); err == nil {
		t.Fatal("missing executable accepted")
	}
	if err := runTool([]string{vet, cfg}); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	write(cfg, "{")
	if err := runTool([]string{vet, cfg}); err == nil {
		t.Fatal("malformed config accepted")
	}
	write(cfg, `{}`)
	if err := runTool([]string{vet, cfg}); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	write(mapping, "{")
	if err := runTool([]string{vet, cfg}); err == nil {
		t.Fatal("malformed overlay accepted")
	}
	write(mapping, `{"Replace":{"original.go":"stored.go","hidden.go":""}}`)
	write(cfg, `{"GoFiles":3}`)
	if err := runTool([]string{vet, cfg}); err == nil {
		t.Fatal("non-list file paths accepted")
	}
	write(cfg, `{"GoFiles":["original.go","hidden.go"],"NonGoFiles":["unchanged.s"],"IgnoredFiles":["original.go"],"ImportPath":"example"}`)
	if err := run([]string{"--tool", vet, cfg}); !errors.Is(err, sentinel) || !called {
		t.Fatal(err)
	}
	data, err := os.ReadFile(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]json.RawMessage
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	if string(got["GoFiles"]) != `["stored.go","hidden.go"]` || string(got["IgnoredFiles"]) != `["stored.go"]` || string(got["NonGoFiles"]) != `["unchanged.s"]` {
		t.Fatalf("remapping %s", data)
	}
	oldWrite := runnerWriteFile
	t.Cleanup(func() { runnerWriteFile = oldWrite })
	runnerWriteFile = func(string, []byte, fs.FileMode) error { return sentinel }
	if err := runTool([]string{vet, cfg}); !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
	called = false
	toolExec = func(string, []string, []string) error { called = true; return sentinel }
	if err := runTool([]string{vet, "-V=full"}); !errors.Is(err, sentinel) || !called {
		t.Fatal("ordinary tool invocation not forwarded")
	}
}

func TestRunnerSetupFailuresAndMain(t *testing.T) {
	root := runnerFixture(t)
	runnerChdir(t, root)
	oldExec, oldWrite, oldExit, oldArgs := runnerExecutable, runnerWriteFile, runnerExit, os.Args
	t.Cleanup(func() {
		runnerExecutable = oldExec
		runnerWriteFile = oldWrite
		runnerExit = oldExit
		os.Args = oldArgs
	})
	sentinel := errors.New("fixture setup failure")
	t.Run("write overlay", func(t *testing.T) {
		var path string
		runnerWriteFile = func(p string, _ []byte, _ fs.FileMode) error { path = p; return sentinel }
		defer func() { runnerWriteFile = oldWrite }()
		if err := run(nil); !errors.Is(err, sentinel) {
			t.Fatal(err)
		}
		if _, err := os.Stat(filepath.Dir(path)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("overlay directory leaked: %v", err)
		}
	})
	t.Run("executable", func(t *testing.T) {
		runnerExecutable = func() (string, error) { return "", sentinel }
		defer func() { runnerExecutable = oldExec }()
		if err := run(nil); !errors.Is(err, sentinel) {
			t.Fatal(err)
		}
	})
	t.Run("temp directory", func(t *testing.T) {
		file := filepath.Join(root, "not-directory")
		if err := os.WriteFile(file, nil, 0600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("TMPDIR", file)
		if err := run(nil); err == nil {
			t.Fatal("invalid temp directory accepted")
		}
	})
	t.Run("missing Go", func(t *testing.T) {
		t.Setenv("GO", filepath.Join(root, "missing-go"))
		if err := run(nil); err == nil {
			t.Fatal("missing Go succeeded")
		}
	})
	t.Run("missing tests", func(t *testing.T) {
		runnerChdir(t, t.TempDir())
		if err := run(nil); err == nil {
			t.Fatal("missing tests succeeded")
		}
	})
	fakeGo := filepath.Join(root, "fake-go")
	if err := os.WriteFile(fakeGo, []byte("#!/bin/sh\nprintf '%s\\n' \"$@\" > args\nprintf '%s' \"$FANOUT_TEST_OVERLAY\" > overlay-path\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GO", fakeGo)
	status := -1
	runnerExit = func(code int) { status = code }
	os.Args = []string{"runner"}
	main()
	if status != 0 {
		t.Fatalf("main status %d", status)
	}
	args, err := os.ReadFile(filepath.Join(root, "args"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(string(args), "test\n-overlay\n") || !strings.HasSuffix(string(args), "./...\n") {
		t.Fatalf("default Go arguments %s", args)
	}
	path, err := os.ReadFile(filepath.Join(root, "overlay-path"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(string(path)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("overlay leaked: %v", err)
	}
}

func TestExitCodesAndSignalForwarding(t *testing.T) {
	if runExitCode(nil) != 0 || runExitCode(errors.New("fixture error")) != 1 {
		t.Fatal("ordinary exit codes")
	}
	for _, tc := range []struct {
		script string
		code   int
	}{{"exit 7", 7}, {"kill -TERM $$", 143}} {
		err := exec.Command("sh", "-c", tc.script).Run()
		if code := runExitCode(err); code != tc.code {
			t.Fatalf("exit code %d want %d", code, tc.code)
		}
	}
	root := runnerFixture(t)
	runnerChdir(t, root)
	ready := filepath.Join(root, "ready")
	fakeGo := filepath.Join(root, "fake-go")
	script := "#!/bin/sh\ntrap 'exit 130' TERM\nprintf ready > ready\nwhile :; do sleep 0.02; done\n"
	if err := os.WriteFile(fakeGo, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GO", fakeGo)
	done := make(chan error, 1)
	go func() {
		deadline := time.Now().Add(5 * time.Second)
		for {
			if data, err := os.ReadFile(ready); err == nil && string(data) == "ready" {
				done <- syscall.Kill(os.Getpid(), syscall.SIGTERM)
				return
			}
			if time.Now().After(deadline) {
				done <- errors.New("fake Go never started")
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()
	if code := runExitCode(run(nil)); code != 130 {
		t.Fatalf("forwarded termination: %d", code)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestRunnerWorkingDirectoryRemoved(t *testing.T) {
	dir := t.TempDir()
	runnerChdir(t, dir)
	if err := os.Remove(dir); err != nil {
		t.Fatal(err)
	}
	if err := run(nil); err == nil {
		t.Fatal("removed working directory accepted")
	}
}
