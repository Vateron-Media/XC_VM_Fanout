package main

import (
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestRunner(t *testing.T) {
	root := filepath.Join(t.TempDir(), "module with spaces")
	write := func(name, content string) {
		t.Helper()
		path := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write("go.mod", "module overlaytest\n\ngo 1.23\n")
	write("internal/tests/run_test.go", "package main\n")
	if _, err := testOverlay(root); err == nil || !strings.Contains(err.Error(), "no Go tests found") {
		t.Fatalf("empty storage: %v", err)
	}
	for _, path := range []string{"internal/example", "cmd/example"} {
		write(path+"/value.go", "package example\nfunc value() int { return 7 }\n")
		relative := strings.TrimPrefix(path, "internal/")
		write("internal/tests/"+relative+"/value_test.go", `package example
import "testing"
func TestValue(t *testing.T) { if value() != 7 { t.Fatal("wrong value") } }
`)
	}
	// The runner's own tests remain a normal Go package.
	if err := os.Remove(filepath.Join(root, "internal/tests/run_test.go")); err != nil {
		t.Fatal(err)
	}
	mapping, err := testOverlay(root)
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(mapping)
	if err != nil {
		t.Fatal(err)
	}
	write("overlay.json", string(data))

	goBinary := os.Getenv("GO")
	if goBinary == "" {
		goBinary = "go"
	}
	executable := filepath.Join(root, "runner with spaces")
	build := exec.Command(goBinary, "build", "-o", executable, ".")
	build.Env = append(os.Environ(), "GOWORK=off")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build runner: %v\n%s", err, output)
	}
	check := func(wantOK bool, args ...string) string {
		t.Helper()
		cmd := goCommand(root, args, filepath.Join(root, "overlay.json"), executable)
		output, err := cmd.CombinedOutput()
		if (err == nil) != wantOK {
			t.Fatalf("go %v: %v\n%s", args, err, output)
		}
		return string(output)
	}
	coverage := filepath.Join(root, "coverage.out")
	output := check(true, "test", "-count=1", "-coverprofile="+coverage, "./...")
	for _, path := range []string{"overlaytest/internal/example", "overlaytest/cmd/example"} {
		if !strings.Contains(output, path) {
			t.Fatalf("missing package %s:\n%s", path, output)
		}
	}
	if strings.Contains(output, "overlaytest/internal/tests") {
		t.Fatalf("storage package was tested: %s", output)
	}
	data, err = os.ReadFile(coverage)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), "overlaytest/internal/example/value.go") || strings.Contains(string(data), "internal/tests") {
		t.Fatalf("coverage paths: %s", data)
	}
	output = check(true, "test", "-v", "./internal/example", "-run", "TestValue")
	if !strings.Contains(output, "--- PASS: TestValue") || strings.Contains(output, "overlaytest/cmd/example") {
		t.Fatalf("package/test selection: %s", output)
	}
	write("internal/example/value.go", "package example\nfunc value() int { return 8 }\n")
	if output := check(false, "test", "./internal/example"); !strings.Contains(output, "wrong value") {
		t.Fatalf("test failure was lost: %s", output)
	}
	if _, err := os.Stat(filepath.Join(root, "internal/example/value_test.go")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("test copied into source tree: %v", err)
	}
	write("internal/tests/example/value_test.go", `package example
import ("fmt"; "testing")
func TestFormat(t *testing.T) { fmt.Printf("%d", "bad") }
`)
	if output := check(false, "vet", "./internal/example"); !strings.Contains(output, "format %d has arg") {
		t.Fatalf("vet failure was lost: %s", output)
	}
	write("internal/example/value_test.go", "")
	if _, err := testOverlay(root); err == nil || !strings.Contains(err.Error(), "both locations") {
		t.Fatalf("duplicate test: %v", err)
	}

	tool := exec.Command(executable, "--tool", "sh", "-c", "exit 7")
	var exit *exec.ExitError
	if err := tool.Run(); !errors.As(err, &exit) || exit.ExitCode() != 7 {
		t.Fatalf("tool exit code: %v", err)
	}

	t.Run("interrupt cleans up overlay", func(t *testing.T) {
		if err := os.Remove(filepath.Join(root, "internal/example/value_test.go")); err != nil {
			t.Fatal(err)
		}
		write("fake-go", `#!/bin/sh
trap 'exit 130' TERM
printf '%s' "$FANOUT_TEST_OVERLAY" > overlay-path
ticks=0
while [ "$ticks" -lt 50 ]; do
    sleep 0.1
    ticks=$((ticks+1))
done
exit 2
`)
		fakeGo := filepath.Join(root, "fake-go")
		if err := os.Chmod(fakeGo, 0700); err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command(executable, "test", "./...")
		cmd.Dir = root
		cmd.Env = append(os.Environ(), "GO="+fakeGo)
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cmd.Process.Kill() })
		deadline := time.Now().Add(5 * time.Second)
		var overlayPath []byte
		for {
			overlayPath, err = os.ReadFile(filepath.Join(root, "overlay-path"))
			if err == nil && len(overlayPath) > 0 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("runner did not start Go: %v", err)
			}
			time.Sleep(10 * time.Millisecond)
		}
		if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		if err := cmd.Wait(); !errors.As(err, &exit) || exit.ExitCode() != 130 {
			t.Fatalf("interrupted runner: %v", err)
		}
		if _, err := os.Stat(string(overlayPath)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("temporary overlay survived interruption: %v", err)
		}
	})
}
