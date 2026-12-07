package atomicfile

import (
	"errors"
	"flag"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"syscall"
	"testing"
)

func TestWriteFailurePreservesTarget(t *testing.T) {
	if path := os.Getenv("ATOMICFILE_TEST_LIMIT_PATH"); path != "" {
		var old syscall.Rlimit
		if err := syscall.Getrlimit(syscall.RLIMIT_FSIZE, &old); err != nil {
			t.Fatal(err)
		}
		signal.Ignore(syscall.SIGXFSZ)
		if err := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &syscall.Rlimit{Cur: 1, Max: old.Max}); err != nil {
			t.Fatal(err)
		}
		defer syscall.Setrlimit(syscall.RLIMIT_FSIZE, &old)
		if err := Write(path, []byte("replacement"), Options{Perm: 0600}); !errors.Is(err, syscall.EFBIG) {
			t.Fatalf("write error = %v", err)
		}
		return
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "state")
	if err := os.WriteFile(path, []byte("old"), 0600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestWriteFailurePreservesTarget$")
	if cover := flag.Lookup("test.gocoverdir"); cover != nil && cover.Value.String() != "" {
		cmd.Args = append(cmd.Args, "-test.gocoverdir="+cover.Value.String())
	}
	cmd.Env = append(os.Environ(), "ATOMICFILE_TEST_LIMIT_PATH="+path)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("limited writer: %v %s", err, out)
	}
	b, err := os.ReadFile(path)
	if err != nil || string(b) != "old" {
		t.Fatalf("write failure changed target: %q %v", b, err)
	}
	if left := leftovers(t, dir); len(left) != 0 {
		t.Fatalf("failed write left temporary files: %v", left)
	}
}

func TestClosedTemporaryFileCannotReplaceTarget(t *testing.T) {
	for _, noSync := range []bool{false, true} {
		dir := t.TempDir()
		path := filepath.Join(dir, "state")
		if err := os.WriteFile(path, []byte("old"), 0600); err != nil {
			t.Fatal(err)
		}
		f, err := Create(path, Options{Perm: 0600, NoSync: noSync})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = f.Write([]byte("new")); err != nil {
			t.Fatal(err)
		}
		if err = f.f.Close(); err != nil {
			t.Fatal(err)
		}
		if err = f.Commit(); err == nil {
			t.Fatal("closed temporary file committed")
		}
		b, err := os.ReadFile(path)
		if err != nil || string(b) != "old" {
			t.Fatalf("target changed: %q %v", b, err)
		}
		if left := leftovers(t, dir); len(left) != 0 {
			t.Fatalf("temporary files remain: %v", left)
		}
	}
}
