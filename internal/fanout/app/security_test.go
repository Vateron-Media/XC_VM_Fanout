//go:build unix

package fanoutcmd

import (
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestControlSocketModeIsOwnerOnly(t *testing.T) {
	path := filepath.Join(t.TempDir(), "control.sock")
	srv, cleanup, err := listenUnixMode(path, 0o600, http.NewServeMux())
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	defer srv.Close()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Fatalf("control socket mode = %o", got)
	}
}

func TestSocketKeepsExistingDirectoryPermissions(t *testing.T) {
	for _, mode := range []os.FileMode{0o600, 0o660} {
		dir := t.TempDir()
		if err := os.Chmod(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		srv, cleanup, err := listenUnixMode(filepath.Join(dir, "socket"), mode, http.NewServeMux())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = srv.Close(); cleanup() })
		info, err := os.Stat(dir)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != 0o700 {
			t.Errorf("existing private directory permissions changed to %o", info.Mode().Perm())
		}
	}
}

func TestNewSocketDirectoriesWithPrivateUmask(t *testing.T) {
	dir := t.TempDir()
	old := syscall.Umask(0o077)
	defer syscall.Umask(old)
	path := filepath.Join(dir, "new", "sockets", "http.sock")
	srv, cleanup, err := listenUnix(path, http.NewServeMux())
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	defer srv.Close()
	for _, name := range []string{"new", "new/sockets"} {
		info, err := os.Stat(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != 0o755 {
			t.Errorf("new socket directory %s permissions = %o", name, info.Mode().Perm())
		}
	}
}

func TestInheritedDaemonLogIsPrivate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "daemon.log")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	sock := filepath.Join(filepath.Dir(path), "http.sock")
	cmd := exec.Command(buildDaemon(t), "-sock", sock, "-config", "")
	cmd.Stdout, cmd.Stderr = f, f
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
	ready := false
	for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if socketAnswers(sock) {
			ready = true
			break
		}
	}
	if !ready {
		t.Fatal("daemon did not start with the inherited log")
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("inherited daemon log permissions = %o", info.Mode().Perm())
	}
	read, write, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer read.Close()
	defer write.Close()
	if err := restrictDaemonLog(write); err != nil {
		t.Fatalf("pipe logger should remain usable: %v", err)
	}
}
