package atomicfile

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func preserveAtomicIO(t *testing.T) {
	t.Helper()
	remove, rename, sync, close, open := removeTempFile, renameTempFile, syncFile, closeFile, openDirectory
	t.Cleanup(func() {
		removeTempFile = remove
		renameTempFile = rename
		syncFile = sync
		closeFile = close
		openDirectory = open
	})
}

func TestAbortReportsCleanupAndCanRetry(t *testing.T) {
	preserveAtomicIO(t)
	f, err := Create(filepath.Join(t.TempDir(), "target"), Options{Perm: 0600})
	if err != nil {
		t.Fatal(err)
	}
	tmp := f.TempPath()
	closeErr, removeErr := errors.New("close failure"), errors.New("remove failure")
	closeFile = func(f *os.File) error {
		if err := f.Close(); err != nil {
			return err
		}
		return closeErr
	}
	removeTempFile = func(string) error { return removeErr }
	err = f.Abort()
	if !errors.Is(err, closeErr) || !errors.Is(err, removeErr) || !strings.Contains(err.Error(), tmp) {
		t.Fatalf("cleanup errors: %v", err)
	}
	closeFile = (*os.File).Close
	removeTempFile = os.Remove
	if err := f.Abort(); err != nil {
		t.Fatal(err)
	}
	if err := f.Abort(); err != nil {
		t.Fatal("repeated abort: ", err)
	}
	if _, err := f.Write([]byte("late")); !errors.Is(err, os.ErrClosed) {
		t.Fatal(err)
	}
	if err := f.Commit(); !errors.Is(err, os.ErrClosed) {
		t.Fatal(err)
	}
}

func TestCommitKeepsPrimaryAndCleanupErrors(t *testing.T) {
	for _, stage := range []string{"sync", "close", "rename"} {
		t.Run(stage, func(t *testing.T) {
			preserveAtomicIO(t)
			dir := t.TempDir()
			path := filepath.Join(dir, "target")
			if err := os.WriteFile(path, []byte("old"), 0600); err != nil {
				t.Fatal(err)
			}
			f, err := Create(path, Options{Perm: 0600})
			if err != nil {
				t.Fatal(err)
			}
			tmp := f.TempPath()
			if _, err := f.Write([]byte("new")); err != nil {
				t.Fatal(err)
			}
			primary, cleanup := errors.New(stage+" failure"), errors.New("cleanup failure")
			switch stage {
			case "sync":
				syncFile = func(*os.File) error { return primary }
			case "close":
				closeFile = func(f *os.File) error {
					if err := f.Close(); err != nil {
						return err
					}
					return primary
				}
			case "rename":
				renameTempFile = func(string, string) error { return primary }
			}
			removeTempFile = func(string) error { return cleanup }
			err = f.Commit()
			if !errors.Is(err, primary) || !errors.Is(err, cleanup) {
				t.Fatalf("lost cause: %v", err)
			}
			data, err := os.ReadFile(path)
			if err != nil || string(data) != "old" {
				t.Fatalf("target %q %v", data, err)
			}
			if err := os.Remove(tmp); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestCommitReturnsDirectoryErrorsAfterPublishing(t *testing.T) {
	for _, stage := range []string{"open", "sync", "close", "sync and close"} {
		t.Run(stage, func(t *testing.T) {
			preserveAtomicIO(t)
			dir := t.TempDir()
			path := filepath.Join(dir, "target")
			syncErr, closeErr := errors.New("directory sync failure"), errors.New("directory close failure")
			if stage == "open" {
				openDirectory = func(string) (*os.File, error) { return nil, os.ErrPermission }
			}
			syncFile = func(f *os.File) error {
				if f.Name() == dir && (stage == "sync" || stage == "sync and close") {
					return syncErr
				}
				return f.Sync()
			}
			closeFile = func(f *os.File) error {
				err := f.Close()
				if f.Name() == dir && (stage == "close" || stage == "sync and close") {
					return errors.Join(err, closeErr)
				}
				return err
			}
			err := Write(path, []byte("published"), Options{Perm: 0600})
			if err == nil || !strings.Contains(err.Error(), dir) {
				t.Fatalf("directory failure lost: %v", err)
			}
			if strings.Contains(stage, "sync") && !errors.Is(err, syncErr) {
				t.Fatal(err)
			}
			if strings.Contains(stage, "close") && !errors.Is(err, closeErr) {
				t.Fatal(err)
			}
			data, readErr := os.ReadFile(path)
			if readErr != nil || string(data) != "published" {
				t.Fatalf("committed contents %q %v", data, readErr)
			}
		})
	}
}

func TestAbortAfterCommitDoesNotRemoveAnotherWritersTemp(t *testing.T) {
	path := filepath.Join(t.TempDir(), "target")
	f, err := Create(path, Options{Perm: 0600, Temp: Fixed, NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	tmp := f.TempPath()
	if err := f.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tmp, []byte("another writer"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := f.Abort(); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(tmp); err != nil || string(data) != "another writer" {
		t.Fatalf("another temp affected %q %v", data, err)
	}
}

func TestStaleTempRemovalFailureStopsCreate(t *testing.T) {
	preserveAtomicIO(t)
	removeTempFile = func(string) error { return os.ErrPermission }
	if _, err := Create(filepath.Join(t.TempDir(), "target"), Options{Temp: Fixed}); !errors.Is(err, os.ErrPermission) {
		t.Fatal(err)
	}
}
