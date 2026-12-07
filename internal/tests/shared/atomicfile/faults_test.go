package atomicfile

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestCreateFailurePreservesTargetAndRemovesTemp(t *testing.T) {
	oldOpen, oldRandom := openTempFile, tempRandom
	defer func() { openTempFile, tempRandom = oldOpen, oldRandom }()
	path := filepath.Join(t.TempDir(), "target")
	if err := os.WriteFile(path, []byte("old"), 0600); err != nil {
		t.Fatal(err)
	}
	tempRandom = func(p []byte) (int, error) { clear(p); return len(p), nil }
	openTempFile = func(path string, flags int, perm os.FileMode) (*os.File, error) {
		f, err := oldOpen(path, flags, perm)
		if err == nil {
			f.Close()
		}
		return f, err
	}
	if f, err := Create(path, Options{Temp: Fixed, Perm: 0600, Exact: true}); err == nil || f != nil {
		t.Fatalf("closed temp chmod: %v %v", f, err)
	}
	if got := leftovers(t, filepath.Dir(path)); len(got) != 0 {
		t.Fatalf("temporary file leaked: %v", got)
	}
	openTempFile = oldOpen
	want := errors.New("entropy unavailable")
	tempRandom = func([]byte) (int, error) { return 0, want }
	if f, err := Create(path, Options{Perm: 0600}); f != nil || !errors.Is(err, want) {
		t.Fatalf("entropy failure: %v %v", f, err)
	}
	tempRandom = func(p []byte) (int, error) { clear(p); return len(p), nil }
	collision := filepath.Join(filepath.Dir(path), ".target.0000000000000000.tmp")
	if err := os.WriteFile(collision, []byte("occupied"), 0600); err != nil {
		t.Fatal(err)
	}
	calls := 0
	openTempFile = func(path string, flags int, perm os.FileMode) (*os.File, error) {
		calls++
		return oldOpen(path, flags, perm)
	}
	if f, err := Create(path, Options{Perm: 0600}); f != nil || !errors.Is(err, os.ErrExist) || calls != 10 {
		t.Fatalf("collision failure: %v %v attempts=%d", f, err, calls)
	}
	for name, want := range map[string]string{path: "old", collision: "occupied"} {
		b, err := os.ReadFile(name)
		if err != nil || string(b) != want {
			t.Fatalf("file overwritten: %q %v", b, err)
		}
	}
}
