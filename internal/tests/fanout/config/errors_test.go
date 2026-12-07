package config

import (
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadStorageFailures(t *testing.T) {
	dir := t.TempDir()
	// A directory is an existing unreadable config, not an absent file to create.
	if v, wrote, err := Load(dir); err == nil || wrote || v != Defaults() {
		t.Fatalf("directory: %+v %v %v", v, wrote, err)
	}
	blocker := filepath.Join(dir, "parent")
	if err := os.WriteFile(blocker, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	// The absent path's parent is a regular file, so self-creation cannot succeed.
	if v, wrote, err := Load(filepath.Join(dir, "missing", "config.json")); err == nil || !strings.Contains(err.Error(), "create ") || wrote || v != Defaults() {
		t.Fatalf("create: %+v %v %v", v, wrote, err)
	}
	if b, err := os.ReadFile(blocker); err != nil || string(b) != "keep" {
		t.Fatalf("blocker changed: %q %v", b, err)
	}
}

func TestSaveRejectsNonFiniteValuesWithoutTouchingFile(t *testing.T) {
	p := write(t, "operator edit")
	v := Defaults()
	v.HLSTargetSec = math.NaN()
	if err := Save(p, v); err == nil {
		t.Fatal("NaN must not serialize")
	}
	b, err := os.ReadFile(p)
	if err != nil || string(b) != "operator edit" {
		t.Fatalf("save clobbered original: %q %v", b, err)
	}
}

func TestClampFloatingBounds(t *testing.T) {
	for _, tc := range []struct{ ratio, target, wantRatio, wantTarget float64 }{{-1, 31, 0.1, 30}, {2, 10, 1, 10}} {
		v := Defaults()
		v.IdleBufferRatio = tc.ratio
		v.HLSTargetSec = tc.target
		v.clamp()
		if v.IdleBufferRatio != tc.wantRatio || v.HLSTargetSec != tc.wantTarget {
			t.Fatalf("clamp: %+v", v)
		}
	}
}
