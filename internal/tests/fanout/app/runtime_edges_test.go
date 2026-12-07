package fanoutcmd

import (
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"runtime/debug"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/config"
	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/defaults"
)

func TestRuntimeTuningAndVersionEdges(t *testing.T) {
	oldVersion, oldBuildInfo := version, readBuildInfo
	oldReadMemory, oldDetect := readMemoryInfo, detectMemoryBudget
	oldGC, oldLimit, oldApplied := debug.SetGCPercent(-1), debug.SetMemoryLimit(-1), appliedMemLimit.Load()
	defer func() {
		version, readBuildInfo = oldVersion, oldBuildInfo
		readMemoryInfo, detectMemoryBudget = oldReadMemory, oldDetect
		debug.SetGCPercent(oldGC)
		debug.SetMemoryLimit(oldLimit)
		appliedMemLimit.Store(oldApplied)
	}()
	version = "dev"
	for _, tc := range []struct {
		ok       bool
		settings []debug.BuildSetting
		want     string
	}{
		{false, nil, "dev"}, {true, nil, "dev"},
		{true, []debug.BuildSetting{{Key: "vcs.revision", Value: "abc"}, {Key: "vcs.modified", Value: "true"}}, "dev+abc-dirty"},
		{true, []debug.BuildSetting{{Key: "vcs.revision", Value: "123456789012345"}, {Key: "vcs.modified", Value: "false"}}, "dev+123456789012"},
	} {
		readBuildInfo = func() (*debug.BuildInfo, bool) { return &debug.BuildInfo{Settings: tc.settings}, tc.ok }
		if got := buildVersion(); got != tc.want {
			t.Fatalf("version=%q want %q", got, tc.want)
		}
	}
	t.Setenv("GOGC", "234")
	debug.SetGCPercent(71)
	applyGCPercent()
	if got := debug.SetGCPercent(-1); got != 71 {
		t.Fatalf("explicit GOGC overridden: %d", got)
	}
	t.Setenv("GOGC", "")
	applyGCPercent()
	if got := debug.SetGCPercent(-1); got != defaults.GCPercent {
		t.Fatalf("default GOGC=%d", got)
	}
	t.Setenv("GOMEMLIMIT", "")
	appliedMemLimit.Store(0)
	applyMemLimit(1024)
	applyMemLimit(1024)
	if got := debug.SetMemoryLimit(-1); got != 1<<30 {
		t.Fatalf("explicit memory limit=%d", got)
	}
	detectMemoryBudget = func() (int64, string, float64) { return 512 << 20, "fixture", 0.5 }
	applyMemLimit(0)
	applyMemLimit(0)
	if got := debug.SetMemoryLimit(-1); got != 256<<20 {
		t.Fatalf("detected memory limit=%d", got)
	}
	detectMemoryBudget = func() (int64, string, float64) { return 0, "", 0 }
	applyMemLimit(0)
	if got := debug.SetMemoryLimit(-1); got != 256<<20 {
		t.Fatalf("unknown budget changed memory limit=%d", got)
	}
	for _, tc := range []struct {
		body string
		err  error
		want int64
	}{
		{"", os.ErrNotExist, 0}, {"Active: 123 kB\nMemTotal: 1024 kB\n", nil, 1 << 20},
		{"MemTotal:\nMemTotal: nope kB\nMemTotal: -2 kB\n", nil, 0}, {"Cached: 1 kB\n", nil, 0},
	} {
		readMemoryInfo = func(path string) ([]byte, error) {
			if path != "/proc/meminfo" {
				t.Fatalf("memory path=%s", path)
			}
			return []byte(tc.body), tc.err
		}
		if got := physicalMemoryBytes(); got != tc.want {
			t.Fatalf("memory=%d want %d", got, tc.want)
		}
	}
	readMemoryInfo = oldReadMemory
	if budget, source, fraction := memoryBudget(); budget <= 0 || source == "" || fraction <= 0 {
		t.Fatalf("host memory budget=%d %s %f", budget, source, fraction)
	}
	if budget, source, fraction := memoryBudgetFrom(t.TempDir(), filepath.Join(t.TempDir(), "missing"), 0); budget != 0 || source != "" || fraction != 0 {
		t.Fatalf("absent budget=%d %s %f", budget, source, fraction)
	}
	if got := cgroupAncestors("a/b"); !reflect.DeepEqual(got, []string{"/a/b", "/a", "/"}) {
		t.Fatalf("relative ancestors=%v", got)
	}
	path := filepath.Join(t.TempDir(), "limit")
	if err := os.WriteFile(path, []byte("invalid"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, ok := readCgroupV1Limit(path, 100); ok {
		t.Fatal("malformed v1 limit accepted")
	}
	if _, ok := readCgroupV2Max(path); ok {
		t.Fatal("malformed v2 limit accepted")
	}
	for _, tc := range []struct {
		debug           bool
		cats, env, want string
	}{
		{false, "", "no", ""}, {false, "", "false", ""}, {false, "", "puller", "puller"}, {false, "", " yes ", "all"}, {true, "", "off", "all"}, {false, " config ", "all", "config"},
	} {
		if got := debugSpec(tc.debug, tc.cats, tc.env); got != tc.want {
			t.Fatalf("debug spec=%q want %q", got, tc.want)
		}
	}
	if got := splitHeaders("X-One: 1\r\n\nX-Two: 2\n"); !reflect.DeepEqual(got, []string{"X-One: 1", "X-Two: 2"}) {
		t.Fatalf("headers=%v", got)
	}
}

func TestSocketFailureBoundaries(t *testing.T) {
	oldChmod, oldMkdir := chmodUnixSocket, mkdirSocketDir
	defer func() { chmodUnixSocket, mkdirSocketDir = oldChmod, oldMkdir }()
	path := filepath.Join(t.TempDir(), "daemon.sock")
	chmodUnixSocket = func(string, os.FileMode) error { return syscall.EPERM }
	if _, _, err := listenUnixMode(path, 0600, http.NotFoundHandler()); !errors.Is(err, syscall.EPERM) {
		t.Fatalf("chmod failure=%v", err)
	}
	if socketAnswers(path) {
		t.Fatal("chmod failure left listener serving")
	}
	chmodUnixSocket = oldChmod
	parent := filepath.Join(t.TempDir(), "denied")
	mkdirSocketDir = func(path string, mode os.FileMode) error {
		if path == parent {
			return syscall.EACCES
		}
		return oldMkdir(path, mode)
	}
	if _, _, err := listenUnixMode(filepath.Join(parent, "child", "socket"), 0600, http.NotFoundHandler()); !errors.Is(err, syscall.EACCES) {
		t.Fatalf("directory failure=%v", err)
	}
}

type applyConfigFunc func(config.Values)

func (f applyConfigFunc) ApplyConfig(v config.Values) { f(v) }

type logObserver struct {
	match string
	once  sync.Once
	hit   func()
}

func (w *logObserver) Write(b []byte) (int, error) {
	if strings.Contains(string(b), w.match) {
		w.once.Do(w.hit)
	}
	return len(b), nil
}

func TestConfigPollFilesystemFailures(t *testing.T) {
	t.Setenv("GOMEMLIMIT", "off")
	oldStat, oldLog := statConfigFile, log.Writer()
	defer func() { statConfigFile = oldStat; log.SetOutput(oldLog) }()
	for _, mode := range []string{"permission stat", "save failure", "load failure", "recreate defaults", "unchanged"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			path := filepath.Join(t.TempDir(), "config.json")
			var startup *config.Values
			applied := 0
			stats := 0
			log.SetOutput(oldLog)
			if mode == "save failure" || mode == "load failure" {
				if err := os.WriteFile(path, nil, 0600); err != nil {
					t.Fatal(err)
				}
				path = filepath.Join(path, "config.json")
				log.SetOutput(&logObserver{match: "recreate", hit: cancel})
				statConfigFile = func(string) (os.FileInfo, error) { stats++; return nil, os.ErrNotExist }
				if mode == "save failure" {
					v := config.Defaults()
					startup = &v
				}
			} else if mode == "permission stat" {
				statConfigFile = func(string) (os.FileInfo, error) { stats++; cancel(); return nil, syscall.EACCES }
			} else if mode == "unchanged" {
				v := config.Defaults()
				startup = &v
				if err := config.Save(path, v); err != nil {
					t.Fatal(err)
				}
				statConfigFile = func(p string) (os.FileInfo, error) {
					stats++
					info, err := os.Stat(p)
					if stats == 2 {
						cancel()
					}
					return info, err
				}
			} else {
				statConfigFile = func(p string) (os.FileInfo, error) { stats++; return nil, os.ErrNotExist }
			}
			app := applyConfigFunc(func(v config.Values) {
				applied++
				if v != config.Defaults() {
					t.Error("recreated non-default tuning")
				}
				cancel()
			})
			done := make(chan struct{})
			go func() { defer close(done); pollConfig(ctx, path, 0, app, startup, true) }()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				cancel()
				<-done
				t.Fatal("poll did not handle filesystem result")
			}
			if mode == "recreate defaults" {
				if applied != 1 || stats != 2 {
					t.Fatalf("recreation: applies=%d stats=%d", applied, stats)
				}
				if _, err := os.Stat(path); err != nil {
					t.Fatal(err)
				}
			} else if applied != 0 || stats == 0 {
				t.Fatalf("bad file applied=%d stats=%d", applied, stats)
			}
		})
	}
}

type failedAcceptListener struct{ net.Listener }

func (l failedAcceptListener) Accept() (net.Conn, error) {
	return nil, errors.New("fixture accept failure")
}
