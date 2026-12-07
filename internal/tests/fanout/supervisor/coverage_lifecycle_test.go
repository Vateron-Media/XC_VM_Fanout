// SPDX-License-Identifier: AGPL-3.0-or-later
// XC_VM_Fanout — https://github.com/Vateron-Media/XC_VM_Fanout
// See LICENSE and LICENSE-ADDITIONAL-TERMS.md

package supervisor

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func TestDebugLinesExplainProducerAndWatchdog(t *testing.T) {
	now := t0.Add(time.Minute)
	s := New(func(context.Context, string, string) (Process, error) { return nil, errors.New("unused") }, nil)
	s.now = func() time.Time { return now }
	if !s.hasData("x", now) {
		t.Fatal("nil data callback must accept a live producer")
	}
	s.procs["3"] = &stream{id: "3", adopted: true, running: true, started: t0, pid: 33, gaveUp: true, lastErr: "encoder exit", lastTick: now.Add(-2 * time.Second), lastVitals: Vitals{LastData: now.Add(-3 * time.Second), FPS: 20}, fpsPeak: 25, spec: Spec{Health: Health{StallSec: 10, FPSThreshold: .5}}}
	s.procs["1"] = &stream{id: "1"}
	s.procs["2"] = &stream{id: "2", usingFallback: true, lastTick: now, lastVitals: Vitals{LastAudio: now.Add(-4 * time.Second)}, spec: Spec{Health: Health{AudioLossSec: 30}}}
	got := s.DebugLines()
	for i, id := range []string{"1", "2", "3"} {
		if !strings.HasPrefix(got[i], "id="+id+" ") {
			t.Fatalf("unsorted debug lines: %v", got)
		}
	}
	for _, part := range []string{"producer=adopted", "up=1m0s", "GAVE_UP", `last_err="encoder exit"`, "tick_age=2s", "data_age=3s/10s", "audio_age=never/off", "fps=20.0/25.0×50%"} {
		if !strings.Contains(got[2], part) {
			t.Errorf("debug line lacks %q: %s", part, got[2])
		}
	}
	if !strings.Contains(got[0], "watchdog: no tick yet") || !strings.Contains(got[1], "producer=fallback") || !strings.Contains(got[1], "audio_age=4s/30s") || !strings.Contains(got[1], "fps=0.0/off") {
		t.Fatalf("debug lines: %v", got)
	}
	if len(s.IDs()) != 3 {
		t.Fatalf("IDs=%v", s.IDs())
	}
}

func TestSpecAndProbeBoundaryValidation(t *testing.T) {
	spec := Spec{Policy: Policy{StopFailures: -1}}
	spec.normalise()
	if spec.Policy.StopFailures != 0 {
		t.Fatal("negative failure limit not normalized")
	}
	for _, src := range []Source{{DriverID: "x", DriverArgs: make([]string, 257)}, {DriverID: "x", DriverProbeArgs: make([]string, 257)}, {DriverArgs: []string{"orphan"}}, {DriverProbeArgs: []string{"orphan"}}} {
		sp := Spec{Sources: []Source{src}}
		if sp.valid() == nil {
			t.Fatalf("invalid source accepted: %+v", src)
		}
	}
	validate := commandValidator("/usr/bin/ffmpeg", "/usr/bin/xc_fanout")
	for _, src := range []Source{{}, {Cmd: "ffmpeg -i x", FallbackCmd: "xc_fanout native-remux"}, {ProbeCmd: "ffprobe -i x"}} {
		if err := validate(src); err != nil {
			t.Fatalf("valid source rejected: %v", err)
		}
	}
	for _, src := range []Source{{Cmd: "sh bad"}, {FallbackCmd: "sh bad"}, {ProbeCmd: "'"}, {ProbeCmd: "cat input"}} {
		if validate(src) == nil {
			t.Fatalf("unsafe source accepted: %+v", src)
		}
	}
	sup := New(func(context.Context, string, string) (Process, error) {
		t.Fatal("must not launch invalid command")
		return nil, nil
	}, nil)
	sup.validate = validate
	if err := sup.Supervise("x", Spec{Sources: []Source{{Cmd: "sh bad"}}}); err == nil {
		t.Fatal("Supervise ignored command validator")
	}
	called := false
	sup.driverProbe = func(_ context.Context, id string, args []string) bool {
		called = true
		return id == "id" && len(args) == 0
	}
	if !sup.probeSource(context.Background(), Source{DriverID: "id", DriverProbeArgs: []string{}}) || !called {
		t.Fatal("structured probe not dispatched")
	}
	if sup.probeSource(context.Background(), Source{DriverID: "id"}) {
		t.Fatal("absent probe args must disable probe")
	}
	if (&AutoRestart{Days: []string{"Monday"}, At: "xx:00"}).due(t0) {
		t.Fatal("malformed schedule fired")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if sleepCtx(ctx, time.Hour) || !sleepCtx(context.Background(), time.Nanosecond) {
		t.Fatal("sleep cancellation/expiry incorrect")
	}
	st := &stream{spec: Spec{Sources: []Source{{Label: "first"}}}, srcIdx: 9}
	if st.currentSource().Label != "first" {
		t.Fatal("invalid current index not repaired")
	}
	if _, ok := st.sourceAt(-1); ok {
		t.Fatal("invalid source index accepted")
	}
}

func TestAdoptedProcessStopsPollingAndClosesResource(t *testing.T) {
	closed, killed := false, false
	p := &adoptedProcess{pid: 42, find: func(int) (string, bool) { return "encoder", true }, sleep: func(context.Context, time.Duration) bool { return false }, closer: func() { closed = true }, kill: func(pid int) { killed = pid == 42 }}
	if p.Wait() != nil {
		t.Fatal("poll stop returned an error")
	}
	p.Kill()
	if !closed || !killed {
		t.Fatal("Kill did not close resource and terminate encoder")
	}
	if readPID("") != 0 {
		t.Fatal("empty PID path not ignored")
	}
	s := New(func(context.Context, string, string) (Process, error) { return nil, nil }, func(string, time.Time) bool { return false })
	st := &stream{sup: s, spec: Spec{}, running: true}
	exited := make(chan error, 1)
	exited <- nil
	confirmed, err := st.awaitData(context.Background(), p, exited, t0, 30, false)
	if confirmed || err == nil || !strings.Contains(err.Error(), "adopted encoder is gone") || st.running {
		t.Fatalf("adopted exit=%v,%v, running=%v", confirmed, err, st.running)
	}
}

func TestDriverConfigIOAndLimits(t *testing.T) {
	if got, err := LoadEncoderConfig(""); err != nil || len(got) != 0 {
		t.Fatalf("empty encoder config=%v,%v", got, err)
	}
	if got, err := LoadDriverConfig(filepath.Join(t.TempDir(), "missing")); err != nil || len(got) != 0 {
		t.Fatalf("missing config=%v,%v", got, err)
	}
	if _, err := loadDriverConfig("\x00", uint32(os.Geteuid())); err == nil {
		t.Fatal("invalid path accepted")
	}
	path := filepath.Join(t.TempDir(), "drivers.json")
	cases := []struct{ body, want string }{{strings.Repeat(" ", maxDriverConfigBytes+1), "exceeds"}, {`{"ok":"relative"}`, "not absolute"}}
	many := map[string]string{}
	for i := 0; i <= maxDrivers; i++ {
		many[strings.Repeat("x", i+1)] = "/bin/true"
	}
	b, _ := json.Marshal(many)
	cases = append(cases, struct{ body, want string }{string(b), "more than"})
	for _, tc := range cases {
		if err := os.WriteFile(path, []byte(tc.body), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := loadDriverConfig(path, uint32(os.Geteuid())); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("config error=%v, want %s", err, tc.want)
		}
	}
	for _, id := range []string{"", strings.Repeat("x", 65)} {
		if validDriverID(id) {
			t.Fatalf("invalid driver id %q accepted", id)
		}
	}
	if err := os.Chmod(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := loadDriverConfig(filepath.Dir(path), uint32(os.Geteuid())); err == nil {
		t.Fatal("directory read error ignored")
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	f.Close()
	real := openDriverConfig
	openDriverConfig = func(string) (*os.File, error) { return f, nil }
	defer func() { openDriverConfig = real }()
	if _, err := loadDriverConfig(path, uint32(os.Geteuid())); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("stat error=%v", err)
	}
}

func TestSupervisorSideEffectsAreBestEffort(t *testing.T) {
	s := New(func(context.Context, string, string) (Process, error) { return nil, nil }, nil)
	dir := t.TempDir()
	st := &stream{id: "5", sup: s, spec: Spec{PIDPath: filepath.Join(dir, "absent", "5.pid"), LogPath: filepath.Join(dir, "absent", "log")}}
	st.writePIDFile(123)
	st.clearSegments()
	st.emit("start", "http://example.test/a")
	if _, err := os.Stat(st.spec.PIDPath); !os.IsNotExist(err) {
		t.Fatalf("failed PID write created file: %v", err)
	}
	file := filepath.Join(dir, "not-directory")
	if err := os.WriteFile(file, nil, 0600); err != nil {
		t.Fatal(err)
	}
	st.spec.PIDPath = filepath.Join(file, "5.pid")
	st.clearSegments()
	segment := filepath.Join(dir, "5_0001.ts")
	if err := os.WriteFile(segment, []byte("old"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0500); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(dir, 0700)
	st.spec.PIDPath = filepath.Join(dir, "5.pid")
	st.clearSegments()
	if _, err := os.Stat(segment); err != nil {
		t.Fatalf("remove failure damaged segment: %v", err)
	}
	os.Chmod(dir, 0700)
	real := openStreamLog
	defer func() { openStreamLog = real }()
	logpath := filepath.Join(dir, "log")
	if err := os.WriteFile(logpath, nil, 0600); err != nil {
		t.Fatal(err)
	}
	for _, closed := range []bool{false, true} {
		f, err := os.Open(logpath)
		if err != nil {
			t.Fatal(err)
		}
		if closed {
			f.Close()
		}
		openStreamLog = func(string, int, os.FileMode) (*os.File, error) { return f, nil }
		st.spec.LogPath = logpath
		st.emit("start", "http://example.test/a")
		if _, err := f.Stat(); !errors.Is(err, os.ErrClosed) {
			t.Fatalf("failed event leaked file: %v", err)
		}
		if b, err := os.ReadFile(logpath); err != nil || len(b) != 0 {
			t.Fatalf("failed event altered file: %q, %v", b, err)
		}
	}
}

func TestLauncherFailureReleasesStderrAndEmptyProcessIsSafe(t *testing.T) {
	if _, err := shellLauncher(context.Background(), "'", ""); err == nil {
		t.Fatal("invalid shell-free command accepted")
	}
	if _, err := probeArguments("'"); err == nil {
		t.Fatal("invalid probe quoting accepted")
	}
	if _, err := splitCommand(`"unfinished`); err == nil {
		t.Fatal("incomplete quote accepted")
	}
	p := &execProcess{cmd: exec.Command("/bin/true")}
	if p.Pid() != 0 {
		t.Fatal("unstarted process has pid")
	}
	p.Kill()
	f, err := os.CreateTemp(t.TempDir(), "stderr")
	if err != nil {
		t.Fatal(err)
	}
	real := openStreamLog
	openStreamLog = func(string, int, os.FileMode) (*os.File, error) { return f, nil }
	defer func() { openStreamLog = real }()
	if _, err := launchArgv(context.Background(), "/absent/encoder", []string{"/absent/encoder"}, "stderr"); err == nil {
		t.Fatal("missing executable started")
	}
	if _, err := f.Stat(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("failed start leaked stderr: %v", err)
	}
	f, err = os.CreateTemp(t.TempDir(), "closed-stderr")
	if err != nil {
		t.Fatal(err)
	}
	f.Close()
	proc, err := launchArgv(context.Background(), "/bin/true", []string{"/bin/true"}, "stderr")
	if err != nil {
		t.Fatal(err)
	}
	if err := proc.Wait(); err != nil {
		t.Fatal(err)
	}
	proc.Kill()
	killProcess(0)
	killProcess(-1)
	killProcess(1 << 30)
}

func TestProbeCancellationHandlesMissingOrUnsignallableGroup(t *testing.T) {
	real := signalProcess
	defer func() { signalProcess = real }()
	for _, failure := range []error{syscall.ESRCH, syscall.EPERM} {
		var called atomic.Bool
		signalProcess = func(pid int, sig syscall.Signal) error {
			called.Store(true)
			if errors.Is(failure, syscall.ESRCH) {
				_ = real(pid, sig)
			}
			return failure
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		ok := runProbe(ctx, "/bin/sleep", []string{"30"})
		cancel()
		if ok || !called.Load() {
			t.Fatalf("cancelled probe=%v, group signalled=%v", ok, called.Load())
		}
	}
	realRead := readProcessCmdline
	defer func() { readProcessCmdline = realRead }()
	readProcessCmdline = func(string) ([]byte, error) { return nil, os.ErrPermission }
	if line, alive := findProcess(os.Getpid()); !alive || line != "" {
		t.Fatalf("unreadable live command=%q,%v", line, alive)
	}
}

func TestWatchWaitsForRegistry(t *testing.T) {
	s := New(func(context.Context, string, string) (Process, error) { return nil, nil }, nil)
	s.healthTick = time.Millisecond
	p := newFakeProcess(100)
	var finish sync.Once
	s.vitals = func(string) (Vitals, bool) { finish.Do(func() { p.exit <- nil }); return Vitals{}, false }
	st := &stream{id: "5", sup: s}
	if got := st.watch(context.Background(), p); got.failed() {
		t.Fatalf("unregistered stream condemned: %+v", got)
	}
}

func TestReleaseInterruptsRetryAndConfirmationSleep(t *testing.T) {
	for _, phase := range []string{"launch failure", "encoder exit", "awaiting data"} {
		t.Run(phase, func(t *testing.T) {
			var attempts, sleeps atomic.Int32
			spawned := make(chan *fakeProcess, 1)
			enteredSleep := make(chan time.Duration, 1)
			leftSleep := make(chan struct{}, 1)
			s := New(func(context.Context, string, string) (Process, error) {
				attempts.Add(1)
				if phase == "launch failure" {
					return nil, errors.New("encoder unavailable")
				}
				p := newFakeProcess(100)
				spawned <- p
				return p, nil
			}, func(string, time.Time) bool { return phase != "awaiting data" })
			s.sleep = func(ctx context.Context, d time.Duration) bool {
				sleeps.Add(1)
				select {
				case enteredSleep <- d:
				default:
				}
				<-ctx.Done()
				select {
				case leftSleep <- struct{}{}:
				default:
				}
				return false
			}
			t.Cleanup(s.ReleaseAll)
			if err := s.Supervise("5", Spec{Sources: []Source{{Cmd: "encoder"}}}); err != nil {
				t.Fatal(err)
			}
			var proc *fakeProcess
			if phase != "launch failure" {
				select {
				case proc = <-spawned:
				case <-time.After(3 * time.Second):
					t.Fatal("encoder was not launched")
				}
				if phase == "encoder exit" {
					waitFor(t, "confirmed start", func() bool { return s.State("5").Confirmed })
					proc.exit <- nil
				}
			}
			select {
			case d := <-enteredSleep:
				want := 5 * time.Second
				if phase == "awaiting data" {
					want = 200 * time.Millisecond
				}
				if d != want {
					t.Fatalf("sleep duration=%s,want%s", d, want)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("supervisor did not enter its sleep")
			}
			s.mu.Lock()
			st := s.procs["5"]
			s.mu.Unlock()
			if !s.Release("5") {
				t.Fatal("release did not find supervised stream")
			}
			select {
			case <-leftSleep:
			default:
				t.Fatal("release returned before cancelled sleep exited")
			}
			select {
			case <-st.done:
			default:
				t.Fatal("release left supervision running")
			}
			if attempts.Load() != 1 || sleeps.Load() != 1 || s.State("5").Supervised {
				t.Fatalf("attempts=%d sleeps=%d state=%+v", attempts.Load(), sleeps.Load(), s.State("5"))
			}
			if proc != nil {
				select {
				case <-proc.done:
				default:
					t.Fatal("release left encoder wait running")
				}
			}
		})
	}
}
