//go:build unix

// SPDX-License-Identifier: AGPL-3.0-or-later
// XC_VM_Fanout — https://github.com/Vateron-Media/XC_VM_Fanout
// See LICENSE and LICENSE-ADDITIONAL-TERMS.md

package supervisor

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/dlog"
)

// CommandLauncher builds the production no-shell launcher. The request's
// argv[0] only selects native-remux versus an allowlisted encoder; executable
// paths always come from daemon startup configuration.
func CommandLauncher(encoder, fanout string, additionalEncoders ...string) Launcher {
	return func(ctx context.Context, cmdline, stderrPath string) (Process, error) {
		bin, argv, err := trustedCommand(cmdline, encoder, fanout, additionalEncoders)
		if err != nil {
			return nil, err
		}
		return launchArgv(ctx, bin, argv, stderrPath)
	}
}

func trustedCommand(line, encoder, fanout string, additionalEncoders []string) (string, []string, error) {
	argv, err := splitCommand(line)
	if err != nil {
		return "", nil, err
	}
	requested := filepath.Clean(argv[0])
	bin := ""
	native := false
	switch {
	case requested == filepath.Clean(encoder), !filepath.IsAbs(requested) && requested == filepath.Base(encoder):
		bin = encoder
	case requested == filepath.Clean(fanout), filepath.Base(requested) == "xc_fanout":
		bin, native = fanout, true
	}
	for _, allowed := range additionalEncoders {
		if requested == filepath.Clean(allowed) {
			bin, native = allowed, false
			break
		}
	}
	if bin == "" {
		return "", nil, fmt.Errorf("monitor executable %q is not allowed", filepath.Base(argv[0]))
	}
	if native {
		// os.Executable may resolve to xc_node; its dispatcher needs this alias.
		if !strings.Contains(filepath.Base(argv[0]), "xc_fanout") {
			argv[0] = "xc_fanout"
		}
	} else {
		argv[0] = bin
	}
	return bin, argv, nil
}

func commandValidator(encoder, fanout string, additionalEncoders ...string) func(Source) error {
	return func(src Source) error {
		for _, line := range []string{src.Cmd, src.FallbackCmd} {
			if line != "" {
				if _, _, err := trustedCommand(line, encoder, fanout, additionalEncoders); err != nil {
					return err
				}
			}
		}
		if src.ProbeCmd != "" {
			_, err := probeArguments(src.ProbeCmd)
			return err
		}
		return nil
	}
}

func CommandDriverLauncher(drivers map[string]string) DriverLauncher {
	return func(ctx context.Context, id string, args []string, stderrPath string) (Process, error) {
		bin, ok := drivers[id]
		if !ok {
			return nil, fmt.Errorf("driver %q is not allowed", id)
		}
		return launchArgv(ctx, bin, append([]string{bin}, args...), stderrPath)
	}
}

// shellLauncher remains the package's test seam; production uses
// CommandLauncher with daemon-configured executable paths.
func shellLauncher(ctx context.Context, cmdline, stderrPath string) (Process, error) {
	argv, err := splitCommand(cmdline)
	if err != nil {
		return nil, err
	}
	return launchArgv(ctx, argv[0], argv, stderrPath)
}

func launchArgv(ctx context.Context, bin string, argv []string, stderrPath string) (Process, error) {
	// exec.Command, NOT exec.CommandContext. CommandContext kills the process
	// when ctx is cancelled, and this ctx dies with the supervisor -- so a daemon
	// shutdown would take every encoder on the node with it, and the survivor
	// adoption in adopt.go could never fire on the case it exists for: a planned
	// daemon upgrade. The encoder is killed explicitly (Kill, from Release or a
	// health verdict) and is otherwise left alone, so stopping the daemon leaves
	// the channels on air for the next one to adopt.
	_ = ctx
	cmd := exec.Command(bin, argv[1:]...)
	cmd.Args[0] = argv[0]

	// Give the encoder its own process group, so a kill can take down anything
	// it spawned rather than leaving strays behind holding the source open.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	var errFile *os.File
	if stderrPath != "" {
		f, err := openStreamLog(stderrPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
		if err == nil {
			if err = f.Chmod(0o600); err == nil {
				errFile, cmd.Stderr = f, f
			} else {
				dlog.Errorf("monitor", "chmod encoder stderr path=%s: %v", stderrPath, err)
				dlog.Close("monitor", stderrPath, f)
			}
		} else {
			dlog.Errorf("monitor", "open encoder stderr path=%s: %v", stderrPath, err)
		}
		// A stderr file we cannot open is not a reason to refuse to start the
		// stream; it just means this run is not logged to it.
	}

	if err := cmd.Start(); err != nil {
		if errFile != nil {
			return nil, errors.Join(err, errFile.Close())
		}
		return nil, err
	}
	return &execProcess{cmd: cmd, errFile: errFile}, nil
}

func splitCommand(line string) ([]string, error) {
	var out []string
	var word strings.Builder
	quote := byte(0)
	escaped := false
	started := false
	flush := func() {
		if started {
			out = append(out, word.String())
			word.Reset()
			started = false
		}
	}
	for i := 0; i < len(line); i++ {
		c := line[i]
		if escaped {
			word.WriteByte(c)
			escaped = false
			continue
		}
		if c == '\\' && quote != '\'' {
			if i+1 < len(line) {
				next := line[i+1]
				if next == '\n' {
					i++
					continue
				}
				if quote == '"' && !strings.ContainsRune("$`\"\\", rune(next)) {
					word.WriteByte(c)
					started = true
					continue
				}
			}
			escaped = true
			started = true
			continue
		}
		if quote != 0 {
			if c == quote {
				quote = 0
			} else {
				word.WriteByte(c)
			}
			continue
		}
		switch c {
		case '\'', '"':
			quote = c
			started = true
		case ' ', '\t', '\r', '\n':
			flush()
		case ';', '|', '&', '<', '>':
			return nil, fmt.Errorf("monitor command contains shell operator %q", c)
		default:
			word.WriteByte(c)
			started = true
		}
	}
	if escaped || quote != 0 {
		return nil, errors.New("monitor command has incomplete quoting")
	}
	flush()
	if len(out) == 0 {
		return nil, errors.New("empty command")
	}
	return out, nil
}

// CommandProber builds the production no-shell probe. Only the ffprobe
// arguments supplied by the panel are retained; the executable is derived from
// the daemon-configured encoder path.
func CommandProber(encoder string) Prober {
	probe := filepath.Join(filepath.Dir(encoder), "ffprobe")
	if filepath.Dir(encoder) == "." {
		probe = "ffprobe"
	}
	return func(ctx context.Context, line string) bool {
		args, err := probeArguments(line)
		if err != nil {
			return false
		}
		return runProbe(ctx, probe, args)
	}
}

func probeArguments(line string) ([]string, error) {
	argv, err := splitCommand(line)
	if err != nil {
		return nil, err
	}
	for i, arg := range argv {
		if filepath.Base(arg) == "ffprobe" {
			return argv[i+1:], nil
		}
	}
	return nil, errors.New("monitor probe has no ffprobe command")
}

func CommandDriverProber(drivers map[string]string) DriverProber {
	return func(ctx context.Context, id string, args []string) bool {
		bin, ok := drivers[id]
		return ok && runProbe(ctx, bin, append([]string(nil), args...))
	}
}

var signalProcess = syscall.Kill
var readProcessCmdline = os.ReadFile
var killEncoderProcess = (*os.Process).Kill

func runProbe(ctx context.Context, bin string, args []string) bool {
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	c := exec.CommandContext(ctx, bin, args...)
	c.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	c.Cancel = func() error {
		if err := signalProcess(-c.Process.Pid, syscall.SIGKILL); err != nil {
			if errors.Is(err, syscall.ESRCH) {
				return os.ErrProcessDone
			}
			return c.Process.Kill()
		}
		return nil
	}
	c.WaitDelay = probeWaitDelay
	return c.Run() == nil
}

// execProcess adapts exec.Cmd to Process. Wait is guarded by a Once because the
// startup-confirmation path and the watch path both want to wait on the same
// process, and exec.Cmd allows Wait exactly once.
type execProcess struct {
	cmd     *exec.Cmd
	errFile *os.File

	once sync.Once
	err  error
	done chan struct{}
	init sync.Once
}

func (p *execProcess) Pid() int {
	if p.cmd.Process == nil {
		return 0
	}
	return p.cmd.Process.Pid
}

func (p *execProcess) Wait() error {
	p.init.Do(func() { p.done = make(chan struct{}) })
	p.once.Do(func() {
		p.err = p.cmd.Wait()
		if p.errFile != nil {
			if err := p.errFile.Close(); err != nil {
				p.err = errors.Join(p.err, fmt.Errorf("close encoder stderr path=%s: %w", p.errFile.Name(), err))
			}
		}
		close(p.done)
	})
	<-p.done
	return p.err
}

// Kill ends the encoder and everything it started, then lets Wait reap it.
// Safe on an already-dead process.
func (p *execProcess) Kill() {
	if p.cmd.Process == nil {
		return
	}
	pid := p.cmd.Process.Pid
	// Negative pid = the whole process group we created in Setpgid.
	if err := signalProcess(-pid, syscall.SIGKILL); err != nil {
		if !errors.Is(err, syscall.ESRCH) {
			dlog.Errorf("monitor", "kill encoder group pid=%d: %v", pid, err)
		}
		if err := killEncoderProcess(p.cmd.Process); err != nil && !errors.Is(err, os.ErrProcessDone) {
			dlog.Errorf("monitor", "kill encoder pid=%d: %v", pid, err)
		}
	}
}

// shellProber runs a source-reachability probe and reports whether it
// succeeded. The command is the panel's own ffprobe invocation, carrying that
// stream's fetch arguments; a zero exit means the source answered with something
// ffprobe could read.
//
// Bounded twice over: by probeTimeout here and by ctx, so a hung probe can never
// stall the health loop that called it. Output is discarded — the only question
// being asked is whether the source is there.
func shellProber(ctx context.Context, cmd string) bool {
	argv, err := splitCommand(cmd)
	if err != nil {
		return false
	}
	return runProbe(ctx, argv[0], argv[1:])
}

// probeWaitDelay bounds how long a cancelled probe may be waited on after its
// group has been signalled. A probe answers a yes/no question; nothing about it
// is worth holding the watch loop for.
const probeWaitDelay = 2 * time.Second

// findProcess reports a pid's command line and whether it is alive.
//
// Liveness is signal 0, which the kernel answers without delivering anything.
// The command line comes from /proc/<pid>/cmdline, whose arguments are
// NUL-separated; they are joined with spaces so a caller can match a substring
// against it. Both are needed together: a live pid alone proves nothing, because
// pids are recycled and the number in a stale pid file may belong to anything by
// the time the daemon comes back.
func findProcess(pid int) (string, bool) {
	if pid <= 0 {
		return "", false
	}
	// Signal 0 checks for existence and permission without touching the process.
	if err := syscall.Kill(pid, 0); err != nil {
		return "", false
	}
	b, err := readProcessCmdline("/proc/" + strconv.Itoa(pid) + "/cmdline")
	if err != nil {
		// Alive but unreadable (a different user, or no procfs). Report it alive
		// with no command line, so an AdoptMatch can never spuriously match.
		return "", true
	}
	return strings.ReplaceAll(strings.TrimRight(string(b), "\x00"), "\x00", " "), true
}

// killProcess ends an adopted encoder and the group it leads. An adopted process
// is not our child, so there is nothing to reap afterwards.
func killProcess(pid int) {
	if pid <= 0 {
		return
	}
	if err := signalProcess(-pid, syscall.SIGKILL); err != nil {
		if !errors.Is(err, syscall.ESRCH) {
			dlog.Errorf("monitor", "kill adopted encoder group pid=%d: %v", pid, err)
		}
		if err := signalProcess(pid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
			dlog.Errorf("monitor", "kill adopted encoder pid=%d: %v", pid, err)
		}
	}
}
