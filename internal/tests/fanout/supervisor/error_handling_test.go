//go:build unix

package supervisor

import (
	"bytes"
	"context"
	"errors"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/dlog"
)

func TestOperationalFailuresAreLoggedWithoutDebug(t *testing.T) {
	var logs bytes.Buffer
	oldLog := log.Writer()
	log.SetOutput(&logs)
	defer log.SetOutput(oldLog)
	dlog.Enable(false)
	oldExe, oldMarshal := supervisorExecutable, marshalStreamLog
	defer func() { supervisorExecutable, marshalStreamLog = oldExe, oldMarshal }()
	supervisorExecutable = func() (string, error) { return "", os.ErrPermission }
	sup := New(nil, nil)
	st := &stream{id: "invalid", sup: sup, spec: baseSpec(t.TempDir())}
	st.emit("start", "")
	st.id = "7"
	marshalStreamLog = func(any) ([]byte, error) { return nil, os.ErrPermission }
	st.emit("start", "")
	if _, err := os.Stat(st.spec.LogPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("failed JSON was written", err)
	}
	if !strings.Contains(logs.String(), "resolve native") || !strings.Contains(logs.String(), "invalid stream ID") || !strings.Contains(logs.String(), "encode stream log") {
		t.Fatal(logs.String())
	}
}
func TestEncoderCleanupKeepsCloseFailureAndLogsKillFailure(t *testing.T) {
	var logs bytes.Buffer
	oldLog := log.Writer()
	log.SetOutput(&logs)
	defer log.SetOutput(oldLog)
	dlog.Enable(false)
	p, err := launchArgv(context.Background(), "/bin/true", []string{"/bin/true"}, filepath.Join(t.TempDir(), "absent", "stderr"))
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Wait(); err != nil {
		t.Fatal(err)
	}
	if _, err := launchArgv(context.Background(), "/missing-encoder", []string{"/missing-encoder"}, ""); err == nil {
		t.Fatal("missing executable accepted")
	}
	cmd := exec.Command("/bin/true")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	f, err := os.CreateTemp(t.TempDir(), "stderr")
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if err := (&execProcess{cmd: cmd, errFile: f}).Wait(); !errors.Is(err, os.ErrClosed) {
		t.Fatal("close failure lost", err)
	}
	oldSignal, oldKill := signalProcess, killEncoderProcess
	defer func() { signalProcess, killEncoderProcess = oldSignal, oldKill }()
	signalProcess = func(int, syscall.Signal) error { return syscall.EPERM }
	killEncoderProcess = func(*os.Process) error { return syscall.EPERM }
	// Both kill operations are intercepted: the test process cannot be signalled.
	(&execProcess{cmd: &exec.Cmd{Process: &os.Process{Pid: os.Getpid()}}}).Kill()
	killProcess(os.Getpid())
	if !strings.Contains(logs.String(), "kill encoder pid=") || !strings.Contains(logs.String(), "kill adopted encoder pid=") || !strings.Contains(logs.String(), "open encoder stderr") {
		t.Fatal(logs.String())
	}
}
