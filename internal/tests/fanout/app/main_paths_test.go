package fanoutcmd

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestDaemonCoverageChild(t *testing.T) {
	encoded := os.Getenv("FANOUT_MAIN_TEST_ARGS")
	if encoded == "" {
		return
	}
	var args []string
	if err := json.Unmarshal([]byte(encoded), &args); err != nil {
		t.Fatal(err)
	}
	flag.CommandLine = flag.NewFlagSet("xc_fanout", flag.ExitOnError)
	flag.CommandLine.Usage = func() { flag.Usage() }
	os.Args = append([]string{"xc_fanout"}, args...)
	if os.Getenv("FANOUT_MAIN_CLOSED_STDIN") == "1" {
		os.Stdin.Close()
	}
	if os.Getenv("FANOUT_MAIN_FAIL_SHUTDOWN") == "1" {
		shutdownHTTP = func(*http.Server, context.Context) error { return context.DeadlineExceeded }
	}
	if os.Getenv("FANOUT_MAIN_CLOSED_LOG") == "1" {
		os.Stderr.Close()
	}
	if os.Getenv("FANOUT_MAIN_FAIL_ACCEPT") == "1" {
		listenUnixSocket = func(network, address string) (net.Listener, error) {
			ln, err := net.Listen(network, address)
			if err != nil {
				return nil, err
			}
			return failedAcceptListener{ln}, nil
		}
	}
	Main("test-main-version")
}

func daemonCoverageCommand(t *testing.T, args []string, logPath string) (*exec.Cmd, *bytes.Buffer) {
	t.Helper()
	encoded, err := json.Marshal(args)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestDaemonCoverageChild$", "-test.paniconexit0=false")
	cmd.Env = append(os.Environ(), "FANOUT_MAIN_TEST_ARGS="+string(encoded), "GOMEMLIMIT=off", "GOGC=", "XC_FANOUT_DEBUG=")
	if cover := flag.Lookup("test.gocoverdir"); cover != nil && cover.Value.String() != "" {
		cmd.Args = append(cmd.Args, "-test.gocoverdir="+cover.Value.String())
		cmd.Env = append(cmd.Env, "GOCOVERDIR="+cover.Value.String())
	}
	output := new(bytes.Buffer)
	cmd.Stdout = output
	if logPath != "" {
		f, err := os.Create(logPath)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { f.Close() })
		cmd.Stderr = f
	} else {
		cmd.Stderr = output
	}
	return cmd, output
}

func TestDaemonUsageAndStartupFailures(t *testing.T) {
	dir := t.TempDir()
	badConfig := filepath.Join(dir, "bad-config")
	if err := os.WriteFile(badConfig, []byte("not json"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		args []string
		code int
		want string
	}{
		{"version", []string{"-version"}, 0, "test-main-version"},
		{"help", []string{"-h"}, 0, attribution},
		{"positional", []string{"status"}, 2, "unknown command"},
		{"remux help", []string{"remux", "-h"}, 0, "usage: xc_fanout remux"},
		{"driver config", []string{"-driver-config", badConfig}, 1, "driver config:"},
		{"encoder config", []string{"-encoder-config", badConfig}, 1, "encoder config:"},
		{"client socket", []string{"-sock", filepath.Join(badConfig, "http.sock")}, 1, "create ingest directory"},
		{"control socket", []string{"-ctl", filepath.Join(badConfig, "ctl.sock")}, 1, "remove stale socket"},
		{"manifest directory", []string{"-filesdir", filepath.Join(badConfig, "files")}, 1, "create manifest directory"},
		{"missing input", []string{"-id", "1", "-in", filepath.Join(dir, "missing-input")}, 1, "open "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			work, err := os.MkdirTemp("", "fanout-boot-")
			if err != nil {
				t.Fatal(err)
			}
			defer os.RemoveAll(work)
			args := []string{"-config", "", "-driver-config", "", "-encoder-config", "", "-sock", filepath.Join(work, "http.sock")}
			if tc.args[0] == "remux" {
				args = tc.args
			} else {
				args = append(args, tc.args...)
			}
			cmd, output := daemonCoverageCommand(t, args, "")
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- cmd.Wait() }()
			select {
			case <-done:
			case <-ctx.Done():
				cmd.Process.Kill()
				<-done
				t.Fatalf("daemon did not exit: %s", output.String())
			}
			if got := cmd.ProcessState.ExitCode(); got != tc.code || !strings.Contains(output.String(), tc.want) {
				t.Fatalf("exit=%d want=%d output=%s", got, tc.code, output.String())
			}
		})
	}
	t.Run("closed log", func(t *testing.T) {
		cmd, _ := daemonCoverageCommand(t, []string{}, "")
		cmd.Env = append(cmd.Env, "FANOUT_MAIN_CLOSED_LOG=1")
		if err := cmd.Run(); err == nil || cmd.ProcessState.ExitCode() != 1 {
			t.Fatalf("closed log: %v", err)
		}
	})
	t.Run("listener failure", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "failed.sock")
		cmd, output := daemonCoverageCommand(t, []string{"-sock", path, "-config", "", "-driver-config", "", "-encoder-config", ""}, "")
		cmd.Env = append(cmd.Env, "FANOUT_MAIN_FAIL_ACCEPT=1")
		if err := cmd.Run(); err == nil || cmd.ProcessState.ExitCode() != 1 || !strings.Contains(output.String(), "fixture accept failure") {
			t.Fatalf("listener exit: %v %s", err, output.String())
		}
	})
}

func TestDaemonBootAndGracefulStop(t *testing.T) {
	for i, mode := range []string{"minimal", "full", "supervised", "bad config", "bad gateway", "bad front", "file input", "stdin input", "source input", "debug all", "debug category", "file read error", "stdin read error", "shutdown error"} {
		t.Run(mode, func(t *testing.T) {
			dir, err := os.MkdirTemp("", "fanout-live-")
			if err != nil {
				t.Fatal(err)
			}
			defer os.RemoveAll(dir)
			client := filepath.Join(dir, "http.sock")
			args := []string{"-sock", client, "-config", "", "-driver-config", "", "-encoder-config", "", "-debug-stats", "0"}
			ready := "xc_fanout listening on unix:"
			switch mode {
			case "full":
				cp, kp := filepath.Join(dir, "cert"), filepath.Join(dir, "key")
				writeCert(t, cp, kp)
				hp, sp := filepath.Join(dir, "http.conf"), filepath.Join(dir, "https.conf")
				os.WriteFile(hp, []byte(fmt.Sprintf("listen %d;", freePort(t))), 0600)
				os.WriteFile(sp, nil, 0600)
				args = append(args, "-config", filepath.Join(dir, "config.json"), "-ctl", filepath.Join(dir, "ctl.sock"), "-gw", filepath.Join(dir, "gw.sock"), "-gw-state", "", "-gw-policy", "", "-front", "yes", "-front-cert", cp, "-front-key", kp, "-front-nginx", "", "-front-ports-http", hp, "-front-ports-https", sp)
				ready = "front: serving the node listen set"
			case "bad config":
				path := filepath.Join(dir, "config.json")
				os.WriteFile(path, []byte("{"), 0600)
				args = append(args, "-config", path)
			case "supervised":
				path := filepath.Join(dir, "config.json")
				if err := os.WriteFile(path, []byte(`{"supervise":true}`), 0600); err != nil {
					t.Fatal(err)
				}
				args = append(args, "-config", path, "-ctl", filepath.Join(dir, "ctl.sock"), "-ffmpeg", "/bin/sleep")
				ready = "ctl.sock"
			case "bad gateway":
				args = append(args, "-gw", filepath.Join(dir, "missing", "bad", strings.Repeat("x", 120)), "-gw-state", "")
				ready = "PHP serves /hls/ and /key/"
			case "bad front":
				args = append(args, "-front", "yes", "-front-cert", filepath.Join(dir, "missing"), "-gw-state", "")
				ready = "nginx keeps serving"
			case "file input":
				input := filepath.Join(dir, "input.ts")
				os.WriteFile(input, bytes.Repeat([]byte{0x47}, 188*8), 0600)
				args = append(args, "-id", "1", "-in", input)
				ready = "ingest for id=1 finished"
			case "stdin input":
				args = append(args, "-id", "1", "-in", "-")
				ready = "ingest for id=1 finished"
			case "file read error":
				args = append(args, "-id", "1", "-in", dir)
				ready = "read path="
			case "stdin read error":
				args = append(args, "-id", "1", "-in", "-")
				ready = "read stdin:"
			case "shutdown error":
				args = append(args, "-gw", filepath.Join(dir, "gw.sock"), "-gw-state", "", "-gw-policy", "")
			case "source input":
				origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(503) }))
				defer origin.Close()
				args = append(args, "-id", "1", "-source", origin.URL, "-ua", "coverage-agent", "-cookie", "a=b")
			case "debug all":
				args = append(args, "-debug")
			case "debug category":
				args = append(args, "-debug-cats", "boot")
			}
			logPath := filepath.Join(dir, fmt.Sprintf("log-%d", i))
			cmd, output := daemonCoverageCommand(t, args, logPath)
			if mode == "stdin read error" {
				cmd.Env = append(cmd.Env, "FANOUT_MAIN_CLOSED_STDIN=1")
			}
			if mode == "shutdown error" {
				cmd.Env = append(cmd.Env, "FANOUT_MAIN_FAIL_SHUTDOWN=1")
			}
			cmd.Stdin = bytes.NewReader(nil)
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { cmd.Process.Kill() })
			done := make(chan error, 1)
			go func() { done <- cmd.Wait() }()
			deadline := time.Now().Add(10 * time.Second)
			for {
				b, _ := os.ReadFile(logPath)
				if strings.Contains(string(b), ready) {
					break
				}
				select {
				case err := <-done:
					t.Fatalf("daemon exited before ready: %v %s %s", err, b, output.String())
				default:
				}
				if time.Now().After(deadline) {
					t.Fatalf("daemon never ready: %s", b)
				}
				time.Sleep(10 * time.Millisecond)
			}
			if !socketAnswers(client) {
				t.Fatal("client socket unavailable after startup")
			}
			if mode == "supervised" {
				ctlPath := filepath.Join(dir, "ctl.sock")
				transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
					return (&net.Dialer{}).DialContext(ctx, "unix", ctlPath)
				}}
				defer transport.CloseIdleConnections()
				ctl := &http.Client{Transport: transport, Timeout: time.Second}
				req, _ := http.NewRequest("PUT", "http://unix/monitor/1", strings.NewReader(`{"sources":[{"cmd":"sleep 30"}],"policy":{"start_timeout_sec":30}}`))
				res, err := ctl.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				res.Body.Close()
				if res.StatusCode != 204 {
					t.Fatalf("hand-over status %d", res.StatusCode)
				}
				encoderPID := 0
				t.Cleanup(func() {
					if encoderPID > 0 {
						_ = syscall.Kill(-encoderPID, syscall.SIGKILL)
					}
				})
				for {
					res, err := ctl.Get("http://unix/monitor/1")
					if err != nil {
						t.Fatal(err)
					}
					var state struct {
						Running bool `json:"running"`
						PID     int  `json:"pid"`
					}
					err = json.NewDecoder(res.Body).Decode(&state)
					res.Body.Close()
					if err != nil {
						t.Fatal(err)
					}
					if state.Running && state.PID > 0 {
						encoderPID = state.PID
						break
					}
					if time.Now().After(deadline) {
						t.Fatal("handed-over encoder never started")
					}
					time.Sleep(10 * time.Millisecond)
				}
			}
			if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-done:
				if err != nil {
					b, _ := os.ReadFile(logPath)
					t.Fatalf("shutdown: %v %s %s", err, b, output.String())
				}
			case <-time.After(10 * time.Second):
				t.Fatal("daemon did not stop")
			}
			if socketAnswers(client) {
				t.Fatal("client socket still listening after shutdown")
			}
			if mode == "shutdown error" {
				b, err := os.ReadFile(logPath)
				if err != nil || !strings.Contains(string(b), "gateway: context deadline exceeded") || !strings.Contains(string(b), "HTTP surface: context deadline exceeded") {
					t.Fatalf("shutdown errors hidden: %v %s", err, b)
				}
			}
			if mode == "supervised" {
				b, _ := os.ReadFile(logPath)
				if !strings.Contains(string(b), "detached 1 encoder") {
					t.Fatalf("encoder was not detached: %s", b)
				}
			}
		})
	}
}
