package agentcmd

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	cc "github.com/Vateron-Media/XC_VM_Fanout/internal/agent/crypto"
	clusteragent "github.com/Vateron-Media/XC_VM_Fanout/internal/agent/runtime"
)

const mainTestUUID = "0f8fad5b-d9cb-469f-a165-70867728950e"

func TestAgentMainChild(t *testing.T) {
	encoded := os.Getenv("XC_AGENT_MAIN_ARGS")
	if encoded == "" {
		return
	}
	var args []string
	if err := json.Unmarshal([]byte(encoded), &args); err != nil {
		t.Fatal(err)
	}
	os.Args = append([]string{"xc_agent"}, args...)
	if mode := os.Getenv("XC_AGENT_RUN_RESULT"); mode != "" {
		runAgent = func(a *clusteragent.Agent, ctx context.Context) error {
			if a.Client == nil || a.Version != "cli-test" || a.Interval < time.Second || a.Interval > 3*time.Second || a.Telemetry == nil || a.Exec == nil || a.Types == nil {
				t.Fatalf("incomplete run configuration: %+v", a)
			}
			dir := filepath.Dir(a.FlowsFile)
			if a.SocketPath != filepath.Join(dir, "agent.sock") || a.LeaseFile != filepath.Join(dir, clusteragent.LeaseStateFile) || a.ReplicaDir != filepath.Join(dir, "replica") || a.ArtefactDir != filepath.Join(dir, "artefacts") {
				t.Fatal("state paths not colocated")
			}
			serve := os.Getenv("XC_AGENT_EXPECT_SERVE") == "1"
			if serve != (a.Apply == nil) || serve != a.NodeRootGo || serve != (a.GatewayPolicyFile != "") {
				t.Fatal("serve-only configuration not applied")
			}
			if a.SelfHealRepo != "" || a.FfmpegRepo != "" || a.CertbotWebroot != "" {
				t.Fatal("updaters enabled by fixture")
			}
			fmt.Println("run configuration OK")
			switch mode {
			case "nil":
				return nil
			case "canceled":
				return context.Canceled
			case "stop":
				return clusteragent.ErrStop
			default:
				return errors.New("test run failure")
			}
		}
	}
	if os.Getenv("XC_AGENT_ENROL_SUCCESS") == "1" {
		enrolByCode = func(ctx context.Context, path, code, agent string, force bool, onSAS func(string)) error {
			if code != "test-code" || agent != "xc_agent/cli-test" || !force {
				t.Fatal("enrol arguments")
			}
			onSAS("TEST-SAS")
			return nil
		}
	}
	Main("cli-test")
}

func agentCommand(t *testing.T, args []string, input string, extra ...string) (*exec.Cmd, *bytes.Buffer) {
	t.Helper()
	encoded, err := json.Marshal(args)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestAgentMainChild$", "-test.paniconexit0=false")
	cmd.Env = append(os.Environ(), append([]string{"XC_AGENT_MAIN_ARGS=" + string(encoded)}, extra...)...)
	if cover := flag.Lookup("test.gocoverdir"); cover != nil && cover.Value.String() != "" {
		cmd.Args = append(cmd.Args, "-test.gocoverdir="+cover.Value.String())
		cmd.Env = append(cmd.Env, "GOCOVERDIR="+cover.Value.String())
	}
	output := new(bytes.Buffer)
	cmd.Stdout, cmd.Stderr = output, output
	cmd.Stdin = strings.NewReader(input)
	return cmd, output
}

func runAgentCommand(t *testing.T, args []string, input string, code int, want string, extra ...string) string {
	t.Helper()
	cmd, out := agentCommand(t, args, input, extra...)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		got := 0
		if err != nil {
			var exit *exec.ExitError
			if !errors.As(err, &exit) {
				t.Fatal(err)
			}
			got = exit.ExitCode()
		}
		if got != code || !strings.Contains(out.String(), want) {
			t.Fatalf("%v: code %d want %d, output %s (want %q)", args, got, code, out, want)
		}
	case <-time.After(10 * time.Second):
		cmd.Process.Kill()
		<-done
		t.Fatalf("command timed out: %v", args)
	}
	return out.String()
}

func saveCLIState(t *testing.T, path string, panel []byte, urls []string) {
	t.Helper()
	st := clusteragent.NewState(path)
	st.NodeUUID, st.NodeSignSeed, st.PanelSignPub, st.MainURLs = mainTestUUID, make([]byte, 32), panel, urls
	if err := st.Save(); err != nil {
		t.Fatal(err)
	}
}
func TestAgentUsageAndCommandFailures(t *testing.T) {
	dir := t.TempDir()
	state := filepath.Join(dir, "missing.json")
	for _, tc := range []struct {
		name  string
		args  []string
		stdin string
		code  int
		want  string
	}{
		{"version", []string{"version"}, "", 0, "cli-test\nfeatures:"},
		{"unknown", []string{"unknown"}, "", 2, "unknown command"},
		{"keygen", []string{"keygen", "-state", state}, "", 1, "node uuid"},
		{"probe key", []string{"probe", "-panel-pub", "bad"}, "", 1, "panel key:"},
		{"probe transport", []string{"probe", "-panel-pub", "00", "-url", "bad"}, "", 1, "no MAIN URL answered"},
		{"install json", []string{"install", "-state", state}, "{", 1, "xc_agent install:"},
		{"install state", []string{"install", "-state", state}, "{}", 1, "xc_agent install:"},
		{"enrol usage", []string{"enrol", "-state", state}, "", 1, "usage: xc_agent enrol"},
		{"enrol code", []string{"enrol", "-state", state, "bad"}, "", 1, "not an enrolment code"},
		{"lease missing", []string{"lease", "-state", state}, "", 1, "xc_agent lease:"},
		{"role", []string{"run", "-state", state, "-role", "invalid"}, "", 1, "unknown role"},
		{"state", []string{"-state", state}, "", 1, "xc_agent:"},
	} {
		t.Run(tc.name, func(t *testing.T) { runAgentCommand(t, tc.args, tc.stdin, tc.code, tc.want) })
	}
	var m multiFlag
	if err := m.Set("first"); err != nil {
		t.Fatal(err)
	}
	m.Set("second")
	if m.String() != "first,second" {
		t.Fatal(m.String())
	}
}

func TestAgentKeygenInstallAndLease(t *testing.T) {
	state := filepath.Join(t.TempDir(), "agent.json")
	out := runAgentCommand(t, []string{"keygen", "-state", state, "-uuid", mainTestUUID}, "", 0, `"node_uuid"`)
	var key clusteragent.KeygenResult
	// The test runner appends PASS after the command JSON.
	if err := json.NewDecoder(strings.NewReader(out)).Decode(&key); err != nil {
		t.Fatal(err)
	}
	panel := ed25519.NewKeyFromSeed(make([]byte, 32))
	doc, _ := json.Marshal(cc.Token{V: 1, Typ: "xcvm-token", NodeUUID: mainTestUUID, ServerID: 3, Epoch: 1, T: strings.Repeat("01", 32)})
	body := binary.BigEndian.AppendUint32(nil, uint32(len(doc)))
	body = append(body, doc...)
	body = append(body, ed25519.Sign(panel, cc.PanelSigInput("tok", doc))...)
	ephPub, err := hex.DecodeString(key.EphPub)
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := cc.Seal(ephPub, "token", mainTestUUID, body)
	if err != nil {
		t.Fatal(err)
	}
	data, _ := json.Marshal(clusteragent.InstallData{ServerID: 3, PanelSignPub: panel.Public().(ed25519.PublicKey), MainURLs: []string{"http://127.0.0.1/cluster/v1/"}, Epoch: 1, TokenSealed: sealed})
	runAgentCommand(t, []string{"install", "-state", state}, string(data), 0, "OK")
	installed, err := clusteragent.LoadState(state)
	if err != nil || len(installed.Epochs) != 1 {
		t.Fatalf("not installed: %+v %v", installed, err)
	}
	runAgentCommand(t, []string{"lease", "-state", state}, "", 0, "lease: none")
}

func TestAgentHealthAndProbeSignedMain(t *testing.T) {
	panel := ed25519.NewKeyFromSeed(make([]byte, 32))
	pub := panel.Public().(ed25519.PublicKey)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/cluster/v1/health" {
			http.NotFound(w, r)
			return
		}
		body := []byte(`{"main":"ready"}`)
		w.Header().Set(cc.HPanelSig, base64.RawURLEncoding.EncodeToString(ed25519.Sign(panel, cc.PanelSigInput("hlt", body))))
		w.Write(body)
	}))
	defer server.Close()
	state := filepath.Join(t.TempDir(), "state.json")
	saveCLIState(t, state, pub, []string{":bad", server.URL + cc.PathPrefix})
	runAgentCommand(t, []string{"probe", "-panel-pub", hex.EncodeToString(pub), "-url", server.URL + cc.PathPrefix}, "", 0, "OK "+server.URL)
	runAgentCommand(t, []string{"health", "-state", state}, "", 0, `OK {"main":"ready"}`)
	saveCLIState(t, state, pub, []string{":bad"})
	runAgentCommand(t, []string{"health", "-state", state}, "", 1, "no MAIN URL answered with a valid health document")
}

func TestAgentRunResultAndServeOnlyWiring(t *testing.T) {
	state := filepath.Join(t.TempDir(), "state.json")
	saveCLIState(t, state, make([]byte, 32), nil)
	for _, mode := range []string{"nil", "canceled", "stop", "error"} {
		for _, serve := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/serve-%t", mode, serve), func(t *testing.T) {
				args := []string{"run", "-state", state, "-relay-addr", "", "-signals", "", "-flood-dir", "", "-tmp", "", "-playlist", "", "-fanout-ctl", "", "-selfheal-repo", "", "-ffmpeg-repo", "", "-certbot-webroot", "", "-console", filepath.Join(filepath.Dir(state), "missing-console.php"), "-interval", "10s"}
				if serve {
					args = append(args, "-serve-only", "-gateway-policy", filepath.Join(filepath.Dir(state), "policy.json"))
				}
				code, want := 0, "stopped"
				if mode == "stop" {
					code, want = 3, "stopped by MAIN"
				}
				if mode == "error" {
					code, want = 1, "test run failure"
				}
				runAgentCommand(t, args, "", code, want, "XC_AGENT_RUN_RESULT="+mode, fmt.Sprintf("XC_AGENT_EXPECT_SERVE=%d", map[bool]int{false: 0, true: 1}[serve]))
			})
		}
	}
}

func TestAgentEnrolSuccessShowsSASAndClearsStoppedMarker(t *testing.T) {
	dir := t.TempDir()
	exe := filepath.Join(dir, "agent-test")
	source, err := os.Open(os.Args[0])
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	target, err := os.OpenFile(exe, os.O_CREATE|os.O_WRONLY, 0700)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(target, source); err != nil {
		t.Fatal(err)
	}
	if err := target.Close(); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(dir, "stopped")
	if err := os.WriteFile(marker, nil, 0600); err != nil {
		t.Fatal(err)
	}
	cmd, out := agentCommand(t, []string{"enrol", "-state", filepath.Join(dir, "state.json"), "-force", "test-code"}, "", "XC_AGENT_ENROL_SUCCESS=1")
	cmd.Path, cmd.Args[0] = exe, exe
	if err := cmd.Run(); err != nil || !strings.Contains(out.String(), "TEST-SAS") || !strings.Contains(out.String(), "OK") {
		t.Fatalf("enrol %v %s", err, out)
	}
	if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stopped marker survives: %v", err)
	}
}

func TestMainRoleStartupAndProxyLifecycle(t *testing.T) {
	for _, identity := range []bool{false, true} {
		t.Run(fmt.Sprintf("identity-%t", identity), func(t *testing.T) {
			dir := t.TempDir()
			state := filepath.Join(dir, "main_agent.json")
			if identity {
				if _, err := clusteragent.Keygen(state, mainTestUUID); err != nil {
					t.Fatal(err)
				}
				doc, _ := json.Marshal(clusteragent.MainIdentity{V: 1, ServerID: 1, NodeUUID: mainTestUUID, Gen: 1, PanelSignPub: make([]byte, 32)})
				if err := os.WriteFile(filepath.Join(dir, "main.json"), doc, 0600); err != nil {
					t.Fatal(err)
				}
			}
			cmd, out := agentCommand(t, []string{"run", "-role", "main", "-state", state, "-relay-addr", "127.0.0.1:0"}, "")
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- cmd.Wait() }()
			deadline := time.Now().Add(5 * time.Second)
			ready := false
			for time.Now().Before(deadline) {
				if _, err := os.Stat(filepath.Join(dir, clusteragent.RelayKeyFile)); err == nil {
					ready = true
					break
				}
				select {
				case err := <-done:
					t.Fatalf("early exit %v %s", err, out)
				default:
				}
				time.Sleep(10 * time.Millisecond)
			}
			if !ready {
				cmd.Process.Kill()
				<-done
				t.Fatalf("proxy did not publish key: %s", out)
			}
			cmd.Process.Signal(syscall.SIGTERM)
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("shutdown %v %s", err, out)
				}
			case <-time.After(5 * time.Second):
				cmd.Process.Kill()
				<-done
				t.Fatal("proxy did not stop")
			}
			if _, err := os.Stat(filepath.Join(dir, clusteragent.RelayKeyFile)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("relay key survives shutdown: %v", err)
			}
			if err := os.Mkdir(filepath.Join(dir, clusteragent.RelayKeyStore), 0700); err != nil {
				if err := os.Remove(filepath.Join(dir, clusteragent.RelayKeyStore)); err != nil {
					t.Fatal(err)
				}
				if err := os.Mkdir(filepath.Join(dir, clusteragent.RelayKeyStore), 0700); err != nil {
					t.Fatal(err)
				}
			}
			want := "relay proxy:"
			if identity {
				want = "role main:"
			}
			runAgentCommand(t, []string{"run", "-role", "main", "-state", state, "-relay-addr", "127.0.0.1:0"}, "", 1, want)
		})
	}
	dir := t.TempDir()
	state := filepath.Join(dir, "bad-state")
	if err := os.WriteFile(state, []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	runAgentCommand(t, []string{"run", "-role", "main", "-state", state}, "", 1, "role main:")
}
