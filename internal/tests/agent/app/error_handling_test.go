package agentcmd

import (
	"crypto/ed25519"
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	cc "github.com/Vateron-Media/XC_VM_Fanout/internal/agent/crypto"
)

func TestAgentErrorChild(t *testing.T) {
	mode := os.Getenv("XC_AGENT_ERROR_TEST")
	if mode == "" {
		return
	}
	switch mode {
	case "stdout":
		if err := os.Stdout.Close(); err != nil {
			t.Fatal(err)
		}
	case "enrol":
		agentExecutable = func() (string, error) { return "", errors.New("executable unavailable") }
	case "health":
		marshalHealth = func(any) ([]byte, error) { return nil, errors.New("health encoder unavailable") }
	}
	TestAgentMainChild(t)
}

func TestClearStoppedMarkerErrors(t *testing.T) {
	oldExe, oldRemove := agentExecutable, agentRemove
	t.Cleanup(func() { agentExecutable = oldExe; agentRemove = oldRemove })
	want := errors.New("executable unavailable")
	agentExecutable = func() (string, error) { return "", want }
	if err := clearStoppedMarker(); !errors.Is(err, want) {
		t.Fatal(err)
	}
	dir := t.TempDir()
	agentExecutable = func() (string, error) { return filepath.Join(dir, "xc_agent"), nil }
	agentRemove = func(path string) error {
		if path != filepath.Join(dir, "stopped") {
			t.Errorf("wrong marker %s", path)
		}
		return os.ErrPermission
	}
	if err := clearStoppedMarker(); !errors.Is(err, os.ErrPermission) {
		t.Fatal(err)
	}
	agentRemove = os.Remove
	if err := clearStoppedMarker(); err != nil {
		t.Fatal("absent marker: ", err)
	}
}

func TestAgentCLIReportsOutputAndEncodeErrors(t *testing.T) {
	panel := ed25519.NewKeyFromSeed(make([]byte, 32))
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := []byte(`{"main":"ready"}`)
		w.Header().Set(cc.HPanelSig, base64.RawURLEncoding.EncodeToString(ed25519.Sign(panel, cc.PanelSigInput("hlt", body))))
		if _, err := w.Write(body); err != nil {
			t.Error(err)
		}
	}))
	defer server.Close()
	state := filepath.Join(t.TempDir(), "state")
	saveCLIState(t, state, panel.Public().(ed25519.PublicKey), []string{server.URL + cc.PathPrefix})
	for _, tc := range []struct {
		name, mode, want string
		args, extra      []string
	}{
		{"stdout", "stdout", "write output", []string{"version"}, nil},
		{"keygen result", "stdout", "write result", []string{"keygen", "-state", filepath.Join(t.TempDir(), "state"), "-uuid", mainTestUUID}, nil},
		{"enrol marker", "enrol", "executable unavailable", []string{"enrol", "-state", state, "-force", "test-code"}, []string{"XC_AGENT_ENROL_SUCCESS=1"}},
		{"health encoding", "health", "health encoder unavailable", []string{"health", "-state", state}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd, out := agentCommand(t, tc.args, "", append(tc.extra, "XC_AGENT_ERROR_TEST="+tc.mode)...)
			cmd.Args[1] = "-test.run=^TestAgentErrorChild$"
			if err := cmd.Run(); err == nil || !strings.Contains(out.String(), tc.want) {
				t.Fatalf("CLI failure %v: %s", err, out)
			}
		})
	}
	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, nil, 0600); err != nil {
		t.Fatal(err)
	}
	runAgentCommand(t, []string{"run", "-role", "main", "-state", filepath.Join(file, "state")}, "", 1, "stat state")
}
