package clusteragent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type selfHealFixture struct {
	a        *Agent
	agent    string
	asset    string
	blob     string
	checksum string
	releases string
	failPath string
	requests []string
	restarts int
}

func newSelfHealFixture(t *testing.T) *selfHealFixture {
	t.Helper()
	root := t.TempDir()
	f := &selfHealFixture{
		agent:    filepath.Join(root, "agent", "xc_agent"),
		asset:    "xc_node-linux-amd64",
		blob:     "#!/bin/sh\n[ \"$1\" = agent ] && [ \"$2\" = version ] || exit 7\nprintf '2.0.0\\nfeatures: reached\\n'\n",
		releases: `[{"tag_name":"2.0.0"},{"tag_name":"1.0.0"}]`,
	}
	f.a = &Agent{SelfHealRepo: "fixture/repo", SelfHealChannel: "stable", SelfHealArch: "amd64", Version: "1.0.0", Logf: t.Logf}
	f.a.node = agentNode{serverID: "7", binary: filepath.Join(root, "fanout", "xc_fanout")}
	for _, path := range []string{f.agent, f.a.node.binary} {
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		ioWrite(t, path, "old binary")
	}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == f.failPath {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		var body string
		switch {
		case r.URL.Path == "/repos/fixture/repo/releases":
			body = f.releases
		case strings.HasSuffix(r.URL.Path, "/SHA256SUMS"):
			sum := sha256.Sum256([]byte(f.blob))
			digest := hex.EncodeToString(sum[:])
			if f.checksum != "" {
				digest = f.checksum
			}
			body = digest + "  " + f.asset + "\n"
		case strings.HasSuffix(r.URL.Path, "/"+f.asset):
			body = f.blob
		default:
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if _, err := io.WriteString(w, body); err != nil {
			t.Errorf("fixture response: %v", err)
		}
	}))
	t.Cleanup(server.Close)
	upstream, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	oldClient, oldExecutable, oldStop := http.DefaultClient, selfHealExecutable, stopInstalledFanout
	t.Cleanup(func() {
		http.DefaultClient, selfHealExecutable, stopInstalledFanout = oldClient, oldExecutable, oldStop
	})
	client := server.Client()
	transport := client.Transport
	client.Transport = ioRoundTrip(func(r *http.Request) (*http.Response, error) {
		if r.URL.Scheme != "https" || (r.URL.Host != "api.github.com" && r.URL.Host != "github.com") {
			return nil, fmt.Errorf("unexpected self-heal URL %s", r.URL)
		}
		f.requests = append(f.requests, r.URL.String())
		local := r.Clone(r.Context())
		local.URL.Scheme, local.URL.Host, local.Host = upstream.Scheme, upstream.Host, upstream.Host
		return transport.RoundTrip(local)
	})
	http.DefaultClient = client
	selfHealExecutable = func() (string, error) { return f.agent, nil }
	stopInstalledFanout = func() error { f.restarts++; return nil }
	return f
}

func (f *selfHealFixture) settings(t *testing.T, data string) {
	t.Helper()
	f.a.ReplicaDir = t.TempDir()
	ioWrite(t, filepath.Join(f.a.ReplicaDir, "settings.json"), `{"data":`+data+`}`)
}

func TestSelfHealRestoresGitHubUpdateAndMissingFanout(t *testing.T) {
	for _, tc := range []struct {
		name, installed, settings, arch, releases string
		missing, wantUpgrade, wantFanout          bool
		stateServerID                             bool
	}{
		{name: "upgrade both", installed: "1.0.0", wantUpgrade: true, wantFanout: true},
		{name: "restore missing fanout", installed: "2.0.0", missing: true, wantFanout: true},
		{name: "current release", installed: "2.0.0"},
		{name: "held by canary", installed: "1.0.0", settings: `{"lb_binary_canary_server":"2","lb_release_pin":"1.0.0"}`},
		{name: "held without pin", installed: "1.0.0", missing: true, settings: `{"lb_binary_canary_server":"2"}`},
		{name: "canary upgrades", installed: "1.0.0", settings: `{"lb_binary_canary_server":"7","lb_release_pin":"1.0.0"}`, wantUpgrade: true, wantFanout: true},
		{name: "server ID from enrolled state", installed: "1.0.0", settings: `{"lb_binary_canary_server":"7","lb_release_pin":"1.0.0"}`, stateServerID: true, wantUpgrade: true, wantFanout: true},
		{name: "ARMv7 asset", installed: "1.0.0", arch: "arm", wantUpgrade: true, wantFanout: true},
		{name: "beta release", installed: "1.0.0", releases: `[{"tag_name":"2.0.0","prerelease":true}]`, wantUpgrade: true, wantFanout: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSelfHealFixture(t)
			f.a.Version = tc.installed
			if tc.stateServerID {
				f.a.node.serverID = ""
				f.a.Client = NewClient(&State{ServerID: 7}, "fixture")
			}
			if tc.settings != "" {
				f.settings(t, tc.settings)
			}
			if tc.arch != "" {
				f.a.SelfHealArch, f.asset = tc.arch, "xc_node-linux-armv7"
			}
			if tc.releases != "" {
				f.releases, f.a.SelfHealChannel = tc.releases, "beta"
			}
			if tc.missing {
				if err := os.Remove(f.a.node.binary); err != nil {
					t.Fatal(err)
				}
			}
			if err := f.a.selfHeal(context.Background()); err != nil {
				t.Fatal(err)
			}
			wantRequests := 1
			if tc.wantFanout {
				wantRequests = 3
				if got := readFileStr(t, f.a.node.binary); got != f.blob || f.restarts != 1 {
					t.Fatalf("fanout=%q restarts=%d", got, f.restarts)
				}
				info, err := os.Stat(f.a.node.binary)
				if err != nil || info.Mode().Perm() != 0755 {
					t.Fatalf("installed binary mode: %v %v", info, err)
				}
			} else if f.restarts != 0 {
				t.Fatal("held/current fanout restarted")
			}
			if len(f.requests) != wantRequests || !strings.HasPrefix(f.requests[0], "https://api.github.com/repos/fixture/repo/releases?") {
				t.Fatalf("requests: %v", f.requests)
			}
			if tc.wantUpgrade {
				if got := readFileStr(t, f.agent); got != f.blob {
					t.Fatal("agent was not upgraded")
				}
				if readFileStr(t, f.agent+".prev") != "old binary" || !strings.HasSuffix(readFileStr(t, f.agent+".trial"), " 0 reach\n") {
					t.Fatal("rollback/trial contract lost")
				}
			} else {
				if readFileStr(t, f.agent) != "old binary" || fileExists(f.agent+".trial") {
					t.Fatal("agent changed without an upgrade")
				}
			}
			for _, path := range []string{filepath.Join(filepath.Dir(f.a.node.binary), ".xc_node.dl"), filepath.Join(filepath.Dir(f.a.node.binary), ".xc_fanout.new"), filepath.Join(filepath.Dir(f.agent), ".xc_agent.new")} {
				if fileExists(path) || fileExists(path+".part") {
					t.Fatalf("staging file retained: %s", path)
				}
			}
		})
	}
}

func TestSelfHealReturnsConfigurationDownloadAndInstallErrors(t *testing.T) {
	for _, tc := range []struct {
		name, want string
		prepare    func(*testing.T, *selfHealFixture)
	}{
		{"canary", "canary server", func(t *testing.T, f *selfHealFixture) { f.settings(t, `{"lb_binary_canary_server":"bad"}`) }},
		{"pin", "release pin", func(t *testing.T, f *selfHealFixture) { f.settings(t, `{"lb_release_pin":2}`) }},
		{"server ID", "server ID", func(t *testing.T, f *selfHealFixture) { f.a.node.serverID = "bad" }},
		{"binary path", "binary path is empty", func(t *testing.T, f *selfHealFixture) { f.a.node.binary = "" }},
		{"releases", "list self-heal releases", func(t *testing.T, f *selfHealFixture) { f.failPath = "/repos/fixture/repo/releases" }},
		{"stat", "stat installed fanout", func(t *testing.T, f *selfHealFixture) { f.a.node.binary += "/child" }},
		{"checksum request", "HTTP 503", func(t *testing.T, f *selfHealFixture) {
			f.failPath = "/fixture/repo/releases/download/2.0.0/SHA256SUMS"
		}},
		{"download", "download self-heal binary", func(t *testing.T, f *selfHealFixture) {
			f.failPath = "/fixture/repo/releases/download/2.0.0/" + f.asset
		}},
		{"digest mismatch", "SHA-256", func(t *testing.T, f *selfHealFixture) { f.checksum = strings.Repeat("0", 64) }},
		{"probe", "probe downloaded binary", func(t *testing.T, f *selfHealFixture) { f.blob = "#!/bin/sh\nexit 7\n" }},
		{"executable", "locate running agent", func(t *testing.T, f *selfHealFixture) {
			selfHealExecutable = func() (string, error) { return "", os.ErrPermission }
		}},
		{"fanout stage", "stage self-heal fanout", func(t *testing.T, f *selfHealFixture) {
			selfHealNonemptyDir(t, filepath.Join(filepath.Dir(f.a.node.binary), ".xc_fanout.new"))
		}},
		{"fanout install", "install self-heal fanout", func(t *testing.T, f *selfHealFixture) { stopInstalledFanout = func() error { return os.ErrPermission } }},
		{"agent stage", "stage self-heal agent", func(t *testing.T, f *selfHealFixture) {
			selfHealNonemptyDir(t, filepath.Join(filepath.Dir(f.agent), ".xc_agent.new"))
		}},
		{"agent install", "install self-heal agent", func(t *testing.T, f *selfHealFixture) { selfHealNonemptyDir(t, f.agent+".trial") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSelfHealFixture(t)
			tc.prepare(t, f)
			if err := f.a.selfHeal(context.Background()); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error=%v, want %q", err, tc.want)
			}
			if f.a.node.binary != "" && fileExists(filepath.Join(filepath.Dir(f.a.node.binary), ".xc_node.dl")) {
				t.Fatal("failed update retained download")
			}
		})
	}
}

func selfHealNonemptyDir(t *testing.T, path string) {
	t.Helper()
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	ioWrite(t, filepath.Join(path, "keep"), "data")
}

func TestExpectedSHAValidationAndIOFailures(t *testing.T) {
	digest := strings.Repeat("a", 64)
	for _, tc := range []struct {
		name, body string
		wantError  bool
	}{
		{"text format", "ignored\n" + digest + "  asset\n", false},
		{"binary format", strings.ToUpper(digest) + " *asset\n", false},
		{"missing", digest + "  another\n", true},
		{"length", "abc  asset\n", true},
		{"hex", strings.Repeat("z", 64) + "  asset\n", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := expectedSHA(context.Background(), ioResponse(200, strings.NewReader(tc.body), int64(len(tc.body))), "https://github.com/sums", "asset")
			if (err != nil) != tc.wantError || !tc.wantError && got != digest {
				t.Fatalf("digest=%q error=%v", got, err)
			}
		})
	}
	if _, err := expectedSHA(context.Background(), ioResponse(503, strings.NewReader(""), 0), "https://github.com/sums", "asset"); err == nil {
		t.Fatal("HTTP failure ignored")
	}
	if _, err := expectedSHA(context.Background(), ioResponse(200, ioBadReader{}, -1), "https://github.com/sums", "asset"); err == nil {
		t.Fatal("read failure ignored")
	}
	sentinel := errors.New("close checksums failed")
	if _, err := expectedSHA(context.Background(), errorsIOHTTP(200, digest+"  asset\n", sentinel), "https://github.com/sums", "asset"); !errors.Is(err, sentinel) {
		t.Fatalf("close failure lost: %v", err)
	}
}

type selfHealCloseFailure struct {
	io.ReadCloser
	err error
}

func (b selfHealCloseFailure) Close() error { return errors.Join(b.ReadCloser.Close(), b.err) }

func TestSelfHealCleansDownloadAfterResponseCloseFailure(t *testing.T) {
	f := newSelfHealFixture(t)
	sentinel := errors.New("download response close failed")
	transport := http.DefaultClient.Transport
	http.DefaultClient.Transport = ioRoundTrip(func(r *http.Request) (*http.Response, error) {
		resp, err := transport.RoundTrip(r)
		if err == nil && strings.HasSuffix(r.URL.Path, "/"+f.asset) {
			resp.Body = selfHealCloseFailure{ReadCloser: resp.Body, err: sentinel}
		}
		return resp, err
	})
	if err := f.a.selfHeal(context.Background()); !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
	if fileExists(filepath.Join(filepath.Dir(f.a.node.binary), ".xc_node.dl")) || f.restarts != 0 || readFileStr(t, f.a.node.binary) != "old binary" {
		t.Fatal("failed download was installed or retained")
	}
}
