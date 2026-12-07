package fanoutcmd

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestRemuxCLIUsageAndLogLevels(t *testing.T) {
	playlist := filepath.Join(t.TempDir(), "stream.m3u8")
	for _, args := range [][]string{
		{"-unknown"}, {}, {"-i", "rtmp://unsupported"},
		{"-i", "rtmp://unsupported", "-ingest", "tcp:address", playlist},
	} {
		if got := runRemux(args); got != 2 {
			t.Fatalf("usage %v: exit %d", args, got)
		}
	}
	for _, level := range []string{"info", "warning", "debug", "verbose"} {
		if got := runRemux([]string{"-i", "rtmp://unsupported", "-loglevel", level, "-ingest", "unix:/tmp/not-used", playlist}); got != 3 {
			t.Fatalf("level %s: exit %d", level, got)
		}
	}
}

func TestRemuxCLIStopsAnOpeningSource(t *testing.T) {
	requested := make(chan struct{}, 1)
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "video/mp2t")
		w.WriteHeader(200)
		w.(http.Flusher).Flush()
		requested <- struct{}{}
		<-r.Context().Done()
	}))
	defer origin.Close()
	cmd, output := daemonCoverageCommand(t, []string{"remux", "-i", origin.URL, "-loglevel", "info", filepath.Join(t.TempDir(), "stream.m3u8")}, "")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cmd.Process.Kill() })
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case <-requested:
	case <-time.After(5 * time.Second):
		cmd.Process.Kill()
		<-done
		t.Fatalf("source was not requested: %s", output.String())
	}
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil || !strings.Contains(output.String(), "stopped") {
			t.Fatalf("stop=%v output=%s", err, output.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("remux did not stop")
	}
}

func TestServeFrontRejectsBadBackendAndPortSet(t *testing.T) {
	dir := t.TempDir()
	cert, key := filepath.Join(dir, "cert"), filepath.Join(dir, "key")
	writeCert(t, cert, key)
	for _, backend := range []string{"http://[", "relative-url"} {
		if _, err := serveFront(http.NotFoundHandler(), backend, "", cert, key, "", "", "", "", "", ""); err == nil || !strings.Contains(err.Error(), "backend url") {
			t.Fatalf("backend %q: %v", backend, err)
		}
	}
	ports := filepath.Join(dir, "http.conf")
	if err := os.WriteFile(ports, []byte("# no listeners\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := serveFront(http.NotFoundHandler(), "", "", cert, key, "", "", "", "", ports, ""); err == nil || !strings.Contains(err.Error(), "no listen directives") {
		t.Fatalf("empty listen set: %v", err)
	}
}
