package fanoutcmd

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRemuxReportsSegmentCleanupFailureAtDefaultErrorLevel(t *testing.T) {
	dir := t.TempDir()
	playlist := filepath.Join(dir, "1_.m3u8")
	if err := os.Mkdir(playlist, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(playlist, "keep"), []byte("old data"), 0600); err != nil {
		t.Fatal(err)
	}
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer origin.Close()
	cmd, output := daemonCoverageCommand(t, []string{"remux", "-i", origin.URL, playlist}, "")
	if err := cmd.Run(); err == nil {
		t.Fatal("unavailable source unexpectedly succeeded")
	}
	if !strings.Contains(output.String(), "playlist: remove stale "+playlist) {
		t.Fatalf("cleanup error was hidden at the default error level: %s", output.String())
	}
	if _, err := os.Stat(filepath.Join(playlist, "keep")); err != nil {
		t.Fatalf("failed cleanup destroyed existing data: %v", err)
	}
}
