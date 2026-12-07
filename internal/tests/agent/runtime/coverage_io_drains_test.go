package clusteragent

import (
	"context"
	"encoding/base64"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestCoverageIOChoreTimer(t *testing.T) {
	a := newDrainAgent(t)
	oldTouch, oldRun, oldRead := choreTouchInterval, choreRunInterval, tmpReadDir
	t.Cleanup(func() { choreTouchInterval, choreRunInterval, tmpReadDir = oldTouch, oldRun, oldRead })
	choreTouchInterval, choreRunInterval = time.Nanosecond, 2*time.Nanosecond
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reads := 0
	tmpReadDir = func(dir string) ([]os.DirEntry, error) {
		reads++
		if reads == 14 {
			cancel()
		}
		return oldRead(dir)
	}
	a.RunChores(ctx)
	if reads < 14 {
		t.Fatal("periodic sweep did not run")
	}
}

func TestCoverageIODrainLocksAndReadErrors(t *testing.T) {
	a := newDrainAgent(t)
	for _, item := range []struct {
		name string
		run  func() error
	}{
		{`XcVm\Cli\CronJobs\StreamsLogsCronJob`, a.drainStreamLogs}, {`XcVm\Cli\CronJobs\LinesLogsCronJob`, a.drainLinesLogs}, {`XcVm\Cli\CronJobs\ActivityCronJob`, a.drainActivity}, {`XcVm\Cli\CronJobs\ErrorsCronJob`, a.drainErrors},
	} {
		release, ok := acquireCronLock(cronLockPath(a.cronsDir(), item.name))
		if !ok {
			t.Fatal("lock")
		}
		if err := item.run(); err != nil {
			t.Fatal(err)
		}
		release()
	}
	if _, _, err := readLogLines(a.TmpRoot); err == nil {
		t.Fatal("directory log accepted")
	}
	path := filepath.Join(a.logsTmpDir(), "stream_log.log")
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	if err := a.drainStreamLogs(); err == nil {
		t.Fatal("directory stream log accepted")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	claimed := filepath.Join(a.logsTmpDir(), "client_request.log.import")
	if err := os.Mkdir(claimed, 0700); err != nil {
		t.Fatal(err)
	}
	if err := a.drainLinesLogs(); err == nil {
		t.Fatal("directory claim accepted")
	}
	if err := os.Remove(claimed); err != nil {
		t.Fatal(err)
	}
	if err := a.drainClientFile(claimed); err != nil {
		t.Fatal(err)
	}
	claimed = filepath.Join(a.logsTmpDir(), "activity.import")
	if err := os.Mkdir(claimed, 0700); err != nil {
		t.Fatal(err)
	}
	if err := a.drainActivity(); err != nil {
		t.Fatal(err)
	}
	if !fileExists(claimed) {
		t.Fatal("unreadable activity claim removed")
	}
	ioWrite(t, path, "!not-base64\n"+base64.StdEncoding.EncodeToString([]byte("{"))+"\n")
	if rows, present, err := readLogLines(path); err != nil || !present || len(rows) != 0 {
		t.Fatal(rows, present, err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	logs := 0
	a.Logf = func(string, ...any) { logs++ }
	a.runChores()
	if logs == 0 {
		t.Fatal("chore read error not logged")
	}
}

func TestCoverageIODrainSpoolFailures(t *testing.T) {
	a := newDrainAgent(t)
	a.SpoolDir = filepath.Join(t.TempDir(), "file")
	ioWrite(t, a.SpoolDir, "")
	logs := 0
	a.Logf = func(string, ...any) { logs++ }
	path := filepath.Join(a.logsTmpDir(), "stream_log.log")
	ioWrite(t, path, streamLogLine(100, "START", "src", "1700"))
	if err := a.drainStreamLogs(); err == nil {
		t.Fatal(err)
	}
	path = filepath.Join(a.logsTmpDir(), "client_request.log")
	ioWrite(t, path, b64line(map[string]any{"action": "PLAY"}))
	if err := a.drainLinesLogs(); err == nil {
		t.Fatal(err)
	}
	a.node.streams = t.TempDir()
	ioWrite(t, filepath.Join(a.node.streams, "nonnumeric.errors"), "error")
	ioWrite(t, filepath.Join(a.node.streams, "100.errors"), "error")
	ioWrite(t, filepath.Join(a.node.streams, "skip.txt"), "error")
	if err := os.Mkdir(filepath.Join(a.node.streams, "directory.errors"), 0700); err != nil {
		t.Fatal(err)
	}
	ioWrite(t, filepath.Join(a.ReplicaDir, "settings.json"), `{"data":{"stream_logs_save":1}}`)
	if err := a.drainErrors(); err == nil {
		t.Fatal(err)
	}
	if logs != 2 {
		t.Fatal("spool failures not logged", logs)
	}
}

func TestCoverageIOActivityBatchBoundaries(t *testing.T) {
	a := newDrainAgent(t)
	path := filepath.Join(a.logsTmpDir(), "activity.import")
	line := b64line(validActivity())
	body := "!bad-base64\n" + strings.Repeat(line, logChunk+1)
	ioWrite(t, path, body)
	old := activitySpool
	defer func() { activitySpool = old }()
	calls := 0
	activitySpool = func(_ *Agent, rows []map[string]any) error {
		calls++
		if len(rows) == 0 {
			t.Fatal("empty batch")
		}
		return nil
	}
	if !a.drainActivityFile(path) || calls != 2 {
		t.Fatal("batch splitting", calls)
	}
	ioWrite(t, path, body)
	calls = 0
	activitySpool = func(_ *Agent, rows []map[string]any) error { calls++; return os.ErrPermission }
	if a.drainActivityFile(path) || calls != 1 {
		t.Fatal("refusal was ignored")
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != body {
		t.Fatal("refused prefix lost", err)
	}
	// A numeric server override in a panel error is parsed rather than the node id.
	ioWrite(t, path, b64line(map[string]any{"server_id": "77", "type": "warning", "message": "error"}))
	if rows := a.parsePanelLog(path); len(rows) != 1 || logInt(rows[0]["server_id"]) != 77 {
		t.Fatal(rows)
	}
}
