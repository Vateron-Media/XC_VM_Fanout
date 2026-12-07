package clusteragent

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestCoverageIOExtraCompactionValueEdges(t *testing.T) {
	if _, err := freeSpace(filepath.Join(t.TempDir(), "absent")); err == nil {
		t.Fatal("statfs failure ignored")
	}
	for _, line := range []string{`{"type":"node.state"}`, `{"type":"node.state","d":null}`, `{"type":"stream.state","d":{"ssid":1}}`, `{"type":"stream.monitor","d":{"stream_id":1}}`, `{"type":"vod.analysis","d":{"stream_id":1}}`, `{"type":"conn.upsert","d":{"record":{}}}`, `{"type":"conn.remove","d":{"uuid":false}}`} {
		if _, ok := classify([]byte(line)); !ok {
			t.Fatalf("valid event skipped: %s", line)
		}
	}
	for _, tc := range []struct {
		line   string
		merged map[string]json.RawMessage
	}{{"{", nil}, {`{"d":false}`, nil}, {`{"d":{}}`, map[string]json.RawMessage{"bad": json.RawMessage("{")}}} {
		if _, err := withPart([]byte(tc.line), "fields", tc.merged); err == nil {
			t.Fatal("bad merge accepted")
		}
	}
	if spoolPrefix("standalone.ndjson") != "standalone" {
		t.Fatal("standalone prefix")
	}
	if _, err := readLineAt("missing", lineAt{}); err == nil {
		t.Fatal("missing file")
	}
	file := filepath.Join(t.TempDir(), "small")
	os.WriteFile(file, []byte("x"), 0600)
	if _, err := readLineAt(file, lineAt{n: 2}); err == nil {
		t.Fatal("short file")
	}
	if _, err := eachLine(t.TempDir(), 16, func(int64, []byte) error { return nil }); err == nil {
		t.Fatal("directory read error")
	}
	if _, err := eachLine(file, 16, func(int64, []byte) error { return os.ErrPermission }); err == nil {
		t.Fatal("callback error swallowed")
	}
	big := filepath.Join(t.TempDir(), "big")
	line := strings.Repeat("x", 70000)
	os.WriteFile(big, []byte(line+"\nlast"), 0600)
	var lines []string
	if _, err := eachLine(big, 80000, func(_ int64, b []byte) error { lines = append(lines, string(b)); return nil }); err != nil || len(lines) != 2 || lines[0] != line {
		t.Fatalf("large buffered line %d %v", len(lines), err)
	}
	// The final fragment pushes a previously buffered line over its limit.
	if _, err := eachLine(big, 68000, func(_ int64, b []byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
}

func TestCoverageIOExtraChunkWriterFailures(t *testing.T) {
	cw := &chunkWriter{dir: filepath.Join(t.TempDir(), "absent")}
	if err := cw.write([]byte("x")); err == nil {
		t.Fatal("missing chunk directory")
	}
	for _, kind := range []string{"flush", "sync", "limit", "write", "close"} {
		t.Run(kind, func(t *testing.T) {
			f, err := os.CreateTemp(t.TempDir(), "chunk")
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			cw := &chunkWriter{dir: t.TempDir(), f: f, w: bufio.NewWriterSize(f, 16)}
			switch kind {
			case "flush":
				cw.w.WriteString("x")
				f.Close()
			case "sync":
				cw.w = bufio.NewWriter(io.Discard)
				f.Close()
			case "limit":
				cw.w = bufio.NewWriter(io.Discard)
				cw.n = MaxBatchEvents
				f.Close()
			case "write":
				f.Close()
			case "close":
				old := compactCloseFile
				defer func() { compactCloseFile = old }()
				compactCloseFile = func(f *os.File) error { f.Close(); return os.ErrPermission }
			}
			if kind == "limit" {
				err = cw.write([]byte("x"))
			} else if kind == "write" {
				err = cw.write(bytes.Repeat([]byte("x"), 100))
			} else {
				err = cw.close()
			}
			if err == nil {
				t.Fatal("chunk IO error ignored")
			}
		})
	}
}

func TestCoverageIOExtraCompactionStageFailures(t *testing.T) {
	for _, kind := range []string{"mkdir", "missing", "pass2", "merge", "readlast", "close", "sync"} {
		t.Run(kind, func(t *testing.T) {
			ls := &laneSpool{dir: filepath.Join(t.TempDir(), "p0")}
			files := []string{writeSpool(t, ls.dir, 1, "not JSON", connLine(hlsRec("a", 1, 0)), connLine(hlsRec("a", 2, 0)), `{"type":"node.state","d":{"fields":{"a":1}}}`, `{"type":"node.state","d":{"fields":{"b":2}}}`)}
			switch kind {
			case "mkdir":
				os.RemoveAll(ls.dir)
				os.RemoveAll(filepath.Dir(ls.dir))
				os.WriteFile(filepath.Dir(ls.dir), nil, 0600)
			case "missing":
				files = []string{"absent"}
			case "pass2":
				old := compactEachLine
				defer func() { compactEachLine = old }()
				n := 0
				compactEachLine = func(p string, max int, fn func(int64, []byte) error) (int64, error) {
					n++
					if n == 2 {
						return 0, os.ErrPermission
					}
					return old(p, max, fn)
				}
			case "merge":
				old := compactWithPart
				defer func() { compactWithPart = old }()
				compactWithPart = func([]byte, string, map[string]json.RawMessage) ([]byte, error) { return nil, os.ErrPermission }
			case "readlast":
				old := compactReadLineAt
				defer func() { compactReadLineAt = old }()
				compactReadLineAt = func(string, lineAt) ([]byte, error) { return nil, os.ErrPermission }
			case "close":
				old := compactCloseFile
				defer func() { compactCloseFile = old }()
				compactCloseFile = func(f *os.File) error { f.Close(); return os.ErrPermission }
			case "sync":
				old := syncDir
				defer func() { syncDir = old }()
				syncDir = func(string) error { return os.ErrPermission }
			}
			if _, _, err := ls.stage(files); err == nil {
				t.Fatal("stage error ignored")
			}
		})
	}
}

func TestCoverageIOExtraCompactionRollForwardFailures(t *testing.T) {
	for _, kind := range []string{"remove", "sync", "manifest", "abandon", "abandon-sync", "recovery", "skip"} {
		t.Run(kind, func(t *testing.T) {
			ls := &laneSpool{dir: filepath.Join(t.TempDir(), "p0")}
			os.MkdirAll(ls.dir, 0700)
			os.MkdirAll(ls.stagingDir(), 0700)
			m := &compactManifest{Replaced: []string{"old"}, Staged: []string{"chunk"}}
			os.WriteFile(filepath.Join(ls.dir, "old"), []byte("original"), 0600)
			os.WriteFile(filepath.Join(ls.stagingDir(), "chunk"), []byte("new"), 0600)
			os.WriteFile(ls.manifestPath(), []byte("{}"), 0600)
			original := syncDir
			defer func() { syncDir = original }()
			var err error
			switch kind {
			case "remove":
				os.Remove(filepath.Join(ls.dir, "old"))
				os.Mkdir(filepath.Join(ls.dir, "old"), 0700)
				os.WriteFile(filepath.Join(ls.dir, "old", "held"), nil, 0600)
				err = ls.rollForward(m)
			case "sync":
				syncDir = func(string) error { return os.ErrPermission }
				err = ls.rollForward(m)
			case "manifest":
				os.Remove(ls.manifestPath())
				os.Mkdir(ls.manifestPath(), 0700)
				os.WriteFile(filepath.Join(ls.manifestPath(), "held"), nil, 0600)
				err = ls.rollForward(m)
			case "abandon":
				os.Remove(ls.manifestPath())
				os.Mkdir(ls.manifestPath(), 0700)
				os.WriteFile(filepath.Join(ls.manifestPath(), "held"), nil, 0600)
				err = ls.abandon(m, errors.New("lost chunk"))
			case "abandon-sync":
				syncDir = func(string) error { return os.ErrPermission }
				err = ls.abandon(m, errors.New("lost chunk"))
			case "recovery":
				os.WriteFile(ls.manifestPath(), []byte("{"), 0600)
				err = ls.recoverCompaction()
			case "skip":
				path := filepath.Join(ls.dir, "old", "nested")
				err = writeSkip(path, 1, "tag")
			}
			if err == nil {
				t.Fatal("compaction IO error ignored")
			}
		})
	}
	if err := syncDir(filepath.Join(t.TempDir(), "absent")); err == nil {
		t.Fatal("sync missing directory")
	}
	if err := syncDir("/dev/null"); err == nil {
		t.Fatal("sync character device")
	}
}

func TestCoverageIOExtraCompactionTailFailures(t *testing.T) {
	ls := &laneSpool{dir: filepath.Join(t.TempDir(), "regular"), lane: Lane{Compact: 1}}
	os.WriteFile(ls.dir, nil, 0600)
	if _, err := ls.compactTail(nil); err == nil {
		t.Fatal("invalid spool directory")
	}
	ls = &laneSpool{dir: filepath.Join(t.TempDir(), "p0"), lane: Lane{Compact: 1}}
	writeSpool(t, ls.dir, 1, `{"type":"node.state","d":{"fields":{"a":1}}}`)
	oldSync := syncDir
	defer func() { syncDir = oldSync }()
	syncDir = func(p string) error {
		if p == filepath.Dir(ls.manifestPath()) {
			return os.ErrPermission
		}
		return oldSync(p)
	}
	if _, err := ls.compactTail(nil); err == nil {
		t.Fatal("late commit error ignored")
	}
	ls.retryAt = time.Time{}
	syncDir = func(p string) error {
		if p == ls.dir {
			return os.ErrPermission
		}
		return oldSync(p)
	}
	if _, err := ls.compactTail(nil); err == nil {
		t.Fatal("roll forward sync error ignored")
	}
	// The lane stays held while committed chunks cannot be placed.
	_, a := newEventsMain(t)
	a.SpoolDir = filepath.Dir(ls.dir)
	ls.checked = time.Time{}
	if ls.housekeep(nil, a.logf) {
		t.Fatal("unfinished compaction did not hold lane")
	}
}

func TestCoverageIOExtraCompactionUncommittedFailureKeepsTail(t *testing.T) {
	ls := &laneSpool{dir: filepath.Join(t.TempDir(), "p0"), lane: Lane{Compact: 1}}
	name := writeSpool(t, ls.dir, 1, `{"type":"node.state","d":{}}`)
	old := compactWriteManifest
	defer func() { compactWriteManifest = old }()
	compactWriteManifest = func(string, []byte, fileWrite) error { return os.ErrPermission }
	if _, err := ls.compactTail(nil); err == nil {
		t.Fatal("manifest write error ignored")
	}
	if _, err := os.Stat(filepath.Join(ls.dir, name)); err != nil {
		t.Fatalf("original spool lost: %v", err)
	}
	if _, err := os.Stat(ls.stagingDir()); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("uncommitted staging retained")
	}
}
