package clusteragent

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestCoverageIOExtraEventsSpoolFailures(t *testing.T) {
	_, a := newEventsMain(t)
	ls := laneFor(a, "p0")
	ctx := context.Background()
	if err := os.Mkdir(ls.state, 0700); err != nil {
		t.Fatal(err)
	}
	if _, _, err := a.shipOnce(ctx, ls, 1); err == nil {
		t.Fatal("unreadable inflight state accepted")
	}
	os.Remove(ls.state)
	block := filepath.Join(t.TempDir(), "file")
	os.WriteFile(block, nil, 0600)
	ls.dir = block
	if _, _, err := ls.collect(); err == nil {
		t.Fatal("invalid spool directory accepted")
	}
	ls.enforceCap(nil)
	ls = laneFor(a, "p0")
	spool(t, a.SpoolDir, "p0", 1, "a")
	original := readLaneSpool
	defer func() { readLaneSpool = original }()
	readLaneSpool = func(string) ([]json.RawMessage, int, error) { return nil, 0, os.ErrPermission }
	if files, evs, err := ls.collect(); !errors.Is(err, os.ErrPermission) || len(files) != 0 || len(evs) != 0 {
		t.Fatal("unreadable completed file collected")
	}
	if _, err := ls.read([]string{"anything"}); err == nil {
		t.Fatal("inflight read failure ignored")
	}
	readLaneSpool = original
	if _, err := ls.read([]string{"missing"}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := readSpoolFile(t.TempDir()); err == nil {
		t.Fatal("directory accepted as spool")
	}
	writeSpool(t, ls.dir, 2, "invalid JSON")
	if _, _, err := ls.collect(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(ls.dir, "0000000000000000002-1-0000.ndjson")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("empty invalid file kept")
	}
	if expectedUseq(&Denial{Doc: []byte("{")}) != 0 {
		t.Fatal("malformed gap interpreted")
	}
}

func TestCoverageIOExtraEventsInflightErrors(t *testing.T) {
	_, a := newEventsMain(t)
	ls := laneFor(a, "p0")
	ctx := context.Background()
	spool(t, a.SpoolDir, "p0", 1, "a")
	original := writeLaneInflight
	defer func() { writeLaneInflight = original }()
	writeLaneInflight = func(string, []byte, fileWrite) error { return os.ErrPermission }
	if _, _, err := a.shipOnce(ctx, ls, 1); err == nil {
		t.Fatal("unsaved new batch was sent")
	}
	writeLaneInflight = original
	file := "0000000000000000001-1-0000.ndjson"
	if err := ls.saveInflight(&inflight{First: 3, Count: 1, Files: []string{file}}); err != nil {
		t.Fatal(err)
	}
	writeLaneInflight = func(string, []byte, fileWrite) error { return os.ErrPermission }
	if _, _, err := a.shipOnce(ctx, ls, 1); err == nil {
		t.Fatal("unsaved renumbered batch was sent")
	}
	writeLaneInflight = original
	if err := ls.saveInflight(&inflight{First: 1, Count: 2, Files: []string{file}}); err != nil {
		t.Fatal(err)
	}
	if next, served, err := a.shipOnce(ctx, ls, 1); err != nil || served || next != 1 {
		t.Fatalf("tampered count: %d %t %v", next, served, err)
	}
	spool(t, a.SpoolDir, "p0", 2, "b")
	file = "0000000000000000002-1-0000.ndjson"
	if err := ls.saveInflight(&inflight{First: 1, Count: 1, Files: []string{file}}); err != nil {
		t.Fatal(err)
	}
	read := readLaneSpool
	defer func() { readLaneSpool = read }()
	readLaneSpool = func(string) ([]json.RawMessage, int, error) { return nil, 0, os.ErrPermission }
	if _, _, err := a.shipOnce(ctx, ls, 1); err == nil {
		t.Fatal("unreadable inflight batch sent")
	}
}

func TestCoverageIOExtraEventsGapAndDroppedResponses(t *testing.T) {
	for _, mode := range []string{"missing", "applied", "repeated", "save", "dropped"} {
		t.Run(mode, func(t *testing.T) {
			m, c := newReplayMain(t)
			a := &Agent{Client: c, SpoolDir: t.TempDir()}
			ls := laneFor(a, "p0")
			spool(t, a.SpoolDir, "p0", 1, "a")
			original := writeLaneInflight
			defer func() { writeLaneInflight = original }()
			if mode == "dropped" {
				m.answers["events"] = map[string]any{"useq": 1, "dropped": 1}
			} else {
				n := 1
				if mode == "repeated" {
					n = 3
				}
				m.queue("events", n, 409, "USEQ_GAP", func() map[string]any {
					expected := int64(1)
					if mode == "missing" {
						expected = 0
					}
					if mode == "applied" {
						expected = 10
					}
					if mode == "save" {
						writeLaneInflight = func(string, []byte, fileWrite) error { return os.ErrPermission }
					}
					return map[string]any{"expected_useq": expected}
				})
			}
			next, served, err := a.shipOnce(context.Background(), ls, 1)
			switch mode {
			case "applied":
				if err != nil || served || next != 10 {
					t.Fatalf("already applied: %d %t %v", next, served, err)
				}
			case "dropped":
				if err != nil || !served || next != 2 {
					t.Fatalf("dropped: %d %t %v", next, served, err)
				}
			default:
				if err == nil {
					t.Fatal("gap failure accepted")
				}
			}
		})
	}
}

func TestCoverageIOExtraEventsLoopUnreadableState(t *testing.T) {
	_, a := newEventsMain(t)
	if err := os.Mkdir(filepath.Join(a.SpoolDir, "p0.inflight"), 0700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
	defer cancel()
	logs := 0
	a.Logf = func(string, ...any) { logs++ }
	a.RunEvents(ctx, Lane{Name: "p0", Interval: time.Millisecond})
	if logs == 0 {
		t.Fatal("unreadable inflight not reported")
	}
}

func TestCoverageIOExtraEventsHousekeepManifestFailure(t *testing.T) {
	_, a := newEventsMain(t)
	ls := laneFor(a, "p0")
	os.MkdirAll(ls.dir, 0700)
	// A directory cannot be read as a committed manifest; retaining it holds the lane.
	if err := os.Mkdir(ls.manifestPath(), 0700); err != nil {
		t.Fatal(err)
	}
	if _, _, err := a.shipOnce(context.Background(), ls, 1); err == nil || !strings.Contains(err.Error(), "unfinished") {
		t.Fatal(err)
	}
}

func TestCoverageIOExtraEventsEmptyAndMalformedInflight(t *testing.T) {
	_, a := newEventsMain(t)
	ls := laneFor(a, "p0")
	if _, served, err := a.shipOnce(context.Background(), ls, 1); err != nil || served {
		t.Fatalf("empty spool: %t %v", served, err)
	}
	if err := os.WriteFile(ls.state, []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	if fl, err := ls.loadInflight(); err != nil || fl != nil {
		t.Fatalf("malformed inflight: %+v %v", fl, err)
	}
	if _, err := os.Stat(ls.state); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("malformed inflight was kept")
	}
}

func TestCoverageIOExtraEventsLoopFatalAndTransportFailure(t *testing.T) {
	for _, reason := range []string{"NODE_REVOKED", "REPLAY"} {
		t.Run(reason, func(t *testing.T) {
			m, c := newReplayMain(t)
			m.queue("events", 1, 403, reason, nil)
			a := &Agent{Client: c, SpoolDir: t.TempDir()}
			a.cursorP0.Store(1)
			spool(t, a.SpoolDir, "p0", 1, "a")
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			logs := 0
			a.Logf = func(string, ...any) { logs++; cancel() }
			a.RunEvents(ctx, Lane{Name: "p0", Interval: time.Millisecond})
			if m.count("events") != 1 {
				t.Fatal("event refusal not received")
			}
			if reason == "REPLAY" && logs == 0 {
				t.Fatal("transport failure not logged")
			}
		})
	}
}
