// SPDX-License-Identifier: AGPL-3.0-or-later
// XC_VM_Fanout — https://github.com/Vateron-Media/XC_VM_Fanout
// See LICENSE and LICENSE-ADDITIONAL-TERMS.md

package server

import (
	"errors"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"
	"time"
)

type fileCoverageTransport func(*http.Request) (*http.Response, error)

func (f fileCoverageTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type fileCoverageWriter struct {
	*httptest.ResponseRecorder
	err     error
	largest int
}

func (w *fileCoverageWriter) Write(p []byte) (int, error) {
	if len(p) > w.largest {
		w.largest = len(p)
	}
	if w.err != nil {
		return 0, w.err
	}
	return w.ResponseRecorder.Write(p)
}

func TestHandOverFileClampsThrottleAndRejectsEmpty(t *testing.T) {
	m := NewManager(1<<20, 0, 2, 6, time.Second)
	dir := t.TempDir()
	m.SetFileRoots([]string{dir})
	path := filepath.Join(dir, "movie")
	if err := os.WriteFile(path, []byte("movie"), 0600); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("GET", "/", nil)
	if m.HandOverFile(httptest.NewRecorder(), req, "7", "", nil, "", 0, 0, "") {
		t.Fatal("empty handover accepted")
	}
	for _, perc := range []int{-1, 101} {
		w := httptest.NewRecorder()
		if !m.HandOverFile(w, req, "7", "", []FilePart{{Path: path, Length: -1}}, "video/mp2t", perc, -1, "") || w.Body.String() != "movie" {
			t.Fatalf("clamped handover=%d,%q", w.Code, w.Body.String())
		}
	}
	if m.FedPlaylist("absent") != "" {
		t.Fatal("unknown stream fed")
	}
	st := m.GetOrCreate("7")
	if m.FedPlaylist("7") != "" {
		t.Fatal("silent stream fed")
	}
	feedStream(st)
	if m.FedPlaylist("7") == "" {
		t.Fatal("fed stream lost playlist")
	}
}

func TestFileSourceErrorsAndWriteFailures(t *testing.T) {
	m := NewManager(1<<20, 0, 2, 6, time.Second)
	req := httptest.NewRequest("GET", "/", nil)
	fwFor := func(w http.ResponseWriter) *fileWriter {
		return &fileWriter{ResponseWriter: w, rc: http.NewResponseController(w), m: m}
	}
	w := httptest.NewRecorder()
	serveSource(fwFor(w), req, "%zz")
	if w.Code != 502 || !strings.Contains(w.Body.String(), "bad source") {
		t.Fatal(w.Code, w.Body)
	}
	real := fileSourceClient
	defer func() { fileSourceClient = real }()
	fileSourceClient = &http.Client{Transport: fileCoverageTransport(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 403, Body: io.NopCloser(strings.NewReader("private")), Header: make(http.Header), Request: req}, nil
	})}
	w = httptest.NewRecorder()
	serveSource(fwFor(w), req, "http://example.test/movie")
	if w.Code != 502 || !strings.Contains(w.Body.String(), "source answered 403") || strings.Contains(w.Body.String(), "private") {
		t.Fatal(w.Code, w.Body)
	}
	kill := make(chan struct{})
	close(kill)
	fw := fwFor(httptest.NewRecorder())
	fw.kill = kill
	if n, err := fw.Write([]byte("data")); n != 0 || !errors.Is(err, errFileKilled) {
		t.Fatalf("kicked write=%d,%v", n, err)
	}
	cw := &fileCoverageWriter{ResponseRecorder: httptest.NewRecorder()}
	fw = fwFor(cw)
	payload := []byte(strings.Repeat("x", fileChunk+1))
	if n, err := fw.Write(payload); n != len(payload) || err != nil || cw.largest != fileChunk {
		t.Fatalf("bounded write=%d,%v chunk=%d", n, err, cw.largest)
	}
	cw.err = io.ErrClosedPipe
	if _, err := fw.Write([]byte("x")); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("write error=%v", err)
	}
	done := make(chan struct{})
	close(done)
	fw = fwFor(httptest.NewRecorder())
	fw.done = done
	fw.rate = 1
	fw.paced = 1
	fw.paceStart = time.Now()
	if err := fw.pace(1); err == nil || err.Error() != "client gone" {
		t.Fatalf("cancelled pacing=%v", err)
	}
}

func TestPartsReaderTruncationSeekAndInconsistentLength(t *testing.T) {
	p := &partsReader{parts: []*io.SectionReader{io.NewSectionReader(strings.NewReader("a"), 0, 2)}, size: 2}
	buf := make([]byte, 2)
	if n, err := p.Read(buf); n != 1 || err != nil || buf[0] != 'a' {
		t.Fatalf("truncated file read=%d,%v,%q", n, err, buf)
	}
	if pos, err := p.Seek(0, io.SeekCurrent); pos != 1 || err != nil {
		t.Fatalf("current seek=%d,%v", pos, err)
	}
	for _, whence := range []int{-1, 42} {
		if _, err := p.Seek(0, whence); err == nil {
			t.Fatal("bad whence accepted")
		}
	}
	if _, err := p.Seek(-3, io.SeekCurrent); err == nil {
		t.Fatal("negative position accepted")
	}
	p = &partsReader{size: 1}
	if n, err := p.Read(buf); n != 0 || err != io.EOF {
		t.Fatalf("empty span collection=%d,%v", n, err)
	}
}

func TestManifestSweepRunsAndStops(t *testing.T) {
	m := NewManager(1<<20, 0, 2, 6, time.Second)
	done := make(chan struct{})
	m.SweepManifests(done)
	m.filesDir = filepath.Join(t.TempDir(), "missing")
	m.sweepManifests(time.Now())
	m.filesDir = t.TempDir()
	old := filepath.Join(m.filesDir, "expired.json")
	keep := filepath.Join(m.filesDir, "keep.txt")
	for _, p := range []string{old, keep} {
		if err := os.WriteFile(p, []byte("{}"), 0600); err != nil {
			t.Fatal(err)
		}
		past := time.Now().Add(-manifestTTL - time.Second)
		if err := os.Chtimes(p, past, past); err != nil {
			t.Fatal(err)
		}
	}
	real := manifestSweepEvery
	manifestSweepEvery = time.Millisecond
	defer func() { manifestSweepEvery = real }()
	m.SweepManifests(done)
	if !waitFor(func() bool { _, err := os.Stat(old); return os.IsNotExist(err) }) {
		t.Fatal("periodic sweep retained expired manifest")
	}
	close(done)
	if !waitFor(func() bool { return !serverLoopRunning("SweepManifests.func1") }) {
		t.Fatal("manifest sweeper outlived stop")
	}
	if _, err := os.Stat(keep); err != nil {
		t.Fatalf("sweep removed nonmanifest: %v", err)
	}
}

type trackedManifestPart struct {
	fs.File
	closed bool
}

func (f *trackedManifestPart) Close() error { f.closed = true; return f.File.Close() }

func TestOpenPartsRejectsNonOSFileAndClosesEarlierParts(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "first"), []byte("first"), 0600); err != nil {
		t.Fatal(err)
	}
	virtual, err := (fstest.MapFS{"second": &fstest.MapFile{Data: []byte("second")}}).Open("second")
	if err != nil {
		t.Fatal(err)
	}
	tracked := &trackedManifestPart{File: virtual}
	real := openManifestPart
	defer func() { openManifestPart = real }()
	var first *os.File
	openManifestPart = func(root, rel string) (fs.File, error) {
		if rel == "second" {
			return tracked, nil
		}
		f, err := real(root, rel)
		if err == nil {
			first = f.(*os.File)
		}
		return f, err
	}
	body, _, files, err := openParts([]filePart{{root: dir, rel: "first", Length: -1}, {root: dir, rel: "second", Length: -1}})
	if !errors.Is(err, os.ErrInvalid) || body != nil || files != nil || !tracked.closed {
		t.Fatalf("unsupported filesystem part: body=%v files=%v error=%v closed=%v", body, files, err, tracked.closed)
	}
	if first == nil {
		t.Fatal("first part was not opened")
	}
	if _, err := first.Stat(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("earlier part leaked: %v", err)
	}
}
