package tsseg

import (
	"bufio"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/media/ts/pes"
	"github.com/Vateron-Media/XC_VM_Fanout/internal/testkit/tsfixture"
)

type failedSegmentWriter struct{}

func (failedSegmentWriter) Write([]byte) (int, error) { return 0, errors.New("write failed") }

func TestConfigurationAndFilesystemFailures(t *testing.T) {
	if _, err := New(Config{}); err == nil {
		t.Fatal("missing paths accepted")
	}
	dir := t.TempDir()
	file := filepath.Join(dir, "file")
	if err := os.WriteFile(file, nil, 0600); err != nil {
		t.Fatal(err)
	}
	cfg := Config{Playlist: filepath.Join(file, "list"), SegPattern: filepath.Join(dir, "seg%d.ts"), KeepExtra: -1}
	if _, err := New(cfg); err == nil {
		t.Fatal("file as playlist directory accepted")
	}
	cfg.Playlist = filepath.Join(dir, "list")
	if err := cfg.normalise(); err != nil || cfg.KeepExtra != 0 {
		t.Fatalf("normalise: %+v %v", cfg, err)
	}
	cfg.Logf("defaults")
	s := &Segmenter{cfg: cfg}
	s.cfg.SegPattern = filepath.Join(file, "seg%d.ts")
	s.open()
	if s.segOpen {
		t.Fatal("unwritable segment opened")
	}
	s.sweep()
	s.cfg.SegPattern = "missing-pattern"
	s.sweep()
}

func TestSegmentFailureDiscardsTemporaryFile(t *testing.T) {
	for _, failure := range []string{"write", "flush", "commit", "tables only", "size limit", "playlist"} {
		t.Run(failure, func(t *testing.T) {
			r := newRig(t, Config{TargetSec: 2})
			s := r.s
			s.pat = tsfixture.PAT(0x100)
			s.open()
			if !s.segOpen {
				t.Fatal("segment failed to open")
			}
			switch failure {
			case "write":
				s.w = bufio.NewWriterSize(failedSegmentWriter{}, 1)
				s.write(make([]byte, 188))
			case "flush":
				s.write(tsfixture.Fill(vpid))
				s.f.Abort()
				s.finalize()
			case "commit":
				s.write(tsfixture.Fill(vpid))
				if err := os.Mkdir(filepath.Join(r.dir, "12_0.ts"), 0700); err != nil {
					t.Fatal(err)
				}
				s.finalize()
			case "tables only":
				s.finalize()
			case "size limit":
				s.segBytes = maxSegBytes
				s.write(tsfixture.Fill(vpid))
			case "playlist":
				s.write(tsfixture.Fill(vpid))
				if err := os.Mkdir(s.cfg.Playlist, 0700); err != nil {
					t.Fatal(err)
				}
				s.lastPCR, s.startPCR = 100*90000, 0
				s.finalize()
				if len(s.written) != 1 || s.written[0].dur != 8 {
					t.Fatal("duration was not capped")
				}
			}
			if s.segOpen || s.f != nil || s.w != nil {
				t.Fatal("failed/finished segment still open")
			}
			if _, err := os.Stat(filepath.Join(r.dir, "12_0.ts.tmp")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("temporary file leaked: %v", err)
			}
		})
	}
	s := &Segmenter{}
	s.abandon()
	s.Close()
}

func TestPacketAndClockEdgeCases(t *testing.T) {
	r := newRig(t, Config{TargetSec: 100})
	s := r.s
	if err := s.Feed(nil); err != nil {
		t.Fatal(err)
	}
	sdt := tsfixture.PAT(0x100)
	sdt[2] = 0x11
	r.feed(tsfixture.PAT(0x100), pmtWithPCR(), pmtWithPCR(), sdt)
	m := tspes.PMT{VideoPID: vpid, PCRPID: vpid, VideoType: 0x1b}
	s.adoptPMT(m)
	if !s.havePMT {
		t.Fatal("PMT not adopted")
	}
	s.notePTS((1 << 33) - 100)
	s.notePTS(100)
	if s.mediaTicks != 200 {
		t.Fatal("PTS wrap")
	}
	s.havePTS = true
	s.startPTS = 90000
	s.lastPTS = 0
	if s.elapsed() != 0 || !s.pendingDisc {
		t.Fatal("backwards PTS did not rebase")
	}
	if d, ok := clockDelta(100, (1<<33)-100); !ok || d != 200 {
		t.Fatal("clock wrap")
	}
	s.keyPCR = 100
	s.keyPTS = -1
	if s.spliced(0, false, 200, true) {
		t.Fatal("normal PCR marked splice")
	}
	if got := s.Stats(); got.MediaSec != float64(200)/90000 {
		t.Fatalf("stats: %+v", got)
	}
	s.Close()
	first := tsfixture.PMT(0x100, vpid)
	first[6], first[7] = 0xbf, 0xff
	r.feed(first)
	for i := 0; i < maxPMTPackets; i++ {
		r.feed(tsfixture.Fill(0x100))
	}
	if len(s.pmtPkts) != 0 {
		t.Fatal("incomplete PMT exceeds packet budget")
	}
	// Sweep skips unrelated names even when they share the segment prefix.
	for _, name := range []string{"12_.ts", "12_no.ts"} {
		if err := os.WriteFile(filepath.Join(r.dir, name), nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	s.sweep()
	for _, name := range []string{"12_.ts", "12_no.ts"} {
		if _, err := os.Stat(filepath.Join(r.dir, name)); err != nil {
			t.Fatal(err)
		}
	}
}
