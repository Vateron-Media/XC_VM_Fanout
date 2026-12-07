package tsjoin

import (
	"testing"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/testkit/tsfixture"
)

func TestConfigurationClampsAndRepeatedSettings(t *testing.T) {
	s := New(188, -1)
	if s.maxRing != 0 || s.ring90 != 0 {
		t.Fatal("negative retention")
	}
	s.SetGated(false)
	s.SetIdleRatio(0)
	s.SetIdleRatio(2)
	if s.idleRatio != 1 {
		t.Fatal("idle ratio upper clamp")
	}
	s.SetIdleRatio(.25)
	if s.idleRatio != .25 {
		t.Fatal("idle ratio")
	}
	s.Configure(-1, -1, -1)
	if s.prebufMS != 0 || s.hlsTargetMS != 0 || s.hlsWindow != 0 {
		t.Fatal("configuration clamps")
	}
	s.Update(make([]byte, 188))
	if len(s.gops) != 0 {
		t.Fatal("invalid packet retained")
	}
}

func TestEmptyAndOverrunCursorsAndPins(t *testing.T) {
	s := New(188, 10000)
	s.Unpin(Pin{})
	if _, parts, pin := s.SnapshotPin(nil, 0); len(parts) != 0 || pin.held {
		t.Fatal("empty snapshot pinned")
	}
	s.gops = []gop{{id: 10, data: make([]byte, 188), video: true}}
	if s.snapshotStart(-1) != -1 || s.snapshotStart(1) != 1 {
		t.Fatal("out of bounds snapshot")
	}
	_, next, end, behind, p := s.ReadFromInto(nil, Cursor{GOP: 11}, 188)
	if !end || behind || p.held || next.GOP != 11 {
		t.Fatal("future cursor")
	}
	parts, next, end, behind, p := s.ReadFromInto(nil, Cursor{GOP: 10, Off: 300}, 0)
	if !end || behind || p.held || len(parts) != 0 || next.Off != 188 {
		t.Fatal("overrun cursor")
	}
	p1, p2 := s.pin(10, 10), s.pin(10, 10)
	s.Unpin(p1)
	if s.pinned[10] != 1 {
		t.Fatal("shared pin released too early")
	}
	s.Unpin(p2)
	if len(s.pinned) != 0 {
		t.Fatal("last pin retained")
	}
	s.gops = append(s.gops, gop{id: 11, data: make([]byte, 188)})
	if s.snapshotStart(1) != 0 {
		t.Fatal("snapshot failed to backtrack to random access block")
	}
	s.segs = []hlsSeg{{seq: 1, startID: 12, endID: 13}}
	if _, _, _, ok := s.HLSSegmentPin(nil, 1); ok {
		t.Fatal("segment with no retained blocks accepted")
	}
}

func TestHLSClockBoundaryAndDiscontinuityAccounting(t *testing.T) {
	s := New(188, 10000)
	s.Configure(10000, 1000, 3)
	s.hlsOnKeyframe(0, -1)
	if s.segStartID != -1 {
		t.Fatal("untimed segment opened")
	}
	s.hlsOnKeyframe(0, ptsWrap-45000)
	s.hlsOnKeyframe(1, 45000)
	if len(s.segs) != 1 || s.segs[0].durMS != 1000 {
		t.Fatal("wrap duration")
	}
	s.segStartID, s.segLastPTS, s.segSpan, s.hlsStep = 2, 90000, 0, 0
	s.hlsOnKeyframe(3, 100)
	if len(s.segs) != 2 || s.segs[1].durMS != 1000 {
		t.Fatal("restart fallback duration")
	}
	s.segs = []hlsSeg{{startID: 0, disc: true}, {startID: 10, disc: true}}
	s.gops = []gop{{id: 10}}
	s.hlsPrune()
	if s.discDropped != 1 {
		t.Fatal("pruned discontinuity count")
	}
	s.Reset()
	if s.discDropped != 2 {
		t.Fatal("reset discontinuity count")
	}
	// With a very long target, the max-cadence backstop still uses the established cadence.
	s.clockPCR = 0
	s.clockStep = 90000
	s.lastPCR = maxCadence + 1
	s.clockT = 0
	s.hlsTargetMS = maxCadence
	if got := s.ringClock(); got != 90000 {
		t.Fatalf("clock backstop %d", got)
	}
}

func TestPATAndPTSMalformedFields(t *testing.T) {
	for _, afc := range []byte{2, 3} {
		p := tsfixture.PAT(0x100)
		p[3] = afc << 4
		p[4] = 255
		if parsePMTPID(p) != -1 {
			t.Fatal("invalid PAT adaptation")
		}
		if _, ok := parsePTS(p); ok {
			t.Fatal("PAT has PTS")
		}
	}
	p := tsfixture.PAT(0x100)
	p[13], p[14] = 0, 0
	if parsePMTPID(p) != -1 {
		t.Fatal("NIT mistaken for programme")
	}
	p = tsfixture.PAT(0x100)
	p[3] = 0x30
	p[4] = 1
	copy(p[6:], tsfixture.PAT(0x100)[4:])
	if parsePMTPID(p) != 0x100 {
		t.Fatal("PAT with adaptation")
	}
	p = tsfixture.PESStart(0x101, 0)
	p[11] = 0
	if _, ok := parsePTS(p); ok {
		t.Fatal("missing PTS flag")
	}
}

func TestPMTPacketStagingHasBound(t *testing.T) {
	s := New(1<<20, 10000)
	s.Update(tsfixture.PAT(0x100))
	first := tsfixture.PMT(0x100, 0x101)
	first[6], first[7] = 0xbf, 0xff
	s.Update(first)
	cont := tsfixture.Fill(0x100)
	for i := 0; i < maxPMTPackets; i++ {
		s.Update(cont)
	}
	if len(s.pmtPkts) != 0 {
		t.Fatalf("unbounded staged PMT: %d bytes", len(s.pmtPkts))
	}
}
