package tsmux

import (
	"testing"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/media/ts/pes"
)

func TestVideoClockAndDecodeTimestamps(t *testing.T) {
	if New().pcrPID() != audioPID || NewAV().pcrPID() != videoPID {
		t.Fatal("incorrect clock carrier")
	}
	m := NewAV()
	b := m.WriteVideo(nil, make([]byte, 70000), 93000, 90000, true)
	off := tspes.PayloadOffset(b[:188])
	if b[off+4] != 0 || b[off+5] != 0 || b[off+7] != 0xc0 || b[off+8] != 10 {
		t.Fatalf("long reordered PES header: %x", b[off:off+19])
	}
	if pts, ok := tspes.PTS(b[:188]); !ok || pts != 93000 {
		t.Fatalf("PTS %d %v", pts, ok)
	}
}
