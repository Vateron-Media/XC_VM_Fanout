package tspes

import (
	"bytes"
	"github.com/Vateron-Media/XC_VM_Fanout/internal/testkit/tsfixture"
	"testing"
)

func TestPacketReadersRefuseMissingPayload(t *testing.T) {
	for _, pkt := range [][]byte{{0x47, 0, 0, 0x30}, {0x47, 0, 0, 0x20, 0}, {0x47, 0x40, 0, 0x10, 255}} {
		if PMTPID(pkt) != 0 || len(PATPrograms(pkt)) != 0 {
			t.Fatal("invalid PAT accepted")
		}
		if _, ok := ParsePMT(pkt); ok {
			t.Fatal("invalid PMT accepted")
		}
		if _, ok := ParsePMTStreams(pkt); ok {
			t.Fatal("invalid PMT streams accepted")
		}
		if _, ok := PTS(pkt); ok {
			t.Fatal("invalid PTS accepted")
		}
		if _, ok := PCR(pkt); ok {
			t.Fatal("invalid PCR accepted")
		}
		if StartsKeyframe(pkt, StreamTypeH264) {
			t.Fatal("missing payload accepted as keyframe")
		}
	}
	pkt := tsfixture.PAT(0x100)
	pkt[13], pkt[14] = 0, 0
	if PMTPID(pkt) != 0 || len(PATPrograms(pkt)) != 0 {
		t.Fatal("NIT treated as a program")
	}
	pkt = tsfixture.PMT(0x100, 0x101)
	pkt[13], pkt[14] = 0xff, 0xff
	m, ok := ParsePMT(pkt)
	if !ok || m.PCRPID != 0x101 {
		t.Fatalf("PCR fallback: %+v %v", m, ok)
	}
	pkt[17] = 0x0f
	if _, ok := ParsePMT(pkt); ok {
		t.Fatal("audio-only packet declared video")
	}
}

func TestTruncatedGolombAndRecoveryMessages(t *testing.T) {
	for _, data := range [][]byte{nil, {1}, make([]byte, 4)} {
		if _, ok := (&bitReader{b: data}).ue(); ok {
			t.Fatalf("truncated code accepted: %x", data)
		}
	}
	if intraSlice(nil) || intraSlice([]byte{0x80}) {
		t.Fatal("incomplete slice accepted")
	}
	for _, data := range [][]byte{{0xff}, {1, 0xff}, {6, 0}, {6, 1, 0x40}} {
		if exactRecoveryPoint(data) {
			t.Fatalf("invalid recovery accepted: %x", data)
		}
	}
	out := make([]byte, 8)
	n := unescape(out, []byte{0, 0, 3, 2, 0, 0, 1, 0x65})
	if !bytes.Equal(out[:n], []byte{0, 0, 2, 0, 0}) {
		t.Fatalf("NAL boundary/escape: %x", out[:n])
	}
	if n := unescape(out[:2], []byte{1, 2, 3}); n != 2 {
		t.Fatalf("bounded unescape: %d", n)
	}
	for _, c := range []struct {
		typ  byte
		name string
	}{{0x33, "vvc"}, {0x51, "av1"}, {0xea, "vc1"}, {0xff, "stream_type_0xff"}} {
		if got := StreamTypeName(c.typ); got != c.name {
			t.Errorf("type %x: %q", c.typ, got)
		}
	}
}

func TestStreamTypeLabels(t *testing.T) {
	for _, c := range []struct {
		typ        byte
		name, kind string
	}{
		{1, "mpeg1video", "Video"}, {2, "mpeg2video", "Video"}, {3, "mp2", "Audio"}, {4, "mp3", "Audio"},
		{6, "private_pes", "Data"}, {0x0f, "aac", "Audio"}, {0x10, "mpeg4", "Video"}, {0x11, "aac_latm", "Audio"},
		{0x1b, "h264", "Video"}, {0x1c, "aac_raw", "Audio"}, {0x24, "hevc", "Video"},
		{0x81, "ac3", "Audio"}, {0x82, "dts", "Audio"}, {0x84, "eac3", "Audio"}, {0x85, "eac3", "Audio"},
		{0x86, "eac3", "Audio"}, {0x87, "ac3", "Audio"}, {0x91, "ac3_bluray", "Audio"},
	} {
		if got := StreamTypeName(c.typ); got != c.name {
			t.Errorf("type %x: %q, want %q", c.typ, got, c.name)
		}
		if got := (ES{Type: c.typ}).Kind(); got != c.kind {
			t.Errorf("kind %x: %q", c.typ, got)
		}
	}
}
