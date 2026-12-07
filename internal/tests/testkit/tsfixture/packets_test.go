package tsfixture

import (
	"bytes"
	"testing"

	tspes "github.com/Vateron-Media/XC_VM_Fanout/internal/media/ts/pes"
)

func TestTablesDescribeTheirVideoStream(t *testing.T) {
	pat := PAT(0x100)
	if len(pat) != P || pat[0] != 0x47 || tspes.PID(pat) != 0 || !tspes.PUSI(pat) || tspes.PMTPID(pat) != 0x100 {
		t.Fatal("invalid PAT")
	}
	for _, typ := range []byte{tspes.StreamTypeH264, tspes.StreamTypeHEVC, tspes.StreamTypeMPEG2} {
		p := PMTType(0x100, 0x101, typ)
		info, ok := tspes.ParsePMT(p)
		if !ok || len(p) != P || tspes.PID(p) != 0x100 || info.VideoPID != 0x101 || info.VideoType != typ {
			t.Fatalf("invalid PMT: %+v %v", info, ok)
		}
	}
	if p := pkt(0x1fff, false, 2); len(p) != P || tspes.PID(p) != 0x1fff || tspes.PUSI(p) || tspes.PayloadOffset(p) != -1 {
		t.Fatal("invalid adaptation-only packet")
	}
}

func TestPESAndPCRClocksRoundTrip(t *testing.T) {
	for _, clock := range []int64{0, 1, 90000, (1 << 33) - 1, (1 << 33) + 123} {
		want := clock & ((1 << 33) - 1)
		for _, p := range [][]byte{Keyframe(0x101, clock), PESStart(0x101, clock, 0x65), KeyframePCR(0x101, clock, clock)} {
			if len(p) != P || !tspes.PUSI(p) || tspes.PID(p) != 0x101 {
				t.Fatal("invalid PES header")
			}
			if pts, ok := tspes.PTS(p); !ok || pts != want {
				t.Fatalf("PTS %d want %d ok=%v", pts, want, ok)
			}
		}
		if pcr, ok := tspes.PCR(KeyframePCR(0x101, clock, clock)); !ok || pcr != want {
			t.Fatalf("PCR %d want %d ok=%v", pcr, want, ok)
		}
		encoded := EncodePTS(clock)
		if encoded[0]&1 == 0 || encoded[2]&1 == 0 || encoded[4]&1 == 0 {
			t.Fatal("PTS marker bits absent")
		}
	}
	if !tspes.RAI(Keyframe(0x101, 0)) || !tspes.StartsKeyframe(PESStart(0x101, 0, 0x65), tspes.StreamTypeH264) {
		t.Fatal("keyframe cannot be recognised")
	}
	if tspes.PUSI(Fill(0x101)) || tspes.PID(Fill(0x101)) != 0x101 {
		t.Fatal("fill starts a PES")
	}
}

func TestGenerationsAndConcatenationOwnTheirBytes(t *testing.T) {
	a, b := FillGen(0x101, 0xabcd), FillGen(0x102, 0x1234)
	if ReadGen(a) != 0xabcd || ReadGen(b) != 0x1234 {
		t.Fatal("generation lost")
	}
	joined := Concat(a, nil, b)
	if len(joined) != 2*P || !bytes.Equal(joined[:P], a) || !bytes.Equal(joined[P:], b) {
		t.Fatal("packet order lost")
	}
	a[GenOffset] = 0
	if ReadGen(joined) != 0xabcd || ReadGen(b) != 0x1234 {
		t.Fatal("fixtures share mutable storage")
	}
	if Concat() != nil {
		t.Fatal("empty concatenation is not nil")
	}
}
