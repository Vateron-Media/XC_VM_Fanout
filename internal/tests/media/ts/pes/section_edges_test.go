package tspes

import (
	"bytes"
	"testing"
)

func TestSectionAssemblerRejectsBadStartsAndResets(t *testing.T) {
	sec := pmtSectionBytes(0x101, 0x102, 162, 1)
	packets := packetize(0x100, sec, 15)
	var a SectionAssembler
	a.Feed(packets[0])
	continuation := append([]byte(nil), packets[1]...)
	continuation[3] = 0x1f
	if a.Feed(continuation) != nil {
		t.Fatal("duplicate continuation completed a section")
	}
	if got := a.Feed(packets[1]); !bytes.Equal(got, sec) {
		t.Fatal("continuity counter wrap lost the section")
	}
	a.Feed(packets[0])
	a.Reset()
	if a.Feed(packets[1]) != nil {
		t.Fatal("reset retained partial section")
	}
	bad := append([]byte(nil), packets[0]...)
	bad[4] = 255
	a.Feed(packets[0])
	if a.Feed(bad) != nil || a.Feed(packets[1]) != nil {
		t.Fatal("invalid pointer retained a partial section")
	}
	adaptation := append([]byte(nil), packets[0]...)
	adaptation[3] = 0x20
	if a.Feed(adaptation) != nil {
		t.Fatal("adaptation-only packet emitted a section")
	}
	short := []byte{0x47, 0x40, 0x00, 0x10, 0x00, 0x02}
	if a.Feed(short) != nil {
		t.Fatal("short section emitted")
	}
	if got := a.Feed(packetize(0x100, pmtSectionBytes(0x101, 0x102, 0, 1), 2)[0]); got == nil {
		t.Fatal("assembler did not recover")
	}
}

func TestPMTSectionInvalidTablesAndPCRFallback(t *testing.T) {
	for _, sec := range [][]byte{nil, make([]byte, 12), {2, 0, 0}} {
		if _, ok := ParsePMTSection(sec); ok {
			t.Fatalf("invalid video table accepted: %x", sec)
		}
		if _, ok := PMTStreamsSection(sec); ok {
			t.Fatalf("invalid stream table accepted: %x", sec)
		}
	}
	sec := pmtSectionBytes(0x101, 0x102, 0, 1)
	for _, pcr := range []uint16{0, 0x1fff} {
		copySec := append([]byte(nil), sec...)
		copySec[8] = byte(0xe0 | pcr>>8)
		copySec[9] = byte(pcr)
		m, ok := ParsePMTSection(copySec)
		if !ok || m.PCRPID != 0x101 {
			t.Fatalf("PCR fallback: %+v %v", m, ok)
		}
	}
	sec[12] = 0x0f
	if _, ok := ParsePMTSection(sec); ok {
		t.Fatal("audio-only PMT declared video")
	}
	sec[1], sec[2] = 0xbf, 0xff
	streams, ok := PMTStreamsSection(sec)
	if !ok || len(streams) != 2 {
		t.Fatalf("truncated declared length: %v %v", streams, ok)
	}
}
