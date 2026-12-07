package tspes

import (
	"testing"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/testkit/tsfixture"
)

func TestTruncatedTableLengthsAndStreamKinds(t *testing.T) {
	pat := tsfixture.PAT(0x100)
	if PID(pat) != 0 {
		t.Fatal("PAT PID")
	}
	pat[6], pat[7] = 0xbf, 0xff
	if PMTPID(pat) != 0x100 || len(PATPrograms(pat)) != 1 {
		t.Fatal("truncated PAT lost complete program")
	}
	pmt := tsfixture.PMT(0x100, 0x101)
	pmt[6], pmt[7] = 0xbf, 0xff
	parsed, ok := ParsePMT(pmt)
	if !ok || parsed.VideoPID != 0x101 {
		t.Fatal("truncated PMT lost complete video entry")
	}
	entries, ok := ParsePMTStreams(pmt)
	if !ok || len(entries) == 0 || entries[0] != (ES{PID: 0x101, Type: StreamTypeH264}) {
		t.Fatalf("streams: %v %v", entries, ok)
	}
	if _, ok := ParsePMTStreams(make([]byte, 188)); ok {
		t.Fatal("empty PMT accepted")
	}
	if (ES{Type: 0x99}).Kind() != "Data" {
		t.Fatal("unknown stream kind")
	}
	malformed := tsfixture.PESStart(0x101, 0, 0x65)
	malformed[4] = 1
	if StartsKeyframe(malformed, StreamTypeH264) {
		t.Fatal("invalid PES start accepted")
	}
}
