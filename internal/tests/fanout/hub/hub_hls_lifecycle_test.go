package hub

import (
	"github.com/Vateron-Media/XC_VM_Fanout/internal/testkit/tsfixture"
	"strconv"
	"strings"
	"testing"
)

func TestHLSBufferGatingAndFlush(t *testing.T) {
	h := New(1<<20, 12000)
	h.Configure(12000, 2000, 4)
	h.Publish(tsfixture.PAT(0x100))
	h.Publish(tsfixture.PMT(0x100, 0x101))
	for i := int64(0); i < 16; i++ {
		h.Publish(tsfixture.KeyframePCR(0x101, i*90000, i*90000))
	}
	playlist := h.HLSPlaylist()
	if !strings.Contains(playlist, "#EXTINF:") {
		t.Fatalf("no segments: %s", playlist)
	}
	seq := -1
	for _, line := range strings.Split(playlist, "\n") {
		if strings.HasSuffix(line, ".ts") {
			seq, _ = strconv.Atoi(strings.TrimSuffix(line, ".ts"))
			break
		}
	}
	segment := h.HLSSegment(seq)
	if len(segment) == 0 || len(segment)%188 != 0 || segment[0] != 0x47 {
		t.Fatal("HLS segment is not TS")
	}
	segment[0] = 0
	if h.HLSSegment(seq)[0] != 0x47 {
		t.Fatal("viewer mutated cached stream")
	}
	_, before, _ := h.RingStats()
	h.SetIdleRatio(.25)
	h.SetGated(true)
	_, after, _ := h.RingStats()
	if after >= before {
		t.Fatalf("gating did not shrink retained history: %d -> %d", before, after)
	}
	h.SetGated(false)
	if h.NoKeyframeCuts() != 0 {
		t.Fatal("keyframed source reported missing keyframes")
	}
	h.Flush()
	size, _, gops := h.RingStats()
	if size != 0 || gops != 0 || h.HLSPlaylist() != "" || h.HLSSegment(seq) != nil {
		t.Fatal("stopped producer retained playable media")
	}
}
