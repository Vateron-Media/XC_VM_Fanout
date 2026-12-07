package tsmeta

import (
	"math/rand"
	"testing"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/testkit/tsfixture"
)

func TestMetadataMissingPacketsAndCodecDispatch(t *testing.T) {
	noStart := tsfixture.PESStart(0x101, 0)
	noStart[1] &^= 0x40
	if got := Parse(append(make([]byte, 188), noStart...)); got != (Info{}) {
		t.Fatalf("metadata from missing PSI: %+v", got)
	}
	p := tsfixture.PMT(0x100, 0x101)
	p[17] = 0
	p[18], p[19] = 0, 0
	if len(parseES(p)) != 0 {
		t.Fatal("padding became ES")
	}
	if sectionEnd([]byte{0, 15, 255}) != 3 {
		t.Fatal("section bound")
	}
	for _, st := range []byte{0x1b, 0x24} {
		var nal []byte
		if st == 0x1b {
			nal = h264SPS(20, 15, true, 0, 0)
		} else {
			nal = hevcSPS(320, 240, 0, 0)
		}
		pkt := tsfixture.PESStart(0x101, 0, nal...)
		w, h, ok := pictureSize(pkt, 0x101, st)
		if !ok || w != 320 || h != 240 {
			t.Fatalf("codec %x: %dx%d %v", st, w, h, ok)
		}
		stream := append(tsfixture.PAT(0x100), tsfixture.PMTType(0x100, 0x101, st)...)
		info := Parse(append(stream, pkt...))
		if info.Width != 320 || info.Height != 240 {
			t.Fatalf("parsed picture dimensions: %+v", info)
		}
	}
	ts := append(tsfixture.PAT(0x100), tsfixture.PMT(0x100, 0x101)...)
	if Parse(ts).VideoCodec != "h264" {
		t.Fatal("video codec without picture data")
	}
}

func TestSPSMalformedPrefixCorpus(t *testing.T) {
	// Short random headers exercise malformed syntax and must never yield a nonpositive size.
	r := rand.New(rand.NewSource(364145))
	for n := 0; n < 200000; n++ {
		b := make([]byte, r.Intn(32))
		_, _ = r.Read(b)
		if n%2 == 0 && len(b) > 0 {
			b[0] = 100
		}
		for _, parse := range []func([]byte) (int, int, bool){parseH264SPS, parseHEVCSPS} {
			w, h, ok := parse(b)
			if ok && (w <= 0 || h <= 0) {
				t.Fatalf("invalid dimensions %dx%d for %x", w, h, b)
			}
		}
	}
	if _, _, ok := hevcPictureSize(annexB([]byte{66})); ok {
		t.Fatal("short HEVC NAL accepted")
	}
}

func TestHEVCProfileLayerTruncations(t *testing.T) {
	// Every sub-layer declares profile and level; cut each field at every bit offset.
	for layers := 1; layers <= 7; layers++ {
		w := &bitWriter{}
		w.bits(0, 96)
		for i := 0; i < layers; i++ {
			w.bit(1)
			w.bit(1)
		}
		for i := layers; i < 8; i++ {
			w.bits(0, 2)
		}
		for i := 0; i < layers; i++ {
			w.bits(0, 32)
			w.bits(0, 32)
			w.bits(0, 24)
			w.bits(0, 8)
		}
		for end := 0; end <= w.n; end++ {
			prefix := &bitWriter{}
			shift := (8 - end%8) % 8
			prefix.bits(0, shift)
			for i := 0; i < end; i++ {
				prefix.bit(uint(w.buf[i/8] >> (7 - uint(i%8))))
			}
			reader := &bitReader{buf: prefix.bytes(), pos: shift}
			got := skipProfileTierLevel(reader, layers)
			if end < w.n && got {
				t.Fatalf("accepted %d of %d layer bits", end, w.n)
			}
		}
	}
}
