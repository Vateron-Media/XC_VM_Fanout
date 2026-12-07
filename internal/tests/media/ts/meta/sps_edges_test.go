package tsmeta

import "testing"

func TestInvalidSPSDimensionsAndCodeLengths(t *testing.T) {
	if _, _, ok := parseH264SPS(h264SPS(20, 15, true, 200, 0)[1:]); ok {
		t.Fatal("negative cropped H264 width accepted")
	}
	if _, _, ok := parseHEVCSPS(hevcSPS(20, 15, 200, 0)[2:]); ok {
		t.Fatal("negative cropped HEVC width accepted")
	}
	if _, _, ok := hevcPictureSize(annexB([]byte{32 << 1, 1, 1})); ok {
		t.Fatal("HEVC VPS mistaken for SPS")
	}
	if _, ok := (&bitReader{buf: make([]byte, 6)}).ue(); ok {
		t.Fatal("unbounded Golomb code accepted")
	}
	w := &bitWriter{}
	w.bits(66, 8)
	w.bits(0, 8)
	w.bits(30, 8)
	w.ue(0)
	w.ue(0)
	w.ue(1)
	w.bit(0)
	w.ue(0)
	w.ue(0)
	w.ue(257)
	if _, _, ok := parseH264SPS(w.bytes()); ok {
		t.Fatal("oversized reference picture cycle accepted")
	}
}

func TestHighProfileChromaScalingAndPictureOrder(t *testing.T) {
	for chroma := uint(0); chroma <= 3; chroma++ {
		for poc := uint(0); poc <= 1; poc++ {
			w := &bitWriter{}
			w.bits(100, 8)
			w.bits(0, 8)
			w.bits(31, 8)
			w.ue(0)
			w.ue(chroma)
			if chroma == 3 {
				w.bit(0)
			}
			w.ue(0)
			w.ue(0)
			w.bit(0)
			w.bit(1)
			lists := 8
			if chroma == 3 {
				lists = 12
			}
			for i := 0; i < lists; i++ {
				w.bit(1)
				n := 16
				if i >= 6 {
					n = 64
				}
				for j := 0; j < n; j++ {
					w.ue(0)
				}
			}
			w.ue(0)
			w.ue(poc)
			if poc == 0 {
				w.ue(0)
			} else {
				w.bit(0)
				w.ue(0)
				w.ue(0)
				w.ue(2)
				w.ue(0)
				w.ue(0)
			}
			w.ue(1)
			w.bit(0)
			w.ue(19)
			w.ue(14)
			w.bit(1)
			w.bit(1)
			w.bit(1)
			w.ue(0)
			w.ue(1)
			w.ue(0)
			w.ue(1)
			data := w.bytes()
			width, height, ok := parseH264SPS(data)
			wantW, wantH := 318, 238
			if chroma == 0 || chroma == 3 {
				wantW, wantH = 319, 239
			} else if chroma == 2 {
				wantH = 239
			}
			if !ok || width != wantW || height != wantH {
				t.Fatalf("chroma=%d poc=%d: %dx%d %v", chroma, poc, width, height, ok)
			}
			for i := 0; i < len(data); i++ {
				a, b, ok := parseH264SPS(data[:i])
				if ok && (a < 318 || a > 320 || b < 238 || b > 240) {
					t.Fatalf("truncated SPS fabricated dimensions %dx%d", a, b)
				}
			}
		}
	}
}

func TestHEVCTruncationsAndSignedCodes(t *testing.T) {
	full := hevcSPS(1920, 1080, 0, 0)[2:]
	for i := 0; i < len(full); i++ {
		w, h, ok := parseHEVCSPS(full[:i])
		if ok && (w != 1920 || h != 1080) {
			t.Fatalf("truncated HEVC fabricated %dx%d", w, h)
		}
	}
	writer := &bitWriter{}
	for i := uint(0); i < 5; i++ {
		writer.ue(i)
	}
	reader := &bitReader{buf: writer.bytes()}
	for _, want := range []int{0, 1, -1, 2, -2} {
		got, ok := reader.se()
		if !ok || got != want {
			t.Fatalf("signed code: %d %v want %d", got, ok, want)
		}
	}
	if _, ok := (&bitReader{}).se(); ok {
		t.Fatal("empty signed code accepted")
	}
	if skipScalingList(&bitReader{}, 16) {
		t.Fatal("missing scaling list accepted")
	}
}
