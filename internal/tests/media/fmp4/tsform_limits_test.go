package fmp4

import (
	"bytes"
	"errors"
	"testing"
)

func TestAnnexBRejectsInvalidConfigurationAndExpansion(t *testing.T) {
	for _, size := range []int{0, 5} {
		prefix := []byte("keep")
		out, err := AnnexBFromAVCC(prefix, nil, &Track{NALULengthSize: size}, true)
		if !errors.Is(err, ErrFormat) || !bytes.Equal(out, prefix) {
			t.Fatalf("size %d: %x %v", size, out, err)
		}
	}
	for _, track := range []Track{
		{NALULengthSize: 1, SPS: [][]byte{make([]byte, maxAccessUnitBytes)}},
		{NALULengthSize: 1, PPS: [][]byte{make([]byte, maxAccessUnitBytes)}},
	} {
		if _, err := AnnexBFromAVCC(nil, nil, &track, true); !errors.Is(err, ErrFormat) {
			t.Fatalf("oversized parameter set: %v", err)
		}
	}
	data := bytes.Repeat([]byte{1, 0x65}, maxNALUnits+1)
	if _, err := AnnexBFromAVCC(nil, data, &Track{NALULengthSize: 1}, false); !errors.Is(err, ErrFormat) {
		t.Fatalf("NAL budget: %v", err)
	}
	prefix := make([]byte, maxAccessUnitBytes-4)
	if _, err := AnnexBFromAVCC(prefix, []byte{1, 0x65}, &Track{NALULengthSize: 1}, false); !errors.Is(err, ErrFormat) {
		t.Fatalf("output expansion: %v", err)
	}
	if _, err := ADTS(nil, make([]byte, 0x1fff), &Track{}); !errors.Is(err, ErrFormat) {
		t.Fatalf("oversized AAC frame: %v", err)
	}
}
