// SPDX-License-Identifier: AGPL-3.0-or-later
package fmp4

import (
	"bytes"
	"errors"
	"testing"
)

func TestFragmentBudgetsAcrossRuns(t *testing.T) {
	in := &Init{Tracks: []Track{{ID: 1, Kind: KindVideo, TimeScale: 90000}}}
	for _, tc := range []struct {
		name   string
		size   uint32
		counts []uint32
		bytes  int
	}{
		{"zero-sized samples", 0, []uint32{1000, 1000}, 1000},
		{"aggregate samples", 1, []uint32{65536, 1}, 65537},
	} {
		t.Run(tc.name, func(t *testing.T) {
			boxes := [][]byte{
				mkBox("tfhd", []byte{0, 0, 0, 0x10}, u32(1), u32(tc.size)),
				mkBox("tfdt", []byte{0, 0, 0, 0}, u32(0)),
			}
			for _, n := range tc.counts {
				boxes = append(boxes, mkBox("trun", []byte{0, 0, 0, 0}, u32(n)))
			}
			seg := append(mkBox("moof", mkBox("traf", boxes...)), mkBox("mdat", make([]byte, tc.bytes))...)
			if _, err := ParseFragment(seg, in); !errors.Is(err, ErrFormat) {
				t.Fatalf("hostile sample table accepted: %v", err)
			}
		})
	}
}

func TestAnnexBBoundsZeroLengthUnits(t *testing.T) {
	track := &Track{NALULengthSize: 1}
	if _, err := AnnexBFromAVCC(nil, bytes.Repeat([]byte{0}, 65537), track, false); !errors.Is(err, ErrFormat) {
		t.Fatalf("zero-length NAL units accepted: %v", err)
	}
}

func TestLengthAdditionCannotOverflowOn32Bit(t *testing.T) {
	in := &Init{Tracks: []Track{{ID: 1, Kind: KindVideo, TimeScale: 90000}}}
	traf := mkBox("traf",
		mkBox("tfhd", []byte{0, 0, 0, 0}, u32(1)),
		mkBox("tfdt", []byte{0, 0, 0, 0}, u32(0)),
		mkBox("trun", []byte{0, 0, 2, 0}, u32(2), u32(1), u32(0x7fffffff)))
	seg := append(mkBox("moof", traf), mkBox("mdat", []byte{1, 2})...)
	if _, err := ParseFragment(seg, in); !errors.Is(err, ErrFormat) {
		t.Fatalf("overflowing sample size accepted: %v", err)
	}
	if _, err := AnnexBFromAVCC(nil, []byte{0x7f, 0xff, 0xff, 0xff, 1}, &Track{NALULengthSize: 4}, false); !errors.Is(err, ErrFormat) {
		t.Fatalf("overflowing NAL size accepted: %v", err)
	}
}
