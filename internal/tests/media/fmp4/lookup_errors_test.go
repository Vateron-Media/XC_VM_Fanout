package fmp4

import (
	"errors"
	"testing"
)

func TestLookupRejectsPartialResultsFromMalformedTree(t *testing.T) {
	valid := []byte{0, 0, 0, 9, 't', 'e', 's', 't', 7}
	bad := append(append([]byte{}, valid...), 1, 2, 3)
	if got := find(bad, "test"); got != nil {
		t.Fatalf("partial box accepted: %x", got)
	}
	if got := findAll(bad, "test"); got != nil {
		t.Fatalf("partial boxes accepted: %x", got)
	}
}

func TestFragmentDefaultsAndShortTables(t *testing.T) {
	track := Track{ID: 1, Kind: KindVideo, TimeScale: 90000}
	in := &Init{Tracks: []Track{track}}
	tfhd := mkBox("tfhd", []byte{0, 0, 0, 0x18}, u32(1), u32(3000), u32(1))
	tfdt := mkBox("tfdt", []byte{0, 0, 0, 0}, u32(0))
	trun := mkBox("trun", []byte{0, 0, 0, 0}, u32(1))
	out := &Fragment{}
	if err := parseMoof(mkBox("traf", tfhd, tfdt, trun), []byte{0x65}, in, out); err != nil || len(out.Video) != 1 {
		t.Fatalf("default-duration sample: %+v %v", out, err)
	}
	for _, table := range [][]byte{nil, append([]byte{0, 0, 2, 0}, u32(1)...)} {
		offset := 0
		if _, err := parseTrun(table, []byte{1}, &offset, 0, 0, trackDefaults{}, &track, &Fragment{}); !errors.Is(err, ErrFormat) {
			t.Fatal("short run accepted")
		}
	}
	if err := parseAVCC(&track, nil); !errors.Is(err, ErrFormat) {
		t.Fatal("short AVC configuration accepted")
	}
}
