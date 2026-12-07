package fmp4

import (
	"bytes"
	"errors"
	"testing"
)

func TestParserLimitsAndIncompleteTables(t *testing.T) {
	if err := walk(bytes.Repeat(mkBox("free"), (1<<16)+1), func(box) error { return nil }); !errors.Is(err, ErrFormat) {
		t.Fatalf("box count: %v", err)
	}
	if _, err := ParseInit(make([]byte, (4<<20)+1)); !errors.Is(err, ErrFormat) {
		t.Fatalf("init limit: %v", err)
	}
	if _, err := ParseFragment(make([]byte, (64<<20)+1), &Init{}); !errors.Is(err, ErrFormat) {
		t.Fatalf("fragment limit: %v", err)
	}
	tracks := bytes.Repeat(videoTrak(1, 90000, testSPS, testPPS), 17)
	if _, err := ParseInit(mkBox("moov", tracks)); !errors.Is(err, ErrFormat) {
		t.Fatalf("track limit: %v", err)
	}
	if (&Init{}).Video() != nil || (&Init{}).Audio() != nil {
		t.Fatal("missing track must be nil")
	}
	for _, b := range [][]byte{{1, 0, 0, 0, 3, 1}, {1, 0, 0, 0, 3, 0}} {
		if err := parseAVCC(&Track{}, b); !errors.Is(err, ErrFormat) {
			t.Fatalf("avcC %x: %v", b, err)
		}
	}
	if _, ok := baseMediaDecodeTime(mkBox("tfdt", []byte{0, 0, 0, 0})); ok {
		t.Fatal("short decode time accepted")
	}
	in := &Init{Tracks: []Track{{ID: 1, Kind: KindVideo}}}
	if err := parseMoof(mkBox("traf", mkBox("tfhd", []byte{0, 0, 0, 2}, u32(1)), mkBox("tfdt", []byte{0, 0, 0, 0}, u32(0))), nil, in, &Fragment{}); err != nil {
		t.Fatal(err)
	}
	for _, flags := range []byte{1, 4} {
		off := 0
		_, err := parseTrun(append([]byte{0, 0, 0, flags}, u32(0)...), nil, &off, map[byte]int64{1: 1, 4: 0}[flags], 0, trackDefaults{}, &in.Tracks[0], &Fragment{})
		if !errors.Is(err, ErrFormat) {
			t.Fatalf("trun flags %d: %v", flags, err)
		}
	}
	off := 0
	out := &Fragment{}
	// Version zero composition offsets are unsigned wire values, interpreted in the sample clock.
	if _, err := parseTrun(append(append([]byte{0, 0, 8, 0}, u32(1)...), u32(5)...), []byte{7}, &off, -1, 10, trackDefaults{size: 1, duration: 3}, &in.Tracks[0], out); err != nil || out.Video[0].PTS != 15 {
		t.Fatalf("version zero offset: %+v %v", out, err)
	}
}
