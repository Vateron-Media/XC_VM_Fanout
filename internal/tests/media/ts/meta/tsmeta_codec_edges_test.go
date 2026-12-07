package tsmeta

import (
	"bytes"
	"github.com/Vateron-Media/XC_VM_Fanout/internal/testkit/tsfixture"
	"testing"
)

func TestElementaryStreamRejectsBrokenPESHeaders(t *testing.T) {
	var stream []byte
	for _, mutate := range []func([]byte){
		func(p []byte) { p[0] = 0 }, func(p []byte) { p[2] = 2 },
		func(p []byte) { p[3] = 0x20 }, func(p []byte) { p[3] = 0x30; p[4] = 255 },
		func(p []byte) { p[4] = 1 }, func(p []byte) { p[12] = 255 },
		func(p []byte) { p[3] = 0x30; p[4] = 180 },
	} {
		p := tsfixture.PESStart(0x101, 0, 0x65)
		mutate(p)
		stream = append(stream, p...)
	}
	if got := elementaryStream(stream, 0x101); len(got) != 0 {
		t.Fatalf("broken PES contributed %d bytes", len(got))
	}
	good := tsfixture.PESStart(0x101, 0, 0x65)
	if got := elementaryStream(append(stream, good...), 0x101); len(got) == 0 {
		t.Fatal("did not recover at valid PES")
	}
	continuation := bytes.Repeat([]byte{0xff}, 188)
	continuation[0], continuation[1], continuation[2], continuation[3] = 0x47, 1, 1, 0x10
	if got := elementaryStream(bytes.Repeat(continuation, 400), 0x101); len(got) <= 65536 || len(got) > 65536+184 {
		t.Fatalf("bounded snapshot size: %d", len(got))
	}
	if _, _, ok := pictureSize(good, 0x101, 2); ok {
		t.Fatal("unsupported sequence fabricated dimensions")
	}
	if got := Parse([]byte{0x47}); got != (Info{}) {
		t.Fatalf("short TS: %+v", got)
	}
}

func TestCodecMetadataForDeclaredPrograms(t *testing.T) {
	for _, video := range []struct {
		typ  int
		name string
	}{{1, "mpeg1video"}, {2, "mpeg2video"}, {0x10, "mpeg4"}, {0x1b, "h264"}, {0x24, "hevc"}, {0xea, "vc1"}} {
		for _, audio := range []struct {
			typ  int
			name string
		}{{3, "mp2"}, {4, "mp3"}, {15, "aac"}, {17, "aac_latm"}, {0x81, "ac3"}, {0x87, "eac3"}} {
			stream := append(patPacket(1, 0x100), pmtPacket(0x100, 0x101, [2]int{video.typ, 0x101}, [2]int{audio.typ, 0x102})...)
			got := Parse(stream)
			if got.VideoCodec != video.name || got.AudioCodec != audio.name || got.Complete() {
				t.Fatalf("metadata: %+v", got)
			}
		}
	}
	for _, c := range []struct {
		tag  byte
		name string
	}{{0x6a, "ac3"}, {0x7a, "eac3"}, {0x7b, "dts"}, {0x7c, "aac"}} {
		got, ok := audioCodecName(6, []byte{0x52, 1, 0, c.tag, 0})
		if !ok || got != c.name {
			t.Fatalf("descriptor %x: %q %v", c.tag, got, ok)
		}
	}
	if _, ok := audioCodecName(6, []byte{0x52, 0}); ok {
		t.Fatal("unknown private data labelled audio")
	}
	if _, ok := videoCodecName(0xff); ok {
		t.Fatal("unknown video codec accepted")
	}
	if !(Info{VideoCodec: "h264", AudioCodec: "aac", Height: 1080}).Complete() {
		t.Fatal("complete metadata rejected")
	}
	for _, pkt := range [][]byte{make([]byte, 188), {0x47, 0, 0, 0x20, 0}, {0x47, 0x40, 0, 0x10, 0xff}} {
		if parsePMTPID(pkt) != -1 || len(parseES(pkt)) != 0 {
			t.Fatal("damaged program table accepted")
		}
	}
}
