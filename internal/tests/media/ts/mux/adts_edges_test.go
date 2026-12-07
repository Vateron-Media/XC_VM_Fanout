package tsmux

import (
	"bytes"
	"errors"
	"testing"
)

func TestMalformedADTSAndID3AreRefused(t *testing.T) {
	for _, body := range [][]byte{
		{0xff, 0xf1},
		{'I', 'D', '3', 4, 0, 0, 0x80, 0, 0, 0},
		{'I', 'D', '3', 4, 0, 0, 0, 0, 0, 20},
	} {
		if _, err := parseADTS(body); !errors.Is(err, ErrNotADTS) {
			t.Fatalf("accepted %x: %v", body, err)
		}
	}
	crc := []byte{0xff, 0xf0, 0x50, 0x80, 1, 0x5f, 0xfc, 0, 0, 0x55}
	frames, err := parseADTS(crc)
	if err != nil || len(frames) != 1 || !bytes.Equal(frames[0].data, crc) {
		t.Fatalf("CRC frame: %v %v", frames, err)
	}
	if got := frames[0].duration90k(); got != 2089 {
		t.Fatalf("44.1kHz frame duration: %d", got)
	}
	if got := (frame{}).duration90k(); got != 0 {
		t.Fatalf("unknown sample rate duration: %d", got)
	}
}
