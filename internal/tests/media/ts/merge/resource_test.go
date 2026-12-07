// SPDX-License-Identifier: AGPL-3.0-or-later
package tsmerge

import (
	"bytes"
	"io"
	"strings"
	"testing"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/testkit/tsfixture"
)

func TestTimestampedUnitsAreBounded(t *testing.T) {
	for _, audio := range []bool{false, true} {
		name, body := "video", videoStream(0)
		if audio {
			name, body = "audio", audioStream(0)
		}
		t.Run(name, func(t *testing.T) {
			body = append(body, bytes.Repeat(tsfixture.Fill(esPID), (8<<20)/pktSize)...)
			in := &input{r: io.NopCloser(bytes.NewReader(body)), units: make(chan unit, 2), done: make(chan struct{})}
			if audio {
				in.scanAudio()
			} else {
				in.scanVideo()
			}
			if err := in.ended(); err == nil || !strings.Contains(err.Error(), "unit exceeds") {
				t.Fatalf("oversized %s unit accepted: %v", name, err)
			}
		})
	}
}

type panickingReader struct{}

func (panickingReader) Read([]byte) (int, error) { panic("malformed media") }
func (panickingReader) Close() error             { return nil }

func TestInputPanicBecomesStreamError(t *testing.T) {
	for _, audio := range []bool{false, true} {
		var video io.ReadCloser = panickingReader{}
		var sound io.ReadCloser = io.NopCloser(bytes.NewReader(audioStream(0)))
		if audio {
			video, sound = sound, video
		}
		m, err := New(video, []io.ReadCloser{sound}, nil)
		if err != nil {
			t.Fatal(err)
		}
		_, err = readAll(t, m)
		m.Close()
		if err == nil || !strings.Contains(err.Error(), "panic") {
			t.Fatalf("input panic did not reach the consumer: %v", err)
		}
	}
}
