package nativesrc

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/media/ts/merge"
)

func TestSplitRenditionFailureClosesOpenedPulls(t *testing.T) {
	for _, joinFailure := range []bool{false, true} {
		t.Run(map[bool]string{false: "audio fetch", true: "merge startup"}[joinFailure], func(t *testing.T) {
			bodies := map[string]string{"master.m3u8": splitMaster, "video.m3u8": "#EXTM3U\n#EXTINF:1,\nv.ts\n#EXT-X-ENDLIST\n"}
			if joinFailure {
				bodies["audio.m3u8"] = "#EXTM3U\n#EXTINF:1,\na.ts\n#EXT-X-ENDLIST\n"
			}
			srv := newMasterServer(t, bodies)
			original := mergeRenditions
			defer func() { mergeRenditions = original }()
			closed := 0
			mergeRenditions = func(video io.ReadCloser, audio []io.ReadCloser, _ []string) (*tsmerge.Merger, error) {
				for _, rc := range append([]io.ReadCloser{video}, audio...) {
					r := rc.(*hlsReader)
					cancel := r.cancel
					r.cancel = func() { closed++; cancel() }
				}
				return nil, errors.New("merge startup failed")
			}
			if _, err := OpenHLSPull(context.Background(), srv.URL+"/master.m3u8", Options{}); err == nil {
				t.Fatal("split pull failure ignored")
			}
			if joinFailure && closed != 2 {
				t.Fatalf("opened pulls closed %d times", closed)
			}
		})
	}
}
