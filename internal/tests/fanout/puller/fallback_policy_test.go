// SPDX-License-Identifier: AGPL-3.0-or-later
// XC_VM_Fanout — https://github.com/Vateron-Media/XC_VM_Fanout
// See LICENSE and LICENSE-ADDITIONAL-TERMS.md

package puller

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/media/source"
)

func TestAutoDoesNotFallBackAfterVariantFetchRefusal(t *testing.T) {
	failedOrigin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer failedOrigin.Close()
	for _, tc := range []struct {
		name         string
		variant      string
		blockPrivate bool
		wantError    string
	}{
		{"private variant", "http://127.0.0.1:1/private.m3u8", true, "non-public"},
		{"unavailable variant", failedOrigin.URL + "/offline.m3u8", false, "http 503"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bin, marker := markerFfmpeg(t)
			raw := "http://provider.example/master.m3u8"
			req, err := http.NewRequest(http.MethodGet, raw, nil)
			if err != nil {
				t.Fatal(err)
			}
			resp := &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": {"application/vnd.apple.mpegurl"}},
				Request:    req,
				Body:       io.NopCloser(strings.NewReader("#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1000000\n" + tc.variant + "\n")),
			}
			err = convert(context.Background(), Source{
				URLs: []string{raw}, FfmpegBin: bin, Backend: BackendAuto, BlockPrivate: tc.blockPrivate,
			}, raw, resp, 12032, func([]byte) {})
			if err == nil || !strings.Contains(err.Error(), tc.wantError) || nativesrc.IsFormat(err) {
				t.Errorf("variant fetch error = %v, want the original %q refusal", err, tc.wantError)
			}
			if ran(marker) {
				t.Error("variant fetch refusal started ffmpeg outside the source guard")
			}
		})
	}
}
