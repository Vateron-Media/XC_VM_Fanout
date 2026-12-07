// SPDX-License-Identifier: AGPL-3.0-or-later
package nativesrc

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/media/fmp4"
	"github.com/Vateron-Media/XC_VM_Fanout/internal/media/ts/mux"
)

type resourceTestTransport struct{ panicOnRead bool }

func (tr resourceTestTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if tr.panicOnRead {
		panic("hostile parser input")
	}
	body := tsSegment(0)
	return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(body)), ContentLength: int64(len(body)), Request: req, Header: make(http.Header)}, nil
}

func TestHLSWorkerPanicDoesNotStopOtherStreams(t *testing.T) {
	base, _ := url.Parse("http://provider.example/index.m3u8")
	pl, err := parseHLSPlaylist([]byte("#EXTM3U\n#EXT-X-TARGETDURATION:1\n#EXTINF:1,\nsegment.ts\n#EXT-X-ENDLIST\n"), base)
	if err != nil {
		t.Fatal(err)
	}
	for _, panics := range []bool{true, false} {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		pr, pw := io.Pipe()
		p := &hlsPuller{ctx: ctx, base: base, client: &http.Client{Transport: resourceTestTransport{panics}}, pw: pw, seen: map[string]bool{}}
		go p.run(pl)
		body, err := io.ReadAll(pr)
		pr.Close()
		cancel()
		if panics {
			if !errors.Is(err, ErrFormat) {
				t.Fatalf("worker panic was not reported as a stream error: %v", err)
			}
		} else if err != nil || len(body) != len(tsSegment(0)) {
			t.Fatalf("healthy stream after hostile stream: %d bytes, %v", len(body), err)
		}
	}
}

type keyResourceTransport struct{ calls int }

func (tr *keyResourceTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	tr.calls++
	return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("0123456789abcdef")), Request: req, Header: make(http.Header)}, nil
}

func TestHLSRotatingKeyCacheIsBounded(t *testing.T) {
	tr := &keyResourceTransport{}
	p := &hlsPuller{ctx: context.Background(), client: &http.Client{Transport: tr}, keys: map[string][]byte{}}
	for i := 0; i < 128; i++ {
		u, _ := url.Parse("http://provider.example/key?" + strings.Repeat("x", i))
		if _, err := p.keyFor(&hlsKey{URI: u}); err != nil {
			t.Fatal(err)
		}
		if len(p.keys) > 64 {
			t.Fatal("rotating keys grew the cache past 64 entries")
		}
	}
	u, _ := url.Parse("http://provider.example/key?" + strings.Repeat("x", 8192))
	if _, err := p.keyFor(&hlsKey{URI: u}); err != nil {
		t.Fatal(err)
	}
	if _, ok := p.keys[u.String()]; ok {
		t.Fatal("oversized key URI retained in the cache")
	}
	first, _ := url.Parse("http://provider.example/key?")
	before := tr.calls
	if _, err := p.keyFor(&hlsKey{URI: first}); err != nil || tr.calls != before+1 {
		t.Fatalf("evicted key could not be fetched again: %v", err)
	}
}

func TestRemuxReleasesPreviousSampleTail(t *testing.T) {
	in, err := fmp4.ParseInit(fmp4Init())
	if err != nil {
		t.Fatal(err)
	}
	p := &hlsPuller{init: in, mux: tsmux.NewAV(), samples: make([]muxSample, 20)}
	for i := range p.samples {
		p.samples[i].data = []byte("old segment")
	}
	if _, err := p.remuxFragment(fmp4Segment(0)); err != nil {
		t.Fatal(err)
	}
	for _, s := range p.samples[:cap(p.samples)][len(p.samples):] {
		if s.data != nil {
			t.Fatal("unused sample tail still retains the previous segment")
		}
	}
}

func TestPlaylistResourceBudgets(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
		base string
	}{
		{"entries", "#EXTM3U\n" + strings.Repeat("s.ts\n", 65537), "http://provider.example/index.m3u8"},
		{"resolved URIs", "#EXTM3U\n" + strings.Repeat("s.ts\n", 4096), "http://provider.example/" + strings.Repeat("x", 5000) + "/index.m3u8"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base, err := url.Parse(tc.base)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := parseHLSPlaylist([]byte(tc.body), base); !errors.Is(err, ErrFormat) {
				t.Fatalf("playlist exceeded its resource budget without a format refusal: %v", err)
			}
		})
	}
}
