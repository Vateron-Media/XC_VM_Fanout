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

type coverageTransport func(*http.Request) (*http.Response, error)

func (f coverageTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func coverageClient(body []byte, status int) *http.Client {
	return &http.Client{Transport: coverageTransport(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: status, Body: io.NopCloser(bytes.NewReader(body)), ContentLength: int64(len(body)), Request: req, Header: make(http.Header)}, nil
	})}
}
func coverageURL(s string) *url.URL {
	u, err := url.Parse(s)
	if err != nil {
		panic(err)
	}
	return u
}

func TestSourceInvalidOpenArguments(t *testing.T) {
	ctx := context.Background()
	for _, raw := range []string{"%", "http://example.test/a"} {
		opt := Options{}
		if raw != "%" {
			opt.Proxy = "%"
		}
		if _, err := OpenHLSPull(ctx, raw, opt); err == nil {
			t.Fatalf("invalid HLS arguments accepted: %s", raw)
		}
	}
	if _, err := openHTTP(ctx, &url.URL{Scheme: "http", Host: "bad\nname"}, Options{}); err == nil {
		t.Fatal("bad request host accepted")
	}
	if _, err := openFile(t.TempDir()); err == nil {
		t.Fatal("directory opened as media")
	}
	rc := io.NopCloser(strings.NewReader("x"))
	if WrapIdleTimeout(rc, 0) != rc || WrapIdleTimeout(nil, time.Second) != nil {
		t.Fatal("disabled idle wrapper")
	}
	resp := &http.Response{StatusCode: 200, Body: rc}
	if _, err := AdoptHTTP(ctx, resp, Options{Proxy: "%"}); err == nil {
		t.Fatal("adoption bypassed invalid proxy")
	}
	for _, u := range []*url.URL{{Scheme: "udp"}, {Scheme: "udp", Host: "noport"}, {Scheme: "udp", Host: "127.0.0.1:bad"}, {Scheme: "udp", Host: "127.0.0.1:-1"}} {
		if _, err := openUDP(ctx, u); err == nil {
			t.Fatalf("invalid UDP source accepted: %s", u)
		}
	}
	tr := (Options{Proxy: "%"}).transport(time.Second)
	if _, err := tr.Proxy(&http.Request{}); err == nil {
		t.Fatal("bad proxy allows direct connection")
	}
	guarded := (Options{BlockPrivate: true}).client((&Options{}).transport(time.Second), time.Second)
	if guarded == nil {
		t.Fatal("public-only client missing")
	}
	if _, err := (Options{Proxy: "http:///path"}).proxyURL(); err == nil {
		t.Fatal("hostless proxy accepted")
	}
	req, _ := http.NewRequest("GET", "http://example.test", nil)
	(Options{Headers: []string{"bad", ": ignored"}}).apply(req)
	if len(req.Header) != 0 {
		t.Fatal("invalid header applied")
	}
}

func TestHLSClassifyInvalidManifestsAndRenditions(t *testing.T) {
	base := coverageURL("http://provider.test/list.m3u8")
	ctx := context.Background()
	for _, body := range [][]byte{nil, []byte("#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1\n%\n")} {
		if _, err := startHLSPull(ctx, base, Options{}, coverageClient(nil, 200), body); err == nil {
			t.Fatal("invalid manifest accepted")
		}
	}
	master := []byte("#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1\nv.m3u8\n")
	for _, body := range [][]byte{nil, master} {
		if _, err := startHLSPull(ctx, base, Options{}, coverageClient(body, 200), master); err == nil {
			t.Fatal("invalid nested manifest accepted")
		}
	}
	if _, err := startHLSPull(ctx, base, Options{}, coverageClient(nil, 500), master); err == nil {
		t.Fatal("failed variant fetch accepted")
	}
	variant := &hlsVariant{URI: base, Audio: "group"}
	for _, rs := range [][]hlsRendition{nil, make([]hlsRendition, 65)} {
		if _, err := openSplit(ctx, Options{}, coverageClient(nil, 200), variant, rs); err == nil {
			t.Fatal("invalid rendition count accepted")
		}
	}
	for _, body := range [][]byte{nil, master, []byte("#EXTM3U\n#EXTINF:1,\ns.aac\n")} {
		if _, err := openRendition(ctx, base, Options{}, coverageClient(body, 200), "audio"); err == nil {
			t.Fatal("invalid rendition accepted")
		}
	}
	if _, err := openRendition(ctx, base, Options{}, coverageClient(nil, 500), "audio"); err == nil {
		t.Fatal("rendition fetch failure ignored")
	}
	if _, err := openSplit(ctx, Options{}, coverageClient(nil, 500), variant, []hlsRendition{{URI: base}}); err == nil {
		t.Fatal("video fetch failure ignored")
	}
	for _, tag := range []string{"en", "1ab", "a-b"} {
		if iso639(tag) != "" {
			t.Fatal("invalid language accepted")
		}
	}
	if describeInit(&fmp4.Init{}) != "no usable tracks" {
		t.Fatal("empty init description")
	}
	if muxFor(&hlsPlaylist{}, &fmp4.Init{Tracks: []fmp4.Track{{Kind: fmp4.KindAudio}}}) == nil {
		t.Fatal("audio-only fMP4 mux missing")
	}
	if _, err := parseHLSPlaylist(make([]byte, maxPlaylistBytes+1), base); !errors.Is(err, ErrFormat) {
		t.Fatalf("playlist cap: %v", err)
	}
	if _, err := parseHLSPlaylist([]byte(strings.Repeat("x", (1<<20)+1)), base); err == nil {
		t.Fatal("oversize line accepted")
	}
	if _, err := parseHLSPlaylist([]byte("#EXT-X-MAP:"+strings.Repeat("URI=\"x\",", maxPlaylistEntries+2)), base); !errors.Is(err, ErrFormat) {
		t.Fatalf("same-line URI budget: %v", err)
	}
	pl, err := parseHLSPlaylist([]byte("\n#EXT-X-MEDIA:TYPE=SUBTITLES\n#EXT-X-MEDIA:TYPE=AUDIO\n"), base)
	if err != nil || len(pl.Renditions) != 0 {
		t.Fatal("subtitles treated as audio rendition")
	}
	if pickVariant(&hlsPlaylist{Variants: []hlsVariant{{}}}) != nil {
		t.Fatal("nil variant URI selected")
	}
	if u, err := resolveURI(nil, "relative.ts"); err != nil || u.String() != "relative.ts" {
		t.Fatalf("base-less URI: %v %v", u, err)
	}
	p := &hlsPuller{}
	pl = &hlsPlaylist{Segments: []hlsSegment{{URI: base}, {URI: base}, {URI: base}, {URI: base}}}
	p.join(pl)
	if len(p.seen) != 1 {
		t.Fatal("URI-mode join did not skip old edge")
	}
	if overlapsWindow(&hlsPlaylist{}, pl) || rolledUnderAFrozenSequence(pl, &hlsPlaylist{}) {
		t.Fatal("empty windows overlap/roll")
	}
}

func TestHLSSegmentReadAndDecryptFailures(t *testing.T) {
	ctx := context.Background()
	base := coverageURL("http://provider.test/s.ts")
	p := &hlsPuller{ctx: ctx, client: coverageClient(nil, 200), keys: map[string][]byte{}}
	invalid := &url.URL{Scheme: "http", Host: "bad\nhost"}
	if err := p.streamSegment(hlsSegment{URI: invalid}, 0); err == nil {
		t.Fatal("invalid segment request accepted")
	}
	if _, _, err := hlsFetch(ctx, invalid, Options{}, p.client); err == nil {
		t.Fatal("invalid playlist request accepted")
	}
	readErr := errors.New("truncated response")
	p.client = &http.Client{Transport: coverageTransport(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: coverageFailReader{readErr}, Request: r}, nil
	})}
	if err := p.streamSegment(hlsSegment{URI: base}, 0); !errors.Is(err, readErr) {
		t.Fatalf("segment read: %v", err)
	}
	if _, _, err := hlsFetch(ctx, base, Options{}, p.client); !errors.Is(err, readErr) {
		t.Fatalf("playlist read: %v", err)
	}
	p.client = coverageClient([]byte{1}, 200)
	if _, err := p.keyFor(&hlsKey{URI: base}); err == nil {
		t.Fatal("short key accepted")
	}
	p.client = coverageClient(nil, 500)
	if _, err := p.keyFor(&hlsKey{URI: base}); err == nil {
		t.Fatal("key fetch failure ignored")
	}
	p.client = coverageClient(make([]byte, 16), 200)
	if err := p.streamSegment(hlsSegment{URI: base, Key: &hlsKey{URI: base}}, 0); err == nil {
		t.Fatal("invalid ciphertext accepted")
	}
	p.client = coverageClient([]byte{1, 2}, 200)
	p.keys = map[string][]byte{base.String(): make([]byte, 16)}
	if err := p.streamSegment(hlsSegment{URI: base, Key: &hlsKey{URI: base}}, 0); err == nil {
		t.Fatal("short ciphertext accepted")
	}
	p.segBuf.Grow(maxRetainedSegBuf + 1)
	if err := p.streamSegment(hlsSegment{URI: base, Range: &hlsRange{Offset: 100, Length: 1}}, 0); err == nil {
		t.Fatal("short full resource accepted")
	}
	if p.segBuf.Cap() > maxRetainedSegBuf {
		t.Fatal("oversize retained segment buffer")
	}
	p.client = coverageClient(nil, 200)
	p.init = &fmp4.Init{}
	p.mux = tsmux.NewAV()
	if err := p.streamSegment(hlsSegment{URI: base}, 0); !errors.Is(err, ErrHLSIsFMP4) {
		t.Fatalf("initial fragment refusal: %v", err)
	}
	p.mux.WriteVideo(nil, []byte{1}, 0, 0, true)
	if err := p.streamSegment(hlsSegment{URI: base}, 0); errors.Is(err, ErrHLSIsFMP4) || err == nil {
		t.Fatalf("running fragment error: %v", err)
	}
	p.init = nil
	p.mux = tsmux.New()
	p.mux.WriteAudio(nil, []byte{1}, 0)
	if err := p.streamSegment(hlsSegment{URI: base}, 0); errors.Is(err, ErrHLSNotTS) || err == nil {
		t.Fatalf("running packed error: %v", err)
	}
	p.client = &http.Client{Transport: coverageTransport(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("x")), Request: &http.Request{}}, nil
	})}
	if _, u, err := hlsFetch(ctx, base, Options{}, p.client); err != nil || u != base {
		t.Fatalf("missing final URL: %v %v", u, err)
	}
}

type coverageFailReader struct{ err error }

func (r coverageFailReader) Read([]byte) (int, error) { return 0, r.err }
func (r coverageFailReader) Close() error             { return nil }

func TestHLSPacingCancellationAndManifestFailures(t *testing.T) {
	p := &hlsPuller{ctx: context.Background(), paced: hlsVODLead + .002, paceStart: time.Now()}
	if !p.pace() {
		t.Fatal("healthy pace timer cancelled")
	}
	base := coverageURL("http://provider.test/list.m3u8")
	for _, kind := range []string{"manifest", "paced cancellation"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			pr, pw := io.Pipe()
			defer pr.Close()
			p := &hlsPuller{ctx: ctx, pw: pw, base: base, client: coverageClient(nil, 500)}
			pl := &hlsPlaylist{}
			if kind == "paced cancellation" {
				pl.Endlist = true
				pl.Segments = []hlsSegment{{URI: base}}
				p.paced = hlsVODLead + 3600
				go func() { time.Sleep(time.Millisecond); cancel() }()
			}
			go p.run(pl)
			_, err := io.ReadAll(pr)
			if kind == "manifest" && (err == nil || !strings.Contains(err.Error(), "manifest unreachable")) {
				t.Fatalf("manifest threshold failure: %v", err)
			}
			if kind == "paced cancellation" && err != nil {
				t.Fatal(err)
			}
		})
	}
	for _, status := range []int{200, 500} {
		manifest := []byte("#EXTM3U\n#EXT-X-MAP:URI=\"init.mp4\"\n#EXTINF:1,\ns.m4s\n")
		if _, err := startHLSPull(context.Background(), base, Options{}, coverageClient(nil, status), manifest); !errors.Is(err, ErrHLSIsFMP4) {
			t.Fatalf("invalid init segment %d: %v", status, err)
		}
	}
}

func TestHLSRequestFailureCapsAndSequenceFallback(t *testing.T) {
	base := coverageURL("http://provider.test/s.ts")
	failure := errors.New("request failed")
	client := &http.Client{Transport: coverageTransport(func(*http.Request) (*http.Response, error) { return nil, failure })}
	p := &hlsPuller{ctx: context.Background(), client: client}
	if err := p.streamSegment(hlsSegment{URI: base}, 0); !errors.Is(err, failure) {
		t.Fatalf("segment request: %v", err)
	}
	if _, _, err := hlsFetch(p.ctx, base, Options{}, client); !errors.Is(err, failure) {
		t.Fatalf("manifest request: %v", err)
	}
	client.Transport = coverageTransport(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(io.LimitReader(zeroCoverageReader{}, maxHLSSegmentBytes)), Request: r}, nil
	})
	if err := p.streamSegment(hlsSegment{URI: base}, 0); err == nil || !strings.Contains(err.Error(), "cap") {
		t.Fatalf("segment limit: %v", err)
	}
	pl := &hlsPlaylist{HasMediaSeq: true, Segments: []hlsSegment{{URI: base}}}
	next := &hlsPlaylist{Segments: pl.Segments}
	p.join(pl)
	p.markStreamed(pl, 0)
	p.resync(pl, next)
	if p.bySeq || !p.streamed(next, 0) {
		t.Fatal("sequence disappearance replayed segment")
	}
}

type zeroCoverageReader struct{}

func (zeroCoverageReader) Read(b []byte) (int, error) { clear(b); return len(b), nil }

func coverageFragment(track uint32, size, count uint32) []byte {
	traf := mp4Box("traf", mp4Box("tfhd", []byte{0, 0, 0, 0x18}, b32(track), b32(3000), b32(size)), mp4Box("tfdt", []byte{0, 0, 0, 0}, b32(0)), mp4Box("trun", []byte{0, 0, 0, 0}, b32(count)))
	out := mp4Box("moof", traf)
	return append(out, mp4Box("mdat", make([]byte, int(size)*int(count)))...)
}

func TestFMP4RemuxRollsBackOnConversionAndOutputLimits(t *testing.T) {
	for _, kind := range []string{"video syntax", "audio syntax", "video output", "audio output"} {
		t.Run(kind, func(t *testing.T) {
			track := fmp4.Track{ID: 1, Kind: fmp4.KindVideo, TimeScale: 90000, NALULengthSize: 4}
			size, count := uint32(5), uint32(1)
			switch kind {
			case "audio syntax":
				track.Kind = fmp4.KindAudio
				size = 8192
			case "video output":
				track.SPS = [][]byte{make([]byte, (16<<20)-16)}
				count = 4
			case "audio output":
				track.Kind = fmp4.KindAudio
				size = 8184
				count = 8192
			}
			body := coverageFragment(1, size, count)
			if track.Kind == fmp4.KindVideo {
				for i := len(body) - int(size*count); i < len(body); i += int(size) {
					copy(body[i:], []byte{0, 0, 0, 1, 0x65})
				}
			}
			if kind == "video syntax" {
				track.NALULengthSize = 0
			}
			p := &hlsPuller{init: &fmp4.Init{Tracks: []fmp4.Track{track}}, mux: tsmux.NewAV()}
			before := p.mux.Save()
			if _, err := p.remuxFragment(body); err == nil {
				t.Fatal("invalid/oversize fragment accepted")
			}
			if p.mux.Save() != before {
				t.Fatal("failed fragment changed mux state")
			}
		})
	}
}
