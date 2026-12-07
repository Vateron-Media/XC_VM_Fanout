// SPDX-License-Identifier: AGPL-3.0-or-later
// XC_VM_Fanout — https://github.com/Vateron-Media/XC_VM_Fanout
// See LICENSE and LICENSE-ADDITIONAL-TERMS.md

package puller

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strings"
	"testing"

	nativesrc "github.com/Vateron-Media/XC_VM_Fanout/internal/media/source"
)

func manifestMapper(t *testing.T) (func(*url.URL) (string, error), *[]string) {
	t.Helper()
	var seen []string
	hosts := make(map[string]string)
	return func(u *url.URL) (string, error) {
		seen = append(seen, u.String())
		key := u.Scheme + "://" + u.Host
		if hosts[key] == "" {
			hosts[key] = fmt.Sprintf("%d.nonce.invalid", len(hosts)+1)
		}
		mapped := *u
		mapped.Scheme, mapped.Host, mapped.User = "http", hosts[key], nil
		return mapped.String(), nil
	}, &seen
}

func TestBridgeManifestHLSReferences(t *testing.T) {
	base, _ := url.Parse("https://user:password@origin.example/final/live/master.m3u8")
	body := "#EXTM3U\r\n" +
		"#EXT-X-MEDIA:TYPE=AUDIO,NAME=\"Audio, URI=metadata\",URI=\"../audio/list.m3u8?x=1\"\r\n" +
		"#EXT-X-KEY:METHOD=AES-128,URI=\"https://keys.example/key?id=2\"\r\n" +
		"#EXT-X-MAP:URI=\"//cdn.example/init.mp4\",BYTERANGE=\"32@0\"\r\n" +
		"#EXT-X-BYTERANGE:188@0\r\n" +
		"#EXTINF:2,\r\nsegment.ts?token=abc\r\n" +
		"#EXT-X-RENDITION-REPORT:URI=\"/other/live.m3u8\",LAST-MSN=42\r\n"
	mapper, seen := manifestMapper(t)
	out, recognized, err := rewriteBridgeManifest([]byte(body), base, "application/vnd.apple.mpegurl; charset=utf-8", mapper)
	if err != nil || !recognized {
		t.Fatalf("HLS rewrite recognized=%v err=%v", recognized, err)
	}
	want := []string{
		"https://user:password@origin.example/final/audio/list.m3u8?x=1",
		"https://keys.example/key?id=2", "https://cdn.example/init.mp4",
		"https://user:password@origin.example/final/live/segment.ts?token=abc",
		"https://user:password@origin.example/other/live.m3u8",
	}
	if strings.Join(*seen, "\n") != strings.Join(want, "\n") {
		t.Fatalf("resolved HLS references = %q, want %q", *seen, want)
	}
	for _, keep := range []string{`NAME="Audio, URI=metadata"`, `BYTERANGE="32@0"`, "#EXT-X-BYTERANGE:188@0", "\r\n"} {
		if !bytes.Contains(out, []byte(keep)) {
			t.Errorf("HLS lost %q: %s", keep, out)
		}
	}
	if bytes.Contains(out, []byte("password")) || !bytes.Contains(out, []byte(`URI="http://`)) {
		t.Fatalf("HLS references were not protected: %s", out)
	}
}

func TestBridgeManifestDASHNamespacesAndTemplates(t *testing.T) {
	base, _ := url.Parse("https://origin.example/redirected/live.mpd")
	body := `<MPD xmlns="urn:mpeg:dash:schema:mpd:2011" xmlns:xlink="http://www.w3.org/1999/xlink">
<BaseURL>https://user:password@cdn.example/root/</BaseURL>
<Period xml:base="period/"><BaseURL>nested/</BaseURL><AdaptationSet>
<SegmentTemplate media="$RepresentationID$/seg-$Number%05d$.m4s" initialization="//init.example/init-$RepresentationID$.mp4"/>
<Representation id="v" xlink:href="https://metadata.example/representation.xml"><BaseURL>./rep/</BaseURL>
<SegmentList><Initialization sourceURL="https://init.example/init.mp4" range="0-31"/><SegmentURL media="seg.m4s" mediaRange="32-187"/></SegmentList>
</Representation></AdaptationSet></Period>
<Location>//manifests.example/new.mpd</Location>
<ContentProtection schemeIdUri="urn:uuid:unchanged" value="keep"/>
<UTCTiming schemeIdUri="urn:mpeg:dash:utc:direct:2014" value="2026-12-06T12:00:00Z"/>
<extra:Metadata xmlns:extra="urn:example" href="urn:keep" sourceURL="file:///metadata-not-fetched"/>
</MPD>`
	mapper, seen := manifestMapper(t)
	out, recognized, err := rewriteBridgeManifest([]byte(body), base, "application/dash+xml", mapper)
	if err != nil || !recognized {
		t.Fatalf("DASH rewrite recognized=%v err=%v", recognized, err)
	}
	if bytes.Contains(out, []byte("password")) {
		t.Fatalf("DASH exposed original URL credentials: %s", out)
	}
	for _, keep := range []string{`$RepresentationID$/seg-$Number%05d$.m4s`, `xml:base="period/"`, `xmlns:xlink="http://www.w3.org/1999/xlink"`, `schemeIdUri="urn:uuid:unchanged"`, `sourceURL="file:///metadata-not-fetched"`, `mediaRange="32-187"`} {
		if !bytes.Contains(out, []byte(keep)) {
			t.Errorf("DASH lost metadata/template %q: %s", keep, out)
		}
	}
	decoder := xml.NewDecoder(bytes.NewReader(out))
	var root, relativeBase bool
	for {
		token, err := decoder.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("rewritten XML is invalid: %v\n%s", err, out)
		}
		if start, ok := token.(xml.StartElement); ok && start.Name.Local == "MPD" {
			root = start.Name.Space == "urn:mpeg:dash:schema:mpd:2011"
		}
		if text, ok := token.(xml.CharData); ok && string(text) == "nested/" {
			relativeBase = true
		}
	}
	if !root || !relativeBase || len(*seen) != 5 {
		t.Fatalf("DASH namespace/base/resources: root=%v relativeBase=%v mapped=%q", root, relativeBase, *seen)
	}
}

func TestBridgeManifestDASHInheritsRemoteBaseScheme(t *testing.T) {
	base, _ := url.Parse("https://origin.example/live.mpd")
	body := `<MPD><BaseURL>http://cdn.example/root/</BaseURL><Period xml:base="nested/"><SegmentTemplate media="segment-$Number$.m4s" initialization="//init.example/init.mp4"/></Period></MPD>`
	mapper, seen := manifestMapper(t)
	_, recognized, err := rewriteBridgeManifest([]byte(body), base, "application/dash+xml", mapper)
	if err != nil || !recognized || len(*seen) != 2 || (*seen)[1] != "http://init.example/init.mp4" {
		t.Fatalf("remote BaseURL/xml:base inheritance failed: recognized=%v err=%v mapped=%q", recognized, err, *seen)
	}
}

func TestBridgeManifestRefusesUnsafeReferences(t *testing.T) {
	base, _ := url.Parse("https://origin.example/live/index.m3u8")
	for _, ref := range []string{"file:///etc/passwd", "tcp://127.0.0.1:1234", "data:secret", "crypto:tcp://127.0.0.1:1234"} {
		for _, body := range []string{
			"#EXTM3U\n" + ref + "\n",
			"#EXTM3U\n#EXT-X-KEY:METHOD=AES-128,URI=\"" + ref + "\"\n",
			`<MPD><BaseURL>` + ref + `</BaseURL></MPD>`,
			`<MPD><Period xml:base="` + ref + `"/></MPD>`,
			`<MPD><SegmentTemplate media="` + ref + `"/></MPD>`,
			`<MPD><SegmentList><Initialization sourceURL="` + ref + `"/></SegmentList></MPD>`,
			`<MPD xmlns="urn:mpeg:dash:schema:mpd:2011" xmlns:other="urn:extension"><Period><other:BaseURL>` + ref + `</other:BaseURL></Period></MPD>`,
			`<MPD xmlns="urn:mpeg:dash:schema:mpd:2011" xmlns:other="urn:extension"><Period><other:SegmentTemplate media="` + ref + `"/></Period></MPD>`,
		} {
			mapper, _ := manifestMapper(t)
			if _, _, err := rewriteBridgeManifest([]byte(body), base, "application/octet-stream", mapper); !errors.Is(err, nativesrc.ErrFormat) {
				t.Errorf("unsafe manifest accepted (%q): %v", body, err)
			}
		}
	}
}

func TestBridgeManifestBounds(t *testing.T) {
	base, _ := url.Parse("https://origin.example/" + strings.Repeat("a", 4096) + "/live.m3u8")
	var attributes strings.Builder
	attributes.WriteString("<MPD")
	for i := 0; i <= bridgeManifestMaxRefs; i++ {
		fmt.Fprintf(&attributes, ` a%d="x"`, i)
	}
	attributes.WriteString("/>")
	for name, body := range map[string]string{
		"xml attributes": attributes.String(),
		"references":     "#EXTM3U\n" + strings.Repeat("a\n", bridgeManifestMaxRefs+1),
		"resolved bytes": "#EXTM3U\n" + strings.Repeat("a\n", 5000),
		"body":           "#EXTM3U\n" + strings.Repeat("#", bridgeManifestMaxBody),
		"xml depth":      "<MPD>" + strings.Repeat("<Period>", bridgeManifestMaxDepth) + strings.Repeat("</Period>", bridgeManifestMaxDepth) + "</MPD>",
		"xml nodes":      "<MPD>" + strings.Repeat("<Period/>", bridgeManifestMaxRefs+1) + "</MPD>",
	} {
		t.Run(name, func(t *testing.T) {
			caseBase := base
			if name == "references" {
				caseBase, _ = url.Parse("https://origin.example/live.m3u8")
			}
			mapper, _ := manifestMapper(t)
			if _, _, err := rewriteBridgeManifest([]byte(body), caseBase, "", mapper); !errors.Is(err, nativesrc.ErrFormat) {
				t.Fatalf("manifest limit was not enforced: %v", err)
			}
		})
	}
	t.Run("output", func(t *testing.T) {
		mapper := func(*url.URL) (string, error) { return "http://mapped.invalid/" + strings.Repeat("a", 1<<20), nil }
		if _, _, err := rewriteBridgeManifest([]byte("#EXTM3U\n"+strings.Repeat("a\n", 20)), base, "", mapper); !errors.Is(err, nativesrc.ErrFormat) {
			t.Fatalf("output limit was not enforced: %v", err)
		}
	})
}

func TestBridgeManifestRejectsMalformedSyntax(t *testing.T) {
	base, _ := url.Parse("https://origin.example/live.m3u8")
	for _, body := range []string{
		"#EXTM3U\n#EXT-X-KEY:URI=\"http://keys.example/unterminated\n",
		"#EXTM3U\n#EXT-X-KEY:URI=\"http://keys.example/a\\\"tail\"\n",
		`<MPD><Period></MPD>`,
		`<MPD><unknown:BaseURL>http://origin.example/live/</unknown:BaseURL></MPD>`,
		`<!DOCTYPE MPD [<!ENTITY x SYSTEM "file:///etc/passwd">]><MPD>&x;</MPD>`,
	} {
		mapper, _ := manifestMapper(t)
		if _, _, err := rewriteBridgeManifest([]byte(body), base, "", mapper); !errors.Is(err, nativesrc.ErrFormat) {
			t.Errorf("malformed manifest accepted: %q, err=%v", body, err)
		}
	}
}

func TestBridgeManifestLeavesMediaBytesAlone(t *testing.T) {
	body := bytes.Repeat([]byte{0x47, 0x00}, 188)
	out, recognized, err := rewriteBridgeManifest(body, nil, "video/mp2t", nil)
	if err != nil || recognized || !bytes.Equal(out, body) {
		t.Fatalf("media bytes changed: recognized=%v err=%v", recognized, err)
	}
}
