// SPDX-License-Identifier: AGPL-3.0-or-later
// XC_VM_Fanout — https://github.com/Vateron-Media/XC_VM_Fanout
// See LICENSE and LICENSE-ADDITIONAL-TERMS.md

package puller

import (
	"encoding/xml"
	"errors"
	"io"
	"net/url"
	"strings"
	"testing"

	nativesrc "github.com/Vateron-Media/XC_VM_Fanout/internal/media/source"
)

func TestManifestRejectsBadBaseMalformedXMLAndUnsafeMapping(t *testing.T) {
	base, _ := url.Parse("https://example.test/manifest.mpd")
	mapper, _ := manifestMapper(t)
	for _, b := range []*url.URL{nil, {Scheme: "file", Host: "host"}, {Scheme: "https"}} {
		if _, ok, err := rewriteBridgeManifest([]byte("#EXTM3U"), b, "", mapper); !ok || !errors.Is(err, nativesrc.ErrFormat) {
			t.Fatalf("invalid base accepted: %v,%v", ok, err)
		}
	}
	if _, _, err := rewriteBridgeManifest([]byte("#EXTM3U"), base, "", nil); err == nil {
		t.Fatal("nil mapper accepted")
	}
	for _, body := range []string{"<html/>", "  "} {
		out, ok, err := rewriteBridgeManifest([]byte(body), base, "application/dash+xml", mapper)
		if !ok || err == nil || out != nil {
			t.Fatalf("non-MPD DASH=%q,%v,%v", out, ok, err)
		}
	}
	out, ok, err := rewriteBridgeManifest([]byte("<html/>"), base, "text/xml", mapper)
	if err != nil || ok || string(out) != "<html/>" {
		t.Fatalf("other XML changed: %q,%v,%v", out, ok, err)
	}
	for _, tc := range []struct{ body, want string }{{"<MPD>", "incomplete"}, {"<MPD>&unknown;</MPD>", "invalid XML"}, {"outside<MPD/>", "text outside"}, {"<MPD/><MPD/>", "multiple XML roots"}, {`<MPD unknown:attr="x"/>`, "undeclared XML namespace"}, {"<MPD><BaseURL><nested/></BaseURL></MPD>", "nested BaseURL"}} {
		_, _, err := rewriteBridgeManifest([]byte(tc.body), base, "application/dash+xml", mapper)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("XML %q error=%v want %s", tc.body, err, tc.want)
		}
	}
	for _, raw := range []string{"%zz", "segment\r.ts", "\\segment"} {
		r := bridgeManifestRewriter{mapURL: mapper}
		if _, _, err := r.uri(raw, []*url.URL{base}, false); err == nil {
			t.Fatalf("invalid URI %q accepted", raw)
		}
	}
	other, _ := url.Parse("https://other.test/root/")
	r := bridgeManifestRewriter{mapURL: mapper}
	if _, _, err := r.uri("segment.ts", []*url.URL{base, other}, false); err == nil {
		t.Fatal("ambiguous flattened URI accepted")
	}
	for _, mapped := range []string{"http://example.test/x\n", "http://example.test/\"", "https://bridge.test/x", "http://user:pass@bridge.test/x", "%zz"} {
		r := bridgeManifestRewriter{mapURL: func(*url.URL) (string, error) { return mapped, nil }}
		if _, _, err := r.uri("segment.ts", []*url.URL{base}, false); err == nil {
			t.Fatalf("unsafe mapper output %q accepted", mapped)
		}
	}
	r = bridgeManifestRewriter{mapURL: func(*url.URL) (string, error) { return "", io.ErrClosedPipe }}
	if _, _, err := r.uri("segment.ts", []*url.URL{base}, false); err == nil {
		t.Fatal("mapper failure ignored")
	}
}

func TestManifestNamespaceShadowingAndNetworkClock(t *testing.T) {
	base, _ := url.Parse("https://example.test/root.mpd")
	mapper, seen := manifestMapper(t)
	body := `<MPD xmlns="urn:mpeg:dash:schema:mpd:2011"><Period xmlns="urn:other"><UTCTiming schemeIdUri="urn:mpeg:dash:utc:http-xsdate:2014" value="https://clock.test/now"/></Period><Period><SegmentURL media="https://cdn.test/segment"/></Period></MPD>`
	out, ok, err := rewriteBridgeManifest([]byte(body), base, "application/dash+xml", mapper)
	if err != nil || !ok || len(*seen) != 2 || !strings.Contains(string(out), "http://1.nonce.invalid/now") || !strings.Contains(string(out), "http://2.nonce.invalid/segment") {
		t.Fatalf("namespace shadow/network clock=%q,%v,%v,seen=%v", out, ok, err, *seen)
	}
}

func TestHLSFinalLineHeaderWhitespaceAndOutputBounds(t *testing.T) {
	base, _ := url.Parse("https://example.test/root.m3u8")
	mapper, _ := manifestMapper(t)
	r := bridgeManifestRewriter{mapURL: mapper}
	out, err := r.hls([]byte("#EXTM3U\n#EXT-X-KEY:URI= \t\"key\"\nsegment.ts"), base)
	if err != nil || !strings.HasSuffix(string(out), "/segment.ts") {
		t.Fatalf("final unterminated HLS line=%q,%v", out, err)
	}
	if _, err := r.hls([]byte("invalid header"), base); err == nil {
		t.Fatal("invalid HLS header accepted")
	}
	for _, line := range []string{`#EXT-X-KEY:URI=""`, `#EXT-X-KEY:URI= `} {
		if _, err := r.hlsAttributes(line, base); err == nil {
			t.Fatal("empty HLS URI accepted")
		}
	}
	// Fill the complete bounded buffer so the final newline is the byte that exceeds it.
	body := "#EXTM3U\n#" + strings.Repeat("x", bridgeManifestMaxOutput-len("#EXTM3U\n#")) + "\n"
	if _, err := r.hls([]byte(body), base); err == nil || !strings.Contains(err.Error(), "output limit") {
		t.Fatalf("newline output overflow=%v", err)
	}
	mapped := "http://bridge.test/" + strings.Repeat("x", bridgeManifestMaxOutput/2)
	r = bridgeManifestRewriter{mapURL: func(*url.URL) (string, error) { return mapped, nil }}
	if _, err := r.hlsAttributes(`#EXT-X-KEY:URI="one",URI="two"`, base); err == nil || !strings.Contains(err.Error(), "output limit") {
		t.Fatalf("attribute expansion overflow=%v", err)
	}
}

type bridgeFailWriter struct{}

func (bridgeFailWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestXMLWriterPropagatesParentAndChildErrors(t *testing.T) {
	for _, childFailure := range []bool{false, true} {
		root := &bridgeXMLNode{token: xml.StartElement{Name: xml.Name{Local: "MPD"}}}
		if childFailure {
			root.children = []*bridgeXMLNode{{token: xml.CharData(strings.Repeat("x", 8192))}}
		} else {
			root.token = xml.StartElement{Name: xml.Name{Local: strings.Repeat("x", 8192)}}
		}
		err := writeBridgeXML(xml.NewEncoder(bridgeFailWriter{}), root)
		if !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("XML write error=%v", err)
		}
	}
}

func TestDASHExpansionIsBoundedDuringWriteAndFinalFlush(t *testing.T) {
	base, _ := url.Parse("https://example.test/root.mpd")
	// The encoded ampersands expand fivefold while remaining a safe HTTP URI.
	for _, length := range []int{bridgeManifestMaxOutput / 5, bridgeManifestMaxOutput/5 + 8192} {
		mapped := "http://bridge.test/?" + strings.Repeat("&", length)
		_, ok, err := rewriteBridgeManifest([]byte(`<MPD><BaseURL>https://origin.test/path</BaseURL></MPD>`), base, "application/dash+xml", func(*url.URL) (string, error) { return mapped, nil })
		if !ok || err == nil || !strings.Contains(err.Error(), "XML output limit") {
			t.Fatalf("DASH expansion %d=%v,%v", length, ok, err)
		}
	}
}
