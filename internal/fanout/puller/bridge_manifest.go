// SPDX-License-Identifier: AGPL-3.0-or-later
// XC_VM_Fanout — https://github.com/Vateron-Media/XC_VM_Fanout
// See LICENSE and LICENSE-ADDITIONAL-TERMS.md

package puller

import (
	"bytes"
	"encoding/xml"
	"fmt"
	"io"
	"net/url"
	"strings"

	nativesrc "github.com/Vateron-Media/XC_VM_Fanout/internal/media/source"
)

const (
	bridgeManifestMaxBody     = 4 << 20
	bridgeManifestMaxRefs     = 1 << 16
	bridgeManifestMaxURIBytes = 16 << 20
	bridgeManifestMaxOutput   = 16 << 20
	bridgeManifestMaxDepth    = 64
)

func rewriteBridgeManifest(body []byte, base *url.URL, mime string, mapURL func(*url.URL) (string, error)) ([]byte, bool, error) {
	content := bytes.TrimPrefix(body, []byte{0xef, 0xbb, 0xbf})
	sniff := bytes.TrimSpace(content)
	mime, _, _ = strings.Cut(strings.ToLower(mime), ";")
	hls := bytes.HasPrefix(sniff, []byte("#EXTM3U"))
	switch strings.TrimSpace(mime) {
	case "application/vnd.apple.mpegurl", "application/x-mpegurl", "application/mpegurl", "audio/mpegurl", "audio/x-mpegurl":
		hls = true
	}
	dash := strings.TrimSpace(mime) == "application/dash+xml"
	if !hls && !dash && !bytes.HasPrefix(sniff, []byte("<")) {
		return body, false, nil
	}
	if len(body) > bridgeManifestMaxBody {
		return nil, true, bridgeManifestError("body limit exceeded")
	}
	if base == nil || (base.Scheme != "http" && base.Scheme != "https") || base.Host == "" || mapURL == nil {
		return nil, true, bridgeManifestError("has no HTTP base or mapper")
	}
	r := bridgeManifestRewriter{mapURL: mapURL}
	if hls {
		out, err := r.hls(content, base)
		return out, true, err
	}
	nodes, root, err := parseBridgeDASH(content)
	if err != nil {
		return nil, true, err
	}
	if root == nil {
		if dash {
			return nil, true, bridgeManifestError("is not an MPD document")
		}
		return body, false, nil
	}
	namespaces := map[string]string{"xml": "http://www.w3.org/XML/1998/namespace"}
	dashNS := bridgeXMLNamespace(root, namespaces)
	if _, err := r.dash(root, []*url.URL{base}, namespaces, dashNS); err != nil {
		return nil, true, err
	}
	var out bridgeManifestBuffer
	encoder := xml.NewEncoder(&out)
	for _, node := range nodes {
		if err := writeBridgeXML(encoder, node); err != nil {
			return nil, true, bridgeManifestError("XML output limit or encoding error")
		}
	}
	if err := encoder.Flush(); err != nil {
		return nil, true, bridgeManifestError("XML output limit or encoding error")
	}
	return out.Bytes(), true, nil
}

func bridgeManifestError(reason string) error {
	return fmt.Errorf("%w: bridge manifest %s", nativesrc.ErrFormat, reason)
}

type bridgeManifestBuffer struct{ bytes.Buffer }

func (b *bridgeManifestBuffer) Write(p []byte) (int, error) {
	if len(p) > bridgeManifestMaxOutput-b.Len() {
		return 0, bridgeManifestError("output limit exceeded")
	}
	return b.Buffer.Write(p)
}

type bridgeManifestRewriter struct {
	mapURL   func(*url.URL) (string, error)
	refs     int
	uriBytes int
}

func (r *bridgeManifestRewriter) uri(raw string, bases []*url.URL, keepRelative bool) (string, []*url.URL, error) {
	ref, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || strings.ContainsAny(raw, "\\\r\n") {
		return "", nil, bridgeManifestError("contains an invalid URI")
	}
	var resolved []*url.URL
	var first string
	for _, base := range bases {
		u := base.ResolveReference(ref)
		if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.Opaque != "" {
			return "", nil, bridgeManifestError("contains a non-HTTP resource")
		}
		text := u.String()
		r.refs++
		if r.refs > bridgeManifestMaxRefs || len(text) > bridgeManifestMaxURIBytes-r.uriBytes {
			return "", nil, bridgeManifestError("URI limit exceeded")
		}
		r.uriBytes += len(text)
		resolved = append(resolved, u)
		if first == "" {
			first = text
		} else if (!keepRelative || ref.Scheme != "" || ref.Host != "") && first != text {
			return "", nil, bridgeManifestError("has ambiguous absolute URI bases")
		}
	}
	if keepRelative && ref.Scheme == "" && ref.Host == "" {
		return raw, resolved, nil
	}
	mapped, err := r.mapURL(resolved[0])
	if err != nil || len(mapped) > bridgeManifestMaxOutput || strings.ContainsAny(mapped, "\"\\\r\n") {
		return "", nil, bridgeManifestError("resource mapping failed")
	}
	u, err := url.Parse(mapped)
	if err != nil || u.Scheme != "http" || u.Host == "" || u.User != nil {
		return "", nil, bridgeManifestError("mapper returned an unsafe URI")
	}
	return mapped, resolved, nil
}

func (r *bridgeManifestRewriter) hls(body []byte, base *url.URL) ([]byte, error) {
	var out bridgeManifestBuffer
	header := false
	for len(body) > 0 {
		n := bytes.IndexByte(body, '\n')
		if n < 0 {
			n = len(body)
		}
		raw := body[:n]
		line := strings.TrimSpace(string(raw))
		rewritten := string(raw)
		if !header && line != "" {
			if line != "#EXTM3U" {
				return nil, bridgeManifestError("has an invalid HLS header")
			}
			header = true
		} else if line != "" && !strings.HasPrefix(line, "#") {
			var err error
			rewritten, _, err = r.uri(line, []*url.URL{base}, false)
			if err != nil {
				return nil, err
			}
		} else if strings.HasPrefix(line, "#EXT") {
			var err error
			rewritten, err = r.hlsAttributes(string(raw), base)
			if err != nil {
				return nil, err
			}
		}
		if bytes.HasSuffix(raw, []byte{'\r'}) && !strings.HasSuffix(rewritten, "\r") {
			rewritten += "\r"
		}
		if _, err := out.Write([]byte(rewritten)); err != nil {
			return nil, err
		}
		if n == len(body) {
			break
		}
		if _, err := out.Write([]byte{'\n'}); err != nil {
			return nil, err
		}
		body = body[n+1:]
	}
	return out.Bytes(), nil
}

func (r *bridgeManifestRewriter) hlsAttributes(line string, base *url.URL) (string, error) {
	colon := strings.IndexByte(line, ':')
	if colon < 0 {
		return line, nil
	}
	var out strings.Builder
	last := 0
	for i := colon + 1; i < len(line); {
		for i < len(line) && strings.ContainsRune(" ,\t\r", rune(line[i])) {
			i++
		}
		keyStart := i
		for i < len(line) && line[i] != '=' && line[i] != ',' {
			i++
		}
		if i == len(line) {
			break
		}
		if line[i] == ',' {
			i++
			continue
		}
		key := strings.TrimSpace(line[keyStart:i])
		i++
		for i < len(line) && (line[i] == ' ' || line[i] == '\t') {
			i++
		}
		valueStart, valueEnd := i, i
		quoted := i < len(line) && line[i] == '"'
		if quoted {
			i++
			valueStart = i
			for i < len(line) && line[i] != '"' {
				i++
			}
			if i == len(line) {
				return "", bridgeManifestError("has an unclosed HLS attribute")
			}
			valueEnd = i
			i++
			for i < len(line) && (line[i] == ' ' || line[i] == '\t' || line[i] == '\r') {
				i++
			}
			if i < len(line) && line[i] != ',' {
				return "", bridgeManifestError("has an invalid HLS attribute")
			}
		} else {
			for i < len(line) && line[i] != ',' {
				i++
			}
			valueEnd = i
		}
		if !strings.EqualFold(key, "URI") {
			continue
		}
		value := strings.TrimSpace(line[valueStart:valueEnd])
		if value == "" {
			return "", bridgeManifestError("has an empty HLS URI")
		}
		mapped, _, err := r.uri(value, []*url.URL{base}, false)
		if err != nil {
			return "", err
		}
		start, end := valueStart, valueEnd
		if quoted {
			start--
			end++
		}
		out.WriteString(line[last:start])
		out.WriteByte('"')
		out.WriteString(mapped)
		out.WriteByte('"')
		last = end
		if out.Len() > bridgeManifestMaxOutput {
			return "", bridgeManifestError("output limit exceeded")
		}
	}
	if last == 0 {
		return line, nil
	}
	out.WriteString(line[last:])
	return out.String(), nil
}

type bridgeXMLNode struct {
	token    xml.Token
	children []*bridgeXMLNode
}

func parseBridgeDASH(body []byte) ([]*bridgeXMLNode, *bridgeXMLNode, error) {
	decoder := xml.NewDecoder(bytes.NewReader(body))
	var nodes, stack []*bridgeXMLNode
	var root *bridgeXMLNode
	items := 0
	for {
		token, err := decoder.RawToken()
		if err == io.EOF {
			if len(stack) != 0 {
				return nil, nil, bridgeManifestError("has incomplete XML")
			}
			return nodes, root, nil
		}
		if err != nil {
			return nil, nil, bridgeManifestError("contains invalid XML")
		}
		if end, ok := token.(xml.EndElement); ok {
			if len(stack) == 0 || stack[len(stack)-1].token.(xml.StartElement).Name != end.Name {
				return nil, nil, bridgeManifestError("has mismatched XML elements")
			}
			stack = stack[:len(stack)-1]
			continue
		}
		if _, directive := token.(xml.Directive); directive {
			return nil, nil, bridgeManifestError("XML directives are unsupported")
		}
		if text, ok := token.(xml.CharData); ok && len(stack) == 0 && len(bytes.TrimSpace(text)) != 0 {
			return nil, nil, bridgeManifestError("has text outside its XML root")
		}
		items++
		if start, ok := token.(xml.StartElement); ok {
			items += len(start.Attr)
			if len(stack) >= bridgeManifestMaxDepth {
				return nil, nil, bridgeManifestError("XML depth limit exceeded")
			}
			if len(stack) == 0 {
				if root != nil {
					return nil, nil, bridgeManifestError("has multiple XML roots")
				}
				if start.Name.Local != "MPD" {
					return nil, nil, nil
				}
			}
		}
		if items > bridgeManifestMaxRefs {
			return nil, nil, bridgeManifestError("XML node/attribute limit exceeded")
		}
		node := &bridgeXMLNode{token: xml.CopyToken(token)}
		if len(stack) == 0 {
			nodes = append(nodes, node)
		} else {
			parent := stack[len(stack)-1]
			parent.children = append(parent.children, node)
		}
		if _, ok := token.(xml.StartElement); ok {
			if root == nil {
				root = node
			}
			stack = append(stack, node)
		}
	}
}

func bridgeXMLNamespace(node *bridgeXMLNode, namespaces map[string]string) string {
	start := node.token.(xml.StartElement)
	prefix := start.Name.Space
	for _, attr := range start.Attr {
		if (prefix == "" && attr.Name.Space == "" && attr.Name.Local == "xmlns") || (attr.Name.Space == "xmlns" && attr.Name.Local == prefix) {
			return attr.Value
		}
	}
	return namespaces[prefix]
}

func (r *bridgeManifestRewriter) dash(node *bridgeXMLNode, bases []*url.URL, namespaces map[string]string, dashNS string) ([]*url.URL, error) {
	start, ok := node.token.(xml.StartElement)
	if !ok {
		return nil, nil
	}
	type previousNS struct {
		prefix, value string
		existed       bool
	}
	var previous []previousNS
	for _, attr := range start.Attr {
		prefix := attr.Name.Local
		if attr.Name.Space == "" && prefix == "xmlns" {
			prefix = ""
		} else if attr.Name.Space != "xmlns" {
			continue
		}
		value, existed := namespaces[prefix]
		previous = append(previous, previousNS{prefix, value, existed})
		namespaces[prefix] = attr.Value
	}
	defer func() {
		for i := len(previous) - 1; i >= 0; i-- {
			old := previous[i]
			if old.existed {
				namespaces[old.prefix] = old.value
			} else {
				delete(namespaces, old.prefix)
			}
		}
	}()
	if start.Name.Space != "" && namespaces[start.Name.Space] == "" {
		return nil, bridgeManifestError("has an undeclared XML namespace")
	}
	utcNetwork := false
	for _, attr := range start.Attr {
		if attr.Name.Space != "" && attr.Name.Space != "xmlns" && namespaces[attr.Name.Space] == "" {
			return nil, bridgeManifestError("has an undeclared XML namespace")
		}
		if start.Name.Local == "UTCTiming" && attr.Name.Local == "schemeIdUri" && strings.HasPrefix(attr.Value, "urn:mpeg:dash:utc:http-") {
			utcNetwork = true
		}
	}
	isDASH := namespaces[start.Name.Space] == dashNS
	// FFmpeg recognizes these fetch elements by local name, ignoring prefixes.
	switch start.Name.Local {
	case "BaseURL", "Location", "SegmentTemplate", "SegmentURL", "Initialization", "RepresentationIndex", "BitstreamSwitching", "UTCTiming":
		isDASH = true
	}
	for i, attr := range start.Attr {
		if attr.Name.Space == "xml" && attr.Name.Local == "base" {
			mapped, inherited, err := r.uri(attr.Value, bases, true)
			if err != nil {
				return nil, err
			}
			start.Attr[i].Value, bases = mapped, inherited
		}
	}
	if isDASH {
		for i, attr := range start.Attr {
			resource := attr.Name.Space == "" && (attr.Name.Local == "media" || attr.Name.Local == "initialization" || attr.Name.Local == "sourceURL" || attr.Name.Local == "index" || attr.Name.Local == "bitstreamSwitching")
			resource = resource || attr.Name.Local == "href" && (attr.Name.Space == "" || namespaces[attr.Name.Space] == "http://www.w3.org/1999/xlink")
			resource = resource || utcNetwork && attr.Name.Space == "" && attr.Name.Local == "value"
			if resource {
				mapped, _, err := r.uri(attr.Value, bases, true)
				if err != nil {
					return nil, err
				}
				start.Attr[i].Value = mapped
			}
		}
	}
	node.token = start
	if isDASH && (start.Name.Local == "BaseURL" || start.Name.Local == "Location") {
		var text strings.Builder
		for _, child := range node.children {
			if data, ok := child.token.(xml.CharData); ok {
				text.Write(data)
			} else if _, element := child.token.(xml.StartElement); element {
				return nil, bridgeManifestError("has a nested BaseURL/Location element")
			}
		}
		mapped, resolved, err := r.uri(strings.TrimSpace(text.String()), bases, true)
		if err != nil {
			return nil, err
		}
		node.children = []*bridgeXMLNode{{token: xml.CharData(mapped)}}
		return resolved, nil
	}
	var childBases []*url.URL
	for _, child := range node.children {
		if token, ok := child.token.(xml.StartElement); ok && token.Name.Local == "BaseURL" {
			resolved, err := r.dash(child, bases, namespaces, dashNS)
			if err != nil {
				return nil, err
			}
			childBases = append(childBases, resolved...)
		}
	}
	if len(childBases) == 0 {
		childBases = bases
	}
	for _, child := range node.children {
		if token, ok := child.token.(xml.StartElement); ok && token.Name.Local == "BaseURL" {
			continue
		}
		if _, err := r.dash(child, childBases, namespaces, dashNS); err != nil {
			return nil, err
		}
	}
	return nil, nil
}

func writeBridgeXML(encoder *xml.Encoder, node *bridgeXMLNode) error {
	start, element := node.token.(xml.StartElement)
	if !element {
		return encoder.EncodeToken(node.token)
	}
	qualified := func(name xml.Name) xml.Name {
		if name.Space != "" {
			return xml.Name{Local: name.Space + ":" + name.Local}
		}
		return name
	}
	start.Name = qualified(start.Name)
	for i := range start.Attr {
		start.Attr[i].Name = qualified(start.Attr[i].Name)
	}
	if err := encoder.EncodeToken(start); err != nil {
		return err
	}
	for _, child := range node.children {
		if err := writeBridgeXML(encoder, child); err != nil {
			return err
		}
	}
	return encoder.EncodeToken(start.End())
}
