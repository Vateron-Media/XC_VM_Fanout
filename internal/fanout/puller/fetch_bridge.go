// SPDX-License-Identifier: AGPL-3.0-or-later
// XC_VM_Fanout — https://github.com/Vateron-Media/XC_VM_Fanout
// See LICENSE and LICENSE-ADDITIONAL-TERMS.md

package puller

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/dlog"
	"github.com/Vateron-Media/XC_VM_Fanout/internal/media/source"
)

const (
	fetchBridgeOriginLimit    = 64
	fetchBridgeAuthorityLimit = 1 << 20
	fetchBridgeManifestLimit  = 4 << 20
	fetchBridgeRewrittenLimit = 8 << 20
	fetchBridgeSegmentLimit   = 64 << 20
	fetchBridgeCookieLimit    = 256
)

var fetchBridgeHostTemplates = [...]struct{ token, field string }{
	{"$RepresentationID$", "repr"}, {"$Bandwidth$", "bandwidth"}, {"$Number$", "number"}, {"$Time$", "time"},
}

// fetchBridge keeps all of a strict ffmpeg child's network fetches in Go.
type fetchBridge struct {
	client *http.Client
	server *http.Server
	cancel context.CancelFunc
	once   sync.Once
	src    Source
	root   *url.URL
	proxy  string
	input  string
	nonce  string
	work   chan struct{}

	mu             sync.Mutex
	origins        map[string]*url.URL
	ids            map[string]string
	authorityBytes int
	redirectedRoot string
}

var listenFetchBridge = net.Listen
var fetchBridgeFetchTimeout = 30 * time.Second
var newBridgeJar = cookiejar.New

func startFetchBridge(ctx context.Context, src Source, raw string) (*fetchBridge, error) {
	root, err := url.Parse(raw)
	if err != nil {
		return nil, errors.New("source URL is invalid")
	}
	client, err := httpClient(src)
	if err != nil {
		return nil, err
	}
	jar, err := newBridgeJar(nil)
	if err != nil {
		return nil, fmt.Errorf("create fetch bridge cookie jar stream=%s: %w", src.Label, err)
	}
	client.Jar = &fetchBridgeJar{jar: jar, keys: make(map[string]bool)}
	ctx, cancel := context.WithCancel(ctx)
	b := &fetchBridge{
		client: client, cancel: cancel, src: src, root: root,
		origins: make(map[string]*url.URL), ids: make(map[string]string), work: make(chan struct{}, 8),
	}
	var nonce [16]byte
	if _, err := io.ReadFull(rand.Reader, nonce[:]); err != nil {
		cancel()
		return nil, err
	}
	b.nonce = hex.EncodeToString(nonce[:])
	b.input, err = b.mapURL(root)
	if err != nil {
		cancel()
		return nil, err
	}
	ln, err := listenFetchBridge("tcp", "127.0.0.1:0")
	if err != nil {
		cancel()
		return nil, err
	}
	b.proxy = "http://" + ln.Addr().String()
	b.server = &http.Server{
		Handler: b, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second,
		MaxHeaderBytes: 64 << 10, BaseContext: func(net.Listener) context.Context { return ctx },
	}
	go func() {
		if err := b.server.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
			dlog.Errorf("puller", "stream=%s serve fetch bridge: %v", src.Label, err)
		}
	}()
	go func() { <-ctx.Done(); b.Close() }()
	return b, nil
}

func (b *fetchBridge) Close() {
	b.once.Do(func() {
		b.cancel()
		dlog.Close("puller", "fetch bridge stream="+b.src.Label, b.server)
		b.client.CloseIdleConnections()
	})
}

func (b *fetchBridge) mapURL(remote *url.URL) (string, error) {
	if remote == nil || (remote.Scheme != "http" && remote.Scheme != "https") || remote.Hostname() == "" || remote.Opaque != "" {
		return "", errors.New("ffmpeg source references a non-HTTP URL")
	}
	origin := *remote
	origin.Path, origin.RawPath, origin.RawQuery, origin.Fragment = "", "", "", ""
	origin.ForceQuery = false
	key := origin.String()
	b.mu.Lock()
	defer b.mu.Unlock()
	id, ok := b.ids[key]
	if !ok {
		if len(b.origins) >= fetchBridgeOriginLimit || len(key) > fetchBridgeAuthorityLimit-b.authorityBytes {
			return "", errors.New("ffmpeg source has too many or oversized origins")
		}
		stored, err := url.Parse(key)
		if err != nil {
			return "", errors.New("ffmpeg source has an invalid authority")
		}
		id = strconv.Itoa(len(b.origins)) + "." + b.nonce + ".invalid"
		b.ids[key], b.origins[id] = id, stored
		b.authorityBytes += len(key)
	}
	local := *remote
	local.Scheme, local.Host, local.User, local.Fragment = "http", id, nil, ""
	prefix := ""
	for _, template := range fetchBridgeHostTemplates {
		if strings.Contains(remote.Host, template.token) {
			prefix += "__" + b.nonce + "_" + template.field + "=" + template.token + "&"
		}
	}
	if prefix != "" {
		local.RawQuery = prefix + "__" + b.nonce + "_query=" + strconv.FormatBool(remote.ForceQuery) + "&" + local.RawQuery
	}
	return local.String(), nil
}

func (b *fetchBridge) expandHost(remote *url.URL, origin *url.URL) error {
	host := origin.Hostname()
	templated := false
	for _, template := range fetchBridgeHostTemplates {
		if !strings.Contains(origin.Host, template.token) {
			continue
		}
		templated = true
		field, rest, ok := strings.Cut(remote.RawQuery, "&")
		prefix := "__" + b.nonce + "_" + template.field + "="
		if !ok || !strings.HasPrefix(field, prefix) {
			return errors.New("source authority template is missing")
		}
		value, err := url.QueryUnescape(strings.TrimPrefix(field, prefix))
		if err != nil || len(value) == 0 || len(value) > 253 {
			return errors.New("source authority template value is invalid")
		}
		for _, c := range value {
			if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || strings.ContainsRune(".-_:[]", c)) {
				return errors.New("source authority template value is invalid")
			}
		}
		host = strings.ReplaceAll(host, template.token, value)
		remote.RawQuery = rest
	}
	if !templated {
		return nil
	}
	field, rest, ok := strings.Cut(remote.RawQuery, "&")
	prefix := "__" + b.nonce + "_query="
	if !ok || !strings.HasPrefix(field, prefix) {
		return errors.New("source authority template query is missing")
	}
	forceQuery, err := strconv.ParseBool(strings.TrimPrefix(field, prefix))
	if err != nil || strings.Contains(host, "$") {
		return errors.New("source authority template is unresolved")
	}
	remote.RawQuery, remote.ForceQuery = rest, forceQuery
	if strings.ContainsAny(host, ":[]") {
		ip := net.ParseIP(strings.TrimSuffix(strings.TrimPrefix(host, "["), "]"))
		if ip == nil {
			return errors.New("source authority template is not a valid IPv6 address")
		}
		host = "[" + ip.String() + "]"
	}
	if port := origin.Port(); port != "" {
		host = net.JoinHostPort(strings.TrimSuffix(strings.TrimPrefix(host, "["), "]"), port)
	}
	remote.Host = host
	return nil
}

func (b *fetchBridge) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if (r.Method != http.MethodGet && r.Method != http.MethodHead) || r.ContentLength != 0 {
		http.Error(w, "fetch method refused", http.StatusMethodNotAllowed)
		return
	}
	local := *r.URL
	if local.Host == "" {
		local.Host = r.Host
	}
	if (local.Scheme != "" && local.Scheme != "http") || local.User != nil || (local.Port() != "" && local.Port() != "80") {
		http.Error(w, "fetch authority refused", http.StatusForbidden)
		return
	}
	b.mu.Lock()
	origin := b.origins[strings.ToLower(local.Hostname())]
	b.mu.Unlock()
	if origin == nil {
		http.Error(w, "fetch authority refused", http.StatusForbidden)
		return
	}
	select {
	case b.work <- struct{}{}:
		defer func() { <-b.work }()
	default:
		http.Error(w, "too many fetches", http.StatusServiceUnavailable)
		return
	}
	remote := local
	remote.Scheme, remote.Host, remote.User = origin.Scheme, origin.Host, origin.User
	remote.Fragment = ""
	if err := b.expandHost(&remote, origin); err != nil {
		http.Error(w, "fetch authority template refused", http.StatusForbidden)
		return
	}
	b.mu.Lock()
	root := remote.String() == b.root.String() || remote.String() == b.redirectedRoot
	b.mu.Unlock()
	resp, err := b.fetch(r, &remote, false)
	if err != nil {
		http.Error(w, "source fetch refused", http.StatusBadGateway)
		return
	}
	defer dlog.Close("puller", "upstream stream="+b.src.Label, resp.Body)
	if resp.Request.URL.String() != remote.String() {
		mapped, err := b.mapURL(resp.Request.URL)
		if err != nil {
			http.Error(w, "source redirect refused", http.StatusBadGateway)
			return
		}
		if root {
			b.mu.Lock()
			b.redirectedRoot = resp.Request.URL.String()
			b.mu.Unlock()
		}
		w.Header().Set("Location", mapped)
		w.WriteHeader(http.StatusFound)
		return
	}
	if resp.StatusCode/100 != 2 {
		w.WriteHeader(resp.StatusCode)
		return
	}
	if r.Method == http.MethodHead {
		copyBridgeHeaders(w.Header(), resp.Header)
		w.WriteHeader(resp.StatusCode)
		return
	}
	body := nativesrc.WrapIdleTimeout(resp.Body, 8*time.Second)
	defer dlog.Close("puller", "source body stream="+b.src.Label, body)
	reader := bufio.NewReader(body)
	prefix, err := reader.Peek(512)
	if err != nil && err != io.EOF {
		http.Error(w, "source body refused", http.StatusBadGateway)
		return
	}
	resourcePath := strings.ToLower(resp.Request.URL.Path)
	manifest := isBridgeManifest(resp.Header.Get("Content-Type"), prefix) ||
		strings.HasSuffix(resourcePath, ".mpd") || strings.HasSuffix(resourcePath, ".m3u8")
	if manifest && resp.StatusCode == http.StatusPartialContent {
		dlog.Close("puller", "source body stream="+b.src.Label, body)
		resp, err = b.fetch(r, &remote, true)
		if err != nil {
			http.Error(w, "source manifest refused", http.StatusBadGateway)
			return
		}
		defer dlog.Close("puller", "upstream stream="+b.src.Label, resp.Body)
		if resp.StatusCode != http.StatusOK || resp.Request.URL.String() != remote.String() {
			http.Error(w, "source manifest range refused", http.StatusBadGateway)
			return
		}
		body = nativesrc.WrapIdleTimeout(resp.Body, 8*time.Second)
		defer dlog.Close("puller", "source body stream="+b.src.Label, body)
		reader = bufio.NewReader(body)
	}
	if manifest || !root {
		timer := time.AfterFunc(fetchBridgeFetchTimeout, func() { dlog.Close("puller", "timed-out source stream="+b.src.Label, body) })
		defer timer.Stop()
	}
	if manifest {
		data, err := io.ReadAll(io.LimitReader(reader, fetchBridgeManifestLimit+1))
		if err != nil || len(data) > fetchBridgeManifestLimit {
			http.Error(w, "source manifest exceeds limits", http.StatusBadGateway)
			return
		}
		rewritten, ok, err := rewriteBridgeManifest(data, resp.Request.URL, resp.Header.Get("Content-Type"), b.mapURL)
		if err != nil || !ok || len(rewritten) > fetchBridgeRewrittenLimit {
			http.Error(w, "source manifest refused", http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
		w.Header().Set("Content-Length", strconv.Itoa(len(rewritten)))
		w.WriteHeader(http.StatusOK)
		if _, err := (fetchBridgeWriter{w}).Write(rewritten); err != nil {
			dlog.WriteError("puller", "rewritten manifest stream="+b.src.Label, err)
			panic(http.ErrAbortHandler)
		}
		return
	}
	if !root && resp.ContentLength > fetchBridgeSegmentLimit {
		http.Error(w, "source segment exceeds limits", http.StatusBadGateway)
		return
	}
	copyBridgeHeaders(w.Header(), resp.Header)
	if resp.ContentLength >= 0 {
		w.Header().Set("Content-Length", strconv.FormatInt(resp.ContentLength, 10))
	}
	if resp.StatusCode == http.StatusPartialContent {
		w.Header().Set("Content-Range", resp.Header.Get("Content-Range"))
	}
	w.WriteHeader(resp.StatusCode)
	var stream io.Reader = reader
	if !root {
		stream = io.LimitReader(reader, fetchBridgeSegmentLimit)
	}
	n, err := io.CopyBuffer(fetchBridgeWriter{w}, stream, make([]byte, 32<<10))
	if err == nil && !root && n == fetchBridgeSegmentLimit {
		var extra [1]byte
		if n, extraErr := reader.Read(extra[:]); n != 0 || extraErr != io.EOF {
			err = errors.New("source segment exceeds limits")
		}
	}
	if err != nil {
		dlog.WriteError("puller", "fetch response stream="+b.src.Label, err)
		panic(http.ErrAbortHandler)
	}
}

func (b *fetchBridge) fetch(child *http.Request, remote *url.URL, full bool) (*http.Response, error) {
	req, err := http.NewRequestWithContext(child.Context(), child.Method, remote.String(), nil)
	if err != nil {
		return nil, err
	}
	for _, key := range []string{"Range", "If-Range", "If-Modified-Since", "If-None-Match", "Accept"} {
		if v := child.Header.Get(key); v != "" {
			req.Header.Set(key, v)
		}
	}
	req.Header.Set("User-Agent", b.src.ua())
	if strings.EqualFold(remote.Host, b.root.Host) && (b.root.Scheme != "https" || remote.Scheme == "https") {
		if b.src.Cookie != "" {
			req.Header.Set("Cookie", b.src.Cookie)
		}
		applyHeaders(req, b.src.Headers)
	}
	// Go negotiates and decodes compression before manifest rewriting.
	req.Header.Del("Accept-Encoding")
	if full {
		req.Header.Del("Range")
		req.Header.Del("If-Range")
	}
	return b.client.Do(req)
}

func isBridgeManifest(mime string, prefix []byte) bool {
	mime = strings.ToLower(mime)
	text := strings.TrimSpace(strings.TrimPrefix(string(prefix), "\ufeff"))
	return text == "" || strings.Contains(mime, "mpegurl") || strings.Contains(mime, "dash+xml") ||
		strings.HasPrefix(text, "#EXTM3U") || strings.HasPrefix(text, "<")
}

func copyBridgeHeaders(dst, src http.Header) {
	for _, key := range []string{"Content-Type", "Accept-Ranges", "Cache-Control", "ETag", "Last-Modified"} {
		if v := src.Get(key); v != "" {
			dst.Set(key, v)
		}
	}
}

type fetchBridgeWriter struct{ http.ResponseWriter }

func (w fetchBridgeWriter) Write(p []byte) (int, error) {
	if err := http.NewResponseController(w.ResponseWriter).SetWriteDeadline(time.Now().Add(8 * time.Second)); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return 0, fmt.Errorf("fetch bridge write deadline: %w", err)
	}
	return w.ResponseWriter.Write(p)
}

// Upstream cookies stay host-only and bounded; no external suffix-list dependency.
type fetchBridgeJar struct {
	mu   sync.Mutex
	jar  *cookiejar.Jar
	keys map[string]bool
}

func (j *fetchBridgeJar) Cookies(u *url.URL) []*http.Cookie {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.jar.Cookies(bridgeCookieOrigin(u))
}

func (j *fetchBridgeJar) SetCookies(u *url.URL, cookies []*http.Cookie) {
	j.mu.Lock()
	defer j.mu.Unlock()
	virtual := bridgeCookieOrigin(u)
	for _, cookie := range cookies {
		if len(cookie.Raw) > 4096 || len(cookie.String()) > 4096 || (cookie.Domain != "" && !strings.EqualFold(strings.TrimPrefix(cookie.Domain, "."), u.Hostname())) {
			continue
		}
		c := *cookie
		c.Domain = ""
		cookiePath := c.Path
		if cookiePath == "" || cookiePath[0] != '/' {
			cookiePath = "/"
			if i := strings.LastIndex(u.Path, "/"); i > 0 {
				cookiePath = u.Path[:i]
			}
		}
		if len(cookiePath)+len(c.Name)+len(c.Value) > 4096 {
			continue
		}
		c.Path, c.Name, c.Value = strings.Clone(cookiePath), strings.Clone(c.Name), strings.Clone(c.Value)
		key := virtual.Host + "\x00" + cookiePath + "\x00" + c.Name
		if c.MaxAge < 0 || (!c.Expires.IsZero() && c.Expires.Before(time.Now())) {
			delete(j.keys, key)
		} else {
			if !j.keys[key] && len(j.keys) >= fetchBridgeCookieLimit {
				jar, err := newBridgeJar(nil)
				if err != nil {
					dlog.Errorf("puller", "reset fetch bridge cookie jar: %v", err)
					return
				}
				j.jar = jar
				clear(j.keys)
			}
			j.keys[key] = true
		}
		j.jar.SetCookies(virtual, []*http.Cookie{&c})
	}
}

func bridgeCookieOrigin(u *url.URL) *url.URL {
	v := *u
	digest := sha256.Sum256([]byte(strings.ToLower(u.Scheme) + "\x00" + strings.ToLower(u.Host)))
	v.Host, v.User = hex.EncodeToString(digest[:])+".invalid", nil
	return &v
}
