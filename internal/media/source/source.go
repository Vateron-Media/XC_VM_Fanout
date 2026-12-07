// SPDX-License-Identifier: AGPL-3.0-or-later
// XC_VM_Fanout — https://github.com/Vateron-Media/XC_VM_Fanout
// See LICENSE and LICENSE-ADDITIONAL-TERMS.md

// Package nativesrc acquires a live source and yields MPEG-TS bytes, in-process,
// for the sources that need no transcoding — replacing the per-stream ffmpeg
// remux child for the common IPTV case.
//
// Ported from the P2PTV project's pkg/remux source layer (same author), reduced
// to the two files Fanout needs (source dispatch + HLS pull) and adapted to
// Fanout's per-source knobs: the package-level HTTP clients became per-source
// ones so a stream's proxy, cookie, User-Agent and TLS-verification setting all
// apply, exactly as they do on the direct-mp2t path.
//
// What it handles, and what it refuses:
//
//   - http(s) serving MPEG-TS  → streamed through unchanged
//   - http(s) serving m3u8     → segments pulled and concatenated (live or VOD)
//   - udp:// and rtp://        → read straight off the socket
//   - AES-128 HLS              → key fetched, segments decrypted (internal/media/hlscrypt)
//   - EXT-X-BYTERANGE HLS      → each slice fetched with a Range request
//   - packed AAC HLS           → framed as MPEG-TS (internal/media/ts/mux)
//   - fMP4/CMAF HLS            → remuxed against its init segment (internal/media/fmp4)
//   - HLS audio in separate MPEG-TS renditions → pulled side by side and joined (internal/media/ts/merge)
//   - SAMPLE-AES, AC-3, MP3, WebVTT, a separate audio rendition that is fMP4 or packed AAC → ErrFormat
//   - anything else            → ErrUnsupported
//
// Refusing loudly is the whole contract: the caller runs ffmpeg for whatever
// this package will not take, so an unsupported source degrades to today's
// behaviour rather than to garbage on the wire.
package nativesrc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/dlog"
	"github.com/Vateron-Media/XC_VM_Fanout/internal/shared/redact"
)

// DefaultSourceIdleTimeout bounds how long a source read may stall with NO bytes
// before we treat it as a network stall (a half-open connection) and close it so
// the read errors out and the puller reconnects. Mirrors the ffmpeg path's
// -rw_timeout (8s). A live source that delivers nothing for eight seconds is not
// slow, it is gone; the cost of being wrong is one reconnect, which viewers ride
// out on the buffer they already have.
const DefaultSourceIdleTimeout = 8 * time.Second

// idleTimeoutReader closes the wrapped source if no Read makes progress within
// `idle`. A live source that goes half-open — stops sending bytes but never
// closes the socket, the classic dropped upstream — would otherwise block the
// read forever: no error, so no reconnect, so a channel that is silently dead
// until something downstream happens to notice.
type idleTimeoutReader struct {
	rc     io.ReadCloser
	idle   time.Duration
	origin time.Time    // immutable monotonic origin; wall-clock jumps must not age the source
	last   atomic.Int64 // elapsed nanoseconds at the last byte received
	done   chan struct{}
	once   sync.Once
	// stalled records that the watchdog, not the consumer and not the upstream,
	// is why rc is closed. Without it the read error that follows is whatever
	// closing happened to produce — "io: read/write on closed pipe", "use of
	// closed network connection" — which reads in a log like a local bug rather
	// than the frozen upstream it actually is.
	stalled atomic.Bool
}

// WrapIdleTimeout wraps rc so a no-bytes stall longer than idle becomes a read
// error. idle <= 0 (or a nil rc) returns rc unchanged.
// IdleBound is the stall bound to use for rc: its own, when it knows it may be
// silent longer than def (a live HLS pull goes a whole segment between
// bursts), else def. Pass the result to WrapIdleTimeout.
func IdleBound(rc io.ReadCloser, def time.Duration) time.Duration {
	if b, ok := rc.(interface{ IdleBound() time.Duration }); ok {
		if d := b.IdleBound(); d > def {
			return d
		}
	}
	return def
}

func WrapIdleTimeout(rc io.ReadCloser, idle time.Duration) io.ReadCloser {
	if rc == nil || idle <= 0 {
		return rc
	}
	return newIdleTimeout(rc, idle)
}

func newIdleTimeout(rc io.ReadCloser, idle time.Duration) *idleTimeoutReader {
	r := &idleTimeoutReader{rc: rc, idle: idle, origin: time.Now(), done: make(chan struct{})}
	r.last.Store(int64(time.Since(r.origin)))
	go r.watch()
	return r
}

// detach stops the watcher and hands back the source it was guarding, still
// open, so a caller that only needed a bound for its OWN reads does not leave
// one armed on the stream it passes on. If the watcher has already fired, the
// source comes back closed — which is the right answer: it stalled.
func (r *idleTimeoutReader) detach() io.ReadCloser {
	r.once.Do(func() { close(r.done) })
	return r.rc
}

func (r *idleTimeoutReader) watch() {
	tick := r.idle / 3
	if tick < time.Second {
		tick = time.Second
	}
	t := time.NewTicker(tick)
	defer t.Stop()
	for {
		select {
		case <-r.done:
			return
		case <-t.C:
			if time.Since(r.origin)-time.Duration(r.last.Load()) > r.idle {
				// Flagged BEFORE the close, so the Read it unblocks can
				// already see why it is failing.
				r.stalled.Store(true)
				closeSourceLogged(r.rc, "close idle upstream")
				return
			}
		}
	}
}

func closeSource(c io.Closer) error {
	err := c.Close()
	if errors.Is(err, net.ErrClosed) || errors.Is(err, os.ErrClosed) || errors.Is(err, io.EOF) {
		return nil
	}
	return err
}

func closeSourceLogged(c io.Closer, operation string) {
	if err := closeSource(c); err != nil {
		dlog.Errorf("source", "%s: %s", operation, redact.Text(err.Error()))
	}
}

func (r *idleTimeoutReader) Read(p []byte) (int, error) {
	n, err := r.rc.Read(p)
	if n > 0 {
		r.last.Store(int64(time.Since(r.origin)))
	}
	// Name the watchdog as the cause. puller.Run logs this error verbatim and
	// remux writes it to <id>.errors, so it is the only place an operator can
	// learn that the upstream went quiet rather than that something local broke.
	// io.EOF is left exactly as it is: callers compare it by identity, and a
	// clean end of stream is not this wrapper's business to redefine.
	if err != nil && err != io.EOF && r.stalled.Load() {
		return n, fmt.Errorf("source idle for %s: %w", r.idle, err)
	}
	return n, err
}

func (r *idleTimeoutReader) Close() error {
	r.once.Do(func() { close(r.done) })
	return r.rc.Close()
}

// playlistReadDeadline is the ABSOLUTE cap on reading one playlist body during
// classification. The stall bound cannot catch a slow loris — a byte at a time
// keeps resetting it — and a playlist, unlike a live body, is a bounded object
// that has no business taking longer than one ordinary fetch. A var so tests can
// shorten it.
var playlistReadDeadline = pullRequestTimeout

// ErrUnsupportedSource is returned by Open when the URL scheme or content-type
// isn't something the native reader can take. The caller falls back to ffmpeg.
var ErrUnsupportedSource = errors.New("remux: unsupported source")

// ErrFormat narrows ErrUnsupportedSource to refusals about WHAT the source is —
// a scheme, a container or a playlist flavour this package does not read — as
// opposed to whether it could be reached. The difference decides what a caller
// may conclude: an upstream answering 503 is worth retrying through this same
// reader, while an fMP4 playlist will be fMP4 on every retry and needs a
// different pipeline. `xc_fanout remux` exits supervisor.ExitUnsupported for
// exactly these, which is what moves a stream onto its ffmpeg fallback; it must
// never do so for a source that is merely down. Matches ErrUnsupportedSource.
var ErrFormat = fmt.Errorf("%w: format", ErrUnsupportedSource)

// IsFormat reports whether err is a refusal about the source's format (see
// ErrFormat) rather than about reaching it.
func IsFormat(err error) bool { return errors.Is(err, ErrFormat) }

// Open returns a streaming io.ReadCloser of MPEG-TS bytes for the given URL:
//
//	http(s):// — an MPEG-TS body (by content-type, or by sniffing the sync
//	             bytes), or an m3u8 playlist whose segments are MPEG-TS.
//	udp:// / rtp:// — pulls MPEG-TS off the socket (multicast or unicast).
//	file:// or a bare path — read from disk.
//
// The returned reader honours ctx: Close() during a read aborts the transfer.
func Open(ctx context.Context, rawURL string, opt Options) (io.ReadCloser, error) {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" {
		return nil, ErrUnsupportedSource
	}
	// Bare path → file.
	if strings.HasPrefix(rawURL, "/") || strings.HasPrefix(rawURL, "./") || strings.HasPrefix(rawURL, "../") {
		return openFile(rawURL)
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("%w: parse: %v", ErrUnsupportedSource, err)
	}
	switch strings.ToLower(u.Scheme) {
	case "file":
		return openFile(u.Path)
	case "http", "https":
		// A proxy that cannot be used is a refusal, not a direct connection.
		if err := opt.checkProxy(); err != nil {
			return nil, err
		}
		// HLS playlists are routed through the pull client, which returns a pipe
		// whose reader yields concatenated MPEG-TS bytes from the live segment
		// window. An m3u8 served under an arbitrary path extension is still
		// classified by the sniff in AdoptHTTP.
		if strings.HasSuffix(strings.ToLower(u.Path), ".m3u8") {
			return OpenHLSPull(ctx, u.String(), opt)
		}
		return openHTTP(ctx, u, opt)
	case "udp", "rtp":
		return openUDP(ctx, u)
	}
	return nil, fmt.Errorf("%w: scheme %q", ErrFormat, u.Scheme)
}

// openFile reads a local source, sniffed exactly as an HTTP body is.
//
// Handing back os.Open unchecked was the one place a source reached viewers
// without proving what it was. The daemon routes a bare path and file:// past
// the HTTP probe straight into Open, so a stream registered with
// /home/xc_vm/content/movie.mp4 — or with a local <id>_.m3u8 — opened fine,
// reported itself as running natively, and fanned out MP4 boxes (or playlist
// text) as if they were MPEG-TS. Nothing ever refused, so the ffmpeg fallback,
// which reads both of those correctly, was never reached.
func openFile(name string) (io.ReadCloser, error) {
	f, err := os.Open(name)
	if err != nil {
		return nil, err
	}
	head := make([]byte, tsSyncProbePackets*tsPacketSize)
	n, err := io.ReadFull(f, head)
	head = head[:n]
	if err != nil && err != io.ErrUnexpectedEOF && err != io.EOF {
		return nil, errors.Join(fmt.Errorf("%w: %s: read: %w", ErrUnsupportedSource, name, err), sourceFileClose(f))
	}
	if looksLikeTS(head) {
		return &prefixedReadCloser{r: io.MultiReader(bytes.NewReader(head), f), c: f}, nil
	}
	if err := sourceFileClose(f); err != nil {
		return nil, fmt.Errorf("%w: close local source %s: %w", ErrUnsupportedSource, name, err)
	}
	if n == 0 {
		// An empty file says nothing about WHAT it is — a producer that has not
		// written yet looks exactly like this — so it stays an ordinary failure
		// rather than the format refusal that pins a stream to ffmpeg for good.
		return nil, fmt.Errorf("%w: %s: empty", ErrUnsupportedSource, name)
	}
	if n < tsPacketSize && !namesAnotherContainer(head) {
		// Nor does a file too short to hold one packet: the producer is a moment
		// further on, and looksLikeTS cannot confirm what it cannot see a whole
		// packet of. The segment body check already draws the line exactly here.
		return nil, fmt.Errorf("%w: %s: %d bytes, short of one %d-byte packet",
			ErrUnsupportedSource, name, n, tsPacketSize)
	}
	return nil, fmt.Errorf("%w: %s: not an mpegts stream", ErrFormat, name)
}

var sourceFileClose = (*os.File).Close
var closeMulticastFD = syscall.Close

// newStreamClient opens a CONTINUOUS live source body. Unlike the pull client it
// has NO whole-request Timeout — the body streams indefinitely and a Timeout
// would cut a healthy live stream; ctx handles cancellation. The dial and
// response-header deadlines exist to fail FAST on a dead host instead of waiting
// out the OS connect timeout before the caller can try the next URL. Redirects
// are still followed: providers commonly 302 first.
func newStreamClient(opt Options) *http.Client {
	return opt.client(opt.transport(8*time.Second), 0)
}

// clientBoundReadCloser ties a per-request http.Client's connection pool to the
// lifetime of the body it produced.
//
// Building a client inline and letting it fall out of scope leaves the transport
// unreachable but not idle: when the body closes, its connection is handed back
// to that orphaned pool, where it stays open — with its reader goroutine — until
// IdleConnTimeout expires it 90s later. A source reconnecting on the puller's
// backoff stranded a socket and its goroutines on every attempt. This is the same
// leak internal/fanout/puller documents fixing for its own client, reintroduced here by
// the per-open client; closing the body now drains its pool with it.
type clientBoundReadCloser struct {
	io.ReadCloser
	client *http.Client
}

func (c *clientBoundReadCloser) Close() error {
	err := c.ReadCloser.Close()
	c.client.CloseIdleConnections()
	return err
}

// IdleBound forwards the wrapped source's own stall bound, because embedding the
// io.ReadCloser INTERFACE promotes only Read and Close. A provider URL that
// carries no .m3u8 but serves a playlist — /live/user/pass/123 and friends —
// comes back through here as a live HLS pull, and hiding its bound armed the 8s
// default against a source that is legitimately silent for a whole segment: the
// watcher closed the pipe between two healthy segments and the channel
// restart-looped. Passing 0 as the default keeps this honest — a source with no
// bound of its own reports none, and the caller's default still wins.
func (c *clientBoundReadCloser) IdleBound() time.Duration { return IdleBound(c.ReadCloser, 0) }

func openHTTP(ctx context.Context, u *url.URL, opt Options) (io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	opt = opt.scopedTo(u)
	opt.apply(req)
	client := newStreamClient(opt)
	resp, err := client.Do(req)
	if err != nil {
		client.CloseIdleConnections()
		return nil, err
	}
	rc, err := AdoptHTTP(ctx, resp, opt)
	if err != nil {
		client.CloseIdleConnections()
		return nil, err
	}
	return &clientBoundReadCloser{ReadCloser: rc, client: client}, nil
}

// AdoptHTTP takes ownership of an ALREADY-OPEN response and yields MPEG-TS bytes
// from it, or an error (having closed the body). It is the classification half of
// openHTTP, exported so a caller that has already fetched the URL can hand the
// response straight over instead of discarding it and fetching again.
//
// internal/fanout/puller does exactly that: it probes every source URL with a GET to
// read the content-type, and used to close that body and let this package open a
// second connection to the same URL — two round trips per connect, the first
// one's connection unusable for the pool because it was closed undrained. The
// caller keeps ownership of the http.Client the response came from; only the body
// transfers.
//
// The reader that comes back is NOT stall-bounded: wrap it in
// WrapIdleTimeout(rc, IdleBound(rc, def)), as Open's callers do, so one bound —
// the caller's, widened by the source's own when it is silent between bursts —
// governs the whole session.
func AdoptHTTP(ctx context.Context, resp *http.Response, opt Options) (io.ReadCloser, error) {
	if resp.StatusCode/100 != 2 {
		return nil, errors.Join(fmt.Errorf("%w: http %d", ErrUnsupportedSource, resp.StatusCode), closeSource(resp.Body))
	}
	// Every fetch from here on — playlist polls and segments — is ours, so a
	// proxy this package cannot use must stop the source here rather than send
	// those fetches out direct from the node's own IP.
	if err := opt.checkProxy(); err != nil {
		return nil, errors.Join(err, closeSource(resp.Body))
	}
	final := resp.Request.URL // honour redirects when resolving segment URIs
	// Adoption must retain the original credential scope, even after a redirect.
	origin := resp.Request
	for origin.Response != nil && origin.Response.Request != nil {
		origin = origin.Response.Request
	}
	opt = opt.scopedTo(origin.URL)

	// Bound the reads THIS function makes — the sniff below and the playlist
	// read. They are the two that come first and they used to be unbounded: the
	// caller's probe client carries no Client.Timeout, ResponseHeaderTimeout
	// covers only the headers, and ctx is the stream's whole lifetime. An
	// upstream that flushed 200 and then went silent parked the puller here for
	// good, so the stream never errored, never reconnected and never reached its
	// backup URLs while still reporting itself healthy.
	//
	// The bound is detached again before a live body is handed on, because the
	// body's bound belongs to the CALLER: remux carries the operator's
	// -idle_timeout and the puller takes the source's own longer bound for a
	// segment-at-a-time pull. Leaving this 8s default armed inside meant the
	// inner watcher always fired first, so `-idle_timeout 30` could only ever
	// shorten the bound and never lengthen it, and every http TS source ran two
	// watcher goroutines and two tickers.
	classify := newIdleTimeout(resp.Body, DefaultSourceIdleTimeout)
	body := io.ReadCloser(classify)

	ct := strings.ToLower(resp.Header.Get("Content-Type"))
	switch {
	case strings.Contains(ct, "mpegurl"):
		return adoptHLS(ctx, final, opt, nil, body)
	case strings.Contains(ct, "mp2t"):
		return classify.detach(), nil
	}

	// Anything else has to PROVE what it is before we hand it on. Upstream this
	// returned the body unchecked, which was safe there because a TS demuxer sat
	// behind it; here the bytes go straight to viewers, so an MP4 (or an HTML
	// error page) served with a generic content-type would be fanned out as if it
	// were video. Sniff instead of trusting the header — IPTV upstreams routinely
	// serve real TS, and the odd playlist, as application/octet-stream, so the
	// header alone is neither sufficient nor necessary.
	head := make([]byte, tsSyncProbePackets*tsPacketSize)
	n, err := io.ReadFull(body, head)
	head = head[:n]
	if err != nil && err != io.ErrUnexpectedEOF && err != io.EOF {
		return nil, errors.Join(fmt.Errorf("%w: %s: read: %w", ErrUnsupportedSource, redactURL(final), err), closeSource(body))
	}
	switch {
	case looksLikeTS(head):
		live := classify.detach()
		return &prefixedReadCloser{r: io.MultiReader(bytes.NewReader(head), live), c: live}, nil
	case looksLikePlaylist(head):
		return adoptHLS(ctx, final, opt, head, body)
	}
	if err := closeSource(body); err != nil {
		return nil, fmt.Errorf("%w: close source %s: %w", ErrUnsupportedSource, redactURL(final), err)
	}
	if n == 0 {
		// 200 and then not one byte is a source that is DOWN, not a source in
		// another container: an origin blip, a backend restart, an account
		// momentarily over its connection limit. ErrFormat is what moves a
		// stream onto its ffmpeg fallback for the life of its spec (remux exits
		// ExitUnsupported and the supervisor's fallback is sticky), and its own
		// contract says that must never happen for a source that is merely down.
		// With nothing to classify, there is nothing to refuse on.
		return nil, fmt.Errorf("%w: %s: empty body", ErrUnsupportedSource, redactURL(final))
	}
	if looksLikeErrorPage(ct, head) {
		// The other half of the same blip, and the commoner one: an origin over
		// its connection limit, or an account that has just expired, answers the
		// stream URL with 200 and a web page. That says the source is
		// unavailable right now, not that it is in another container — and
		// ffmpeg cannot play an HTML page either, so moving the stream onto its
		// fallback for the life of the spec buys nothing and loses the native
		// path once the account comes back.
		return nil, fmt.Errorf("%w: %s: a web page, not a stream", ErrUnsupportedSource, redactURL(final))
	}
	return nil, fmt.Errorf("%w: %s: not an mpegts stream or a playlist", ErrFormat, redactURL(final))
}

// adoptHLS finishes reading a playlist whose first bytes have already been
// consumed and hands the manifest to the HLS puller, so it is not fetched a
// second time. Always closes body.
func adoptHLS(ctx context.Context, base *url.URL, opt Options, head []byte, body io.ReadCloser) (reader io.ReadCloser, result error) {
	defer func() {
		if err := closeSource(body); err != nil {
			result = errors.Join(result, fmt.Errorf("close playlist response: %w", err))
			if reader != nil {
				closeSourceLogged(reader, "close HLS source after playlist close failure")
				reader = nil
			}
		}
	}()
	// Closing the body is what unblocks a read that is trickling rather than
	// stalled; see playlistReadDeadline.
	stop := time.AfterFunc(playlistReadDeadline, func() { closeSourceLogged(body, "close playlist after read deadline") })
	defer stop.Stop()
	rest, err := io.ReadAll(io.LimitReader(body, maxPlaylistBytes-int64(len(head))))
	if err != nil {
		return nil, fmt.Errorf("%w: %s: read playlist: %w", ErrUnsupportedSource, redactURL(base), err)
	}
	manifest := make([]byte, 0, len(head)+len(rest))
	manifest = append(append(manifest, head...), rest...)
	return openHLSPullWith(ctx, base, opt, manifest)
}

// redactURL keeps a source's credentials out of an error message. u.Redacted()
// alone masks only userinfo, and an XC source carries its account in the PATH
// (/live/<username>/<password>/1234.ts) — which every one of these errors is
// logged with, on every retry. The shared masker knows both shapes.
func redactURL(u *url.URL) string {
	if u == nil {
		return "source"
	}
	return redact.URL(u.String())
}

// tsSyncProbePackets is how many consecutive packet boundaries must carry the
// sync byte before we accept a body as MPEG-TS. One 0x47 is a coincidence; four
// at exactly 188-byte spacing is the format.
const tsSyncProbePackets = 4

// tsPacketSize is the MPEG-TS packet length.
const tsPacketSize = 188

// looksLikeTS reports whether head carries the sync byte at every 188-byte
// boundary it covers, over at least one whole packet.
func looksLikeTS(head []byte) bool {
	if len(head) < tsPacketSize {
		return false
	}
	for off := 0; off < len(head); off += tsPacketSize {
		if head[off] != 0x47 {
			return false
		}
	}
	return true
}

// namesAnotherContainer reports whether the opening bytes POSITIVELY identify a
// container this package does not serve. It only has to answer for a body too
// short to hold one TS packet, where "does not look like TS" is no evidence at
// all — the first bytes of a real TS file do not look like TS either. A file
// that opens with an ISO-BMFF box, a Matroska header or a playlist is a fact a
// retry cannot change, and ffmpeg reads all three, so those stay format
// refusals however short they are.
func namesAnotherContainer(head []byte) bool {
	switch {
	case looksLikePlaylist(head):
		return true
	case len(head) >= 8 && string(head[4:8]) == "ftyp": // MP4, fMP4
		return true
	case bytes.HasPrefix(head, []byte{0x1a, 0x45, 0xdf, 0xa3}): // Matroska, WebM
		return true
	}
	return false
}

// looksLikePlaylist reports whether head opens an m3u8, tolerating a UTF-8 BOM
// and leading whitespace. An upstream that serves playlists as text/plain or
// octet-stream would otherwise be bounced to ffmpeg for no reason.
func looksLikePlaylist(head []byte) bool {
	return bytes.HasPrefix(bytes.TrimLeft(head, "\xef\xbb\xbf \t\r\n"), []byte("#EXTM3U"))
}

// looksLikeErrorPage reports whether a 200 body is a web page rather than
// media — the shape an IPTV origin answers with when the account is over its
// connection limit, expired, or the backend is restarting behind a portal. It is
// a statement about this minute, not about the source's container, so it must
// not read as a format refusal. Either signal settles it: a text/* content type,
// or a body that opens with a tag. A real TS or playlist body never gets here —
// both are recognised before this is asked, whatever content type they carried.
func looksLikeErrorPage(contentType string, head []byte) bool {
	if strings.HasPrefix(strings.TrimSpace(strings.ToLower(contentType)), "text/") {
		return true
	}
	h := bytes.TrimLeft(head, "\xef\xbb\xbf \t\r\n")
	return len(h) > 0 && h[0] == '<'
}

// prefixedReadCloser replays already-consumed bytes ahead of the live body while
// still closing the underlying connection.
type prefixedReadCloser struct {
	r io.Reader
	c io.Closer
}

func (p *prefixedReadCloser) Read(b []byte) (int, error) { return p.r.Read(b) }
func (p *prefixedReadCloser) Close() error               { return p.c.Close() }

func openUDP(ctx context.Context, u *url.URL) (io.ReadCloser, error) {
	host := u.Host
	if host == "" {
		return nil, fmt.Errorf("%w: empty udp host", ErrUnsupportedSource)
	}
	ip, port, err := net.SplitHostPort(host)
	if err != nil {
		return nil, fmt.Errorf("%w: host: %v", ErrUnsupportedSource, err)
	}
	addr, err := net.ResolveUDPAddr("udp", net.JoinHostPort(ip, port))
	if err != nil {
		return nil, err
	}
	q := u.Query()
	// Options that decide WHICH datagrams arrive cannot be quietly ignored: a
	// source-filtered join that falls back to any-source delivers a different
	// stream from the one that was configured. Refuse as a format refusal, which
	// is what hands the source to ffmpeg — where they work. Everything else in a
	// udp:// query (fifo_size, buffer_size, overrun_nonfatal, pkt_size…) is
	// tuning, and refusing tuning would take working multicast sources off air.
	for _, k := range []string{"sources", "block"} {
		if q.Get(k) != "" {
			return nil, fmt.Errorf("%w: udp option %q is not read natively", ErrFormat, k)
		}
	}
	conn, err := listenUDP(addr, strings.TrimSpace(q.Get("localaddr")))
	if err != nil {
		return nil, err
	}
	// UDP packets are not MPEG-TS-aligned per se; many ingests carry 7
	// TS packets per UDP datagram. The demuxer reads in 188-byte
	// chunks anyway, so we just hand back the raw conn wrapped in a
	// ReadCloser that respects ctx cancellation.
	r := &udpReader{conn: conn, ctx: ctx, done: make(chan struct{}), rtp: strings.EqualFold(u.Scheme, "rtp")}
	go r.watch()
	return r, nil
}

// listenUDP binds the socket a udp:// read URL asks for, following the same
// rules ffmpeg's udp.c does — the two backends must reach the same source the
// same way, or `backend=auto` changes what an operator gets.
//
//   - multicast: join on the interface that carries localaddr, if one was named.
//     A nil interface lets the kernel pick from the routing table, which on a
//     node whose feed arrives on a dedicated VLAN NIC is the wrong one: the join
//     succeeds, no datagrams arrive, and the stall bound reconnects forever.
//   - localaddr on a unicast URL: bind it, as asked.
//   - a unicast host that is not one of ours: the URL is naming the SENDER,
//     which ffmpeg accepts and binds INADDR_ANY:port for. Binding the remote
//     address failed with "cannot assign requested address" — not a format
//     refusal, so remux exited 1 and the supervisor restart-looped a channel
//     whose fallback would have played it. An address that IS local still binds
//     exactly as configured, so a feed deliberately pinned to one NIC stays
//     pinned.
func listenUDP(addr *net.UDPAddr, localaddr string) (*net.UDPConn, error) {
	if addr.IP.IsMulticast() {
		// IPv4: bind the GROUP address, not the wildcard net.ListenMulticastUDP
		// binds. On a host where several multicast groups share one UDP port, a
		// wildcard bind delivers every group's datagrams to every socket on that
		// port, so two streams on the same port mix — one's bitrate climbs by the
		// other's (XC_VM #442). Binding the group makes the kernel filter by
		// destination, as ffmpeg's udp.c does. IPv6 keeps the stdlib path.
		if addr.IP.To4() != nil {
			return listenMulticastGroup4(addr, localaddr)
		}
		var ifi *net.Interface
		if localaddr != "" {
			var err error
			if ifi, err = interfaceForIP(localaddr); err != nil {
				return nil, err
			}
		}
		return net.ListenMulticastUDP("udp", ifi, addr)
	}
	if localaddr != "" {
		lip := net.ParseIP(localaddr)
		if lip == nil {
			return nil, fmt.Errorf("%w: localaddr %q is not an ip address", ErrUnsupportedSource, localaddr)
		}
		return net.ListenUDP("udp", &net.UDPAddr{IP: lip, Port: addr.Port, Zone: addr.Zone})
	}
	conn, err := net.ListenUDP("udp", addr)
	if err == nil || addr.IP == nil || addr.IP.IsUnspecified() {
		return conn, err
	}
	wild, werr := net.ListenUDP("udp", &net.UDPAddr{Port: addr.Port})
	if werr != nil {
		return nil, err // the original failure is the more specific one
	}
	return wild, nil
}

var (
	multicastSocket     = syscall.Socket
	multicastReuseAddr  = syscall.SetsockoptInt
	multicastBind       = syscall.Bind
	multicastMembership = syscall.SetsockoptIPMreq
	multicastPacketConn = net.FilePacketConn
	networkInterfaces   = net.Interfaces
	interfaceAddrs      = (*net.Interface).Addrs
)

// listenMulticastGroup4 opens an IPv4 multicast socket BOUND TO THE GROUP address
// — so the kernel filters delivery by destination and groups sharing a UDP port
// do not mix (XC_VM #442) — and joins the group on the interface that carries
// localaddr (the kernel's default multicast interface when localaddr is empty).
// SO_REUSEADDR lets several readers share one group:port, as net.ListenMulticastUDP
// did. net.ListenMulticastUDP cannot be used because the stdlib rewrites any
// multicast bind address to the wildcard before binding (net/sock_posix.go).
func listenMulticastGroup4(addr *net.UDPAddr, localaddr string) (*net.UDPConn, error) {
	var iface net.IP
	if localaddr != "" {
		if iface = net.ParseIP(localaddr); iface == nil || iface.To4() == nil {
			return nil, fmt.Errorf("%w: localaddr %q is not an ipv4 address", ErrUnsupportedSource, localaddr)
		}
	}
	var group [4]byte
	copy(group[:], addr.IP.To4())

	fd, err := multicastSocket(syscall.AF_INET, syscall.SOCK_DGRAM, syscall.IPPROTO_UDP)
	if err != nil {
		return nil, err
	}
	// Any failure from here must close the raw fd.
	if err := multicastReuseAddr(fd, syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1); err != nil {
		return nil, errors.Join(err, closeMulticastFD(fd))
	}
	if err := multicastBind(fd, &syscall.SockaddrInet4{Port: addr.Port, Addr: group}); err != nil {
		return nil, errors.Join(err, closeMulticastFD(fd))
	}
	mreq := &syscall.IPMreq{Multiaddr: group}
	if iface != nil {
		copy(mreq.Interface[:], iface.To4())
	}
	if err := multicastMembership(fd, syscall.IPPROTO_IP, syscall.IP_ADD_MEMBERSHIP, mreq); err != nil {
		return nil, errors.Join(err, closeMulticastFD(fd))
	}
	// Hand the fd to net via an *os.File; net.FilePacketConn dups it, so close ours.
	f := os.NewFile(uintptr(fd), "udp-multicast")
	pc, err := multicastPacketConn(f)
	closeErr := sourceFileClose(f)
	if err != nil {
		return nil, errors.Join(err, closeErr)
	}
	if closeErr != nil {
		return nil, errors.Join(fmt.Errorf("close original multicast descriptor: %w", closeErr), closeSource(pc))
	}
	conn, ok := pc.(*net.UDPConn)
	if !ok {
		return nil, errors.Join(fmt.Errorf("%w: multicast socket is not a udp conn", ErrUnsupportedSource), closeSource(pc))
	}
	return conn, nil
}

// interfaceForIP resolves a localaddr to the interface that carries it, which is
// what a multicast join takes.
func interfaceForIP(raw string) (*net.Interface, error) {
	ip := net.ParseIP(raw)
	if ip == nil {
		return nil, fmt.Errorf("%w: localaddr %q is not an ip address", ErrUnsupportedSource, raw)
	}
	ifis, err := networkInterfaces()
	if err != nil {
		return nil, err
	}
	for i := range ifis {
		addrs, err := interfaceAddrs(&ifis[i])
		if err != nil {
			continue
		}
		for _, a := range addrs {
			if n, ok := a.(*net.IPNet); ok && n.IP.Equal(ip) {
				return &ifis[i], nil
			}
		}
	}
	return nil, fmt.Errorf("%w: localaddr %s is on no interface of this node", ErrUnsupportedSource, ip)
}

// udpReader adapts a datagram socket to io.Reader.
//
// It MUST stage whole datagrams internally. A UDP read is all-or-nothing: the
// kernel copies as much as fits into the supplied buffer and DISCARDS the rest
// of the datagram, returning no error (recvfrom without MSG_TRUNC). The TS
// demuxer reads with io.ReadFull(r, d.pkt[:]) where d.pkt is [188]byte, and a
// standard MPEG-TS-over-UDP datagram carries 7×188 = 1316 bytes — so passing
// the caller's 188-byte buffer straight to conn.Read kept the first TS packet
// of every datagram and silently dropped the other six. PAT/PMT then landed
// only ~1/7 of the time and video PES never reassembled: udp:// sources on the
// native fMP4 path either stalled with "no decodable frames" or produced
// shredded segments. (The TS-passthrough path escaped this only by accident,
// because it wraps the reader in a bufio.Reader.)
type udpReader struct {
	conn net.Conn
	ctx  context.Context

	// done releases the ctx watcher when this reader closes. Without it the
	// watcher blocked on ctx.Done() for the whole STREAM's lifetime rather than
	// this reader's, so every reconnect of a udp source stranded a goroutine and
	// this reader's 64 KiB staging buffer until the stream itself was torn down.
	done chan struct{}
	once sync.Once

	buf []byte // staging for one whole datagram
	off int    // next unread byte in buf
	n   int    // bytes held in buf
	err error  // deferred error, reported after buffered bytes drain
	// rtp: each datagram carries an RTP header ahead of its MPEG-TS packets,
	// which is stripped — see rtpPayload.
	rtp bool
}

// maxUDPDatagram is the largest payload a single UDP datagram can carry.
// Sized to the theoretical maximum rather than the usual 1316-byte TS payload
// so an oversized or jumbo-framed source can never be truncated either.
const maxUDPDatagram = 65536

func (r *udpReader) Read(p []byte) (int, error) {
	// Drain whatever is still staged before touching the socket.
	if r.off < r.n {
		c := copy(p, r.buf[r.off:r.n])
		r.off += c
		return c, nil
	}
	// Buffer empty: surface any error the previous datagram carried.
	if r.err != nil {
		err := r.err
		r.err = nil
		return 0, err
	}
	if r.buf == nil {
		r.buf = make([]byte, maxUDPDatagram)
	}
	// 60s read deadline is the upper bound between live datagrams —
	// if the source vanishes we want Read to return rather than block
	// the demuxer forever.
	if err := r.conn.SetReadDeadline(time.Now().Add(60 * time.Second)); err != nil {
		return 0, fmt.Errorf("set UDP read deadline: %w", err)
	}
	n, err := r.conn.Read(r.buf)
	r.off, r.n = 0, n
	if n > 0 && r.rtp {
		r.off, r.n = rtpPayload(r.buf[:n])
		if r.off >= r.n {
			if err != nil {
				return 0, err
			}
			return 0, nil // a datagram with no payload (a bare RTP header)
		}
	}
	if n <= 0 {
		r.n = 0
		return 0, err
	}
	// Bytes arrived alongside an error: hand over the data first and report
	// the error on the next call, as io.Reader requires.
	if err != nil {
		r.err = err
	}
	c := copy(p, r.buf[r.off:r.n])
	r.off += c
	return c, nil
}

// rtpPayload returns the bounds of the MPEG-TS payload in one RTP datagram
// (RFC 3550): past the fixed 12-byte header, its CSRC list, and a header
// extension if the X bit is set, and short of any padding the P bit declares.
// rtp:// was accepted natively but handed through with the header on, which
// shifted the stream by 12 bytes per datagram: on the pull path, which trusts
// 188-byte alignment, nearly every packet was then dropped. A datagram that is
// not RTP version 2 is passed through whole.
func rtpPayload(d []byte) (start, end int) {
	if len(d) < 12 || d[0]>>6 != 2 {
		return 0, len(d)
	}
	start = 12 + 4*int(d[0]&0x0f)
	if d[0]&0x10 != 0 && start+4 <= len(d) { // header extension
		start += 4 + 4*(int(d[start+2])<<8|int(d[start+3]))
	}
	end = len(d)
	if d[0]&0x20 != 0 && end > 0 { // padding: the last byte counts it
		end -= int(d[end-1])
	}
	if start > end {
		return end, end
	}
	return start, end
}

func (r *udpReader) Close() error {
	r.once.Do(func() { close(r.done) })
	return r.conn.Close()
}

func (r *udpReader) watch() {
	select {
	case <-r.ctx.Done():
		closeSourceLogged(r.conn, "close cancelled UDP source")
	case <-r.done:
	}
}
