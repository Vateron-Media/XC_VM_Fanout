// SPDX-License-Identifier: AGPL-3.0-or-later
// XC_VM_Fanout — https://github.com/Vateron-Media/XC_VM_Fanout
// See LICENSE and LICENSE-ADDITIONAL-TERMS.md

// Package server exposes the fan-out hubs and in-memory HLS over HTTP, owns the
// id→Stream registry, and drives per-stream on-demand lifecycle (start the
// source puller on the first viewer, stop it after the last one leaves).
//
// Two HTTP surfaces:
//   - client  (nginx-facing): GET /live/<id>, /hls/<id>/index.m3u8, /hls/<id>/<seq>.ts
//   - control (PHP-only):     PUT/DELETE /streams/<id>
package server

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime/debug"
	"runtime/metrics"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/config"
	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/defaults"
	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/dlog"
	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/hub"
	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/ingest"
	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/puller"
	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/supervisor"
	"github.com/Vateron-Media/XC_VM_Fanout/internal/media/hlscrypt"
	"github.com/Vateron-Media/XC_VM_Fanout/internal/shared/redact"
)

const maxControlBody = 1 << 20

// Operational defaults live in internal/fanout/defaults; these aliases keep the local
// names the hot paths read by. See that package for the rationale behind each.
const defaultChunk = defaults.IngestChunk
const defaultWriteTimeout = defaults.WriteTimeout

// Stream bundles the fan-out for one source plus its on-demand lifecycle state.
// The Hub owns the single TS cache; HLS is cut from that cache on demand (see
// Hub.HLSPlaylist / HLSSegment), not buffered a second time.
type Stream struct {
	Hub *hub.Hub

	id string // stream id, set at creation; for debug logging

	mgr *Manager // owning manager, for the viewer-gated buffer restore/gate

	mu  sync.Mutex
	cfg *puller.Source // nil = externally fed (launch mode / ingest); set = daemon pulls
	// pinnedBackend is the backend the PANEL chose for this one stream, or ""
	// when it left the choice to the node. Kept apart from cfg.Backend, which
	// carries the RESOLVED value handed to the puller, so a node-wide change can
	// never be mistaken for a pin (or a pin overwritten by one).
	pinnedBackend string
	// lastBackend is the backend the puller was actually handed the last time
	// this stream started. Configured-vs-effective is exactly the distinction
	// an operator needs when a backend change appears not to have landed, and
	// nothing else records it.
	lastBackend string
	chunk       int
	// grace is the idle-stop window this stream is reaped on, read by the reaper
	// under s.mu. Copied from Manager.grace when the stream is created AND
	// re-copied by ApplyConfig, so lowering grace_sec in the panel also reaches
	// the channels the panel registered before the change.
	grace    time.Duration
	running  bool
	cancel   context.CancelFunc
	pullGen  uint64
	refs     int  // live TS viewers currently connected
	buffered bool // true = ring at full prebuffer/HLS; false = gated to the idle floor
	// removed is set by Unregister once this Stream has left the registry, and is
	// never cleared: a Stream is single-use. Register and RegisterIngest look a
	// stream up and configure it in two steps, so a teardown landing in between
	// left them holding a pointer the registry no longer contained — and a puller
	// or ingest listener started on it was unreachable by the reaper, by DELETE
	// and by /connections, i.e. leaked for the life of the daemon.
	removed bool

	ingestLn   net.Listener // non-nil = push-fed: the producer (ffmpeg tee) connects here
	ingestSock string       // path of the ingest listener socket (for cleanup)
	// ingestStat identifies the socket FILE this listener created, so the
	// teardown unlinks that one and not whatever now answers to the same name.
	// Unregister removes the stream from the registry before tearing it down, so
	// a registration racing it can bind <id>.sock on a fresh Stream in between —
	// and a blind os.Remove here unlinked the live stream's socket, leaving a
	// channel that the panel is told is listening and no producer can reach.
	ingestStat os.FileInfo

	// ingestConns are the producer connections accepted on ingestLn. Tracked so a
	// teardown can close them: closing the listener alone leaves an already-connected
	// producer feeding a Stream that is no longer in the registry — an orphan whose
	// ring is unreachable and never freed.
	ingestMu    sync.Mutex
	ingestConns map[net.Conn]struct{}
	// ingestGen names the current listener. A connection is admitted only by
	// the generation that accepted it: Accept can hand one back just before
	// the listener is closed, and without this it was added to the map after
	// closeIngestConns had emptied it — a producer feeding a stream nothing
	// could reach any more.
	ingestGen int

	// sourcePath is the route the puller last settled on (puller.Path*), written
	// from the pull goroutine and read by the snapshot, so it is atomic.
	sourcePath atomic.Value

	lastData atomic.Int64 // UnixNano of the last non-empty Publish (0 = never); off-air signal
	// publishedBytes counts everything fed into the fan-out, so the stream's
	// bitrate can be measured by differencing it rather than estimated by
	// ffprobing a segment. Atomic: it is written on the publish hot path.
	publishedBytes atomic.Int64
	lastAccess     atomic.Int64 // UnixNano of the last viewer touch (TS attach or HLS request)

	// rateMu guards the publish-rate samples below. rateOld is the oldest
	// reading still inside the measurement horizon and rateNew the most recent
	// roll point; publishRate differences publishedBytes against rateOld, so the
	// horizon is always rateSampleEvery..2*rateSampleEvery of real seconds and
	// never collapses to nothing just after a roll. See publishRate.
	rateMu  sync.Mutex
	rateOld rateSample
	rateNew rateSample

	connMu sync.Mutex           // guards conns (map + each connStat's refs/since)
	conns  map[string]*connStat // active live-TS viewer uuids (from the ?c= param)

	encMu  sync.RWMutex // guards hlsKey/hlsIV
	hlsKey []byte       // AES-128 key for encrypted HLS segments (nil = plain)
	hlsIV  []byte       // AES-128-CBC IV

	segMu    sync.Mutex        // guards segCache/segOrder
	segCache map[int]*segEntry // seq → the bytes served for it (post-encryption)
	segOrder []int             // seqs in insertion order, for eviction
}

// segEntry is one cached HLS segment. ready is closed once data is final, so the
// first requester assembles-and-encrypts while every other viewer asking for the
// same seq waits for that one result instead of repeating the work — the join of
// a channel's whole HLS audience onto a fresh segment is exactly simultaneous, so
// without this single-flight the cache would still let the herd through.
type segEntry struct {
	ready chan struct{}
	data  []byte
}

// setEnc configures per-segment HLS encryption from hex key/iv (16 bytes each);
// empty/invalid clears it (plain HLS). TS fan-out is always plain.
func (s *Stream) setEnc(keyHex, ivHex string) {
	var k, iv []byte
	if keyHex != "" && ivHex != "" {
		if kk, e1 := hex.DecodeString(keyHex); e1 == nil && len(kk) == 16 {
			if vv, e2 := hex.DecodeString(ivHex); e2 == nil && len(vv) == 16 {
				k, iv = kk, vv
			}
		}
	}
	s.encMu.Lock()
	changed := !bytes.Equal(s.hlsKey, k) || !bytes.Equal(s.hlsIV, iv)
	s.hlsKey, s.hlsIV = k, iv
	s.encMu.Unlock()
	// Cached segments carry the OLD key's ciphertext — but only a change of key
	// makes them stale. The panel re-registers a stream on every request it
	// serves, HLS playlist polls included, and dropping the cache each time left
	// the single-flight cache empty: every segment re-assembled and re-encrypted
	// per viewer.
	if changed {
		s.dropSegCache()
	}
}

// encryptSegment returns the segment encrypted for HLS when a key is set, else
// the plain bytes unchanged.
func (s *Stream) encryptSegment(data []byte) []byte {
	s.encMu.RLock()
	k, iv := s.hlsKey, s.hlsIV
	s.encMu.RUnlock()
	if len(k) == 0 {
		return data
	}
	if enc := hlscrypt.EncryptCBC(data, k, iv); enc != nil {
		return enc
	}
	return data
}

// hlsSegment returns the bytes to serve for HLS segment seq — assembled from the
// ring and, when the stream has a key, AES-encrypted — reusing a recent result
// when one is cached. Every viewer of a channel fetches byte-identical segments,
// so doing this per request meant each one paid a full copy of the segment out of
// the ring plus a full AES pass over it; at a 2 MB segment that is several ms of
// CPU and ~7 MB of garbage per viewer per segment, scaling linearly with the
// audience. Returns nil when seq is unknown or has aged out of the ring.
//
// A miss is NOT cached: seq may simply not have closed yet, and a nil pinned in
// the map would then hide the segment once it does.
func (s *Stream) hlsSegment(seq int) []byte {
	s.segMu.Lock()
	if e := s.segCache[seq]; e != nil {
		s.segMu.Unlock()
		<-e.ready
		return e.data
	}
	e := &segEntry{ready: make(chan struct{})}
	if s.segCache == nil {
		s.segCache = make(map[int]*segEntry)
	}
	s.segCache[seq] = e
	s.segOrder = append(s.segOrder, seq)
	for len(s.segOrder) > defaults.HLSSegCacheEntries {
		delete(s.segCache, s.segOrder[0])
		s.segOrder = append(s.segOrder[:0], s.segOrder[1:]...)
	}
	s.segMu.Unlock()

	if raw := s.Hub.HLSSegment(seq); raw != nil {
		e.data = s.encryptSegment(raw)
	}
	close(e.ready)

	if e.data == nil {
		s.segMu.Lock()
		if s.segCache[seq] == e {
			delete(s.segCache, seq)
			for i, q := range s.segOrder {
				if q == seq {
					s.segOrder = append(s.segOrder[:i], s.segOrder[i+1:]...)
					break
				}
			}
		}
		s.segMu.Unlock()
	}
	return e.data
}

// dropSegCache releases the cached segments. Called when the key changes (the
// ciphertext is stale) and when the stream is gated idle — a channel nobody
// watches should not hold segment copies on top of its ring.
func (s *Stream) dropSegCache() {
	s.segMu.Lock()
	s.segCache, s.segOrder = nil, nil
	s.segMu.Unlock()
}

// connStat tracks one live-TS viewer uuid: an active-connection refcount, the
// attach time, and the bytes delivered so far. refs/since are guarded by the
// stream's connMu; bytes is atomic so serveLive can account each write on the
// hot path without taking the lock. Used for both disconnect reconciliation
// (refs) and per-viewer transfer telemetry (bytes/since → KB/s, P4).
//
// kill is closed (once) when the panel drops the uuid — a connection-limit
// eviction or an admin kick — and every serveLive carrying the uuid returns.
type connStat struct {
	refs     int
	since    time.Time
	bytes    atomic.Int64
	kill     chan struct{}
	killOnce sync.Once
}

// addConn records an active live-TS viewer by its connection uuid (passed by
// live.php via the X-Accel URL) and returns its connStat so the caller can
// account delivered bytes. PHP marks these lines_live rows pid=0 and the
// fanout_sync daemon reconciles them against this set — closing rows whose uuid
// is no longer connected here, since PHP can't see the disconnect under X-Accel.
func (s *Stream) addConn(uuid string) *connStat {
	s.connMu.Lock()
	defer s.connMu.Unlock()
	if s.conns == nil {
		s.conns = make(map[string]*connStat)
	}
	cs := s.conns[uuid]
	if cs == nil {
		cs = &connStat{since: time.Now(), kill: make(chan struct{})}
		s.conns[uuid] = cs
	}
	cs.refs++
	return cs
}

// dropConn ends every live-TS connection carrying uuid on this stream by closing
// its kill channel; each serveLive returns and its deferred removeConn takes the
// uuid out of the set. Reports whether the uuid was connected here.
func (s *Stream) dropConn(uuid string) bool {
	s.connMu.Lock()
	cs := s.conns[uuid]
	s.connMu.Unlock()
	if cs == nil {
		return false
	}
	cs.killOnce.Do(func() { close(cs.kill) })
	return true
}

func (s *Stream) removeConn(uuid string) {
	gone := false
	s.connMu.Lock()
	if s.conns != nil {
		if cs := s.conns[uuid]; cs != nil {
			cs.refs--
			if cs.refs <= 0 {
				delete(s.conns, uuid)
				gone = true
			}
		}
	}
	s.connMu.Unlock()
	// The viewer's last connection left: the agent ends it (GET /events).
	if gone && s.mgr != nil && s.mgr.events != nil {
		s.mgr.events.connClosed(s.id, uuid)
	}
}

func (s *Stream) connUUIDs() []string {
	s.connMu.Lock()
	out := make([]string, 0, len(s.conns))
	for u := range s.conns {
		out = append(out, u)
	}
	s.connMu.Unlock()
	return out
}

// connDetail is one live-TS viewer as GET /connections?detail=1 reports it.
type connDetail struct {
	UUID     string `json:"uuid"`
	StreamID string `json:"stream_id"`
	SinceMs  int64  `json:"since_ms"`
	Refs     int    `json:"refs"`
}

func (s *Stream) connDetails() []connDetail {
	s.connMu.Lock()
	defer s.connMu.Unlock()
	out := make([]connDetail, 0, len(s.conns))
	for u, cs := range s.conns {
		out = append(out, connDetail{UUID: u, StreamID: s.id, SinceMs: cs.since.UnixMilli(), Refs: cs.refs})
	}
	return out
}

// connRates returns, per active viewer uuid, the average delivery rate in KB/s
// since the connection attached (bytes / elapsed / 1024). This is the daemon-side
// replacement for the legacy chase-read loop's DIVERGENCE_TMP_PATH speed file:
// fanout_sync compares it to the stream's expected bitrate and records the
// divergence for daemon-served viewers, whose rate PHP can no longer measure
// itself (it left the byte path at X-Accel hand-off).
func (s *Stream) connRates() map[string]int {
	s.connMu.Lock()
	defer s.connMu.Unlock()
	now := time.Now()
	out := make(map[string]int, len(s.conns))
	for u, cs := range s.conns {
		elapsed := now.Sub(cs.since).Seconds()
		if elapsed <= 0 {
			continue
		}
		out[u] = int(float64(cs.bytes.Load()) / elapsed / 1024.0)
	}
	return out
}

var listenIngest = net.Listen
var mkdirIngest = os.MkdirAll
var removeIngest = os.Remove
var chmodIngest = os.Chmod
var statIngest = os.Stat

// startIngestLocked puts the stream in push-fed mode: it listens on sockPath and
// feeds each producer connection's mpegts bytes into the Stream. The producer
// (the stream's ffmpeg `-f tee … unix:<sockPath>` output) connects; the daemon
// accepts and reads. Idempotent. Caller holds s.mu.
func (s *Stream) startIngestLocked(sockPath string, chunk int) error {
	if s.removed {
		return errStreamRemoved // nothing could reach what this listener would feed
	}
	if s.ingestLn != nil {
		return nil // already listening
	}
	if dir := filepath.Dir(sockPath); dir != "" {
		if err := mkdirIngest(dir, 0o755); err != nil {
			return fmt.Errorf("ingest stream=%s create directory %s: %w", s.id, dir, err)
		}
	}
	if err := removeIngest(sockPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("ingest stream=%s remove stale socket %s: %w", s.id, sockPath, err)
	}
	ln, err := listenIngest("unix", sockPath)
	if err != nil {
		return fmt.Errorf("ingest stream=%s listen %s: %w", s.id, sockPath, err)
	}
	if err := chmodIngest(sockPath, 0o660); err != nil {
		return errors.Join(fmt.Errorf("ingest stream=%s chmod %s: %w", s.id, sockPath, err), ln.Close())
	}
	info, err := statIngest(sockPath)
	if err != nil {
		return errors.Join(fmt.Errorf("ingest stream=%s stat %s: %w", s.id, sockPath, err), ln.Close())
	}
	// Close() unlinks the socket path by name, which is not the same thing as
	// unlinking the socket this listener made: a registration racing a teardown
	// re-binds <id>.sock on a fresh Stream, and the doomed listener's Close then
	// took the live one's file away. stopIngestLocked does the unlink instead,
	// and only for a file it can still identify as its own.
	if ul, ok := ln.(*net.UnixListener); ok {
		ul.SetUnlinkOnClose(false)
	}
	if chunk > 0 {
		s.chunk = chunk
	}
	s.ingestLn = ln
	s.ingestSock = sockPath
	s.ingestStat = info // whose socket file this is; see stopIngestLocked
	ch := s.chunk
	s.ingestMu.Lock()
	s.ingestGen++
	gen := s.ingestGen
	s.ingestMu.Unlock()
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				if !errors.Is(err, net.ErrClosed) {
					dlog.Errorf("ingest", "id=%s accept socket=%s: %v", s.id, sockPath, err)
				}
				return // listener closed (stopIngestLocked)
			}
			if !s.addIngestConn(conn, gen) {
				dlog.Close("ingest", s.id, conn) // accepted just as the listener was stopped
				continue
			}
			dlog.Logf("ingest", "id=%s producer connected on %s", s.id, sockPath)
			go func(c net.Conn) {
				defer s.removeIngestConn(c)
				defer dlog.Close("ingest", s.id, c)
				err := ingest.Copy(c, ch, s.Publish)
				if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
					dlog.Errorf("ingest", "id=%s read producer socket=%s: %v", s.id, sockPath, err)
				}
				dlog.Logf("ingest", "id=%s producer disconnected: %v", s.id, err)
			}(conn)
		}
	}()
	return nil
}

// addIngestConn admits a producer accepted by listener generation gen, and
// reports false — the caller closes it — when that listener has since stopped.
func (s *Stream) addIngestConn(c net.Conn, gen int) bool {
	s.ingestMu.Lock()
	defer s.ingestMu.Unlock()
	if gen != s.ingestGen {
		return false
	}
	if s.ingestConns == nil {
		s.ingestConns = make(map[net.Conn]struct{})
	}
	s.ingestConns[c] = struct{}{}
	return true
}

func (s *Stream) removeIngestConn(c net.Conn) {
	s.ingestMu.Lock()
	delete(s.ingestConns, c)
	s.ingestMu.Unlock()
}

// closeIngestConns hangs up on every connected producer. Takes only ingestMu, so
// it is safe to call with s.mu held (the accept path never takes s.mu).
func (s *Stream) closeIngestConns() int {
	s.ingestMu.Lock()
	s.ingestGen++ // whatever the old listener is still handing back is refused
	n := len(s.ingestConns)
	for c := range s.ingestConns {
		dlog.Close("ingest", s.id, c)
	}
	s.ingestConns = nil
	s.ingestMu.Unlock()
	return n
}

// stopIngestLocked closes the ingest listener, hangs up on every connected
// producer and removes the socket. Closing the listener alone was not enough: a
// producer already connected (the stream's ffmpeg tee, which the panel may stop a
// moment later, or never) went on feeding a Stream that Unregister had just taken
// out of the registry — an orphan holding a full ring that nothing could reach or
// free. Caller holds s.mu.
func (s *Stream) stopIngestLocked() {
	if s.ingestLn != nil {
		dlog.Close("ingest", s.id, s.ingestLn)
		s.ingestLn = nil
	}
	if n := s.closeIngestConns(); n > 0 {
		dlog.Logf("ingest", "id=%s closed %d in-flight producer connection(s)", s.id, n)
	}
	if s.ingestSock != "" {
		if s.ownsIngestSock() {
			dlog.Remove("ingest", s.ingestSock)
		} else {
			dlog.Logf("ingest", "id=%s leaving %s alone: it belongs to a newer listener", s.id, s.ingestSock)
		}
		s.ingestSock, s.ingestStat = "", nil
	}
}

// ownsIngestSock reports whether the file at s.ingestSock is still the one this
// stream's listener created. Unregister removes the stream from the registry
// before tearing it down, so a PUT /ingest for the same id can land in that gap,
// get a fresh Stream and re-bind <id>.sock; unlinking it blindly took the LIVE
// stream's socket away, and since that stream stays in the registry with
// ingestLn set, every later registration short-circuits on "already listening"
// and hands the panel a path no producer can reach. Caller holds s.mu.
//
// A path we never managed to stat is removed as before: a socket left behind
// would block the next listener, and that is the failure this trades against.
func (s *Stream) ownsIngestSock() bool {
	if s.ingestStat == nil {
		return true
	}
	fi, err := os.Stat(s.ingestSock)
	return err == nil && os.SameFile(fi, s.ingestStat)
}

// Publish feeds one packet-aligned chunk into the fan-out (which also folds it
// into the single TS cache HLS is cut from) and records data liveness (for
// off-air detection via status()).
func (s *Stream) Publish(chunk []byte) {
	if len(chunk) > 0 {
		now := time.Now()
		s.lastData.Store(now.UnixNano())
		total := s.publishedBytes.Add(int64(len(chunk)))
		s.noteRate(total-int64(len(chunk)), now)
	}
	s.Hub.Publish(chunk)
}

// rateSample is one reading of publishedBytes and the wall time it was taken at.
type rateSample struct {
	bytes int64
	at    time.Time
}

// rateSampleEvery is how often the publish-rate horizon is rolled forward, so a
// rate is always measured over the last rateSampleEvery..2*rateSampleEvery.
//
// It is long on purpose. A source does not arrive evenly: an upstream HLS
// playlist hands the puller a whole 6 s segment in one burst and then nothing,
// and a window short enough to land inside one burst reads several times the
// channel's real rate — which is the dangerous direction, because runBytes turns
// a rate into how much a viewer must drain inside one write deadline. Averaged
// over half a minute any delivery pattern flattens out. A var so a test can
// shorten it.
var rateSampleEvery = 15 * time.Second

// noteRate folds one published chunk into the stream's rate measurement. base is
// publishedBytes as it stood BEFORE the chunk, so the first sample counts the
// first chunk rather than skipping it. Called from Publish, i.e. once per source
// read (tens of times a second at most), and the lock is otherwise untaken.
func (s *Stream) noteRate(base int64, now time.Time) {
	s.rateMu.Lock()
	defer s.rateMu.Unlock()
	switch {
	case s.rateNew.at.IsZero():
		s.rateOld = rateSample{bytes: base, at: now}
		s.rateNew = s.rateOld
	case now.Sub(s.rateNew.at) >= rateSampleEvery:
		s.rateOld, s.rateNew = s.rateNew, rateSample{bytes: base, at: now}
	}
}

// publishRate reports how fast the source is feeding this stream, in bytes per
// second, and whether there is a measurement at all. It differences
// publishedBytes against the oldest sample still in the horizon, so it needs
// neither a PCR nor a keyframe — which is the whole point: a source that never
// signals a random-access point gives the ring no clock of its own (tsjoin cuts
// it only on the max_gop_bytes backstop, leaving a single block, and a single
// block spans nothing), and that is precisely the low-bitrate class whose
// viewers a bitrate-blind run size drops. See runBytes.
//
// ok is false only while nothing has been published yet, or while the sample is
// too young to divide by. A stream that IS publishing nothing measures 0, which
// is a real answer and a different one.
func (s *Stream) publishRate(now time.Time) (int64, bool) {
	total := s.publishedBytes.Load()
	s.rateMu.Lock()
	old := s.rateOld
	s.rateMu.Unlock()
	if old.at.IsZero() {
		return 0, false
	}
	elapsed := now.Sub(old.at)
	if elapsed < rateSampleMin {
		return 0, false
	}
	if total <= old.bytes {
		return 0, true // publishing nothing: a run of one packet is the right answer
	}
	return int64(float64(total-old.bytes) / elapsed.Seconds()), true
}

// rateSampleMin is the shortest span publishRate will divide by; below it one
// source read dominates the answer. meta.go's minBitrateWindow makes the same
// call for the bitrate the panel is shown.
const rateSampleMin = minBitrateWindow

// setConfig registers/updates the pull config; if viewers are already waiting,
// or a puller is already running on a source that just changed, it (re)starts the
// puller. It reports false — applying nothing — when the stream has already left
// the registry, so the caller can retry on a fresh one.
func (s *Stream) setConfig(src puller.Source, chunk int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.removed {
		return false
	}
	first := s.cfg == nil
	changed := s.cfg != nil && !sameSource(*s.cfg, src)
	c := src
	s.cfg = &c
	if chunk > 0 {
		s.chunk = chunk
	}
	// Log the source only when it is actually new or edited, and never with the
	// account in it. The panel re-registers a stream on EVERY viewer request (HLS
	// playlist polls included), so this line used to write the provider's user and
	// password — as userinfo or as the /live/<user>/<pass>/ path an XC panel hands
	// out — plus the proxy's, into the journal hundreds of times a minute, in logs
	// support reads and ships off the box. redact keeps the host, the stream id
	// and the query shape, which is all the line was ever read for.
	if first || changed {
		dlog.Logf("ctl", "id=%s registered pull config: urls=%v proxy=%q (refs=%d)", s.id, redact.URLs(src.URLs), redact.URL(src.Proxy), s.refs)
	}
	// A running puller holds the Source it started with, so an edit made in the
	// panel (a new URL, a changed user agent) only reaches it through a restart —
	// and whether the audience happens to be holding a ref is beside the point.
	// HLS holds none (a playlist or segment request only stamps lastAccess), so a
	// channel watched over HLS alone runs with refs==0, and a TS channel runs
	// with refs==0 for the whole grace window after its last viewer leaves. An
	// edit landing in either of those used to be lost for good: startLocked is a
	// no-op while running, so no later touch/attach picked it up, and the HLS
	// polls kept lastAccess fresh so the reaper never idle-stopped the stream
	// that would have. Restart whenever the source really changed under a running
	// puller; the panel re-registers on every request, so an identical config
	// must not.
	switch {
	case changed && s.running:
		dlog.Logf("ctl", "id=%s source changed while running: restarting the puller", s.id)
		s.stopLocked()
		s.startLocked()
	case s.refs > 0:
		s.startLocked() // viewers are already waiting on a stream that was not pulling
	}
	return true
}

// sameSource reports whether two registrations describe the same pull — every
// field that shapes what is fetched and how.
func sameSource(a, b puller.Source) bool {
	return slices.Equal(a.URLs, b.URLs) && a.UserAgent == b.UserAgent && a.Proxy == b.Proxy &&
		a.Cookie == b.Cookie && a.FfmpegBin == b.FfmpegBin && a.Insecure == b.Insecure &&
		a.Guarded == b.Guarded && a.BlockPrivate == b.BlockPrivate &&
		slices.Equal(a.Headers, b.Headers) && a.Backend == b.Backend
}

func (s *Stream) startLocked() {
	if s.removed || s.running || s.cfg == nil {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	s.cancel = cancel
	s.running = true
	s.pullGen++
	gen := s.pullGen
	cfg, chunk := *s.cfg, s.chunk
	cfg.Label = s.id

	// Resolve the node-wide knobs HERE, at the moment the pull starts, rather
	// than carrying whatever they were when the panel registered this stream.
	//
	// They used to be stamped into s.cfg by Register, which meant a config
	// reload reached m.sourceBackend and stopped: every already-registered
	// stream went on using the value it was registered with, across idle-stops
	// and restarts, until the panel happened to re-register it. An operator who
	// switched the node to native watched nothing change and had no way to see
	// why. The documented contract was always this one — "applied live, takes
	// effect on the next pull" — so make the code mean it.
	//
	// A per-stream backend pinned by the panel is still a pin: an empty
	// cfg.Backend is what "inherit the node" looks like, and only that inherits.
	if s.mgr != nil {
		if s.pinnedBackend == "" {
			cfg.Backend = s.mgr.backend()
		}
		cfg.Insecure = s.mgr.sourceInsecure.Load()
		cfg.Guarded = true
		cfg.BlockPrivate = false
	}
	s.lastBackend = cfg.Backend
	// Record the route each attempt actually takes, so the snapshot can report
	// what a stream IS doing rather than only what it was told to do. "native is
	// configured but every stream is on ffmpeg" is otherwise invisible.
	cfg.OnPath = s.setSourcePath
	dlog.Logf("stream", "id=%s puller starting (refs=%d)", s.id, s.refs)
	go func() {
		defer s.finishPuller(gen)
		puller.Run(ctx, cfg, chunk, s.Publish)
	}()
}

func (s *Stream) finishPuller(gen uint64) {
	if v := recover(); v != nil {
		dlog.Logf("stream", "id=%s puller recovered from panic: %s", s.id, redact.URL(fmt.Sprint(v)))
	}
	s.mu.Lock()
	if s.pullGen == gen {
		s.running = false
		s.cancel = nil
	}
	s.mu.Unlock()
}

// resolvedBackend reports the backend the puller was handed on the last start,
// which is not necessarily the one this stream was registered with. Caller
// holds s.mu.
func (s *Stream) resolvedBackend() string { return s.lastBackend }

// orDash renders an unset value as "-" so a snapshot column never collapses and
// leaves the fields after it misaligned.
func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

// setSourcePath records the route the puller settled on for this stream. Called
// from the pull goroutine on every connect, so it takes no lock of its own.
func (s *Stream) setSourcePath(p string) { s.sourcePath.Store(p) }

// sourcePathOf reports the last route the puller took, or "" if it has not
// connected yet.
func (s *Stream) sourcePathOf() string {
	if v, ok := s.sourcePath.Load().(string); ok {
		return v
	}
	return ""
}

// mode describes how this stream is fed, for the debug snapshot. The three are
// genuinely different lifecycles, and telling them apart is the first step in
// almost every question about a stream — not least because the source backend
// applies to exactly one of them. Caller holds s.mu.
func (s *Stream) modeLocked() string {
	switch {
	case s.ingestLn != nil:
		return "ingest" // push-fed by a producer; no puller, no source backend
	case s.cfg != nil:
		return "pull"
	}
	return "idle"
}

func (s *Stream) stopLocked() {
	if s.running && s.cancel != nil {
		dlog.Logf("stream", "id=%s puller stopping", s.id)
		s.cancel()
	}
	s.running = false
}

// attach registers a new live TS viewer and starts the puller on the first
// viewer of a control-managed stream.
func (s *Stream) attach() {
	s.lastAccess.Store(time.Now().UnixNano())
	s.mu.Lock()
	s.refs++
	s.ensureBufferedLocked()
	s.startLocked()
	s.mu.Unlock()
}

// detach drops a live TS viewer. The reaper stops the puller once refs reach 0
// and no HLS access has touched the stream for the grace window.
//
// It marks lastAccess: attach() stamps it on arrival and nothing moves it during
// the session, so without this the mark is as old as the session was long — and
// the moment the last viewer left, `now - lastAccess` already exceeded both
// grace_sec and idle_buffer_grace_sec. The puller was killed and the ring
// collapsed on the very next reaper tick, for every session longer than the grace
// itself, i.e. all of them: a channel change tore down the source ffmpeg and cold-
// started it seconds later, and the gate fired (and forced a heap release) on
// nearly every sweep. The grace windows only mean anything if the clock starts
// when the audience actually leaves.
func (s *Stream) detach() {
	s.lastAccess.Store(time.Now().UnixNano())
	s.mu.Lock()
	s.refs--
	s.mu.Unlock()
}

// touch marks recent interest (an HLS playlist/segment request) and starts the
// puller if a control-managed stream isn't running yet. HLS is poll-based, so it
// holds no ref — the reaper keeps the puller alive via lastAccess instead, so an
// HLS-only audience no longer lets the puller idle-stop under them.
func (s *Stream) touch() {
	s.lastAccess.Store(time.Now().UnixNano())
	s.mu.Lock()
	s.ensureBufferedLocked()
	s.startLocked()
	s.mu.Unlock()
}

// ensureBufferedLocked pumps the ring back to the full prebuffer + HLS view if
// the stream was gated down to the idle floor. Called when a viewer returns (TS
// attach or HLS touch) so the audience gets the configured buffer depth again —
// the ring then refills over the next prebuffer window. Caller holds s.mu.
func (s *Stream) ensureBufferedLocked() {
	if s.buffered || s.mgr == nil {
		return
	}
	s.buffered = true
	s.mgr.applyBufferLocked(s)
	dlog.Logf("buffer", "id=%s ring restored to full (viewer returned)", s.id)
}

// idleStopLocked stops the puller when it is control-managed, has no live
// viewers, and hasn't been accessed within the grace window, and releases the
// ring it leaves behind. Reports whether it did, so the reaper can tell the
// memory scavenger there is known-real garbage to hand back. Caller holds s.mu.
func (s *Stream) idleStopLocked(now time.Time) bool {
	if !s.running || s.cfg == nil || s.refs > 0 {
		return false
	}
	if idle := now.Sub(time.Unix(0, s.lastAccess.Load())); idle >= s.grace {
		dlog.Logf("reaper", "id=%s idle-stop (no viewers, idle %s ≥ grace %s)", s.id, idle.Round(time.Second), s.grace)
		s.stopLocked()
		// The puller is gone, so nothing will prune this ring again: whatever it
		// holds is frozen at the moment the source stopped and stays resident for
		// as long as the channel is registered. That was the daemon's biggest idle
		// memory term — ~idle_buffer_ratio × prebuffer_max_sec of video per idle
		// channel, forever. Release it; a viewer returning restarts the puller and
		// the ring refills, exactly as it does for a channel that was never started.
		//
		// The trade is that HLS 404s for the first couple of segments after an
		// idle-stop instead of offering a playlist of minutes-old segments — which
		// is the cold-start behaviour anyway, and better than handing a player
		// stale video it will then have to resync out of.
		if s.Hub != nil { // a bare Stream (tests) has no hub to flush
			s.Hub.Flush()
		}
		s.dropSegCache()
		return true
	}
	return false
}

// gateIdleBufferLocked collapses an unwatched stream's ring to the idle floor
// (dropping the HLS view) so idle channels cost near-nothing in RAM. A stream is
// unwatched when it has no live TS viewers and nothing has touched it (TS attach
// or HLS request) within the idle-buffer grace window. Restored the instant a
// viewer returns (ensureBufferedLocked). Returns true when it actually gated this
// call, so the reaper can force the freed heap back to the OS. No-op (false) when
// the gate is disabled (grace <= 0) or the stream is already gated. Caller holds
// s.mu.
func (s *Stream) gateIdleBufferLocked(now time.Time) bool {
	if s.mgr == nil || !s.buffered || s.refs > 0 {
		return false
	}
	graceNS := s.mgr.idleBufferGraceNS.Load()
	if graceNS <= 0 {
		return false
	}
	if now.UnixNano()-s.lastAccess.Load() < graceNS {
		return false
	}
	s.buffered = false
	s.mgr.applyBufferLocked(s)
	s.dropSegCache()
	dlog.Logf("buffer", "id=%s ring gated to idle fraction (%.2f, no viewers)", s.id, s.mgr.idleRatio())
	return true
}

// streamStatus is the control-API GET payload: enough for the PHP auth endpoint
// to decide off-air (a running stream with stale/no data) and for ops.
type streamStatus struct {
	Running     bool  `json:"running"`
	Refs        int   `json:"refs"`
	HasData     bool  `json:"has_data"`
	SinceDataMs int64 `json:"since_data_ms"` // ms since last non-empty publish; -1 if never
}

func (s *Stream) status() streamStatus {
	s.mu.Lock()
	running, refs := s.running, s.refs
	s.mu.Unlock()
	ld := s.lastData.Load()
	st := streamStatus{Running: running, Refs: refs, HasData: s.onAir(), SinceDataMs: -1}
	if ld != 0 {
		st.SinceDataMs = time.Since(time.Unix(0, ld)).Milliseconds()
	}
	return st
}

// onAir reports whether the stream has published recently enough to count as
// on air: within the viewer idle timeout — the same silence that would drop a
// viewer — or DataFreshFallback when that timeout is off.
//
// has_data used to mean "has EVER had data". The panel reads nothing else (its
// probe and isStreamFed both check has_data alone), and the Stream outlives its
// producers, so a channel whose source died an hour ago still answered "on
// air": the viewer was handed a dead stream and dropped for silence 30 s later,
// instead of getting the not-on-air page.
func (s *Stream) onAir() bool {
	ld := s.lastData.Load()
	if ld == 0 {
		return false
	}
	window := defaults.DataFreshFallback
	if s.mgr != nil {
		if v := time.Duration(s.mgr.viewerIdleNS.Load()); v > 0 {
			window = v
		}
	}
	return time.Since(time.Unix(0, ld)) < window
}

// Manager holds the live streams keyed by id.
type Manager struct {
	mu      sync.Mutex
	streams map[string]*Stream
	maxGOP  int
	// maxPrebufMS/writeTimeout/hlsTargetMS/hlsWindow/idleBuffer* are read off m.mu
	// on hot paths (the client handler, the reaper's buffer gate, the attach/touch
	// buffer restore), so they are atomic — ApplyConfig retunes them live without a
	// lock. grace is off every hot path, so it stays a plain field guarded by
	// m.mu: it is read under m.mu at stream creation and on each reaper tick
	// (reapInterval, so a retuned grace_sec changes the sweep cadence), and
	// written under m.mu by ApplyConfig — which then carries the new value to
	// each live Stream.grace under that stream's own st.mu. Creation is no
	// longer the only place it is touched; the locking is what makes that safe.
	maxPrebufMS     atomic.Int64 // the buffer/ring size (ms of TS history) + ceiling for a per-viewer burst
	defaultPrebufMS atomic.Int64 // per-viewer join burst (ms) fallback ONLY when the panel passes no ?prebuffer=
	hlsTargetMS     atomic.Int64 // HLS target segment duration (ms); HLS is cut from the ring, not sized by it
	hlsWindow       atomic.Int64 // HLS segments listed in the playlist (display cap)
	grace           time.Duration
	writeTimeout    atomic.Int64 // per-write deadline for live-TS viewers (nanoseconds)

	// idleBufferGraceNS is the no-viewer window (ns) before an unwatched stream's
	// ring collapses, 0 = gate off; idleBufferRatioBits is the fraction of the
	// buffer kept while gated (math.Float64bits, read on the hot path).
	idleBufferGraceNS   atomic.Int64
	idleBufferRatioBits atomic.Uint64

	// viewerIdleNS drops a live-TS viewer that has received nothing for this long
	// (0 = never); read on the connect path. gatedSinceScavenge is set by the
	// reaper when it collapses a ring, so the memory scavenger knows there is real
	// garbage to hand back and can bypass its rate floor for it.
	viewerIdleNS       atomic.Int64
	gatedSinceScavenge atomic.Bool

	ingestDir string // base dir for per-stream push-fed ingest sockets

	// filesDir is where the panel writes file manifests (files.go); files holds
	// the viewers of each panel id served from disk, guarded by mu.
	filesDir  string
	fileRoots []string
	files     map[string]*Stream

	ffmpegBin      string            // ffmpeg path for the "send message" drawtext overlay
	fontPath       string            // font file for the overlay text
	sourceEncoders map[string]string // startup-owned paths for source fallback
	signals        *signalStore      // pending per-uuid "send message" overlays
	events         *eventLog         // monitor transitions for GET /events (events.go)

	// sup supervises per-stream encoder processes when the node has taken that
	// over from the panel watchdog (docs/adr/0002-monitor-in-daemon.md). nil
	// until EnableSupervision, and a nil one simply makes /monitor report that
	// this node does not do it — which is what keeps the cutover per-node.
	sup *supervisor.Supervisor
	// superviseOn is config.json's `supervise`: whether a NEW hand-over is
	// accepted. Streams already supervised stay supervised when it goes off —
	// the panel releases them as it stops or restarts each one — because
	// dropping them here would kill every encoder on the node at once.
	superviseOn atomic.Bool
	// vitals turns the hubs' cumulative health counters into the rates the
	// supervisor judges a running encoder by.
	vitals *vitalsSampler
	// meta caches the codec/resolution/bitrate the panel used to ffprobe for.
	meta *metaCache

	// defaultChunk is the source read size stamped onto a stream at creation
	// (read under m.mu). sourceInsecure is read off m.mu when registering a pull,
	// so it is atomic. Both are retunable live via ApplyConfig (new streams/pulls
	// pick up the change).
	defaultChunk   int
	sourceInsecure atomic.Bool  // default for puller.Source.Insecure on registered sources
	sourceBackend  atomic.Value // string: how a non-mp2t source becomes MPEG-TS
}

// SetSourceInsecure sets whether pull sources skip upstream TLS verification
// (applied to every control-registered source). See the -source-insecure flag.
func (m *Manager) SetSourceInsecure(v bool) { m.sourceInsecure.Store(v) }

// SetIngestDir sets the directory for per-stream ingest sockets (non-proxy tee).
func (m *Manager) SetIngestDir(dir string) { m.ingestDir = dir }

// SetOverlay configures the ffmpeg binary + font used to burn an admin
// "send message" text banner onto a signalled viewer's stream. Empty values
// disable the overlay (a queued signal is then dropped, never breaking playback).
func (m *Manager) SetOverlay(ffmpegBin, fontPath string) {
	m.ffmpegBin = ffmpegBin
	m.fontPath = fontPath
}

// SetWriteTimeout overrides the per-write deadline for live-TS viewers (0 keeps
// the default). A stalled write past this window drops the viewer.
func (m *Manager) SetWriteTimeout(d time.Duration) {
	if d > 0 {
		m.writeTimeout.Store(int64(d))
	}
}

// NewManager configures hub join size, the client-prebuffer ceiling (ms of live
// TS history retained per stream), HLS segment target/window, and the idle-stop
// grace period for control-managed streams.
func NewManager(maxGOP int, maxPrebufMS int64, hlsTarget float64, hlsWindow int, grace time.Duration) *Manager {
	m := &Manager{
		streams:        make(map[string]*Stream),
		maxGOP:         maxGOP,
		grace:          grace,
		defaultChunk:   defaultChunk,
		signals:        newSignalStore(),
		events:         newEventLog(),
		sourceEncoders: map[string]string{"": "ffmpeg", "ffmpeg": "ffmpeg"},
	}
	m.maxPrebufMS.Store(maxPrebufMS)
	m.defaultPrebufMS.Store(int64(defaults.CfgDefaultPrebufferSec) * 1000) // fallback only; panel is authoritative
	m.hlsTargetMS.Store(int64(hlsTarget * 1000))
	m.hlsWindow.Store(int64(hlsWindow))
	m.writeTimeout.Store(int64(defaultWriteTimeout))
	m.sourceInsecure.Store(defaults.CfgSourceInsecure)
	m.sourceBackend.Store(defaults.CfgSourceBackend)
	m.idleBufferGraceNS.Store(int64(time.Duration(defaults.CfgIdleBufferGraceSec) * time.Second))
	m.idleBufferRatioBits.Store(math.Float64bits(defaults.CfgIdleBufferRatio))
	m.viewerIdleNS.Store(int64(time.Duration(defaults.CfgViewerIdleTimeoutSec) * time.Second))
	return m
}

// idleRatio returns the configured fraction of the buffer kept while gated.
func (m *Manager) idleRatio() float64 { return math.Float64frombits(m.idleBufferRatioBits.Load()) }

// resolvePrebufMS decides a viewer's join-burst depth (ms). The panel is
// authoritative: `param` is the ?prebuffer= it passed (client or restreamer
// value) and is honored as-is when present, including an explicit "0". A blank
// param (the request carried none) falls back to the daemon default. Clamped to
// the ring (maxPrebufMS).
func (m *Manager) resolvePrebufMS(param string) int64 {
	prebufMS := m.defaultPrebufMS.Load()
	if param != "" {
		if sec, err := strconv.Atoi(param); err == nil && sec >= 0 {
			prebufMS = int64(sec) * 1000
		}
	}
	if mp := m.maxPrebufMS.Load(); prebufMS > mp {
		prebufMS = mp
	}
	return prebufMS
}

// ApplyConfig live-applies operator tuning (from the polled config file) to the
// running daemon. New streams pick up the new values at creation; every existing
// stream's prebuffer ring and HLS window are reconfigured in place, so lowering
// them frees memory within one poll, with no restart and no stream dropped. Safe
// to call from the config-poll goroutine while streams are serving.
//
// One caveat, with the ring as the live tail (ADR 0004): a viewer holds a cursor
// INTO the ring, and LOWERING prebuffer_max_sec prunes on the spot everything
// older than the new window. A viewer sitting deeper than that — one that joined
// with a large ?prebuffer and is still catching up, or a player that stopped
// reading ahead once its own buffer filled — has its block pruned and is dropped
// as behind on its next read, then reconnects into the new, shorter ring.
// Everything within the new window plays on untouched. Shrinking the ring is the
// one config change that costs those viewers a reconnect; raising it, and every
// other key, costs none.
func (m *Manager) ApplyConfig(v config.Values) {
	m.maxPrebufMS.Store(int64(v.PrebufferMaxSec) * 1000)
	m.defaultPrebufMS.Store(int64(v.DefaultPrebufferSec) * 1000)
	m.hlsTargetMS.Store(int64(v.HLSTargetSec * 1000))
	m.hlsWindow.Store(int64(v.HLSWindow))
	m.writeTimeout.Store(int64(time.Duration(v.WriteTimeoutSec) * time.Second))
	m.sourceInsecure.Store(v.SourceInsecure)
	m.sourceBackend.Store(v.SourceBackend)
	m.superviseOn.Store(v.Supervise)
	m.idleBufferGraceNS.Store(int64(time.Duration(v.IdleBufferGraceSec) * time.Second))
	m.idleBufferRatioBits.Store(math.Float64bits(v.IdleBufferRatio))
	m.viewerIdleNS.Store(int64(time.Duration(v.ViewerIdleTimeoutSec) * time.Second))

	// Update the new-stream defaults and snapshot the live set under m.mu, then
	// reconfigure each stream outside the lock (each takes its own hub/seg lock;
	// holding m.mu across all of them would block GetOrCreate needlessly).
	// maxGOP/defaultChunk apply to streams created after this point (existing
	// hubs keep the join cap they were built with); prebuffer/HLS retune live.
	grace := time.Duration(v.GraceSec) * time.Second
	m.mu.Lock()
	m.grace = grace
	m.maxGOP = v.MaxGOPBytes
	m.defaultChunk = v.ChunkBytes
	streams := make([]*Stream, 0, len(m.streams))
	for _, st := range m.streams {
		streams = append(streams, st)
	}
	m.mu.Unlock()

	// Reconfigure each stream to the depth its current audience warrants: a
	// fully-buffered (watched) stream to the new full prebuffer/HLS, a gated
	// (idle) one to the new idle floor — so a config change never un-gates an
	// unwatched stream. st.mu orders before the hub lock everywhere.
	// The idle-stop window travels with the stream (it is read by the reaper under
	// st.mu), and it was copied at creation and never updated: a node booted with
	// grace_sec=3600 to keep channels warm went on holding every already-registered
	// channel's puller for an hour after the operator lowered grace_sec, since the
	// panel keeps streams registered indefinitely. grace_sec is one of the keys
	// documented as applying live to existing streams, so carry it to them.
	for _, st := range streams {
		st.mu.Lock()
		st.grace = grace
		m.applyBufferLocked(st)
		st.mu.Unlock()
	}
}

// applyBufferLocked (re)tunes st.Hub from the live config and its gate state. The
// buffer (ring) + HLS view are the same for watched and idle; the gate only flips
// the ring to the idle fraction. HLS keeps being cut from the ring either way, so
// an idle stream still serves a (shorter) playlist. Caller holds st.mu.
func (m *Manager) applyBufferLocked(st *Stream) {
	st.Hub.Configure(m.maxPrebufMS.Load(), m.hlsTargetMS.Load(), int(m.hlsWindow.Load()))
	st.Hub.SetIdleRatio(m.idleRatio())
	st.Hub.SetGated(!st.buffered)
}

// reapMinInterval / reapMaxInterval bound the sweep cadence. The floor keeps a
// tiny grace_sec from spinning the sweep; the ceiling keeps a large one (up to
// an hour is allowed) from parking it for half of that, which is both how the
// idle-buffer gate ran half an hour late on a warm node and why a live grace_sec
// change went unseen for as long.
const (
	reapMinInterval = time.Second
	reapMaxInterval = 5 * time.Second
)

// reapInterval is how often the sweep runs: half the SHORTER of the two windows
// it enforces — the idle-stop grace and the idle-buffer gate — bounded to
// [reapMinInterval, reapMaxInterval] and re-read on every tick, so an operator
// lowering grace_sec in the panel gets the new cadence with the next sweep. It
// used to be m.grace/2, computed once when the reaper started: a node booted
// with grace_sec=3600 swept every 30 minutes, so unwatched rings held their
// memory for that long past the 30 s idle-buffer grace, and lowering grace_sec
// later changed nothing until a restart.
func (m *Manager) reapInterval() time.Duration {
	m.mu.Lock()
	iv := m.grace
	m.mu.Unlock()
	if g := time.Duration(m.idleBufferGraceNS.Load()); g > 0 && g < iv {
		iv = g
	}
	iv /= 2
	if iv < reapMinInterval {
		return reapMinInterval
	}
	if iv > reapMaxInterval {
		return reapMaxInterval
	}
	return iv
}

// StartReaper runs the idle-stop sweep until ctx is cancelled: control-managed
// streams with no live viewers and no HLS access within the grace window get
// their puller stopped. This is the single idle-stop path for both TS and HLS
// audiences. Call once from main; tests that don't need reaping omit it.
func (m *Manager) StartReaper(ctx context.Context) {
	go func() {
		t := time.NewTimer(m.reapInterval())
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-t.C:
				m.mu.Lock()
				streams := make([]*Stream, 0, len(m.streams))
				for _, st := range m.streams {
					streams = append(streams, st)
				}
				m.mu.Unlock()
				freed := false
				for _, st := range streams {
					st.mu.Lock()
					// Either can release a sizeable ring: an idle-stop drops the whole
					// thing, a gate collapses it to the idle floor.
					if st.idleStopLocked(now) {
						freed = true
					}
					if st.gateIdleBufferLocked(now) {
						freed = true
					}
					st.mu.Unlock()
				}
				// At least one ring was released: the dropped GOP bytes are now GC
				// garbage, but Go hands freed pages back to the OS only lazily, so
				// RSS would sit flat for minutes. Hand that fact to the memory
				// scavenger rather than forcing a full stop-the-world GC here: this
				// sweep runs every few seconds (see reapInterval), and calling
				// FreeOSMemory from it put the daemon in near-continuous full
				// collections, re-faulting the pages it had just returned. The
				// scavenger owns the release, and this flag lets it skip its rate
				// floor because the garbage is known-real.
				if freed {
					m.gatedSinceScavenge.Store(true)
				}
				t.Reset(m.reapInterval()) // re-read: grace_sec is retunable live
			}
		}
	}()
}

// StartMemoryScavenger periodically returns idle heap to the OS. The Go runtime
// frees dropped GOP/snapshot memory to its own heap promptly but hands the pages
// back to the OS only lazily (the background scavenger paces itself over minutes
// to hours), so after a viewer burst subsides the process RSS sits at its
// high-water mark indefinitely. This sweep checks how much freed-but-unreturned
// heap the runtime is holding and, when it exceeds threshold, forces the release
// so idle RSS tracks the working set instead. Call once from main.
//
// Two things keep the cure from being worse than the disease:
//
//   - The check reads runtime/metrics, which does NOT stop the world.
//     runtime.ReadMemStats does, and it ran on every sweep — a global pause every
//     20 s, charged to every stream, to answer a question about none of them.
//   - A forced release is a full GC plus a page-return sweep. On a busy daemon the
//     idle-heap threshold is met almost continuously, so releases are floored at
//     minGap apart; otherwise the process lives in back-to-back collections and
//     thrashes the pages it just gave back. A ring collapse (the reaper's idle
//     gate) is known-real garbage and skips the floor.
func (m *Manager) StartMemoryScavenger(ctx context.Context, interval time.Duration, threshold uint64) {
	m.startMemoryScavenger(ctx, interval, threshold, defaults.MemScavengeMinGap)
}

func (m *Manager) startMemoryScavenger(ctx context.Context, interval time.Duration, threshold uint64, minGap time.Duration) {
	if interval <= 0 {
		return
	}
	readMetrics := readRuntimeMetrics
	go func() {
		t := time.NewTicker(interval)
		defer t.Stop()
		// heap/free is memory the runtime holds free and STILL BACKED by physical
		// pages — i.e. exactly what a release would hand back. (It is disjoint from
		// heap/released, the part already returned, so this is the runtime/metrics
		// spelling of the old HeapIdle−HeapReleased, not a term of it.)
		samples := []metrics.Sample{{Name: "/memory/classes/heap/free:bytes"}}
		var lastRelease time.Time
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-t.C:
				readMetrics(samples)
				retained := samples[0].Value.Uint64()
				// A ring collapse releases first, threshold or not. heap/free counts
				// memory a GC has already swept; the GOPs a gate just dropped are not
				// that yet — they are garbage, and on a steady ingest (GOP buffers
				// recycled, next to nothing allocated) no GC comes along to sweep
				// them. This check used to come after the threshold, which such
				// garbage can never meet, so a collapsed ring's bytes stayed resident
				// indefinitely: on 30 channels the rings held 513 MB and the heap
				// 1.9 GB. The forced collection is what turns them into memory the
				// OS gets back.
				gated := m.gatedSinceScavenge.Swap(false)
				if !gated && retained < threshold {
					continue
				}
				if !gated && !lastRelease.IsZero() && now.Sub(lastRelease) < minGap {
					continue // rate floor: not worth another full GC yet
				}
				lastRelease = now
				debug.FreeOSMemory()
				dlog.Logf("mem", "scavenged: returned ~%dMB idle heap to OS (gate=%v)", retained>>20, gated)
			}
		}
	}()
}

// StartDebugStats logs a compact per-stream state snapshot every `every` while
// debug mode is on: for each stream, whether its puller is running (or it is
// push-fed via ingest), how many live-TS viewers hold a ref, the hub subscriber
// count, tracked viewer uuids, and the age of the last data (a growing data_age
// on a running stream is the off-air signal). This is the "what is the daemon
// doing right now" view. No-op when every <= 0 or neither category it writes is
// enabled, so it costs nothing in normal operation. Call once from main.
//
// It gates on the CATEGORIES it writes, not on dlog.On(): an operator narrowing
// debug to one subsystem (-debug-cats=puller, which is what the filter is for)
// had this loop go on waking every few seconds to take every stream's mu and
// connMu and its hub lock (NoKeyframeCuts) and format a line per stream — on a
// 500-channel node, all of it thrown away by Logf's filter.
func (m *Manager) StartDebugStats(ctx context.Context, every time.Duration) {
	if every <= 0 || (!dlog.OnCat("stats") && !dlog.OnCat("monitor")) {
		return
	}
	go func() {
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				// Supervision first: it is a different question from "what are
				// the streams doing", and on a node that supervises nothing the
				// single line saying so is itself the answer.
				if m.sup != nil && dlog.OnCat("monitor") {
					lines := m.sup.DebugLines()
					if len(lines) == 0 {
						dlog.Logf("monitor", "supervising no streams")
					}
					for _, l := range lines {
						dlog.Logf("monitor", "%s", l)
					}
				}
				// Everything below feeds the "stats" category alone: skip the
				// registry snapshot, the per-stream locks and the formatting when
				// only "monitor" is selected.
				if !dlog.OnCat("stats") {
					continue
				}
				m.mu.Lock()
				streams := make([]*Stream, 0, len(m.streams))
				for _, st := range m.streams {
					streams = append(streams, st)
				}
				m.mu.Unlock()
				if len(streams) == 0 {
					dlog.Logf("stats", "no streams registered")
					continue
				}
				for _, st := range streams {
					st.mu.Lock()
					running, refs := st.running, st.refs
					mode, backend := st.modeLocked(), st.lastBackend
					st.mu.Unlock()
					st.connMu.Lock()
					conns := len(st.conns)
					st.connMu.Unlock()
					dataAge := "never"
					if ld := st.lastData.Load(); ld != 0 {
						dataAge = time.Since(time.Unix(0, ld)).Round(time.Millisecond).String()
					}
					// route is "<configured>/<actual>". They differ whenever the
					// native reader declines a source, which is the single most
					// useful thing to know on a node set to native that is still
					// spawning ffmpeg children — and it is invisible otherwise.
					// A push-fed stream has neither: the source backend does not
					// reach it, which is worth saying rather than leaving blank.
					route := "n/a"
					if mode != "ingest" {
						route = orDash(backend) + "/" + orDash(st.sourcePathOf())
					}
					// nokf > 0 means the source carries no random_access_indicator: the
					// ring is being cut on the byte cap instead of on keyframes, and
					// HLS cannot produce segments for it at all.
					dlog.Logf("stats", "id=%s mode=%s running=%v route=%s refs=%d conns=%d data_age=%s nokf=%d",
						st.id, mode, running, route, refs, conns, dataAge, st.Hub.NoKeyframeCuts())
				}
			}
		}
	}()
}

// Get returns the stream for id, or nil.
func (m *Manager) Get(id string) *Stream {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.streams[id]
}

// Registered reports whether the node holds a pull config for id — the stream
// exists and the daemon pulls it (cfg set), as opposed to unknown or externally
// fed. A serve-only LB serves-and-starts such a stream on demand; an unknown one
// still fails closed.
func (m *Manager) Registered(id string) bool {
	st := m.Get(id)
	if st == nil {
		return false
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.cfg != nil
}

// Serveable reports whether the node can source this stream locally, so a
// serve-only gateway serves it in-process instead of deferring to PHP: a
// registered puller (cfg set) OR an ingest-fed stream — a supervised transcode
// whose encoder tees into the ingest socket (cfg nil, ingestLn set). serveHLS
// serves either from the Hub; startLocked no-ops for the ingest-fed one.
func (m *Manager) Serveable(id string) bool {
	st := m.Get(id)
	if st == nil {
		return false
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.cfg != nil || st.ingestLn != nil
}

// ensureRunningTimeout/ensureRunningPoll bound the on-demand start: how long
// EnsureRunning waits for a just-started stream to produce, and how often it
// re-checks. Vars (not consts) so tests can lower them.
var (
	ensureRunningTimeout = 3 * time.Second
	ensureRunningPoll    = 75 * time.Millisecond
)

// EnsureRunning starts the stream in-process if it is registered but idle, then
// waits (bounded) for it to go on air, so a serve-only LB with no PHP backend
// can serve a not-running stream on demand instead of deferring. It drives the
// registered-puller start (touch -> startLocked), NOT the Spec-requiring
// /monitor/ Supervise path — the daemon never composes encoder commands.
//
// touch is idempotent and single-flighted: it starts a registered puller, and
// is a no-op for an already-running stream or an externally-fed one (cfg == nil,
// whose encoder feeds it); in the latter case EnsureRunning only waits for the
// external data. Returns true once the stream is on air within the timeout,
// false for an unknown id or a stream that never produces in time.
func (m *Manager) EnsureRunning(id string) bool {
	st := m.Get(id)
	if st == nil {
		return false
	}
	st.touch()
	if st.onAir() {
		return true
	}
	deadline := time.NewTimer(ensureRunningTimeout)
	defer deadline.Stop()
	tick := time.NewTicker(ensureRunningPoll)
	defer tick.Stop()
	for {
		select {
		case <-tick.C:
			if st.onAir() {
				return true
			}
		case <-deadline.C:
			return st.onAir()
		}
	}
}

// GetOrCreate returns the stream for id, creating it if necessary.
func (m *Manager) GetOrCreate(id string) *Stream {
	m.mu.Lock()
	defer m.mu.Unlock()
	st := m.streams[id]
	if st == nil {
		st = &Stream{
			id:       id,
			mgr:      m,
			Hub:      hub.New(m.maxGOP, m.maxPrebufMS.Load()),
			chunk:    m.defaultChunk,
			grace:    m.grace,
			buffered: true,
		}
		// Size the single cache (the buffer) and the HLS view cut from it. A newly
		// created stream starts fully buffered; the reaper gates it to the idle
		// fraction if it draws no audience.
		st.Hub.Configure(m.maxPrebufMS.Load(), m.hlsTargetMS.Load(), int(m.hlsWindow.Load()))
		st.Hub.SetIdleRatio(m.idleRatio())
		m.streams[id] = st
		dlog.Logf("stream", "id=%s created", id)
	}
	return st
}

// Register sets a stream's pull config (control API). The node-wide source
// backend and TLS setting are NOT baked in here — they are resolved when the
// puller actually starts (see startLocked), so a config reload reaches a stream
// that was registered before it. What is recorded here is whether the panel
// pinned a backend for this one stream, which is the only thing registration
// can know that the start cannot.
//
// The lookup and the config are two steps, so a DELETE for the same id can tear
// the stream down in between — the panel re-registers on every request, so the
// two really do overlap. setConfig refuses the stream it took out of the
// registry; registering again picks up the fresh one GetOrCreate then makes.
//
// It reports whether the registration landed. The retry is bounded, so it can
// run out, and a registration that never landed means the channel has no source
// on this node: the caller has to say so rather than let the panel believe a
// registration it never got. The give-up goes to the ordinary log, not dlog — it
// is not debug narration, it is a request the daemon dropped.
func (m *Manager) Register(id string, src puller.Source, chunk int) bool {
	for attempt := 0; attempt < registerAttempts; attempt++ {
		st := m.GetOrCreate(id)
		st.mu.Lock()
		st.pinnedBackend = src.Backend
		st.mu.Unlock()
		if st.setConfig(src, chunk) {
			return true
		}
	}
	log.Printf("server: id=%s registration lost to concurrent teardowns %d times: not registered", id, registerAttempts)
	return false
}

// registerAttempts bounds the Register/RegisterIngest retry when a teardown takes
// the stream out of the registry between the lookup and the start. A single
// racing DELETE needs one retry; the bound is what keeps a storm of them from
// spinning here instead of answering the request.
const registerAttempts = 4

// errStreamRemoved reports that a Stream has left the registry, so nothing may be
// started on it: whatever it started — a puller holding a provider connection, an
// ingest listener feeding a closed hub — would be unreachable for the life of the
// daemon.
var errStreamRemoved = errors.New("stream was unregistered")

// backend returns the node-wide source backend.
func (m *Manager) backend() string {
	if v, ok := m.sourceBackend.Load().(string); ok && v != "" {
		return v
	}
	return defaults.CfgSourceBackend
}

// RunPinned feeds a stream for the whole process lifetime (launch/test mode,
// -id/-source): it stores the pull config, starts the puller immediately bound
// to ctx, and marks the stream running with a permanent pin ref so status and
// the debug snapshot reflect it and the reaper never idle-stops it. Unlike a
// control-managed stream it does not wait for a viewer. Cancelling ctx (SIGINT/
// SIGTERM) stops the puller and clears running.
func (m *Manager) RunPinned(ctx context.Context, id string, src puller.Source, chunk int) {
	src.Insecure = m.sourceInsecure.Load()
	src.Guarded = true
	src.BlockPrivate = false
	if src.Backend == "" {
		src.Backend = m.backend()
	}
	src.Label = id
	st := m.GetOrCreate(id)
	src.OnPath = st.setSourcePath
	st.mu.Lock()
	c := src
	st.cfg = &c
	st.lastBackend = src.Backend
	if chunk > 0 {
		st.chunk = chunk
	}
	st.running = true
	st.pullGen++
	gen := st.pullGen
	st.refs++ // permanent pin: no viewer needed, and the reaper leaves refs>0 alone
	cfg, ch := *st.cfg, st.chunk
	st.mu.Unlock()
	st.lastAccess.Store(time.Now().UnixNano())
	dlog.Logf("stream", "id=%s launch puller starting (pinned)", id)
	go func() {
		defer st.finishPuller(gen)
		puller.Run(ctx, cfg, ch, st.Publish)
		dlog.Logf("stream", "id=%s launch puller stopped", id)
	}()
}

var getIngestStream = (*Manager).GetOrCreate

// RegisterIngest puts a stream in push-fed mode: it listens on
// <ingestDir>/<id>.sock for the producer (the stream's ffmpeg tee) and fans out
// whatever it pushes. Returns the socket path the producer must connect to.
func (m *Manager) RegisterIngest(id string, chunk int) (string, error) {
	if m.ingestDir == "" {
		return "", errors.New("ingest dir not set")
	}
	sock := filepath.Join(m.ingestDir, id+".sock")
	// Same two-step window as Register: a DELETE between the lookup and the
	// listen used to re-open <id>.sock on a Stream the registry had just dropped,
	// so the producer connected to an orphan and its accept goroutine leaked.
	for attempt := 0; attempt < registerAttempts; attempt++ {
		st := getIngestStream(m, id)
		st.mu.Lock()
		err := st.startIngestLocked(sock, chunk)
		st.mu.Unlock()
		if errors.Is(err, errStreamRemoved) {
			continue // torn down under us; the next GetOrCreate makes a fresh one
		}
		if err != nil {
			dlog.Logf("ingest", "id=%s listen failed on %s: %v", id, sock, err)
			return "", err
		}
		dlog.Logf("ingest", "id=%s listening on %s", id, sock)
		return sock, nil
	}
	dlog.Logf("ingest", "id=%s listen lost to concurrent teardowns %d times: not listening", id, registerAttempts)
	return "", errStreamRemoved
}

// Unregister stops and removes a control-managed stream (pull or ingest).
//
// It also drops the viewers still attached. They are about to be served by
// nothing — the puller is stopped and the producer hung up — and once the stream
// leaves the registry they are invisible to /connections, so PHP closes their
// lines_live rows while their handler goroutines sit forever on a hub that will
// never publish again, pinning the Stream, its hub and its whole ring. Waking the
// followers (CloseAll) lets each serveLive return and run its deferred cleanup, so
// the viewer reconnects (and re-authorises) instead of freezing on an orphan.
//
// The stream leaves the registry FIRST, in one step under m.mu, and is only then
// torn down. Deleting it last left two holes. A Register that had already looked
// the id up went on to configure and start the doomed Stream, so a puller kept an
// upstream connection open on something the reaper, DELETE and /connections can
// no longer see; the `removed` flag is what closes that, and the delete-first
// order is what makes it reliable — by the time the flag is set the entry is
// already gone, so the racing Register's retry cannot find the corpse again. And
// a second teardown of the same id could delete an entry that a PUT had created
// after it started, dropping a live registration nobody had torn down.
func (m *Manager) Unregister(id string) {
	m.mu.Lock()
	st := m.streams[id]
	delete(m.streams, id)
	m.mu.Unlock()
	if st != nil {
		st.mu.Lock()
		st.removed = true
		st.cfg = nil
		st.stopLocked()
		st.stopIngestLocked()
		viewers := st.refs // live-TS followers being dropped by the teardown
		st.mu.Unlock()
		st.Hub.CloseAll() // wake every follower parked at the edge so serveLive unwinds
		if viewers > 0 {
			dlog.Logf("ctl", "id=%s dropped %d attached viewer(s) on teardown", id, viewers)
		}
		st.dropSegCache()
	}
	dlog.Logf("ctl", "id=%s unregistered and removed", id)
}

// UnregisterAll tears down every registered stream — the whole node's fan-out —
// exactly as Unregister does for one (stop the puller, hang up producers, drop
// viewers, release the ring), and returns how many it removed. The ids are
// snapshotted under m.mu and torn down with the lock released, so a bulk teardown
// never blocks GetOrCreate behind the per-stream hub work. This is an explicit
// operator action on the PHP-only control socket, logged per stream by
// Unregister — not a hidden or automatic path.
func (m *Manager) UnregisterAll() int {
	m.mu.Lock()
	ids := make([]string, 0, len(m.streams))
	for id := range m.streams {
		ids = append(ids, id)
	}
	m.mu.Unlock()
	for _, id := range ids {
		m.Unregister(id)
	}
	return len(ids)
}

// ClientHandler routes the nginx-facing surface: live TS, HLS, health.
func (m *Manager) ClientHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/live/", m.serveLive)
	mux.HandleFunc("/hls/", m.serveHLS)
	mux.HandleFunc("/file/", m.serveFile)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		writeResponse(w, "healthz", []byte("ok\n"))
	})
	return mux
}

// ControlHandler routes the PHP-only control surface.
func (m *Manager) ControlHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/streams", m.serveControlAll)
	mux.HandleFunc("/streams/", m.serveControl)
	mux.HandleFunc("/ingest/", m.serveIngest)
	mux.HandleFunc("/probe/", m.serveProbe)
	mux.HandleFunc("/connections", m.serveConnections)
	mux.HandleFunc("/connections/", m.serveDropConnection)
	mux.HandleFunc("/rates", m.serveRates)
	mux.HandleFunc("/signal/", m.serveSignal)
	mux.HandleFunc("/monitor/", m.serveMonitor)
	mux.HandleFunc("/monitors", m.serveMonitors)
	mux.HandleFunc("/monitors/state", m.serveMonitorStates)
	mux.HandleFunc("/events", m.serveEvents)
	mux.HandleFunc("/memory", m.serveMemory)
	return http.MaxBytesHandler(mux, maxControlBody)
}

// serveConnections returns every currently-connected live-TS viewer uuid across
// all streams (the ?c= values), for the fanout_sync reconciler: a JSON array of
// strings, the shape the panel's FanoutClient reads.
//
// With ?detail=1 each viewer is an object instead, for the node's agent, which
// rebuilds its connection registry from it after a restart:
//
//	[{"uuid", "stream_id", "since_ms", "refs"}, …]
//
// since_ms is when the uuid attached (unix ms), refs how many connections carry
// it. A daemon that predates the parameter ignores it and answers the bare
// array, which the agent reads too.
func (m *Manager) serveConnections(w http.ResponseWriter, r *http.Request) {
	streams := m.connStreams() // the live streams and the files served from disk

	w.Header().Set("Content-Type", "application/json")
	if r.URL.Query().Get("detail") == "1" {
		out := make([]connDetail, 0)
		for _, st := range streams {
			out = append(out, st.connDetails()...)
		}
		writeJSON(w, r.URL.Path, out)
		return
	}
	uuids := make([]string, 0)
	for _, st := range streams {
		uuids = append(uuids, st.connUUIDs()...)
	}
	writeJSON(w, r.URL.Path, uuids)
}

// DropConnection disconnects every live-TS viewer carrying uuid, across all
// streams, and returns how many streams it was connected to.
func (m *Manager) DropConnection(uuid string) int {
	streams := m.connStreams() // the live streams and the files served from disk

	n := 0
	for _, st := range streams {
		if st.dropConn(uuid) {
			n++
		}
	}
	return n
}

// serveDropConnection is the panel's kick (DELETE /connections/<uuid>): a
// connection-limit eviction, an admin "kill connection", a banned or expired
// line. Under X-Accel the PHP worker that admitted the viewer returned long ago,
// so this is the only way to end a daemon-served session. 204 when the uuid was
// connected, 404 when it was not (already gone, or served by another node).
func (m *Manager) serveDropConnection(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodDelete {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	uuid := strings.TrimPrefix(r.URL.Path, "/connections/")
	if uuid == "" {
		http.Error(w, "missing uuid", http.StatusBadRequest)
		return
	}
	n := m.DropConnection(uuid)
	if n == 0 {
		http.NotFound(w, r)
		return
	}
	dlog.Logf("viewer", "drop uuid=%s streams=%d (panel)", uuid, n)
	w.WriteHeader(http.StatusNoContent)
}

// serveRates returns { "<uuid>": <avgKBs>, ... } across all streams — each
// active live-TS viewer's average delivery rate (KB/s) since it attached. The
// fanout_sync reconciler turns this into lines_live.divergence for daemon-served
// viewers, restoring the transfer telemetry the legacy chase-read loop wrote to
// DIVERGENCE_TMP_PATH before the byte path left PHP (ADR 0003, P4). On the rare
// chance a uuid is live on more than one stream, the higher rate wins.
func (m *Manager) serveRates(w http.ResponseWriter, r *http.Request) {
	streams := m.connStreams() // the live streams and the files served from disk

	rates := make(map[string]int)
	for _, st := range streams {
		for u, kbps := range st.connRates() {
			// Include every active viewer, a genuine 0 KB/s (stalled/just-fed)
			// among them — a stalled reading is exactly the divergence signal we
			// want to surface, so keep it. On a cross-stream uuid clash the higher
			// rate wins.
			if v, ok := rates[u]; !ok || kbps > v {
				rates[u] = kbps
			}
		}
	}

	w.Header().Set("Content-Type", "application/json")
	writeJSON(w, r.URL.Path, rates)
}

// serveSignal queues an admin "send message" text overlay for one viewer uuid
// (POST /signal/<uuid>). PHP's signal_send action calls this; the overlay is
// applied one-shot to that viewer's next HLS segment (and TS window), then
// cleared — reproducing the legacy admin "send message" feature now that clients are
// daemon-only. The overlay is best-effort: no ffmpeg/font ⇒ the signal is a
// no-op, never a broken stream.
func (m *Manager) serveSignal(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost && r.Method != http.MethodPut {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	uuid := strings.TrimPrefix(r.URL.Path, "/signal/")
	if uuid == "" {
		http.Error(w, "missing uuid", http.StatusBadRequest)
		return
	}
	var body struct {
		Message  string `json:"message"`
		FontSize int    `json:"font_size"`
		Color    string `json:"font_color"`
		XYOffset string `json:"xy_offset"` // "<x>x<y>" or empty (⇒ random, like legacy)
		TTL      int    `json:"ttl"`       // seconds a viewer has to pick it up; 0 = default
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Message == "" {
		http.Error(w, "bad signal", http.StatusBadRequest)
		return
	}
	if body.FontSize <= 0 {
		body.FontSize = 20
	}
	ttl := body.TTL
	if ttl <= 0 {
		ttl = 30
	}
	x, y := parseXY(body.XYOffset)
	m.signals.set(uuid, pendingSignal{
		text:     body.Message,
		fontSize: body.FontSize,
		color:    body.Color,
		x:        x,
		y:        y,
		expires:  time.Now().Add(time.Duration(ttl) * time.Second),
	})
	dlog.Logf("signal", "queued overlay uuid=%s ttl=%ds msg=%q", uuid, ttl, body.Message)
	w.WriteHeader(http.StatusNoContent)
}

// serveProbe supports off-air detection (ADR 0003, Phase C): it prewarms a
// registered stream (starts the puller for a pull-fed/proxy stream, like a
// viewer would) and waits up to `?wait=<ms>` for the source to produce data,
// then returns the status. PHP calls this after registering a proxy source and
// shows the not-on-air page when `has_data` is still false — matching the legacy
// startProxy path, whose viewer would otherwise hang on a dead source. The
// prewarmed puller keeps running (touch bumped lastAccess) so the real viewer's
// connection attaches to it; the reaper stops it if no viewer arrives.
func (m *Manager) serveProbe(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/probe/")
	if id == "" {
		http.NotFound(w, r)
		return
	}
	st := m.Get(id)
	if st == nil {
		http.NotFound(w, r)
		return
	}

	waitMs := defaults.ProbeDefaultWaitMS
	if q := r.URL.Query().Get("wait"); q != "" {
		if v, err := strconv.Atoi(q); err == nil && v >= 0 {
			waitMs = v
		}
	}
	if waitMs > defaults.ProbeMaxWaitMS {
		waitMs = defaults.ProbeMaxWaitMS
	}

	st.touch() // start the puller (pull-fed) + bump lastAccess
	dlog.Logf("ctl", "id=%s probe: prewarming, waiting up to %dms for data", id, waitMs)
	// Wait for data that is actually flowing: newer than ProbeFlowing, which a
	// fed stream always has. Waiting only while the stream had NEVER had data
	// returned at once for any channel that once had a picture — including one
	// whose source has since died.
	start := time.Now()
	flowing := func() bool { return st.lastData.Load() >= start.Add(-defaults.ProbeFlowing).UnixNano() }
	deadline := start.Add(time.Duration(waitMs) * time.Millisecond)
	for !flowing() && time.Now().Before(deadline) {
		time.Sleep(defaults.ProbePollInterval)
	}

	status := st.status()
	status.HasData = flowing()
	dlog.Logf("ctl", "id=%s probe result: has_data=%v since_data_ms=%d", id, status.HasData, status.SinceDataMs)
	w.Header().Set("Content-Type", "application/json")
	writeJSON(w, r.URL.Path, status)
}

// serveIngest is the push-fed control surface: PUT /ingest/<id> starts (or
// confirms) the per-stream ingest listener and returns its socket path; DELETE
// tears the stream down. Called by StreamProcess before it launches the stream's
// ffmpeg tee.
func (m *Manager) serveIngest(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/ingest/")
	if id == "" {
		http.NotFound(w, r)
		return
	}
	switch r.Method {
	case http.MethodPut, http.MethodPost:
		var c struct {
			Chunk int    `json:"chunk"`
			Key   string `json:"key"` // hex AES-128 key for encrypted HLS (optional)
			IV    string `json:"iv"`  // hex AES-128-CBC IV
		}
		if err := json.NewDecoder(r.Body).Decode(&c); err != nil && !errors.Is(err, io.EOF) {
			http.Error(w, "invalid ingest request", http.StatusBadRequest)
			return
		}
		sock, err := m.RegisterIngest(id, c.Chunk)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		m.GetOrCreate(id).setEnc(c.Key, c.IV)
		w.Header().Set("Content-Type", "application/json")
		writeJSON(w, r.URL.Path, map[string]string{"socket": sock})
	case http.MethodDelete:
		m.Unregister(id)
		w.WriteHeader(http.StatusNoContent)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

type streamConfig struct {
	URLs   []string `json:"urls"`
	UA     string   `json:"ua"`
	Proxy  string   `json:"proxy"`
	Cookie string   `json:"cookie"`
	Ffmpeg string   `json:"ffmpeg"`
	Chunk  int      `json:"chunk"`
	Key    string   `json:"key"` // hex AES-128 key for encrypted HLS (optional)
	IV     string   `json:"iv"`  // hex AES-128-CBC IV
	// Headers are extra request headers as raw "Key: value" lines, for an
	// upstream that needs more than a User-Agent and a Cookie to answer (a
	// Referer gate, a vhost Host, a provider's own token header). puller.Source
	// has carried them down every path — probe, native reader and ffmpeg child —
	// since it was written, but nothing could ever set them: this field is the
	// missing wire. Omitted by a panel that has none, like every other optional
	// key here. sameSource compares them, so changing them restarts the pull —
	// which is right: a source fetched with different headers is a different
	// source.
	Headers []string `json:"headers"`
	// Backend pins how THIS stream's non-mp2t source is converted, overriding
	// source_backend from the config file: "auto", "ffmpeg" or "native". Empty
	// (the usual case) takes the node-wide setting, so the panel only has to
	// send it for a channel that needs pinning.
	Backend string `json:"backend"`
}

// normalizeBackend keeps an unknown per-stream backend from pinning a channel to
// something that does not exist: it falls through to the node-wide setting,
// exactly as an omitted field does. A typo must never take a channel off air.
func normalizeBackend(b string) string {
	switch b {
	case puller.BackendAuto, puller.BackendFfmpeg, puller.BackendNative:
		return b
	}
	return ""
}

// serveControlAll is the bulk control surface at /streams (no id): DELETE tears
// down every registered stream in one call — the same teardown DELETE
// /streams/<id> performs for one, applied across the whole registry. It exists so
// an operator can stop the node's fan-out explicitly (a maintenance drain, a node
// decommission) instead of scripting a DELETE per id, and it answers with the
// count it removed. It lives on the PHP-only control socket and logs every
// teardown, so it is an auditable operator action, not a hidden switch. Any method
// other than DELETE is rejected — this path never lists or mutates silently.
func (m *Manager) serveControlAll(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		// The registered (pullable) ids, for the serve-only agent's two-way
		// reconcile (register every held proxy, clear everything else).
		w.Header().Set("Content-Type", "application/json")
		writeJSON(w, r.URL.Path, map[string][]string{"streams": m.registeredIDs()})
	case http.MethodDelete:
		n := m.UnregisterAll()
		dlog.Logf("ctl", "teardown all: unregistered %d stream(s) (DELETE /streams)", n)
		w.Header().Set("Content-Type", "application/json")
		writeJSON(w, r.URL.Path, map[string]int{"unregistered": n})
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

// registeredIDs is the ids of streams the node pulls (cfg set). Snapshots the
// registry under m.mu, then reads each stream's cfg under its own lock, so it
// never holds both locks at once.
func (m *Manager) registeredIDs() []string {
	m.mu.Lock()
	streams := make(map[string]*Stream, len(m.streams))
	for id, st := range m.streams {
		streams[id] = st
	}
	m.mu.Unlock()
	ids := make([]string, 0, len(streams))
	for id, st := range streams {
		st.mu.Lock()
		reg := st.cfg != nil
		st.mu.Unlock()
		if reg {
			ids = append(ids, id)
		}
	}
	return ids
}

func (m *Manager) serveControl(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/streams/")
	if id == "" {
		http.NotFound(w, r)
		return
	}
	// POST /streams/<id>/ensure brings a registered-but-idle stream up on
	// demand (the /stream/rtmp auth endpoint has no viewer-segment fetch to
	// trigger the start the way HLS/TS serve paths do).
	if sid, ok := strings.CutSuffix(id, "/ensure"); ok {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		writeJSON(w, r.URL.Path, map[string]any{"running": m.EnsureRunning(sid)})
		return
	}
	switch r.Method {
	case http.MethodPut, http.MethodPost:
		var c streamConfig
		if err := json.NewDecoder(r.Body).Decode(&c); err != nil || len(c.URLs) == 0 {
			http.Error(w, "bad config", http.StatusBadRequest)
			return
		}
		bin, ok := m.sourceEncoders[c.Ffmpeg]
		if !ok {
			http.Error(w, "source encoder is not allowed", http.StatusBadRequest)
			return
		}
		if !m.Register(id, puller.Source{
			URLs:      c.URLs,
			UserAgent: c.UA,
			Proxy:     c.Proxy,
			Cookie:    c.Cookie,
			Headers:   c.Headers,
			FfmpegBin: bin,
			Backend:   normalizeBackend(c.Backend),
		}, c.Chunk) {
			// Teardowns beat every attempt, so this channel has no source here.
			// Saying 204 would tell the panel the opposite; 503 is transient by
			// definition, so its next request — it re-registers on every one —
			// retries instead of trusting a registration that never happened.
			http.Error(w, "registration lost to a concurrent teardown", http.StatusServiceUnavailable)
			return
		}
		m.GetOrCreate(id).setEnc(c.Key, c.IV)
		w.WriteHeader(http.StatusNoContent)
	case http.MethodGet:
		// Status for the PHP auth endpoint (off-air detection) and ops.
		st := m.Get(id)
		if st == nil {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		writeJSON(w, r.URL.Path, st.status())
	case http.MethodDelete:
		m.Unregister(id)
		w.WriteHeader(http.StatusNoContent)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

// joinRunBytes is the CEILING on how much join history a viewer is written per
// pinned run while it catches up to the live edge: big enough to keep lock
// round-trips rare, small enough that a slow viewer never holds a pin — which
// suspends GOP recycling for the whole stream — for more than a moment. What a
// live viewer actually gets per run is sized from the stream's own rate; see
// runBytes.
const joinRunBytes = 1 << 20

// minRunBytes floors a sized run at 64 packets, so a very low-bitrate stream
// (or a very short write timeout) still moves the ring in useful steps instead
// of a packet at a time, which would put the hub lock on the per-packet path.
const minRunBytes = 64 * 188

// runResizeEvery is how often a live session re-measures the stream's rate. The
// bitrate barely moves, and a stream that was cold when the viewer joined has no
// rate to measure yet — re-measuring is what lets that session settle onto a real
// run size instead of keeping the cold-start ceiling for hours.
const runResizeEvery = 5 * time.Second

// runBytes sizes ONE Follow run for st. writeRun deadlines the whole run, so the
// run — not the stream — is what sets the throughput a viewer must sustain to
// survive: a fixed 1 MiB run demanded ~533 kbit/s at the default 15 s timeout
// whatever the channel's bitrate, so a 500 kbit/s channel joined with a deep
// prebuffer dropped viewers whose link was several times faster than its source,
// on every reconnect. Size the run in stream time instead — the bytes the source
// itself produces in half a write deadline, measured off the ring (what it holds
// over the stream time it spans) — so the bar a viewer must clear is "keep up
// with the stream, with a factor of two to spare".
//
// The ring's own clock is the first choice: it measures the source in STREAM
// time, so a bursty delivery (a whole HLS segment at once) cannot fool it. Not
// every source has one, though — one that never signals a random-access point
// gives tsjoin nothing to cut on but the max_gop_bytes backstop, so its ring
// holds a single block, and a single block spans 0 ms for as long as the stream
// runs. That is not "a cold start with no backlog to drain": the block can hold
// megabytes, and it is exactly the low-bitrate class (radio, low-res) whose
// viewers the fixed run dropped. So fall back to the stream's published bytes
// over wall time, which needs neither PCR nor keyframe.
//
// Clamped to [minRunBytes, joinRunBytes]. Only a stream that has published
// nothing measurable — where there is genuinely no backlog to drain — keeps the
// ceiling.
func (m *Manager) runBytes(st *Stream, now time.Time) int {
	timeoutMS := int64(time.Duration(m.writeTimeout.Load()) / time.Millisecond)
	if timeoutMS <= 0 {
		return joinRunBytes
	}
	// RingStats sums the bytes of all n blocks but spans only the n-1 intervals
	// between their start times: the newest block's own duration is not in it.
	// Dividing n blocks of bytes by n-1 blocks of time reads the source as
	// n/(n-1) times faster than it is — twice as fast on a two-block ring — so
	// scale the bytes to the blocks the span actually covers. Without this a
	// short ring (one just refilled after an idle-stop, a zap onto a gated
	// channel, a source with long GOPs) spent the promised factor of two.
	if ringBytes, spanMS, gops := st.Hub.RingStats(); ringBytes > 0 && spanMS > 0 && gops > 1 {
		return clampRunBytes(int64(ringBytes) * int64(gops-1) * timeoutMS / (int64(gops) * 2 * spanMS))
	}
	if bps, ok := st.publishRate(now); ok {
		return clampRunBytes(bps * timeoutMS / 2000)
	}
	return joinRunBytes
}

// clampRunBytes bounds a sized run to [minRunBytes, joinRunBytes].
func clampRunBytes(n int64) int {
	if n > joinRunBytes {
		return joinRunBytes
	}
	if n < minRunBytes {
		return minRunBytes
	}
	return int(n)
}

func (m *Manager) serveLive(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/live/")
	st := m.Get(id)
	if id == "" || st == nil {
		http.NotFound(w, r)
		return
	}

	// Join burst: a keyframe-aligned history burst sent on connect so the viewer
	// starts with a real buffer instead of ~1 GOP. The PANEL is authoritative — it
	// knows client vs restreamer and passes the right value in ?prebuffer= (its
	// client_prebuffer / restreamer_prebuffer setting), which we honor AS IS,
	// including an explicit 0 (= current GOP). The daemon's defaultPrebufMS is only
	// a fallback for a request that carries no prebuffer param at all. Clamped to
	// the ring (maxPrebufMS).
	prebufMS := m.resolvePrebufMS(r.URL.Query().Get("prebuffer"))

	// Attach FIRST, then place the join. attach takes the ref, stamps lastAccess,
	// restores a gated ring to the full buffer and starts the puller if it was
	// stopped — all under st.mu — so the cursor below is placed in a ring the
	// reaper can no longer touch: refs>0 blocks both the idle-stop (Hub.Flush) and
	// the idle-buffer gate.
	//
	// The cursor used to be placed first, which left a window where the viewer
	// held a cursor while the stream still looked unwatched (refs==0, lastAccess
	// as old as the last departure). A reaper sweep landing in it flushed or gated
	// the ring under the joining viewer, its block was pruned, and its very first
	// Follow reported behind: a fresh zap on a fast link dropped as "fell behind
	// the ring". Nothing is lost by joining second — whatever the restarted puller
	// publishes in between is history this viewer then starts from.
	st.attach()
	defer st.detach()
	head, cur := st.Hub.Join(prebufMS)

	// Track this viewer by its connection uuid (from live.php's X-Accel URL) so
	// fanout_sync can detect its disconnect and close the lines_live row, and so
	// delivered bytes are accounted for the per-viewer rate telemetry (P4).
	uuid := r.URL.Query().Get("c")
	codec := r.URL.Query().Get("vc") // video codec, for a possible "send message" overlay
	var cs *connStat
	var killC <-chan struct{} // nil (never ready) for a viewer without a uuid
	if uuid != "" {
		cs = st.addConn(uuid)
		defer st.removeConn(uuid)
		killC = cs.kill
	}

	// Debug: narrate this viewer's whole live-TS session — attach, then a single
	// disconnect line with the cause (client closed / hub dropped it as too slow /
	// write stalled past the timeout), how long it lasted and how much it got.
	start := time.Now()
	reason := "client closed"
	st.mu.Lock()
	nviewers := st.refs // live-TS followers on this stream (ADR 0004: no Sub to count)
	st.mu.Unlock()
	dlog.Logf("viewer", "id=%s live attach uuid=%s prebuffer=%dms viewers=%d", id, uuid, prebufMS, nviewers)
	defer func() {
		var sent int64
		if cs != nil {
			sent = cs.bytes.Load()
		}
		dlog.Logf("viewer", "id=%s live detach uuid=%s reason=%q dur=%s sent=%dKB", id, uuid, reason, time.Since(start).Round(time.Millisecond), sent/1024)
	}()

	w.Header().Set("Content-Type", "video/mp2t")
	w.Header().Set("Cache-Control", "no-store")

	// Bound every write with a deadline. A viewer that stops draining its socket
	// without cleanly closing the connection (a backgrounded/force-switched
	// player, a dropped mobile link) fills its OS send buffer and blocks the
	// write forever — and r.Context().Done() cannot interrupt an in-flight Write.
	// The deadline turns that stall into an error so the deferred detach/removeConn
	// run and fanout_sync can close the lines_live row, instead of a ghost
	// connection lingering on the stream the viewer already left.
	rc := http.NewResponseController(w)
	// written counts what has gone out through write(). Only this goroutine
	// touches it, and the overlay window writes through the same closure, so
	// differencing it across a window says whether anything reached the viewer.
	var written int64
	write := func(b []byte) error {
		if err := rc.SetWriteDeadline(time.Now().Add(time.Duration(m.writeTimeout.Load()))); err != nil {
			if !errors.Is(err, http.ErrNotSupported) {
				return fmt.Errorf("live write deadline: %w", err)
			}
			// Deadlines unsupported (shouldn't happen for a real conn) — fall back
			// to a plain write rather than aborting the viewer.
			n, werr := w.Write(b)
			if n > 0 {
				written += int64(n)
				if cs != nil {
					cs.bytes.Add(int64(n))
				}
			}
			return werr
		}
		n, err := w.Write(b)
		if n > 0 {
			written += int64(n)
			if cs != nil {
				cs.bytes.Add(int64(n))
			}
		}
		if err != nil {
			return err
		}
		return rc.Flush()
	}
	// writeRun writes a whole Follow run (the ring's GOP slices) under a SINGLE
	// write deadline and a single flush. The deadline is set once, at the start of
	// the run, so it is absolute across every part: a viewer that cannot drain the
	// run within writeTimeout is dropped even if it trickles a few bytes at a time.
	// Deadlining each 188-byte part separately (as an earlier version did) let a
	// slow-drain client reset the timer on every packet and never time out — and it
	// also flushed once per GOP, a syscall per part on the hot path. One deadline,
	// one flush per run fixes both.
	writeRun := func(parts [][]byte) error {
		deadlineErr := rc.SetWriteDeadline(time.Now().Add(time.Duration(m.writeTimeout.Load())))
		if deadlineErr != nil && !errors.Is(deadlineErr, http.ErrNotSupported) {
			return fmt.Errorf("live run write deadline: %w", deadlineErr)
		}
		deadlined := deadlineErr == nil
		for _, p := range parts {
			n, err := w.Write(p)
			if cs != nil && n > 0 {
				cs.bytes.Add(int64(n))
			}
			if err != nil {
				return err
			}
		}
		if !deadlined {
			return nil // no deadline support: plain buffered write, as write() falls back to
		}
		return rc.Flush()
	}

	// Guard against a viewer that receives nothing at all. The per-write deadline
	// above can only fire while there are bytes to write, so it does not cover the
	// other half of the problem: a stream that goes off-air stops producing, so a
	// follower parked at the live edge with a half-open socket (a dropped mobile
	// link that sent no FIN nor RST) is never noticed by us or by nginx, and would
	// sit forever holding its uuid in /connections as a ghost the reconciler could
	// never clear. The idle timer fires only while the follower is parked at the
	// edge — which is exactly "receiving nothing" — and is reset on every delivered
	// run, so a viewer actively draining the ring never trips it.
	var idleC <-chan time.Time
	var idleTimer *time.Timer
	idleTimeout := time.Duration(m.viewerIdleNS.Load())
	if idleTimeout > 0 {
		idleTimer = time.NewTimer(idleTimeout)
		defer idleTimer.Stop()
		idleC = idleTimer.C
	}
	resetIdle := func() {
		if idleTimer == nil {
			return
		}
		if !idleTimer.Stop() {
			select {
			case <-idleTimer.C:
			default:
			}
		}
		idleTimer.Reset(idleTimeout)
	}

	// Follow the ring by cursor for the WHOLE session — the join history and then
	// the live tail, one loop (ADR 0004). Nothing is copied per viewer and nothing
	// queues behind the history: the viewer takes the ring at its own link speed in
	// runs sized from the stream's rate (each pinned only while it is written), and
	// one slower than the stream falls off the ring's tail (behind) and is let go.
	// At the live edge the follower parks on wake until the next Publish, and a
	// teardown (CloseAll) surfaces as ended so this handler returns and runs its
	// cleanup.
	runMeasured := time.Now()
	runMax := m.runBytes(st, runMeasured)
	if len(head) > 0 {
		if err := write(head); err != nil {
			dlog.WriteError("viewer", "live header stream="+id, err)
			reason = writeFailReason(err)
			return
		}
	}
	for {
		// Admin "send message" overlay (rare): burn it onto a short window via a
		// transient ffmpeg fed from the ring, then resume the raw fan-out from where
		// the overlay left off. peek keeps the hot path a single map read.
		if uuid != "" && m.signals.peek(uuid) {
			if sig, ok := m.signals.take(uuid); ok {
				dlog.Logf("signal", "id=%s uuid=%s applying overlay to live TS window", id, uuid)
				before := written
				next, alive := m.overlayTSWindow(st, cur, write, sig, codec)
				if !alive {
					reason = "client closed (during overlay)"
					return
				}
				cur = next
				// Only if the window really delivered a span of video. It can
				// deliver nothing and keep the viewer's cursor — a vc this ffmpeg
				// build lacks, a colour drawtext rejects, an off-air stream with no
				// video to burn the banner onto — and then the viewer has received
				// nothing, which is precisely what the idle timer is there to
				// notice. Resetting it anyway handed a ghost connection the whole
				// window plus a fresh idle period for a banner nobody saw.
				if written > before {
					resetIdle()
				}
				continue
			}
		}

		// Re-measure the run size occasionally: a stream that was cold at join has
		// a rate only once it has published something.
		if now := time.Now(); now.Sub(runMeasured) >= runResizeEvery {
			runMax, runMeasured = m.runBytes(st, now), now
		}
		burst, next, atEnd, wake, behind, ended := st.Hub.Follow(cur, runMax)
		if behind {
			burst.Release()
			reason = "dropped: fell behind the ring (link slower than the stream)"
			return
		}
		if ended {
			burst.Release()
			reason = "stream torn down"
			return
		}
		// Write the whole run under one deadline (writeRun); a kick / client-close is
		// checked once before it. A run is bounded by runMax — what the source itself
		// produces in half the deadline — so a viewer keeping up with the stream
		// clears it with room to spare, and a stalled one is dropped by the run's
		// write deadline.
		delivered := false
		if len(burst.Parts) > 0 {
			select {
			case <-killC:
				burst.Release()
				reason = "dropped by panel (kick / connection limit)"
				return
			case <-r.Context().Done():
				burst.Release()
				reason = "client closed"
				return
			default:
			}
			werr := writeRun(burst.Parts)
			burst.Release()
			if werr != nil {
				dlog.WriteError("viewer", "live stream="+id, werr)
				reason = writeFailReason(werr)
				return
			}
			delivered = true
		} else {
			burst.Release()
		}
		cur = next
		if delivered {
			resetIdle()
		}
		if atEnd {
			select {
			case <-wake:
				// New data landed (or the stream was torn down, which the next
				// Follow reports as ended). Loop and read it.
			case <-idleC:
				reason = "no data for " + idleTimeout.String() + " (source off-air; dropped)"
				return
			case <-killC:
				reason = "dropped by panel (kick / connection limit)"
				return
			case <-r.Context().Done():
				reason = "client closed"
				return
			}
		}
	}
}

// writeFailReason labels why a live-TS write failed: a stall past the per-write
// deadline (a backgrounded/half-open player whose socket buffer filled) reads
// differently from a plain broken pipe, and telling them apart is the whole
// point of watching a stuck viewer in debug mode.
func writeFailReason(err error) string {
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return "write stalled past timeout (dropped)"
	}
	return "write failed: " + err.Error()
}

// serveHLS handles /hls/<id>/index.m3u8 and /hls/<id>/<seq>.ts.
func (m *Manager) serveHLS(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/hls/")
	id, file, ok := strings.Cut(rest, "/")
	if !ok || id == "" {
		http.NotFound(w, r)
		return
	}
	st := m.Get(id)
	if st == nil {
		http.NotFound(w, r)
		return
	}
	// HLS is poll-based and holds no ref; touch() keeps the puller alive (and
	// starts it for an HLS-only audience) via the reaper's lastAccess window.
	st.touch()

	switch {
	case file == "index.m3u8":
		pl := st.Hub.HLSPlaylist()
		if pl == "" {
			dlog.Logf("hls", "id=%s playlist requested but no segments yet (warming up / off-air)", id)
			http.Error(w, "no segments yet", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/vnd.apple.mpegurl")
		w.Header().Set("Cache-Control", "no-store")
		writeResponse(w, "HLS playlist stream="+id, []byte(pl))

	case strings.HasSuffix(file, ".ts"):
		seq, err := strconv.Atoi(strings.TrimSuffix(file, ".ts"))
		if err != nil {
			http.NotFound(w, r)
			return
		}
		// Admin "send message" overlay for this viewer (one-shot): burn the text
		// banner into this one segment, then the signal is cleared. Applied before
		// encryption so the client still decrypts normally. ?c=<uuid> identifies
		// the viewer, ?vc=<codec> its video codec (from segment.php's token). These
		// bytes are this viewer's alone, so this path bypasses the shared cache
		// (both ways: it neither reads a cached segment nor poisons one).
		uuid := r.URL.Query().Get("c")
		if uuid != "" && m.signals.peek(uuid) {
			if sig, ok := m.signals.take(uuid); ok {
				data := st.Hub.HLSSegment(seq)
				if data == nil {
					http.NotFound(w, r)
					return
				}
				data = st.encryptSegment(m.overlaySegment(data, sig, r.URL.Query().Get("vc")))
				w.Header().Set("Content-Type", "video/mp2t")
				writeResponse(w, "HLS segment stream="+id, data)
				return
			}
		}
		// Assembled from the ring and encrypted ONCE per segment, then shared by
		// every viewer asking for it.
		data := st.hlsSegment(seq)
		if data == nil {
			dlog.Logf("hls", "id=%s segment %d not found (rolled out of window or never existed)", id, seq)
			http.NotFound(w, r)
			return
		}
		dlog.Logf("hls", "id=%s segment %d served (%dKB)", id, seq, len(data)/1024)
		w.Header().Set("Content-Type", "video/mp2t")
		writeResponse(w, "HLS segment stream="+id, data)

	default:
		http.NotFound(w, r)
	}
}
