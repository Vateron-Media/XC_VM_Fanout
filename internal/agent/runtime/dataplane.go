package clusteragent

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	cc "github.com/Vateron-Media/XC_VM_Fanout/internal/agent/crypto"
)

// The data plane's two local helpers (plan, section 6.6), asked for by the
// node's PHP over the local socket while it serves a relay or file request:
//
//	POST /v1/nonce        {nonce}                              -> {fresh}
//	POST /v1/file_digest  {tid, owner_sid, size, sha256[, offset, total[, nonce]]} -> {header}
//
// Both are the node's own: no call to MAIN, nothing stored on disk.
//
//   - A parent verifying a child's relay or file request must see each nonce
//     once. MAIN has the cluster bus for that; a load balancer serving as a
//     parent has only its agent, so the window lives here.
//   - The owner of a file vouches for what it served with its node key, which
//     the agent holds and the node's PHP does not (Core\Cluster\Crypto\
//     FileDigest verifies the same document on the fetcher's side). It
//     vouches as this node only: owner_sid must be the node's own server id,
//     and iat is the agent's own reading of MAIN's clock (a caller's iat is
//     not signed).

// NonceWindow is how long a spent nonce is remembered: longer than the request
// window a signature is accepted in, so nothing replays inside it.
const NonceWindow = 180 * time.Second

// MaxNonces bounds each half of the window. A parent under a flood refuses
// rather than growing: a refused relay retries, an exhausted agent would not.
const MaxNonces = 100000

// nonceCache is a two-bucket set: the live bucket takes new nonces, the
// previous one is still consulted, and a rotation drops what is older than two
// windows. No goroutine and no timer — a bucket rotates on use.
type nonceCache struct {
	mu       sync.Mutex
	live     map[string]struct{}
	previous map[string]struct{}
	rotated  time.Time
	now      func() time.Time // tests
}

func newNonceCache() *nonceCache {
	return &nonceCache{live: map[string]struct{}{}, previous: map[string]struct{}{}}
}

// fresh reports whether this nonce has not been seen, and remembers it. A full
// bucket answers false (fail closed).
func (c *nonceCache) fresh(nonce string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	clock := time.Now
	if c.now != nil {
		clock = c.now
	}
	now := clock()
	if c.rotated.IsZero() {
		c.rotated = now
	}
	if now.Sub(c.rotated) >= NonceWindow {
		// One rotation covers any gap: everything older than the window is gone.
		if now.Sub(c.rotated) >= 2*NonceWindow {
			c.previous = map[string]struct{}{}
		} else {
			c.previous = c.live
		}
		c.live = map[string]struct{}{}
		c.rotated = now
	}
	if _, seen := c.live[nonce]; seen {
		return false
	}
	if _, seen := c.previous[nonce]; seen {
		return false
	}
	if len(c.live) >= MaxNonces {
		return false
	}
	c.live[nonce] = struct{}{}
	return true
}

// dataPlaneHandler serves the two routes; it answers 404 for anything else so
// the socket handler can fall through.
func (a *Agent) dataPlaneHandler(w http.ResponseWriter, r *http.Request) bool {
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/v1/nonce":
		a.serveNonce(w, r)
		return true
	case r.Method == http.MethodPost && r.URL.Path == "/v1/file_digest":
		a.serveFileDigest(w, r)
		return true
	case r.Method == http.MethodGet && r.URL.Path == "/xfile":
		a.serveXFile(w, r)
		return true
	case r.Method == http.MethodGet && r.URL.Path == "/stream/rtmp":
		a.serveRtmpNotify(w, r)
		return true
	case r.Method == http.MethodGet && r.URL.Path == "/admin/thumb":
		a.serveAdminThumb(w, r)
		return true
	case r.Method == http.MethodGet && r.URL.Path == "/admin/vod":
		a.serveAdminVOD(w, r)
		return true
	case r.Method == http.MethodGet && r.URL.Path == "/admin/timeshift":
		a.serveAdminTimeshift(w, r)
		return true
	case r.Method == http.MethodGet && r.URL.Path == "/admin/live":
		a.serveAdminLive(w, r)
		return true
	}
	return false
}

// readJSON decodes a bounded request body, answering 400 itself when it cannot.
func decodeBody(w http.ResponseWriter, r *http.Request, into any) bool {
	if err := json.NewDecoder(io.LimitReader(r.Body, 8<<10)).Decode(into); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return false
	}
	return true
}

var makeFileDigestDoc = cc.FileDigestDoc

func replyJSON(w http.ResponseWriter, doc map[string]any) {
	b, err := apiMarshal(doc)
	if err != nil {
		logRuntimeError(nil, "encode JSON response", err)
		http.Error(w, "JSON response unavailable", http.StatusInternalServerError)
		return
	}
	b = append(b, '\n')
	w.Header().Set("Content-Type", "application/json")
	n, err := w.Write(b)
	if err == nil && n != len(b) {
		err = io.ErrShortWrite
	}
	logRuntimeError(nil, "write JSON response", err)
}

func (a *Agent) serveNonce(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Nonce string `json:"nonce"`
	}
	if !decodeBody(w, r, &body) {
		return
	}
	// 16 bytes as hex, as the relay auth header carries it.
	if _, err := hex.DecodeString(body.Nonce); err != nil || len(body.Nonce) != 32 {
		http.Error(w, "bad nonce", http.StatusBadRequest)
		return
	}
	a.nonceOnce.Do(func() { a.nonces = newNonceCache() })
	replyJSON(w, map[string]any{"fresh": a.nonces.fresh(strings.ToLower(body.Nonce))})
}

func (a *Agent) serveFileDigest(w http.ResponseWriter, r *http.Request) {
	// An iat the caller sends (older PHP does) is read and not used. Offset
	// and total come together: a chunk of /xfile's (both), or a whole file
	// (neither). A chunk's nonce, the answered request's File-Auth one as
	// 32 hex, is signed in so the fetcher takes this answer for that request
	// alone; older PHP sends none.
	var body struct {
		Tid      string `json:"tid"`
		OwnerSid int64  `json:"owner_sid"`
		Size     int64  `json:"size"`
		Sha256   string `json:"sha256"`
		Offset   *int64 `json:"offset"`
		Total    *int64 `json:"total"`
		Nonce    string `json:"nonce"`
	}
	if !decodeBody(w, r, &body) {
		return
	}
	sum := strings.ToLower(body.Sha256)
	if _, err := hex.DecodeString(sum); err != nil || len(sum) != 64 || body.Size < 0 || body.OwnerSid <= 0 || body.Tid == "" || len(body.Tid) > 64 ||
		(body.Offset == nil) != (body.Total == nil) || (body.Offset != nil && (*body.Offset < 0 || *body.Total < *body.Offset+body.Size)) ||
		(body.Nonce != "" && (body.Offset == nil || len(body.Nonce) != 32 || !isLowerHex(body.Nonce))) {
		http.Error(w, "bad digest fields", http.StatusBadRequest)
		return
	}
	if len(a.Client.State.NodeSignSeed) != ed25519.SeedSize {
		http.Error(w, "no node key", http.StatusServiceUnavailable)
		return
	}
	// The node key speaks for this node alone: a digest naming another owner
	// would let whoever reaches this socket vouch, in this node's name, for a
	// file another node serves.
	if body.OwnerSid != a.Client.State.ServerID {
		http.Error(w, "owner_sid is not this node", http.StatusForbidden)
		return
	}
	// Stamped on MAIN's clock, which every node's times are judged on (the
	// node's own clock is the one nothing vouches for), as this agent last
	// measured it; the caller's clock is not asked.
	iat := a.Client.MainNowMs() / 1000
	doc, err := makeFileDigestDoc(body.Tid, body.OwnerSid, body.Size, sum, iat, body.Offset, body.Total, body.Nonce)
	if err != nil {
		logRuntimeError(a.Logf, "encode file digest", err)
		http.Error(w, "file digest unavailable", http.StatusServiceUnavailable)
		return
	}
	sig := cc.SignNode(a.Client.State.SignKey(), "digest", doc)
	replyJSON(w, map[string]any{"header": base64.RawURLEncoding.EncodeToString(doc) + "." + base64.RawURLEncoding.EncodeToString(sig)})
}

// isLowerHex reports whether s is lowercase hex, as the panel sends it.
func isLowerHex(s string) bool {
	for _, r := range s {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return true
}
