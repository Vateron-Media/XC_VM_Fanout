package clusteragent

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"

	cc "github.com/Vateron-Media/XC_VM_Fanout/internal/agent/crypto"
)

// AEAD-framed relays (the panel's D11, its RelaySeal): what a parent sends a
// child that relays one of its streams is sealed, so a passive observer reads
// nothing and an active one changes, drops or reorders nothing undetected.
//
// The child picks a fresh 32-byte session key per connect and SEALs it to the
// parent's box key (purpose "relay", context "relay|<parent>|<stream>"): the
// node's, from the signed node list, or MAIN's panel box key. It goes in the
// target as rk=<base64url>, which the relay proof signs. The parent answers
// with X-XCVM-Relay-Seal: v1 and frames its bytes:
//
//	u32 len ‖ AES-256-GCM(key, nonce = 0⁴ ‖ u64 counter from 0, aad "xcvm relay v1")
//
// each frame's plaintext at most 64 KiB. A parent the servers section marks as
// sealing (relay_seal) is taken sealed only: an unsealed answer, or a frame
// that does not open, ends the read. A file chunk from such an owner (/xfile)
// is fetched the same way, under fileSealContext, and its digest checked over
// the plaintext.

const (
	relaySealPurpose = "relay"
	relaySealParam   = "rk"
	relaySealHeader  = "X-XCVM-Relay-Seal"
	relaySealVersion = "v1"
	relayFrameMax    = 64 << 10
	relayTag         = 16
)

var relayAAD = []byte("xcvm relay v1")

// Constructors stay replaceable so failures can be exercised without changing process crypto settings.
var relayNewGCM = cipher.NewGCM
var relayRandom = rand.Read

func relaySealContext(parent, stream int64) string {
	return fmt.Sprintf("relay|%d|%d", parent, stream)
}

// fileSealContext binds a file chunk's key to its owner and file ticket (/xfile).
func fileSealContext(owner int64, tid string) string {
	return fmt.Sprintf("file|%d|%s", owner, tid)
}

// sealKey is a fresh session key for a request to server sid under context,
// and the sealed form the target carries; nil when the server does not seal.
func (p *RelayProxy) sealKey(sid int64, context string) (key []byte, sealed string, err error) {
	rt, err := p.serverRoutes()
	if err != nil {
		return nil, "", err
	}
	if !rt.byID[sid].seal {
		return nil, "", nil
	}
	var pub []byte
	if sid == rt.mainSid {
		pub = p.a.Client.State.PanelBoxPub
	} else if n, ok := rt.nodes[sid]; ok && n.state == "active" {
		pub = n.box
	}
	if len(pub) != 32 {
		return nil, "", fmt.Errorf("no box key for server %d", sid)
	}
	key = make([]byte, 32)
	if _, err := relayRandom(key); err != nil {
		return nil, "", err
	}
	b, err := cc.Seal(pub, relaySealPurpose, context, key)
	if err != nil {
		return nil, "", err
	}
	return key, base64.RawURLEncoding.EncodeToString(b), nil
}

// copyRelayFrames writes the plaintext of the frames read from r to w,
// flushing each: nil at a clean end between frames, else why it stopped.
func copyRelayFrames(w io.Writer, r io.Reader, key []byte) error {
	block, err := aes.NewCipher(key)
	if err != nil {
		return err
	}
	gcm, err := relayNewGCM(block)
	if err != nil {
		return err
	}
	fl, _ := w.(http.Flusher)
	var hdr [4]byte
	nonce := make([]byte, gcm.NonceSize())
	buf := make([]byte, relayFrameMax+relayTag)
	for counter := uint64(0); ; counter++ {
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
		n := binary.BigEndian.Uint32(hdr[:])
		if n < relayTag || n > relayFrameMax+relayTag {
			return errors.New("a frame of the wrong length")
		}
		if _, err := io.ReadFull(r, buf[:n]); err != nil {
			return err
		}
		binary.BigEndian.PutUint64(nonce[4:], counter)
		pt, err := gcm.Open(buf[:0], nonce, buf[:n], relayAAD)
		if err != nil {
			return errors.New("a frame does not open")
		}
		if _, err := w.Write(pt); err != nil {
			return err
		}
		if fl != nil {
			fl.Flush()
		}
	}
}

// writeRelayFrames is the owner side of copyRelayFrames: it seals plaintext
// into AES-256-GCM frames of at most relayFrameMax bytes each —
//
//	u32 len ‖ GCM(key, nonce = 0⁴ ‖ u64 counter from 0, aad "xcvm relay v1")
//
// so a sealing owner's /xfile chunk reads back under the fetcher's reader. An
// empty body is zero frames (no trailing empty frame); frame boundaries need
// not match the panel's, only the format.
func writeRelayFrames(w io.Writer, plaintext, key []byte) error {
	block, err := aes.NewCipher(key)
	if err != nil {
		return err
	}
	gcm, err := relayNewGCM(block)
	if err != nil {
		return err
	}
	nonce := make([]byte, gcm.NonceSize())
	var hdr [4]byte
	for counter := uint64(0); len(plaintext) > 0; counter++ {
		n := len(plaintext)
		if n > relayFrameMax {
			n = relayFrameMax
		}
		binary.BigEndian.PutUint64(nonce[4:], counter)
		ct := gcm.Seal(nil, nonce, plaintext[:n], relayAAD)
		binary.BigEndian.PutUint32(hdr[:], uint32(len(ct)))
		if _, err := w.Write(hdr[:]); err != nil {
			return err
		}
		if _, err := w.Write(ct); err != nil {
			return err
		}
		plaintext = plaintext[n:]
	}
	return nil
}

// streamRelaySealed frames r into a continuous AES-256-GCM relay stream on w —
// the owner side of copyRelayFrames for a live, unbounded body (the /admin/live
// TS relay). One frame per read, flushed, with the GCM counter MONOTONIC across
// the whole stream: a per-chunk writeRelayFrames would reset the counter to 0
// on each call and desync the fetcher's reader, so the framing is inlined here
// with a single counter that advances only on a frame actually written (a
// 0-byte read emits nothing). Ends at r's EOF.
func streamRelaySealed(w io.Writer, r io.Reader, key []byte) error {
	block, err := aes.NewCipher(key)
	if err != nil {
		return err
	}
	gcm, err := relayNewGCM(block)
	if err != nil {
		return err
	}
	fl, _ := w.(http.Flusher)
	nonce := make([]byte, gcm.NonceSize())
	var hdr [4]byte
	buf := make([]byte, relayFrameMax)
	counter := uint64(0)
	for {
		n, rerr := r.Read(buf)
		if n > 0 {
			binary.BigEndian.PutUint64(nonce[4:], counter)
			ct := gcm.Seal(nil, nonce, buf[:n], relayAAD)
			binary.BigEndian.PutUint32(hdr[:], uint32(len(ct)))
			if _, err := w.Write(hdr[:]); err != nil {
				return err
			}
			if _, err := w.Write(ct); err != nil {
				return err
			}
			if fl != nil {
				fl.Flush()
			}
			counter++
		}
		if rerr != nil {
			if rerr == io.EOF {
				return nil
			}
			return rerr
		}
	}
}

// openLiveSealKey opens the ?rk= session key a child sealed to this node's box
// key for a live relay: purpose "relay", context relaySealContext(this node's
// server id, stream) — the live analog of openFileSealKey.
func (a *Agent) openLiveSealKey(sealedB64 string, streamID int64) ([]byte, error) {
	blob, err := base64.RawURLEncoding.DecodeString(sealedB64)
	if err != nil {
		return nil, err
	}
	key, err := cc.Open(a.Client.State.NodeBoxSk, relaySealPurpose, relaySealContext(a.Client.State.ServerID, streamID), blob)
	if err != nil {
		return nil, err
	}
	if len(key) != 32 {
		return nil, errors.New("relay-seal key is not 32 bytes")
	}
	return key, nil
}

// openFileSealKey opens the ?rk= session key a fetcher sealed to this node's
// box key for a file chunk: purpose "relay", context fileSealContext(owner,
// tid). Errors on a bad base64, a seal that does not open, or a key that is
// not 32 bytes.
func (a *Agent) openFileSealKey(sealedB64 string, owner int64, tid string) ([]byte, error) {
	blob, err := base64.RawURLEncoding.DecodeString(sealedB64)
	if err != nil {
		return nil, err
	}
	key, err := cc.Open(a.Client.State.NodeBoxSk, relaySealPurpose, fileSealContext(owner, tid), blob)
	if err != nil {
		return nil, err
	}
	if len(key) != 32 {
		return nil, errors.New("relay-seal key is not 32 bytes")
	}
	return key, nil
}
