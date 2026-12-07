package clusteragent

import (
	"bytes"
	"crypto/cipher"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"io"
	"testing"

	cc "github.com/Vateron-Media/XC_VM_Fanout/internal/agent/crypto"
)

type coverageAPIFailWriter struct {
	remaining int
	err       error
}

func (w *coverageAPIFailWriter) Write(b []byte) (int, error) {
	if w.remaining == 0 {
		return 0, w.err
	}
	w.remaining--
	return len(b), nil
}

type coverageAPIErrorReader struct{ err error }

func (r coverageAPIErrorReader) Read([]byte) (int, error) { return 0, r.err }

func TestCoverageAPIRelayFramesFailures(t *testing.T) {
	key := bytes.Repeat([]byte{9}, 32)
	sentinel := errors.New("fixture I/O failure")
	for _, fn := range []func() error{func() error { return copyRelayFrames(io.Discard, bytes.NewReader(nil), nil) }, func() error { return writeRelayFrames(io.Discard, nil, nil) }, func() error { return streamRelaySealed(io.Discard, bytes.NewReader(nil), nil) }} {
		if fn() == nil {
			t.Fatal("bad AES key accepted")
		}
	}
	old := relayNewGCM
	relayNewGCM = func(cipher.Block) (cipher.AEAD, error) { return nil, sentinel }
	defer func() { relayNewGCM = old }()
	for _, fn := range []func() error{func() error { return copyRelayFrames(io.Discard, bytes.NewReader(nil), key) }, func() error { return writeRelayFrames(io.Discard, nil, key) }, func() error { return streamRelaySealed(io.Discard, bytes.NewReader(nil), key) }} {
		if !errors.Is(fn(), sentinel) {
			t.Fatal("GCM construction failure lost")
		}
	}
	relayNewGCM = old
	for _, b := range [][]byte{{1}, binary.BigEndian.AppendUint32(nil, 1), binary.BigEndian.AppendUint32(nil, relayFrameMax+relayTag+1), append(binary.BigEndian.AppendUint32(nil, relayTag), 1)} {
		if copyRelayFrames(io.Discard, bytes.NewReader(b), key) == nil {
			t.Fatalf("invalid frame accepted %x", b)
		}
	}
	raw := sealFrames(key, []byte("secret"), relayFrameMax)
	if !errors.Is(copyRelayFrames(&coverageAPIFailWriter{err: sentinel}, bytes.NewReader(raw), key), sentinel) {
		t.Fatal("plaintext write failure lost")
	}
	for _, n := range []int{0, 1} {
		if !errors.Is(writeRelayFrames(&coverageAPIFailWriter{remaining: n, err: sentinel}, []byte("plain"), key), sentinel) {
			t.Fatal("frame write failure lost")
		}
		if !errors.Is(streamRelaySealed(&coverageAPIFailWriter{remaining: n, err: sentinel}, bytes.NewReader([]byte("plain")), key), sentinel) {
			t.Fatal("stream frame write failure lost")
		}
	}
	if !errors.Is(streamRelaySealed(io.Discard, coverageAPIErrorReader{sentinel}, key), sentinel) {
		t.Fatal("stream read failure lost")
	}
	_, st := newFake(t)
	sk, pub, _ := cc.NewX25519()
	st.NodeBoxSk = sk
	a := &Agent{Client: NewClient(st, "test")}
	live, _ := cc.Seal(pub, relaySealPurpose, relaySealContext(st.ServerID, 77), []byte("short"))
	if _, err := a.openLiveSealKey(base64.RawURLEncoding.EncodeToString(live), 77); err == nil {
		t.Fatal("short live key accepted")
	}
	file, _ := cc.Seal(pub, relaySealPurpose, fileSealContext(3, "ticket"), []byte("short"))
	if _, err := a.openFileSealKey(base64.RawURLEncoding.EncodeToString(file), 3, "ticket"); err == nil {
		t.Fatal("short file key accepted")
	}
}

func TestCoverageAPIRelayKeyFailures(t *testing.T) {
	fx, _ := newSealingFixture(t)
	p := fx.proxy
	fx.routes.byID[1] = serverRoute{seal: true}
	node := fx.routes.nodes[1]
	node.box = nil
	fx.routes.nodes[1] = node
	if _, _, err := p.sealKey(1, "context"); err == nil {
		t.Fatal("missing parent box key accepted")
	}
	node.box = make([]byte, 32)
	fx.routes.nodes[1] = node
	old := relayRandom
	sentinel := errors.New("entropy failure")
	relayRandom = func([]byte) (int, error) { return 0, sentinel }
	defer func() { relayRandom = old }()
	if _, _, err := p.sealKey(1, "context"); !errors.Is(err, sentinel) {
		t.Fatal("entropy failure lost", err)
	}
	relayRandom = old
	if _, _, err := p.sealKey(1, "context"); err == nil {
		t.Fatal("low order box key accepted")
	}
	fx.routes.mainSid = 1
	fx.a.Client.State.PanelBoxPub = nil
	if _, _, err := p.sealKey(1, "context"); err == nil {
		t.Fatal("missing MAIN box key accepted")
	}
	p = &RelayProxy{a: &Agent{ReplicaDir: t.TempDir()}}
	if _, _, err := p.sealKey(1, "context"); err == nil {
		t.Fatal("missing routes accepted")
	}
}
