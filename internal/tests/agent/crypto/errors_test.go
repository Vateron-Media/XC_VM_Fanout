package clustercrypto

import (
	"bytes"
	"crypto/cipher"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
)

type failedRandom struct{}

func (failedRandom) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }
func mustPanic(t *testing.T, f func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic")
		}
	}()
	f()
}

func TestRandomCryptoAndInputRejection(t *testing.T) {
	sk, pub, err := NewX25519()
	if err != nil || len(sk) != 32 || len(pub) != 32 {
		t.Fatalf("keygen: %v", err)
	}
	sealed, err := Seal(pub, "test", "context", []byte("secret"))
	if err != nil {
		t.Fatal(err)
	}
	if pt, err := Open(sk, "test", "context", sealed); err != nil || string(pt) != "secret" {
		t.Fatalf("roundtrip: %q %v", pt, err)
	}
	key := bytes.Repeat([]byte{7}, 32)
	boxed, err := Box(key, []byte("ctx"), []byte("body"))
	if err != nil {
		t.Fatal(err)
	}
	if pt, err := Unbox(key, []byte("ctx"), boxed); err != nil || string(pt) != "body" {
		t.Fatalf("box: %q %v", pt, err)
	}
	for _, b := range [][]byte{nil, []byte("bad"), append([]byte("bad"), boxed[3:]...)} {
		if _, err := Unbox(key, nil, b); !errors.Is(err, ErrOpen) {
			t.Fatalf("unbox malformed: %v", err)
		}
	}
	if _, err := BoxWith(nil, make([]byte, 12), nil, nil); err == nil {
		t.Fatal("short box key")
	}
	if _, err := SealWith(sk, nil, pub, "", "", nil); err == nil {
		t.Fatal("short nonce")
	}
	if _, err := SealWith(sk, make([]byte, 12), make([]byte, 32), "", "", nil); err == nil {
		t.Fatal("low order recipient")
	}
	if _, err := X25519Public(nil); err == nil {
		t.Fatal("short secret")
	}
	if _, err := x25519(nil, pub); err == nil {
		t.Fatal("short private key")
	}
	if _, err := x25519(sk, nil); err == nil {
		t.Fatal("short public key")
	}
	if _, err := gcm(nil); err == nil {
		t.Fatal("invalid AES key")
	}
	for _, b := range [][]byte{nil, append([]byte("bad"), sealed[3:]...), append([]byte("xs1"), make([]byte, len(sealed)-3)...)} {
		if _, err := Open(sk, "test", "context", b); !errors.Is(err, ErrOpen) {
			t.Fatalf("open malformed: %v", err)
		}
	}
	original := rand.Reader
	defer func() { rand.Reader = original }()
	rand.Reader = failedRandom{}
	if _, err := Box(key, nil, nil); err == nil {
		t.Fatal("box ignored entropy failure")
	}
	if _, _, err := NewX25519(); err == nil {
		t.Fatal("keygen ignored entropy failure")
	}
	if _, err := Seal(pub, "", "", nil); err == nil {
		t.Fatal("seal ignored key entropy failure")
	}
	rand.Reader = io.MultiReader(bytes.NewReader(make([]byte, 32)), failedRandom{})
	if _, err := Seal(pub, "", "", nil); err == nil {
		t.Fatal("seal ignored nonce entropy failure")
	}
}

func TestCanonicalAndSignatureRejections(t *testing.T) {
	for _, r := range []Request{{Path: "/wrong", Nonce: make([]byte, 16)}, {Path: PathPrefix + "health?x", Nonce: make([]byte, 16)}, {Path: PathPrefix + "health"}} {
		if _, err := RequestContext(r); err == nil {
			t.Fatal("invalid context accepted")
		}
	}
	if _, err := ResponseContext(nil, 200, "", 0, nil); err == nil {
		t.Fatal("short response nonce")
	}
	if !bytes.Equal(SHA256([]byte("x")), sum256([]byte("x"))) {
		t.Fatal("hash")
	}
	if len(HKDF([]byte("secret"), nil, nil, 32)) != 32 {
		t.Fatal("HKDF")
	}
	mustPanic(t, func() { HKDF(nil, nil, nil, 33) })
	private := ed25519.NewKeyFromSeed(make([]byte, 32))
	mustPanic(t, func() { SignNode(private, "unknown", nil) })
	if VerifyNode(nil, "relay", nil, nil) {
		t.Fatal("short public key")
	}
	if _, err := RelayAuthMessage("", "", "", 0, nil); err == nil {
		t.Fatal("short relay nonce")
	}
	if _, err := RelayAuthMessage("", "", "", -1, make([]byte, 16)); err == nil {
		t.Fatal("negative relay time")
	}
	if _, err := RelayAuthHeader(private, "", "", "", 0, nil); err == nil {
		t.Fatal("header ignored bad nonce")
	}
	if _, _, ok := VerifyRelayAuth(private.Public().(ed25519.PublicKey), "bad", "", "", "", 0); ok {
		t.Fatal("bad relay header")
	}
}

func TestSignedDocumentMalformedFields(t *testing.T) {
	private := ed25519.NewKeyFromSeed(make([]byte, 32))
	pub := private.Public().(ed25519.PublicKey)
	signed := func(tag, doc string) string {
		return JoinSigned([]byte(doc), ed25519.Sign(private, PanelSigInput(tag, []byte(doc))))
	}
	digest := `{"v":1,"typ":"xcvm-file-digest","tid":"t","owner_sid":1,"size":0,"sha256":"` + strings.Repeat("a", 64) + `","iat":1}`
	for _, doc := range []string{"{", strings.Replace(digest, `"v":1`, `"v":2`, 1), strings.Replace(digest, `"size":0`, `"size":0.0`, 1), strings.Replace(digest, `"size":0`, `"size":"0"`, 1), strings.TrimSuffix(digest, "}") + `,"offset":null,"total":1}`, strings.TrimSuffix(digest, "}") + `,"offset":0,"total":null}`, strings.TrimSuffix(digest, "}") + `,"offset":-1,"total":1}`} {
		if _, ok := VerifyFileDigest(signed("dig", doc), "t", pub, nil); ok {
			t.Fatalf("digest accepted %s", doc)
		}
	}
	if _, ok := VerifyFileDigest("bad", "t", pub, nil); ok {
		t.Fatal("malformed digest")
	}
	for _, d := range []FileDigest{{Iat: -1}, {Iat: 1 << 41}} {
		if d.Answers(nil, 0) {
			t.Fatal("invalid digest age")
		}
	}
	for _, wire := range []string{"", "a.a", "=.AA", "AA.", strings.Repeat("a", 10) + ".AA"} {
		if _, _, ok := SplitSigned(wire, 8); ok {
			t.Fatalf("malformed wire: %s", wire)
		}
	}
	for _, doc := range []string{"{", `{"v":1} {}`, `{"v":2,"typ":"xcvm-relay","tid":"x","iat":1,"exp":2}`} {
		if _, ok := VerifyTicket(pub, "rly", signed("rly", doc), 1); ok {
			t.Fatalf("ticket accepted %s", doc)
		}
	}
	if _, ok := VerifyTicket(pub, "unknown", "", 0); ok {
		t.Fatal("unknown ticket")
	}
	ticket := &Ticket{Fields: map[string]json.RawMessage{"number": json.RawMessage("1"), "bad": json.RawMessage("true")}}
	if _, ok := ticket.Int("missing"); ok {
		t.Fatal("missing int")
	}
	if _, ok := ticket.String("missing"); ok {
		t.Fatal("missing string")
	}
	if _, ok := ticket.String("number"); ok {
		t.Fatal("nonstring")
	}
	for _, raw := range []string{"", "1.0", "1e2", "true", "["} {
		if _, ok := jsonInt(json.RawMessage(raw)); ok {
			t.Fatalf("not integer: %s", raw)
		}
	}
}

func TestOpenTokenRejectsAuthenticatedMalformedBodies(t *testing.T) {
	sk, pub, err := NewX25519()
	if err != nil {
		t.Fatal(err)
	}
	private := ed25519.NewKeyFromSeed(make([]byte, 32))
	panel := private.Public().(ed25519.PublicKey)
	wrap := func(body []byte) []byte {
		sealed, err := Seal(pub, "token", "node", body)
		if err != nil {
			t.Fatal(err)
		}
		return sealed
	}
	docbody := func(doc string) []byte {
		b := make([]byte, 4)
		binary.BigEndian.PutUint32(b, uint32(len(doc)))
		b = append(b, doc...)
		return append(b, ed25519.Sign(private, PanelSigInput("tok", []byte(doc)))...)
	}
	for _, body := range [][]byte{nil, make([]byte, 4), docbody("{"), docbody(`{"v":2}`), docbody(`{"v":1,"typ":"xcvm-token","node_uuid":"node","token":"bad"}`), docbody(`{"v":1,"typ":"xcvm-token","node_uuid":"node","token":"aa"}`)} {
		if _, _, err := OpenToken(sk, panel, "node", wrap(body)); err == nil {
			t.Fatalf("accepted token %s", body)
		}
	}
	if _, _, err := OpenToken(sk, panel, "node", nil); err == nil {
		t.Fatal("accepted unsealed token")
	}
}

func TestAEADConstructorFailuresRemainErrors(t *testing.T) {
	original := newGCM
	defer func() { newGCM = original }()
	newGCM = func(cipher.Block) (cipher.AEAD, error) { return nil, errors.New("AEAD unavailable") }
	key := bytes.Repeat([]byte{1}, 32)
	if _, err := BoxWith(key, make([]byte, 12), nil, nil); err == nil {
		t.Fatal("Box ignored constructor error")
	}
	if _, err := Unbox(key, nil, append([]byte("xb1"), make([]byte, BoxOverhead-3)...)); !errors.Is(err, ErrOpen) {
		t.Fatalf("Unbox error %v", err)
	}
	pub, err := X25519Public(key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := SealWith(key, make([]byte, 12), pub, "", "", nil); err == nil {
		t.Fatal("Seal ignored constructor error")
	}
	blob := append([]byte("xs1"), pub...)
	blob = append(blob, make([]byte, SealOverhead-35)...)
	if _, err := Open(key, "", "", blob); !errors.Is(err, ErrOpen) {
		t.Fatalf("Open error %v", err)
	}
}

func TestX25519ProviderFailuresRemainErrors(t *testing.T) {
	original := x25519Public
	defer func() { x25519Public = original }()
	x25519Public = func([]byte) ([]byte, error) { return nil, errors.New("X25519 unavailable") }
	key := bytes.Repeat([]byte{1}, 32)
	pub, err := X25519Public(key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := SealWith(key, make([]byte, 12), pub, "", "", nil); err == nil {
		t.Fatal("Seal ignored provider error")
	}
	blob := append([]byte("xs1"), pub...)
	blob = append(blob, make([]byte, SealOverhead-35)...)
	if _, err := Open(key, "", "", blob); !errors.Is(err, ErrOpen) {
		t.Fatalf("Open error %v", err)
	}
}
