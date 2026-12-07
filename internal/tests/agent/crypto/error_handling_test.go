package clustercrypto

import (
	"bytes"
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestDigestEncodeFailureReturnsNoDocument(t *testing.T) {
	old := encodeFileDigest
	t.Cleanup(func() { encodeFileDigest = old })
	want := errors.New("encoder unavailable")
	encodeFileDigest = func(*json.Encoder, any) error { return want }
	got, err := FileDigestDoc("ticket", 1, 0, hex.EncodeToString(make([]byte, 32)), 1, nil, nil, "")
	if got != nil || !errors.Is(err, want) {
		t.Fatalf("unsigned document on failure: %q %v", got, err)
	}
}

func TestRelayParseFailuresRejectAuthentication(t *testing.T) {
	private := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{1}, 32))
	now := time.Now().UnixMilli()
	header, err := RelayAuthHeader(private, "ticket", "GET", "/resource", now, make([]byte, 16))
	if err != nil {
		t.Fatal(err)
	}
	oldParse, oldDecode := parseRelayTimestamp, decodeRelayNonce
	t.Cleanup(func() { parseRelayTimestamp = oldParse; decodeRelayNonce = oldDecode })
	parseRelayTimestamp = func(string, int, int) (int64, error) { return 0, errors.New("timestamp parser failure") }
	if _, _, ok := VerifyRelayAuth(private.Public().(ed25519.PublicKey), header, "ticket", "GET", "/resource", now); ok {
		t.Fatal("timestamp parse failure accepted")
	}
	parseRelayTimestamp = oldParse
	decodeRelayNonce = func(string) ([]byte, error) { return nil, errors.New("nonce decoder failure") }
	if _, _, ok := VerifyRelayAuth(private.Public().(ed25519.PublicKey), header, "ticket", "GET", "/resource", now); ok {
		t.Fatal("nonce parse failure accepted")
	}
	if strings.Contains(header, "parser failure") {
		t.Fatal("diagnostic leaked into authentication")
	}
}
