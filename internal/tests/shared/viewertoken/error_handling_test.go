package viewertoken

import (
	"bytes"
	"crypto/cipher"
	"errors"
	"log"
	"strings"
	"testing"
)

func TestLegacyCipherFailureRejectsTokenAndLogs(t *testing.T) {
	old, writer := newLegacyCipher, log.Writer()
	t.Cleanup(func() { newLegacyCipher = old; log.SetOutput(writer) })
	var logs bytes.Buffer
	log.SetOutput(&logs)
	newLegacyCipher = func([]byte) (cipher.Block, error) { return nil, errors.New("cipher unavailable") }
	if got := EncryptLegacy([]byte("secret payload"), []byte("secret key"), nil); got != "" {
		t.Fatal("token minted on cipher failure")
	}
	if plain, ok := decryptLegacy(make([]byte, 16), []byte("secret key"), nil); ok || plain != nil {
		t.Fatal("token accepted on cipher failure")
	}
	for _, want := range []string{"legacy encryption cipher", "legacy decryption cipher", "cipher unavailable"} {
		if !strings.Contains(logs.String(), want) {
			t.Fatalf("missing diagnosis %q: %s", want, logs.String())
		}
	}
	if strings.Contains(logs.String(), "secret") {
		t.Fatal("token material leaked into log")
	}
}
