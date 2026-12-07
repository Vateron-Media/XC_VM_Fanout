package viewertoken

import (
	"crypto/aes"
	"crypto/cipher"
	"fmt"
	"testing"
)

func TestCipherConfigurationAndCacheRotation(t *testing.T) {
	for _, tc := range []struct {
		key []byte
		tag int
	}{{[]byte("short"), sealTag}, {make([]byte, 32), 1}} {
		func() {
			defer func() {
				if recover() == nil {
					t.Error("invalid cipher configuration accepted")
				}
			}()
			newGCMWithTagSize(tc.key, tc.tag)
		}()
	}
	for i := 0; i < aeadCap+2; i++ {
		key := []byte(fmt.Sprintf("rotation-key-%d", i))
		ctx := []byte("context")
		a := aeadFor(key, ctx)
		nonce := make([]byte, a.NonceSize())
		encrypted := a.Seal(nil, nonce, []byte("payload"), nil)
		plain, err := a.Open(nil, nonce, encrypted, nil)
		if err != nil || string(plain) != "payload" {
			t.Fatal("cache returned incorrect cipher", err)
		}
	}
	if aeadSize.Load() > aeadCap {
		t.Fatal("cache did not rotate")
	}
}

func TestLegacyRejectsMixedPadding(t *testing.T) {
	key, ctx := []byte("key"), []byte("context")
	k, iv := legacyKeyIV(key, ctx)
	block, err := aes.NewCipher(k)
	if err != nil {
		t.Fatal(err)
	}
	plain := make([]byte, aes.BlockSize)
	plain[len(plain)-2] = 2
	plain[len(plain)-1] = 3
	raw := make([]byte, len(plain))
	cipher.NewCBCEncrypter(block, iv).CryptBlocks(raw, plain)
	if _, ok := decryptLegacy(raw, key, ctx); ok {
		t.Fatal("mixed PKCS7 padding accepted")
	}
}
