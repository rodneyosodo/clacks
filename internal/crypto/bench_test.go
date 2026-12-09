package crypto

import (
	"strings"
	"testing"
)

func benchKey() [32]byte {
	var k [32]byte
	for i := range k {
		k[i] = byte(i + 1)
	}

	return k
}

func BenchmarkEncrypt(b *testing.B) {
	k := benchKey()
	pt := []byte(strings.Repeat("hello world ", 512))
	aad := []byte("id|host|opencode|0")
	b.ReportAllocs()
	for b.Loop() {
		if _, _, err := Encrypt(k, aad, pt); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDecrypt(b *testing.B) {
	k := benchKey()
	pt := []byte(strings.Repeat("hello world ", 512))
	aad := []byte("id|host|opencode|0")
	nonce, ct, err := Encrypt(k, aad, pt)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := Decrypt(k, aad, nonce, ct); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkAAD(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		_ = AAD("0192abc0-0000-7000-8000-000000000000", "host-1", "opencode", 12345)
	}
}
