package crypto

import (
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"fmt"
	"strconv"
	"sync"

	"github.com/tyler-smith/go-bip39"
	"golang.org/x/crypto/chacha20poly1305"
)

const KeyLen = 32

// NewKey generates a random 32-byte key.
func NewKey() ([32]byte, error) {
	var k [32]byte
	if _, err := rand.Read(k[:]); err != nil {
		return k, err
	}

	return k, nil
}

// ToMnemonic encodes a key as a BIP39 mnemonic (24 words for 256 bits).
func ToMnemonic(key [32]byte) (string, error) {
	return bip39.NewMnemonic(key[:])
}

// KeyFromMnemonic decodes a mnemonic back to a 32-byte key.
func KeyFromMnemonic(mnemonic string) ([32]byte, error) {
	var k [32]byte
	entropy, err := bip39.EntropyFromMnemonic(mnemonic)
	if err != nil {
		return k, err
	}
	if len(entropy) != KeyLen {
		return k, fmt.Errorf("bad entropy length %d", len(entropy))
	}
	copy(k[:], entropy)

	return k, nil
}

// aeadFor returns a cached AEAD for key. A sync encrypts/decrypts thousands
// of records under one key, but NewX re-derives the subkey (HChaCha20) on
// every call. The pool hands each caller its own holder between Get and Put,
// so no AEAD instance is ever used concurrently, and the common case (same
// key as last time) skips the derivation entirely.
type aeadHolder struct {
	key [32]byte
	a   cipher.AEAD
}

var aeadPool = sync.Pool{New: func() any { return &aeadHolder{} }}

func aeadFor(key [32]byte) (cipher.AEAD, *aeadHolder, error) {
	h, ok := aeadPool.Get().(*aeadHolder)
	if !ok {
		h = &aeadHolder{}
	}
	if h.a != nil && h.key == key {
		return h.a, h, nil
	}
	a, err := chacha20poly1305.NewX(key[:])
	if err != nil {
		aeadPool.Put(h)

		return nil, nil, err
	}
	h.key, h.a = key, a

	return a, h, nil
}

// Encrypt encrypts plaintext with AAD, returning nonce and ciphertext.
func Encrypt(key [32]byte, aad, plaintext []byte) ([]byte, []byte, error) {
	a, h, err := aeadFor(key)
	if err != nil {
		return nil, nil, err
	}
	nonce := make([]byte, a.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		aeadPool.Put(h)

		return nil, nil, err
	}
	// Pre-size the destination so Seal does not grow it by appends.
	ciphertext := a.Seal(make([]byte, 0, len(plaintext)+a.Overhead()), nonce, plaintext, aad)
	aeadPool.Put(h)

	return nonce, ciphertext, nil
}

// Decrypt verifies AAD and decrypts.
func Decrypt(key [32]byte, aad, nonce, ciphertext []byte) ([]byte, error) {
	a, h, err := aeadFor(key)
	if err != nil {
		return nil, err
	}
	defer aeadPool.Put(h)
	if len(nonce) != a.NonceSize() {
		return nil, errors.New("bad nonce size")
	}

	return a.Open(make([]byte, 0, len(ciphertext)), nonce, ciphertext, aad)
}

// AAD builds the additional authenticated data for a record:
// id|host|tag|idx (decimal). Built by appending rather than fmt.Sprintf:
// this runs per record and fmt's reflection dominated small-record cost.
func AAD(id, host, tag string, idx uint64) []byte {
	b := make([]byte, 0, len(id)+len(host)+len(tag)+24)
	b = append(b, id...)
	b = append(b, '|')
	b = append(b, host...)
	b = append(b, '|')
	b = append(b, tag...)
	b = append(b, '|')
	b = strconv.AppendUint(b, idx, 10)

	return b
}
