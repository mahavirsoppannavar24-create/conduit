// Package secrets implements envelope encryption for credentials at rest.
//
// Every sealed record has its own random 256-bit data-encryption key (DEK).
// The payload is encrypted with AES-256-GCM under the DEK, with caller
// supplied additional authenticated data (AAD) that binds the ciphertext to
// its owner (the connection id for OAuth credentials), so a ciphertext copied
// to another row does not decrypt. The DEK itself is wrapped by a
// key-encryption key (KEK) held by a KeyProvider. Rotating the KEK only
// re-wraps DEKs (Rewrap); payloads are never re-encrypted.
//
// Failures are always errors: a wrong key, a tampered ciphertext, nonce,
// wrapped key or AAD never yields an empty or partial plaintext.
package secrets

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"fmt"
)

// KeyProvider holds key-encryption keys.
type KeyProvider interface {
	// CurrentKeyID names the key that Wrap uses.
	CurrentKeyID() string
	// Wrap encrypts a data key under the current key.
	Wrap(ctx context.Context, dek []byte) (keyID string, wrapped []byte, err error)
	// Unwrap decrypts a data key wrapped under keyID, which may be any key
	// the provider still holds (rotation).
	Unwrap(ctx context.Context, keyID string, wrapped []byte) ([]byte, error)
	// DeriveKey returns a 32-byte key for purpose (HKDF-SHA256 over the current KEK).
	DeriveKey(ctx context.Context, purpose string) ([]byte, error)
}

// Sealed is an envelope-encrypted payload as stored.
type Sealed struct {
	KeyID      string
	WrappedKey []byte
	Nonce      []byte
	Ciphertext []byte
}

const (
	// DEKSize is the data key length (AES-256).
	DEKSize = 32
	// NonceSize is the AES-GCM nonce length.
	NonceSize = 12
)

var (
	// ErrDecrypt reports that authenticated decryption failed: wrong key,
	// tampered ciphertext, nonce, wrapped key or AAD. The cause is
	// deliberately not distinguished.
	ErrDecrypt = errors.New("secrets: authenticated decryption failed")
	// ErrUnknownKey reports a key id the provider does not hold.
	ErrUnknownKey = errors.New("secrets: unknown key id")
)

// Seal encrypts plaintext under a fresh data key wrapped by kp's current key.
func Seal(ctx context.Context, kp KeyProvider, plaintext, aad []byte) (Sealed, error) {
	dek := make([]byte, DEKSize)
	if _, err := rand.Read(dek); err != nil {
		return Sealed{}, fmt.Errorf("secrets: generate data key: %w", err)
	}
	defer zero(dek)
	nonce := make([]byte, NonceSize)
	if _, err := rand.Read(nonce); err != nil {
		return Sealed{}, fmt.Errorf("secrets: generate nonce: %w", err)
	}
	aead, err := newGCM(dek)
	if err != nil {
		return Sealed{}, err
	}
	ct := aead.Seal(nil, nonce, plaintext, aad)
	keyID, wrapped, err := kp.Wrap(ctx, dek)
	if err != nil {
		return Sealed{}, fmt.Errorf("secrets: wrap data key: %w", err)
	}
	return Sealed{KeyID: keyID, WrappedKey: wrapped, Nonce: nonce, Ciphertext: ct}, nil
}

// Open decrypts s. aad must equal the value given to Seal.
func Open(ctx context.Context, kp KeyProvider, s Sealed, aad []byte) ([]byte, error) {
	if len(s.Nonce) != NonceSize {
		return nil, ErrDecrypt
	}
	dek, err := kp.Unwrap(ctx, s.KeyID, s.WrappedKey)
	if err != nil {
		if errors.Is(err, ErrUnknownKey) {
			return nil, err
		}
		return nil, ErrDecrypt
	}
	defer zero(dek)
	if len(dek) != DEKSize {
		return nil, ErrDecrypt
	}
	aead, err := newGCM(dek)
	if err != nil {
		return nil, err
	}
	pt, err := aead.Open(nil, s.Nonce, s.Ciphertext, aad)
	if err != nil {
		return nil, ErrDecrypt
	}
	return pt, nil
}

// Rewrap re-wraps the data key of s under kp's current key. The nonce and
// ciphertext are unchanged, so the payload is not re-encrypted and its AAD
// binding is preserved. changed is false when s already uses the current key.
func Rewrap(ctx context.Context, kp KeyProvider, s Sealed) (out Sealed, changed bool, err error) {
	if s.KeyID == kp.CurrentKeyID() {
		return s, false, nil
	}
	dek, err := kp.Unwrap(ctx, s.KeyID, s.WrappedKey)
	if err != nil {
		if errors.Is(err, ErrUnknownKey) {
			return Sealed{}, false, err
		}
		return Sealed{}, false, ErrDecrypt
	}
	defer zero(dek)
	if len(dek) != DEKSize {
		return Sealed{}, false, ErrDecrypt
	}
	keyID, wrapped, err := kp.Wrap(ctx, dek)
	if err != nil {
		return Sealed{}, false, fmt.Errorf("secrets: wrap data key: %w", err)
	}
	return Sealed{KeyID: keyID, WrappedKey: wrapped, Nonce: s.Nonce, Ciphertext: s.Ciphertext}, true, nil
}

func newGCM(key []byte) (cipher.AEAD, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("secrets: cipher: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("secrets: gcm: %w", err)
	}
	return aead, nil
}

// zero overwrites key material that is no longer needed. Go does not
// guarantee the memory was not copied, so this only narrows exposure.
func zero(b []byte) { clear(b) }
