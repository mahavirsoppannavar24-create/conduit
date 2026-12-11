package secrets

import (
	"context"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"sort"
	"strings"

	"github.com/conduitsync/conduit/internal/config"
)

// Local is a KeyProvider whose key-encryption keys come from environment
// variables (secrets.local.keys). Every listed key can unwrap; Current wraps.
//
// Wrapped keys are nonce || AES-256-GCM(KEK, DEK) with the key id as AAD, so
// a wrapped key relabelled with another key id fails to unwrap even if both
// ids referred to the same key material.
type Local struct {
	current string
	keys    map[string][]byte
	aeads   map[string]cipher.AEAD
}

var _ KeyProvider = (*Local)(nil)

// NewLocalKeyProvider reads every configured key. Each environment value
// must be the standard base64 encoding of exactly 32 bytes.
func NewLocalKeyProvider(cfg config.LocalSecret) (*Local, error) {
	if cfg.Current == "" {
		return nil, fmt.Errorf("secrets: secrets.local.current is not set")
	}
	if _, ok := cfg.Keys[cfg.Current]; !ok {
		return nil, fmt.Errorf("secrets: secrets.local.current %q is not listed in secrets.local.keys", cfg.Current)
	}
	l := &Local{current: cfg.Current, keys: map[string][]byte{}, aeads: map[string]cipher.AEAD{}}
	ids := make([]string, 0, len(cfg.Keys))
	for id := range cfg.Keys {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		if id == "" {
			return nil, fmt.Errorf("secrets: empty key id in secrets.local.keys")
		}
		raw, err := cfg.Keys[id].Value()
		if err != nil {
			return nil, fmt.Errorf("secrets: key %q: %w", id, err)
		}
		key, err := base64.StdEncoding.DecodeString(strings.TrimSpace(raw))
		if err != nil {
			// The value is never echoed: it is key material.
			return nil, fmt.Errorf("secrets: key %q (%s): value is not valid standard base64", id, cfg.Keys[id])
		}
		if len(key) != 32 {
			return nil, fmt.Errorf("secrets: key %q (%s): decoded length is %d bytes, want 32", id, cfg.Keys[id], len(key))
		}
		aead, err := newGCM(key)
		if err != nil {
			return nil, err
		}
		l.keys[id] = key
		l.aeads[id] = aead
	}
	return l, nil
}

// CurrentKeyID implements KeyProvider.
func (l *Local) CurrentKeyID() string { return l.current }

// KeyIDs lists the key ids the provider holds, sorted.
func (l *Local) KeyIDs() []string {
	out := make([]string, 0, len(l.keys))
	for id := range l.keys {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

// Wrap implements KeyProvider.
func (l *Local) Wrap(_ context.Context, dek []byte) (string, []byte, error) {
	if len(dek) != DEKSize {
		return "", nil, fmt.Errorf("secrets: data key must be %d bytes", DEKSize)
	}
	aead := l.aeads[l.current]
	nonce := make([]byte, NonceSize, NonceSize+DEKSize+aead.Overhead())
	if _, err := rand.Read(nonce); err != nil {
		return "", nil, fmt.Errorf("secrets: generate nonce: %w", err)
	}
	return l.current, aead.Seal(nonce, nonce, dek, wrapAAD(l.current)), nil
}

// Unwrap implements KeyProvider.
func (l *Local) Unwrap(_ context.Context, keyID string, wrapped []byte) ([]byte, error) {
	aead, ok := l.aeads[keyID]
	if !ok {
		return nil, fmt.Errorf("%w %q", ErrUnknownKey, keyID)
	}
	if len(wrapped) < NonceSize+aead.Overhead() {
		return nil, ErrDecrypt
	}
	dek, err := aead.Open(nil, wrapped[:NonceSize], wrapped[NonceSize:], wrapAAD(keyID))
	if err != nil {
		return nil, ErrDecrypt
	}
	return dek, nil
}

// DeriveKey implements KeyProvider. Derived keys change when the current
// key changes; purposes that need stability across rotation must not use it.
// OAuth state (valid 15 minutes) tolerates that: a rotation invalidates only
// authorization flows that are in progress.
func (l *Local) DeriveKey(_ context.Context, purpose string) ([]byte, error) {
	if purpose == "" {
		return nil, fmt.Errorf("secrets: DeriveKey needs a purpose")
	}
	return hkdf.Key(sha256.New, l.keys[l.current], nil, "conduit/v1/"+purpose, 32)
}

func wrapAAD(keyID string) []byte { return []byte("conduit/dek/" + keyID) }
