package secrets_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"strings"
	"testing"

	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/secrets"
)

func randomKey(t *testing.T) string {
	t.Helper()
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return base64.StdEncoding.EncodeToString(b)
}

// provider builds a Local provider from env-backed keys; keys maps id to the
// environment variable value.
func provider(t *testing.T, current string, keys map[string]string) *secrets.Local {
	t.Helper()
	cfg := config.LocalSecret{Current: current, Keys: map[string]config.Secret{}}
	for id, v := range keys {
		env := "CONDUIT_TEST_KEK_" + strings.ToUpper(id) + "_" + strings.ReplaceAll(t.Name(), "/", "_")
		t.Setenv(env, v)
		cfg.Keys[id] = config.Secret{Env: env}
	}
	kp, err := secrets.NewLocalKeyProvider(cfg)
	if err != nil {
		t.Fatalf("NewLocalKeyProvider: %v", err)
	}
	return kp
}

func TestSealOpenRoundTrip(t *testing.T) {
	ctx := context.Background()
	kp := provider(t, "k1", map[string]string{"k1": randomKey(t)})
	pt := []byte(`{"access_token":"at-secret","refresh_token":"rt-secret"}`)
	aad := []byte("books")
	s, err := secrets.Seal(ctx, kp, pt, aad)
	if err != nil {
		t.Fatal(err)
	}
	if s.KeyID != "k1" || len(s.Nonce) != secrets.NonceSize || len(s.WrappedKey) == 0 {
		t.Fatalf("unexpected envelope: key=%q nonce=%d wrapped=%d", s.KeyID, len(s.Nonce), len(s.WrappedKey))
	}
	if bytes.Contains(s.Ciphertext, []byte("at-secret")) || bytes.Contains(s.Ciphertext, []byte("rt-secret")) {
		t.Fatal("ciphertext contains plaintext")
	}
	got, err := secrets.Open(ctx, kp, s, aad)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, pt) {
		t.Fatalf("round trip mismatch: %q", got)
	}
	// Two seals of the same plaintext use different data keys and nonces.
	s2, err := secrets.Seal(ctx, kp, pt, aad)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(s.Ciphertext, s2.Ciphertext) || bytes.Equal(s.WrappedKey, s2.WrappedKey) {
		t.Fatal("sealing is deterministic")
	}
}

func TestOpenFailures(t *testing.T) {
	ctx := context.Background()
	kp := provider(t, "k1", map[string]string{"k1": randomKey(t)})
	aad := []byte("books")
	s, err := secrets.Seal(ctx, kp, []byte("payload"), aad)
	if err != nil {
		t.Fatal(err)
	}
	flip := func(b []byte, i int) []byte {
		c := append([]byte(nil), b...)
		c[i%len(c)] ^= 0x01
		return c
	}
	cases := map[string]struct {
		s   secrets.Sealed
		aad []byte
	}{
		"tampered ciphertext":     {secrets.Sealed{KeyID: s.KeyID, WrappedKey: s.WrappedKey, Nonce: s.Nonce, Ciphertext: flip(s.Ciphertext, 3)}, aad},
		"truncated ciphertext":    {secrets.Sealed{KeyID: s.KeyID, WrappedKey: s.WrappedKey, Nonce: s.Nonce, Ciphertext: s.Ciphertext[:len(s.Ciphertext)-1]}, aad},
		"tampered wrapped key":    {secrets.Sealed{KeyID: s.KeyID, WrappedKey: flip(s.WrappedKey, 20), Nonce: s.Nonce, Ciphertext: s.Ciphertext}, aad},
		"tampered wrap nonce":     {secrets.Sealed{KeyID: s.KeyID, WrappedKey: flip(s.WrappedKey, 0), Nonce: s.Nonce, Ciphertext: s.Ciphertext}, aad},
		"tampered nonce":          {secrets.Sealed{KeyID: s.KeyID, WrappedKey: s.WrappedKey, Nonce: flip(s.Nonce, 5), Ciphertext: s.Ciphertext}, aad},
		"short nonce":             {secrets.Sealed{KeyID: s.KeyID, WrappedKey: s.WrappedKey, Nonce: s.Nonce[:8], Ciphertext: s.Ciphertext}, aad},
		"different aad":           {s, []byte("crm")},
		"missing aad":             {s, nil},
		"empty wrapped key":       {secrets.Sealed{KeyID: s.KeyID, Nonce: s.Nonce, Ciphertext: s.Ciphertext}, aad},
		"ciphertext of other row": {secrets.Sealed{KeyID: s.KeyID, WrappedKey: s.WrappedKey, Nonce: s.Nonce, Ciphertext: mustSeal(t, kp, aad).Ciphertext}, aad},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			pt, err := secrets.Open(ctx, kp, c.s, c.aad)
			if !errors.Is(err, secrets.ErrDecrypt) {
				t.Fatalf("want ErrDecrypt, got %v", err)
			}
			if pt != nil {
				t.Fatal("plaintext returned on failure")
			}
		})
	}
}

func mustSeal(t *testing.T, kp secrets.KeyProvider, aad []byte) secrets.Sealed {
	t.Helper()
	s, err := secrets.Seal(context.Background(), kp, []byte("payload"), aad)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestWrongKey(t *testing.T) {
	ctx := context.Background()
	a := provider(t, "k1", map[string]string{"k1": randomKey(t)})
	s := mustSeal(t, a, []byte("x"))

	// Same key id, different key material.
	b := provider(t, "k1", map[string]string{"k1": randomKey(t)})
	if _, err := secrets.Open(ctx, b, s, []byte("x")); !errors.Is(err, secrets.ErrDecrypt) {
		t.Fatalf("wrong key material: want ErrDecrypt, got %v", err)
	}
	// Key id the provider does not hold.
	c := provider(t, "k9", map[string]string{"k9": randomKey(t)})
	if _, err := secrets.Open(ctx, c, s, []byte("x")); !errors.Is(err, secrets.ErrUnknownKey) {
		t.Fatalf("unknown key id: want ErrUnknownKey, got %v", err)
	}
	// A wrapped key relabelled with another id of the same provider fails:
	// the key id is authenticated.
	k := randomKey(t)
	d := provider(t, "k1", map[string]string{"k1": k, "k2": k})
	s2 := mustSeal(t, d, []byte("x"))
	s2.KeyID = "k2"
	if _, err := secrets.Open(ctx, d, s2, []byte("x")); !errors.Is(err, secrets.ErrDecrypt) {
		t.Fatalf("relabelled key id: want ErrDecrypt, got %v", err)
	}
}

func TestRotationAndRewrap(t *testing.T) {
	ctx := context.Background()
	k1, k2 := randomKey(t), randomKey(t)
	old := provider(t, "k1", map[string]string{"k1": k1})
	s := mustSeal(t, old, []byte("conn"))

	// After rotation k2 is current; k1 still unwraps.
	rotated := provider(t, "k2", map[string]string{"k1": k1, "k2": k2})
	if pt, err := secrets.Open(ctx, rotated, s, []byte("conn")); err != nil || string(pt) != "payload" {
		t.Fatalf("old key must still open: %q %v", pt, err)
	}
	fresh := mustSeal(t, rotated, []byte("conn"))
	if fresh.KeyID != "k2" {
		t.Fatalf("new seals must use the current key, got %q", fresh.KeyID)
	}

	moved, changed, err := secrets.Rewrap(ctx, rotated, s)
	if err != nil || !changed {
		t.Fatalf("Rewrap: changed=%v err=%v", changed, err)
	}
	if moved.KeyID != "k2" || !bytes.Equal(moved.Ciphertext, s.Ciphertext) || !bytes.Equal(moved.Nonce, s.Nonce) {
		t.Fatal("Rewrap must move the data key to the current key and keep the payload")
	}
	// Once k1 is retired, the rewrapped record still opens and the old one does not.
	retired := provider(t, "k2", map[string]string{"k2": k2})
	if pt, err := secrets.Open(ctx, retired, moved, []byte("conn")); err != nil || string(pt) != "payload" {
		t.Fatalf("rewrapped record: %q %v", pt, err)
	}
	if _, err := secrets.Open(ctx, retired, s, []byte("conn")); !errors.Is(err, secrets.ErrUnknownKey) {
		t.Fatalf("record under retired key: want ErrUnknownKey, got %v", err)
	}
	// Rewrap is idempotent.
	again, changed, err := secrets.Rewrap(ctx, retired, moved)
	if err != nil || changed || !bytes.Equal(again.WrappedKey, moved.WrappedKey) {
		t.Fatalf("second Rewrap: changed=%v err=%v", changed, err)
	}
	// A tampered wrapped key cannot be rewrapped.
	bad := s
	bad.WrappedKey = append([]byte(nil), s.WrappedKey...)
	bad.WrappedKey[len(bad.WrappedKey)-1] ^= 1
	if _, _, err := secrets.Rewrap(ctx, rotated, bad); !errors.Is(err, secrets.ErrDecrypt) {
		t.Fatalf("tampered rewrap: want ErrDecrypt, got %v", err)
	}
}

func TestDeriveKey(t *testing.T) {
	ctx := context.Background()
	k1, k2 := randomKey(t), randomKey(t)
	a := provider(t, "k1", map[string]string{"k1": k1})
	x, err := a.DeriveKey(ctx, "oauth-state")
	if err != nil || len(x) != 32 {
		t.Fatalf("DeriveKey: %d bytes, %v", len(x), err)
	}
	y, _ := a.DeriveKey(ctx, "oauth-state")
	if !bytes.Equal(x, y) {
		t.Fatal("DeriveKey must be deterministic")
	}
	z, _ := a.DeriveKey(ctx, "other")
	if bytes.Equal(x, z) {
		t.Fatal("different purposes must derive different keys")
	}
	raw, _ := base64.StdEncoding.DecodeString(k1)
	if bytes.Equal(x, raw) {
		t.Fatal("derived key equals the KEK")
	}
	b := provider(t, "k2", map[string]string{"k1": k1, "k2": k2})
	w, _ := b.DeriveKey(ctx, "oauth-state")
	if bytes.Equal(x, w) {
		t.Fatal("derived key must follow the current key")
	}
	if _, err := a.DeriveKey(ctx, ""); err == nil {
		t.Fatal("empty purpose accepted")
	}
}

func TestNewLocalKeyProviderValidation(t *testing.T) {
	t.Setenv("CONDUIT_TEST_KEK_SHORT", base64.StdEncoding.EncodeToString(make([]byte, 16)))
	t.Setenv("CONDUIT_TEST_KEK_BAD", "not base64 !!")
	t.Setenv("CONDUIT_TEST_KEK_OK", randomKey(t))
	cases := map[string]struct {
		cfg  config.LocalSecret
		want string
	}{
		"no current":     {config.LocalSecret{Keys: map[string]config.Secret{"k1": {Env: "CONDUIT_TEST_KEK_OK"}}}, "current is not set"},
		"current absent": {config.LocalSecret{Current: "k2", Keys: map[string]config.Secret{"k1": {Env: "CONDUIT_TEST_KEK_OK"}}}, "not listed"},
		"short key":      {config.LocalSecret{Current: "k1", Keys: map[string]config.Secret{"k1": {Env: "CONDUIT_TEST_KEK_SHORT"}}}, "16 bytes, want 32"},
		"bad base64":     {config.LocalSecret{Current: "k1", Keys: map[string]config.Secret{"k1": {Env: "CONDUIT_TEST_KEK_BAD"}}}, "not valid standard base64"},
		"unset variable": {config.LocalSecret{Current: "k1", Keys: map[string]config.Secret{"k1": {Env: "CONDUIT_TEST_KEK_UNSET_XYZ"}}}, "CONDUIT_TEST_KEK_UNSET_XYZ is not set"},
		"bad other key":  {config.LocalSecret{Current: "k1", Keys: map[string]config.Secret{"k1": {Env: "CONDUIT_TEST_KEK_OK"}, "k0": {Env: "CONDUIT_TEST_KEK_SHORT"}}}, `key "k0"`},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := secrets.NewLocalKeyProvider(c.cfg)
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("want error containing %q, got %v", c.want, err)
			}
			if strings.Contains(err.Error(), "not base64 !!") {
				t.Fatal("error echoes key material")
			}
		})
	}
}
