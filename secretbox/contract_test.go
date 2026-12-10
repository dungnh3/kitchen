package secretbox_test

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"testing"

	"github.com/dungnh3/kitchen/secretbox"
)

// Known-answer vectors. They pin the at-rest format
// (docs/migration/secretbox.md): a value sealed by any released version
// must keep opening, and a hash must keep verifying. If one of these tests
// fails, the change breaks data at rest; do not update the vectors.
//
// Both vectors were checked against an independent implementation of the
// documented format (Python HKDF/HMAC, plain crypto/cipher GCM).
//
// Key "kat" is the 32 bytes 0x00, 0x01, ..., 0x1f.
func katKey() secretbox.Key {
	b := make([]byte, 32)
	for i := range b {
		b[i] = byte(i)
	}
	return secretbox.Key{ID: "kat", Secret: b}
}

const (
	// Sealed by v1 with key "kat", plaintext "hello, world" and
	// AAD("users", "email", "42").
	katSealedHex = "01036b6174460d99c6abdeba48a919d1fd827f3bb2ceb08b3c2ff94cb3fa77951bf27708d7317f703c057b4069"
	// Hash of "tok_0123456789" with key "kat".
	katHash = "hs1$kat$T6YluT_NtEVPZmHZpJ8lJ-pn9SGgtjGdvDcn5XHj_vk"
)

func TestKnownAnswerOpen(t *testing.T) {
	ctx := context.Background()
	box := newBox(t, "kat", katKey())
	sealed, err := hex.DecodeString(katSealedHex)
	if err != nil {
		t.Fatal(err)
	}
	a := secretbox.AAD("users", "email", "42")
	pt, err := box.Open(ctx, sealed, a)
	if err != nil {
		t.Fatalf("Open(known value): %v", err)
	}
	if string(pt) != "hello, world" {
		t.Fatalf("Open = %q", pt)
	}
	if !bytes.Equal(sealed[:5], []byte{0x01, 0x03, 'k', 'a', 't'}) {
		t.Fatalf("header = %x", sealed[:5])
	}
	if _, err := box.Open(ctx, sealed, secretbox.AAD("users", "email", "43")); !errors.Is(err, secretbox.ErrDecrypt) {
		t.Fatalf("Open(wrong aad) err = %v", err)
	}
}

func TestKnownAnswerHash(t *testing.T) {
	h := newHasher(t, "kat", katKey())
	if got := h.Hash("tok_0123456789"); got != katHash {
		t.Fatalf("Hash = %q, want %q", got, katHash)
	}
	if !h.Verify("tok_0123456789", katHash) {
		t.Fatal("Verify(known hash) = false")
	}
}

// FuzzOpen checks that Open never panics and never returns plaintext for a
// value it did not seal.
func FuzzOpen(f *testing.F) {
	ctx := context.Background()
	box, err := secretbox.New(secretbox.Config{Keys: []secretbox.Key{katKey()}, ActiveKeyID: "kat"})
	if err != nil {
		f.Fatal(err)
	}
	// The one valid input is the known-answer value: a value sealed here
	// would differ in every fuzz worker (random nonce).
	a := secretbox.AAD("users", "email", "42")
	good, err := hex.DecodeString(katSealedHex)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(good)
	f.Add([]byte{})
	f.Add([]byte{1, 3, 'k', 'a', 't'})
	f.Fuzz(func(t *testing.T, value []byte) {
		pt, err := box.Open(ctx, value, a)
		if err != nil {
			if pt != nil {
				t.Fatal("plaintext returned with an error")
			}
			return
		}
		if !bytes.Equal(value, good) {
			t.Fatalf("opened a value it did not seal: %x", value)
		}
	})
}

// FuzzHasherVerify checks that Verify never panics on stored input.
func FuzzHasherVerify(f *testing.F) {
	h, err := secretbox.NewHasher(secretbox.Config{Keys: []secretbox.Key{katKey()}, ActiveKeyID: "kat"})
	if err != nil {
		f.Fatal(err)
	}
	good := h.Hash("tok")
	f.Add(good)
	f.Add("hs1$$")
	f.Fuzz(func(t *testing.T, stored string) {
		if h.Verify("tok", stored) && stored != good {
			t.Fatalf("verified a hash it did not make: %q", stored)
		}
		_ = h.NeedsRotation(stored)
	})
}
