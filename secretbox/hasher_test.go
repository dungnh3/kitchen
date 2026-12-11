package secretbox_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/dungnh3/kitchen/secretbox"
)

func TestHasher(t *testing.T) {
	h := newHasher(t, "p1", testKey("p1", 1))
	const token = "test-token-0123456789"
	hash := h.Hash(token)

	if !strings.HasPrefix(hash, "hs1$p1$") {
		t.Fatalf("hash = %q", hash)
	}
	if strings.Contains(hash, token) {
		t.Fatal("hash contains the token")
	}
	if h.Hash(token) != hash {
		t.Fatal("Hash is not deterministic")
	}

	tamper := func(i int) string {
		b := []byte(hash)
		if b[i] == 'A' {
			b[i] = 'B'
		} else {
			b[i] = 'A'
		}
		return string(b)
	}
	tests := []struct {
		name   string
		secret string
		stored string
		want   bool
	}{
		{"match", token, hash, true},
		{"other token", token + "x", hash, false},
		{"prefix of token", token[:len(token)-1], hash, false},
		{"empty token", "", hash, false},
		{"empty stored", token, "", false},
		{"tampered mac", token, tamper(len(hash) - 2), false},
		{"truncated mac", token, hash[:len(hash)-1], false},
		{"extended mac", token, hash + "A", false},
		{"unknown key", token, strings.Replace(hash, "$p1$", "$p2$", 1), false},
		{"bad version", token, strings.Replace(hash, "hs1$", "hs2$", 1), false},
		{"no prefix", token, strings.TrimPrefix(hash, "hs1$"), false},
		{"bad key id", token, strings.Replace(hash, "$p1$", "$p 1$", 1), false},
		{"missing separator", token, "hs1$p1", false},
		{"padded base64", token, hash + "=", false},
		{"embedded CR", token, hash[:20] + "\r" + hash[20:], false},
		{"trailing newline", token, hash + "\n", false},
		{"plain sha256 hex", token, "3f79bb7b435b05321651daefd374cdc681dc06faa65e374e38337b88ca046dea", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := h.Verify(tt.secret, tt.stored); got != tt.want {
				t.Fatalf("Verify = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestHasherEmptySecret(t *testing.T) {
	h := newHasher(t, "p1", testKey("p1", 1))
	if h.Verify("", h.Hash("")) {
		t.Fatal("empty secret verifies against its own hash")
	}
	if h.Verify("", h.Hash("x")) {
		t.Fatal("empty secret verifies")
	}
	if h.Verify("x", h.Hash("")) {
		t.Fatal("x verifies against the hash of the empty secret")
	}
}

func TestHasherKeysDiffer(t *testing.T) {
	a := newHasher(t, "p1", testKey("p1", 1))
	b := newHasher(t, "p1", testKey("p1", 2)) // same ID, other pepper
	if a.Hash("t") == b.Hash("t") {
		t.Fatal("different peppers give the same hash")
	}
	if b.Verify("t", a.Hash("t")) {
		t.Fatal("a hash verifies under another pepper")
	}
}

func TestHasherRotation(t *testing.T) {
	p1, p2 := testKey("p1", 1), testKey("p2", 2)
	old := newHasher(t, "p1", p1)
	rotated := newHasher(t, "p2", p1, p2)
	const token = "tok_abc"
	oldHash, newHash := old.Hash(token), rotated.Hash(token)

	tests := []struct {
		name         string
		h            *secretbox.Hasher
		stored       string
		wantVerify   bool
		wantRotation bool
	}{
		{"old hash, rotated hasher", rotated, oldHash, true, true},
		{"new hash, rotated hasher", rotated, newHash, true, false},
		{"new hash, old hasher", old, newHash, false, true},
		{"old hash, old hasher", old, oldHash, true, false},
		{"garbage", rotated, "nope", false, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.h.Verify(token, tt.stored); got != tt.wantVerify {
				t.Fatalf("Verify = %v, want %v", got, tt.wantVerify)
			}
			if got := tt.h.NeedsRotation(tt.stored); got != tt.wantRotation {
				t.Fatalf("NeedsRotation = %v, want %v", got, tt.wantRotation)
			}
		})
	}

	c := rotated.Candidates(token)
	if len(c) != 2 || c[0] != newHash || c[1] != oldHash {
		t.Fatalf("Candidates = %v, want [new old]", c)
	}
	if !slices.Contains(c, oldHash) || rotated.ActiveKeyID() != "p2" {
		t.Fatal("old hash not among candidates")
	}
	// Config order does not change "active first".
	reordered := newHasher(t, "p2", p2, p1)
	if !slices.Equal(reordered.Candidates(token), c) {
		t.Fatal("Candidates depends on config order")
	}
}
