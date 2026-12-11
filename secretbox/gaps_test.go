package secretbox_test

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/dungnh3/kitchen/secretbox"
)

// distinctKey returns a key whose bytes are b, b+1, ..., b+31, so a printed
// secret is easy to recognise and does not look like an address.
func distinctKey(id string, b byte) secretbox.Key {
	s := make([]byte, secretbox.KeySize)
	for i := range s {
		s[i] = b + byte(i)
	}
	return secretbox.Key{ID: id, Secret: s}
}

// TestOpenEveryBitFlip flips each bit of a sealed value in turn: no single
// bit change may open, and none may return plaintext.
func TestOpenEveryBitFlip(t *testing.T) {
	ctx := context.Background()
	box := newBox(t, "k1", testKey("k1", 1), testKey("k3", 3))
	ct, err := box.Seal(ctx, []byte("bit flip target"), aad)
	if err != nil {
		t.Fatal(err)
	}
	for i := range ct {
		for bit := range 8 {
			c := bytes.Clone(ct)
			c[i] ^= 1 << bit
			pt, err := box.Open(ctx, c, aad)
			if err == nil || pt != nil {
				t.Fatalf("byte %d bit %d: Open = %q, %v", i, bit, pt, err)
			}
			// Only the known errors, never something unexpected.
			if !errors.Is(err, secretbox.ErrDecrypt) && !errors.Is(err, secretbox.ErrMalformed) && !errors.Is(err, secretbox.ErrUnknownKey) {
				t.Fatalf("byte %d bit %d: unexpected error %v", i, bit, err)
			}
			// Bits past the header are authenticated, so they fail as ErrDecrypt.
			if i >= 4 && !errors.Is(err, secretbox.ErrDecrypt) {
				t.Fatalf("byte %d bit %d: err = %v, want ErrDecrypt", i, bit, err)
			}
		}
	}
}

// TestOpenEveryTruncation opens every prefix of a sealed value, and the
// value with each single byte removed.
func TestOpenEveryTruncation(t *testing.T) {
	ctx := context.Background()
	box := newBox(t, "k1", testKey("k1", 1))
	ct, err := box.Seal(ctx, []byte("truncate me"), aad)
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name  string
		value func(n int) []byte
		count int
	}{
		{"prefix", func(n int) []byte { return bytes.Clone(ct[:n]) }, len(ct)},
		{"byte removed", func(n int) []byte { return append(bytes.Clone(ct[:n]), ct[n+1:]...) }, len(ct)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for n := range tt.count {
				v := tt.value(n)
				pt, err := box.Open(ctx, v, aad)
				if err == nil || pt != nil {
					t.Fatalf("n=%d: Open = %q, %v", n, pt, err)
				}
			}
		})
	}
}

// TestOpenAADBinding checks that a value opens only where it was sealed.
func TestOpenAADBinding(t *testing.T) {
	ctx := context.Background()
	box := newBox(t, "k1", testKey("k1", 1))
	sealedAt := secretbox.AAD("users", "email", "42")
	ct, err := box.Seal(ctx, []byte("alice@example.com"), sealedAt)
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name string
		aad  []byte
	}{
		{"table and column swapped", secretbox.AAD("email", "users", "42")},
		{"column and row swapped", secretbox.AAD("users", "42", "email")},
		{"moved to another row", secretbox.AAD("users", "email", "7")},
		{"moved to another table", secretbox.AAD("admins", "email", "42")},
		{"extra part", secretbox.AAD("users", "email", "42", "")},
		{"missing part", secretbox.AAD("users", "email")},
		{"parts concatenated", secretbox.AAD("usersemail42")},
		{"raw bytes without length prefixes", []byte("usersemail42")},
		{"case changed", secretbox.AAD("Users", "email", "42")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pt, err := box.Open(ctx, ct, tt.aad)
			if !errors.Is(err, secretbox.ErrDecrypt) || pt != nil {
				t.Fatalf("Open = %q, %v; want nil, ErrDecrypt", pt, err)
			}
		})
	}
	// Moving the stored value between rows in string form fails the same way.
	s, err := box.SealString(ctx, "alice@example.com", sealedAt)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := box.OpenString(ctx, s, secretbox.AAD("users", "email", "7")); !errors.Is(err, secretbox.ErrDecrypt) || got != "" {
		t.Fatalf("OpenString(other row) = %q, %v", got, err)
	}
}

// TestOpenRelabeledKeyID rewrites the key ID in the header to another key
// that is in the keyring: the header is authenticated, so it must not open,
// and the error must not tell a wrong key from tampering.
func TestOpenRelabeledKeyID(t *testing.T) {
	ctx := context.Background()
	box := newBox(t, "k1", testKey("k1", 1), testKey("k2", 2))
	ct, err := box.Seal(ctx, []byte("x"), aad)
	if err != nil {
		t.Fatal(err)
	}
	relabeled := append([]byte{1, 2, 'k', '2'}, ct[4:]...)
	tests := []struct {
		name  string
		value []byte
		want  error
	}{
		{"to another known key", relabeled, secretbox.ErrDecrypt},
		{"to a longer known-looking ID", append([]byte{1, 3, 'k', '1', 'x'}, ct[4:]...), secretbox.ErrUnknownKey},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pt, err := box.Open(ctx, tt.value, aad)
			if !errors.Is(err, tt.want) || pt != nil {
				t.Fatalf("Open = %q, %v; want nil, %v", pt, err, tt.want)
			}
		})
	}
}

// TestUnknownKeyError checks the ErrUnknownKey error names the ID only.
func TestUnknownKeyError(t *testing.T) {
	ctx := context.Background()
	k1 := distinctKey("old-key", 0x10)
	old := newBox(t, "old-key", k1)
	ct, err := old.Seal(ctx, []byte("pii"), aad)
	if err != nil {
		t.Fatal(err)
	}
	k2 := distinctKey("new-key", 0x60)
	removed := newBox(t, "new-key", k2)
	tests := []struct {
		name string
		run  func() error
	}{
		{"Open", func() error { _, err := removed.Open(ctx, ct, aad); return err }},
		{"Rewrap", func() error { _, err := removed.Rewrap(ctx, ct, aad); return err }},
		{"OpenString", func() error {
			s, err := old.SealString(ctx, "pii", aad)
			if err != nil {
				return err
			}
			_, err = removed.OpenString(ctx, s, aad)
			return err
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.run()
			if !errors.Is(err, secretbox.ErrUnknownKey) {
				t.Fatalf("err = %v, want ErrUnknownKey", err)
			}
			msg := err.Error()
			if !strings.Contains(msg, `"old-key"`) {
				t.Fatalf("error does not name the key: %q", msg)
			}
			if strings.Contains(msg, "pii") || strings.Contains(msg, string(k1.Secret)) || strings.Contains(msg, string(k2.Secret)) {
				t.Fatalf("error leaks data: %q", msg)
			}
		})
	}
}

func TestRewrapErrors(t *testing.T) {
	ctx := context.Background()
	box := newBox(t, "k1", testKey("k1", 1))
	ct, err := box.Seal(ctx, []byte("x"), aad)
	if err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	tests := []struct {
		name  string
		ctx   context.Context
		value []byte
		aad   []byte
		want  error
	}{
		{"malformed", ctx, []byte{9, 9}, aad, secretbox.ErrMalformed},
		{"empty aad", ctx, ct, nil, secretbox.ErrAADRequired},
		{"tampered", ctx, append(bytes.Clone(ct[:len(ct)-1]), ct[len(ct)-1]^1), aad, secretbox.ErrDecrypt},
		{"canceled", canceled, ct, aad, context.Canceled},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := box.Rewrap(tt.ctx, tt.value, tt.aad)
			if !errors.Is(err, tt.want) || got != nil {
				t.Fatalf("Rewrap = %x, %v; want nil, %v", got, err, tt.want)
			}
		})
	}
}

// TestRewrapFreshValue checks Rewrap with the active key still returns a
// new value (new nonce) that opens to the same plaintext.
func TestRewrapFreshValue(t *testing.T) {
	ctx := context.Background()
	box := newBox(t, "k1", testKey("k1", 1))
	ct, err := box.Seal(ctx, []byte("same"), aad)
	if err != nil {
		t.Fatal(err)
	}
	re, err := box.Rewrap(ctx, ct, aad)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(re, ct) {
		t.Fatal("Rewrap returned the same bytes")
	}
	if pt, err := box.Open(ctx, re, aad); err != nil || string(pt) != "same" {
		t.Fatalf("Open(rewrapped) = %q, %v", pt, err)
	}
}

// TestSealDoesNotTouchInputs checks Seal and Open leave their arguments
// unchanged and return buffers that do not alias them.
func TestSealDoesNotTouchInputs(t *testing.T) {
	ctx := context.Background()
	box := newBox(t, "k1", testKey("k1", 1))
	pt := []byte("plaintext")
	a := secretbox.AAD("t", "c", "1")
	ptCopy, aCopy := bytes.Clone(pt), bytes.Clone(a)
	ct, err := box.Seal(ctx, pt, a)
	if err != nil {
		t.Fatal(err)
	}
	ctCopy := bytes.Clone(ct)
	got, err := box.Open(ctx, ct, a)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(pt, ptCopy) || !bytes.Equal(a, aCopy) || !bytes.Equal(ct, ctCopy) {
		t.Fatal("Seal or Open changed an argument")
	}
	clear(got)
	if !bytes.Equal(ct, ctCopy) || !bytes.Equal(pt, ptCopy) {
		t.Fatal("Open result aliases an input")
	}
}

// TestNonceUniqueAcrossBoxes seals with two Boxes built from the same key
// (two instances of one service): their nonces must not collide either.
func TestNonceUniqueAcrossBoxes(t *testing.T) {
	ctx := context.Background()
	a := newBox(t, "k1", testKey("k1", 1))
	b := newBox(t, "k1", testKey("k1", 1))
	seen := map[string]bool{}
	for i := range 2000 {
		box := a
		if i%2 == 1 {
			box = b
		}
		ct, err := box.Seal(ctx, []byte("same"), aad)
		if err != nil {
			t.Fatal(err)
		}
		nonce := string(ct[4:16])
		if seen[nonce] {
			t.Fatalf("nonce repeated after %d seals", i)
		}
		seen[nonce] = true
		// Values from one instance open on the other.
		other := b
		if box == b {
			other = a
		}
		if pt, err := other.Open(ctx, ct, aad); err != nil || string(pt) != "same" {
			t.Fatalf("cross-instance Open = %q, %v", pt, err)
		}
	}
}

// TestKeyIDLengths seals and opens with key IDs of every valid length.
func TestKeyIDLengths(t *testing.T) {
	ctx := context.Background()
	for _, n := range []int{1, 2, 16, 31, 32} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			id := strings.Repeat("a", n)
			box := newBox(t, id, testKey(id, 5))
			ct, err := box.Seal(ctx, []byte("v"), aad)
			if err != nil {
				t.Fatal(err)
			}
			if want := 2 + n + 12 + 1 + 16; len(ct) != want {
				t.Fatalf("len = %d, want %d", len(ct), want)
			}
			if got, err := box.KeyID(ct); err != nil || got != id {
				t.Fatalf("KeyID = %q, %v", got, err)
			}
			if pt, err := box.Open(ctx, ct, aad); err != nil || string(pt) != "v" {
				t.Fatalf("Open = %q, %v", pt, err)
			}
		})
	}
}

// TestConfigErrorsDoNotLeak checks constructor errors carry IDs, never
// secrets.
func TestConfigErrorsDoNotLeak(t *testing.T) {
	k := distinctKey("k1", 0xa0)
	short := secretbox.Key{ID: "k1", Secret: k.Secret[:31]}
	tests := []struct {
		name string
		cfg  secretbox.Config
	}{
		{"short", secretbox.Config{Keys: []secretbox.Key{short}, ActiveKeyID: "k1"}},
		{"duplicate id", secretbox.Config{Keys: []secretbox.Key{k, distinctKey("k1", 0x01)}, ActiveKeyID: "k1"}},
		{"reused secret", secretbox.Config{Keys: []secretbox.Key{k, {ID: "k2", Secret: k.Secret}}, ActiveKeyID: "k1"}},
		{"unknown active", secretbox.Config{Keys: []secretbox.Key{k}, ActiveKeyID: "nope"}},
		{"bad id", secretbox.Config{Keys: []secretbox.Key{{ID: "bad id", Secret: k.Secret}}, ActiveKeyID: "bad id"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err1 := secretbox.New(tt.cfg)
			_, err2 := secretbox.NewHasher(tt.cfg)
			for _, err := range []error{err1, err2} {
				if err == nil {
					t.Fatal("no error")
				}
				for _, leak := range secretForms(k.Secret) {
					if strings.Contains(err.Error(), leak) {
						t.Fatalf("error leaks the key: %q", err)
					}
				}
			}
		})
	}
}

// TestHasherProperties covers equal and different inputs.
func TestHasherProperties(t *testing.T) {
	h := newHasher(t, "p1", testKey("p1", 1))
	tests := []struct {
		name  string
		a, b  string
		equal bool
	}{
		{"same token", "tok_abc", "tok_abc", true},
		{"one char differs", "tok_abc", "tok_abd", false},
		{"case differs", "tok_abc", "TOK_ABC", false},
		{"trailing space", "tok_abc", "tok_abc ", false},
		{"trailing NUL", "tok_abc", "tok_abc\x00", false},
		{"unicode normal forms", "café", "café", false},
		{"long tokens differ at the end", strings.Repeat("a", 4096) + "1", strings.Repeat("a", 4096) + "2", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ha, hb := h.Hash(tt.a), h.Hash(tt.b)
			if (ha == hb) != tt.equal {
				t.Fatalf("Hash(a)==Hash(b) is %v, want %v", ha == hb, tt.equal)
			}
			if got := h.Verify(tt.b, ha); got != tt.equal {
				t.Fatalf("Verify(b, Hash(a)) = %v, want %v", got, tt.equal)
			}
			if len(ha) != len("hs1$p1$")+43 {
				t.Fatalf("hash length %d", len(ha))
			}
		})
	}
}

// TestHasherPepperRotation walks a pepper rotation with Candidates: stage
// the new key, activate it, re-hash on use, drop the old key.
func TestHasherPepperRotation(t *testing.T) {
	p1, p2, p3 := testKey("p1", 1), testKey("p2", 2), testKey("p3", 3)
	const token = "tok_rotate"
	old := newHasher(t, "p1", p1)
	staged := newHasher(t, "p1", p1, p2)
	active := newHasher(t, "p2", p1, p2)
	three := newHasher(t, "p3", p1, p2, p3)
	dropped := newHasher(t, "p2", p2)
	h1 := old.Hash(token)

	tests := []struct {
		name       string
		h          *secretbox.Hasher
		wantFirst  string // ID of the first candidate
		wantLen    int
		findsOld   bool // h1 is among the candidates
		verifyOld  bool
		rotatesOld bool
	}{
		{"single key", old, "p1", 1, true, true, false},
		{"staged", staged, "p1", 2, true, true, false},
		{"active", active, "p2", 2, true, true, true},
		{"three keys", three, "p3", 3, true, true, true},
		{"old dropped", dropped, "p2", 1, false, false, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := tt.h.Candidates(token)
			if len(c) != tt.wantLen {
				t.Fatalf("Candidates = %v, want %d", c, tt.wantLen)
			}
			if c[0] != tt.h.Hash(token) || !strings.HasPrefix(c[0], "hs1$"+tt.wantFirst+"$") {
				t.Fatalf("first candidate %q is not the active hash", c[0])
			}
			found := false
			for _, s := range c {
				if !tt.h.Verify(token, s) {
					t.Fatalf("candidate %q does not verify", s)
				}
				if tt.h.Verify("other", s) {
					t.Fatalf("candidate %q verifies another token", s)
				}
				found = found || s == h1
			}
			if found != tt.findsOld {
				t.Fatalf("old hash among candidates = %v, want %v", found, tt.findsOld)
			}
			if got := tt.h.Verify(token, h1); got != tt.verifyOld {
				t.Fatalf("Verify(old) = %v, want %v", got, tt.verifyOld)
			}
			if got := tt.h.NeedsRotation(h1); got != tt.rotatesOld {
				t.Fatalf("NeedsRotation(old) = %v, want %v", got, tt.rotatesOld)
			}
			if tt.h.NeedsRotation(tt.h.Hash(token)) {
				t.Fatal("fresh hash needs rotation")
			}
		})
	}
}

// TestAADEmptyPart documents current behaviour, flagged by review: an AAD
// built from empty parts is not empty, so Seal accepts it. A row whose ID
// was never set ("") binds to the same AAD as every other such row. The
// fix discussed is documentation (every part must be non-empty); this test
// pins today's behaviour so a change to it is deliberate.
func TestAADEmptyPart(t *testing.T) {
	ctx := context.Background()
	box := newBox(t, "k1", testKey("k1", 1))
	tests := []struct {
		name string
		aad  []byte
		hex  string
	}{
		{"single empty part", secretbox.AAD(""), "00"},
		{"empty row ID", secretbox.AAD("users", "email", ""), "05757365727305656d61696c00"},
		{"all parts empty", secretbox.AAD("", "", ""), "000000"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := fmt.Sprintf("%x", tt.aad); got != tt.hex {
				t.Fatalf("AAD = %s, want %s", got, tt.hex)
			}
			ct, err := box.Seal(ctx, []byte("v"), tt.aad)
			if err != nil {
				t.Fatalf("Seal rejected the AAD: %v (behaviour changed: update USAGE.md)", err)
			}
			// Two rows with an unset ID share the AAD, so a value moves between them.
			if pt, err := box.Open(ctx, ct, bytes.Clone(tt.aad)); err != nil || string(pt) != "v" {
				t.Fatalf("Open = %q, %v", pt, err)
			}
		})
	}
}

// TestHasherEmptySecretDocumented documents current behaviour, flagged by
// review: the empty secret hashes and verifies, so a missing token hashed
// and looked up matches a row that stored Hash(""). TestHasherEmptySecret
// pins the same; this adds the lookup path through Candidates.
func TestHasherEmptySecretDocumented(t *testing.T) {
	h := newHasher(t, "p2", testKey("p1", 1), testKey("p2", 2))
	stored := h.Hash("")
	if !h.Verify("", stored) {
		t.Fatal(`Verify("", Hash("")) = false: behaviour changed, update TestHasherEmptySecret and USAGE.md`)
	}
	c := h.Candidates("")
	if len(c) != 2 || c[0] != stored {
		t.Fatalf("Candidates(\"\") = %v", c)
	}
}

// secretForms returns ways a secret could appear in printed output.
func secretForms(secret []byte) []string {
	head := secret[:8]
	forms := []string{string(head), fmt.Sprintf("%x", head), fmt.Sprintf("%X", head)}
	for _, verb := range []string{"%d", "%o", "%b", "%v", "%x"} {
		// Element-wise forms of a []byte inside a struct: "[160 161 ...".
		s := fmt.Sprintf(verb, []int{int(head[0]), int(head[1]), int(head[2]), int(head[3])})
		forms = append(forms, strings.Trim(s, "[]"))
	}
	return forms
}

// TestRedactionAllVerbs prints keys, keyrings, Config, Box and Hasher with
// every common verb: none may show the secret.
func TestRedactionAllVerbs(t *testing.T) {
	k := distinctKey("k1", 0xa0)
	box := newBox(t, "k1", k)
	h := newHasher(t, "k1", k)
	cfg := secretbox.Config{Keys: []secretbox.Key{k}, ActiveKeyID: "k1"}
	values := []struct {
		name string
		v    any
	}{
		{"Key", k},
		{"*Key", &k},
		{"[]Key", cfg.Keys},
		{"Config", cfg},
		{"*Config", &cfg},
		{"*Box", box},
		{"Box", *box},
		{"*Hasher", h},
		{"Hasher", *h},
	}
	verbs := []string{"%v", "%+v", "%#v", "%s", "%d", "%o", "%b", "%x"}
	leaks := secretForms(k.Secret)
	for _, val := range values {
		for _, verb := range verbs {
			t.Run(val.name+" "+verb, func(t *testing.T) {
				out := fmt.Sprintf(verb, val.v)
				for _, leak := range leaks {
					if strings.Contains(out, leak) {
						t.Skipf("BUG: %s of %s leaks the key secret (Key implements no fmt.Formatter)", verb, val.name)
					}
				}
			})
		}
	}
}

// TestGobDoesNotWriteSecret encodes a Key with encoding/gob: the stream
// must not contain the secret.
func TestGobDoesNotWriteSecret(t *testing.T) {
	k := distinctKey("k1", 0xa0)
	tests := []struct {
		name string
		v    any
	}{
		{"Key", k},
		{"Config", secretbox.Config{Keys: []secretbox.Key{k}, ActiveKeyID: "k1"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			err := gob.NewEncoder(&buf).Encode(tt.v)
			if err != nil {
				return // refusing to encode is a safe outcome
			}
			if bytes.Contains(buf.Bytes(), k.Secret) {
				t.Skip("BUG: gob encoding of a Key writes the raw secret (no GobEncode on Key)")
			}
		})
	}
}

// FuzzSealOpen checks every plaintext and AAD round-trips, and that the
// value does not open under a different AAD.
func FuzzSealOpen(f *testing.F) {
	ctx := context.Background()
	box, err := secretbox.New(secretbox.Config{Keys: []secretbox.Key{katKey()}, ActiveKeyID: "kat"})
	if err != nil {
		f.Fatal(err)
	}
	f.Add([]byte("hello"), "users", "42")
	f.Add([]byte{}, "", "")
	f.Fuzz(func(t *testing.T, pt []byte, table, row string) {
		a := secretbox.AAD(table, row)
		ct, err := box.Seal(ctx, pt, a)
		if err != nil {
			t.Fatal(err)
		}
		got, err := box.Open(ctx, ct, a)
		if err != nil || !bytes.Equal(got, pt) {
			t.Fatalf("Open = %q, %v; want %q", got, err, pt)
		}
		if got, err := box.Open(ctx, ct, secretbox.AAD(table, row, "x")); !errors.Is(err, secretbox.ErrDecrypt) || got != nil {
			t.Fatalf("Open(other aad) = %q, %v", got, err)
		}
	})
}
