package secretbox_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"go.uber.org/goleak"

	"github.com/dungnh3/kitchen/log"
	"github.com/dungnh3/kitchen/secretbox"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

// testKey returns a key whose 32 bytes are all b (b != 0).
func testKey(id string, b byte) secretbox.Key {
	return secretbox.Key{ID: id, Secret: bytes.Repeat([]byte{b}, secretbox.KeySize)}
}

func newBox(t *testing.T, active string, keys ...secretbox.Key) *secretbox.Box {
	t.Helper()
	b, err := secretbox.New(secretbox.Config{Keys: keys, ActiveKeyID: active})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return b
}

func newHasher(t *testing.T, active string, keys ...secretbox.Key) *secretbox.Hasher {
	t.Helper()
	h, err := secretbox.NewHasher(secretbox.Config{Keys: keys, ActiveKeyID: active})
	if err != nil {
		t.Fatalf("NewHasher: %v", err)
	}
	return h
}

var aad = secretbox.AAD("users", "email", "42")

func TestRoundTrip(t *testing.T) {
	ctx := context.Background()
	box := newBox(t, "k1", testKey("k1", 1))
	tests := []struct {
		name      string
		plaintext []byte
	}{
		{"empty", []byte{}},
		{"nil", nil},
		{"one byte", []byte{0}},
		{"text", []byte("alice@example.com")},
		{"binary", []byte{0, 1, 2, 0xff, 0xfe}},
		{"large", bytes.Repeat([]byte("x"), 1<<20)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ct, err := box.Seal(ctx, tt.plaintext, aad)
			if err != nil {
				t.Fatalf("Seal: %v", err)
			}
			if len(tt.plaintext) > 4 && bytes.Contains(ct, tt.plaintext) {
				t.Fatal("ciphertext contains the plaintext")
			}
			if want := 2 + len("k1") + 12 + len(tt.plaintext) + 16; len(ct) != want {
				t.Fatalf("len = %d, want %d", len(ct), want)
			}
			pt, err := box.Open(ctx, ct, aad)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			if !bytes.Equal(pt, tt.plaintext) {
				t.Fatalf("Open = %q, want %q", pt, tt.plaintext)
			}
		})
	}
}

func TestSealUsesFreshNonce(t *testing.T) {
	ctx := context.Background()
	box := newBox(t, "k1", testKey("k1", 1))
	seen := map[string]bool{}
	for range 1000 {
		ct, err := box.Seal(ctx, []byte("same"), aad)
		if err != nil {
			t.Fatal(err)
		}
		nonce := string(ct[4:16])
		if seen[nonce] {
			t.Fatal("nonce repeated")
		}
		seen[nonce] = true
	}
}

func TestStringRoundTrip(t *testing.T) {
	ctx := context.Background()
	box := newBox(t, "k1", testKey("k1", 1))
	tests := []string{"", "alice@example.com", "Nguyễn Văn A", strings.Repeat("ab", 500)}
	for _, pt := range tests {
		t.Run(fmt.Sprintf("%.10q", pt), func(t *testing.T) {
			s, err := box.SealString(ctx, pt, aad)
			if err != nil {
				t.Fatal(err)
			}
			if strings.ContainsAny(s, "+/=") {
				t.Fatalf("not unpadded base64url: %q", s)
			}
			got, err := box.OpenString(ctx, s, aad)
			if err != nil {
				t.Fatal(err)
			}
			if got != pt {
				t.Fatalf("got %q, want %q", got, pt)
			}
		})
	}
}

func TestOpenStringErrors(t *testing.T) {
	ctx := context.Background()
	box := newBox(t, "k1", testKey("k1", 1))
	good, err := box.SealString(ctx, "a longer plaintext", aad)
	if err != nil {
		t.Fatal(err)
	}
	truncate := func(s string, n int) string {
		b, err := base64.RawURLEncoding.DecodeString(s)
		if err != nil {
			t.Fatal(err)
		}
		return base64.RawURLEncoding.EncodeToString(b[:len(b)-n])
	}
	tests := []struct {
		name  string
		value string
		want  error
	}{
		{"empty", "", secretbox.ErrMalformed},
		{"not base64", "!!!", secretbox.ErrMalformed},
		{"std base64 alphabet", strings.NewReplacer("-", "+", "_", "/").Replace(good) + "+", secretbox.ErrMalformed},
		{"padded", good + "==", secretbox.ErrMalformed},
		{"embedded newline", good[:10] + "\n" + good[10:], secretbox.ErrMalformed},
		{"embedded CR", good[:10] + "\r" + good[10:], secretbox.ErrMalformed},
		{"trailing newline", good + "\n", secretbox.ErrMalformed},
		{"truncated by 3 bytes", truncate(good, 3), secretbox.ErrDecrypt},
		{"truncated mid-quantum", good[:len(good)-1], secretbox.ErrMalformed},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := box.OpenString(ctx, tt.value, aad)
			if !errors.Is(err, tt.want) {
				t.Fatalf("err = %v, want %v", err, tt.want)
			}
			if got != "" {
				t.Fatalf("returned plaintext %q", got)
			}
		})
	}
}

func TestOpenFailsClosed(t *testing.T) {
	ctx := context.Background()
	box := newBox(t, "k1", testKey("k1", 1))
	ct, err := box.Seal(ctx, []byte("secret value"), aad)
	if err != nil {
		t.Fatal(err)
	}
	// Layout: [0]=version [1]=len [2:4]="k1" [4:16]=nonce [16:28]=ct [28:]=tag.
	flip := func(i int) []byte {
		c := bytes.Clone(ct)
		c[i] ^= 0x01
		return c
	}
	tests := []struct {
		name  string
		value []byte
		aad   []byte
		want  error
	}{
		{"version", flip(0), aad, secretbox.ErrMalformed},
		{"id length zero", append([]byte{1, 0}, ct[2:]...), aad, secretbox.ErrMalformed},
		{"id length too long", append([]byte{1, 33}, ct[2:]...), aad, secretbox.ErrMalformed},
		{"id length past end", append([]byte{1, 200}, ct[2:]...), aad, secretbox.ErrMalformed},
		{"id bad char", append([]byte{1, 2, 'k', '/'}, ct[4:]...), aad, secretbox.ErrMalformed},
		{"id renamed to unknown", append([]byte{1, 2, 'k', '2'}, ct[4:]...), aad, secretbox.ErrUnknownKey},
		{"nonce", flip(4), aad, secretbox.ErrDecrypt},
		{"ciphertext", flip(20), aad, secretbox.ErrDecrypt},
		{"tag", flip(len(ct) - 1), aad, secretbox.ErrDecrypt},
		{"truncated tag", ct[:len(ct)-1], aad, secretbox.ErrDecrypt},
		{"appended byte", append(bytes.Clone(ct), 0), aad, secretbox.ErrDecrypt},
		{"too short", ct[:2+2+27], aad, secretbox.ErrMalformed},
		{"header only", ct[:4], aad, secretbox.ErrMalformed},
		{"empty", nil, aad, secretbox.ErrMalformed},
		{"wrong aad row", ct, secretbox.AAD("users", "email", "43"), secretbox.ErrDecrypt},
		{"wrong aad column", ct, secretbox.AAD("users", "phone", "42"), secretbox.ErrDecrypt},
		{"aad split differently", ct, secretbox.AAD("users", "email4", "2"), secretbox.ErrDecrypt},
		{"empty aad", ct, nil, secretbox.ErrAADRequired},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pt, err := box.Open(ctx, tt.value, tt.aad)
			if !errors.Is(err, tt.want) {
				t.Fatalf("err = %v, want %v", err, tt.want)
			}
			if pt != nil {
				t.Fatalf("returned plaintext %q", pt)
			}
		})
	}
}

func TestOpenWrongKey(t *testing.T) {
	ctx := context.Background()
	a := newBox(t, "k1", testKey("k1", 1))
	b := newBox(t, "k1", testKey("k1", 2)) // same ID, different secret
	ct, err := a.Seal(ctx, []byte("x"), aad)
	if err != nil {
		t.Fatal(err)
	}
	pt, err := b.Open(ctx, ct, aad)
	if !errors.Is(err, secretbox.ErrDecrypt) || pt != nil {
		t.Fatalf("Open = %q, %v; want nil, ErrDecrypt", pt, err)
	}
}

func TestBoxAndHasherSubkeysDiffer(t *testing.T) {
	// The same key given to a Box and a Hasher derives different subkeys:
	// a Box value under a key is not related to the Hasher's MAC.
	ctx := context.Background()
	k := testKey("k1", 7)
	box := newBox(t, "k1", k)
	h := newHasher(t, "k1", k)
	ct, err := box.Seal(ctx, []byte("token"), aad)
	if err != nil {
		t.Fatal(err)
	}
	hash := h.Hash("token")
	mac, _ := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(hash, "hs1$k1$"))
	if bytes.Contains(ct, mac[:8]) {
		t.Fatal("Box and Hasher outputs share bytes")
	}
}

func TestSealErrors(t *testing.T) {
	box := newBox(t, "k1", testKey("k1", 1))
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	tests := []struct {
		name string
		ctx  context.Context
		aad  []byte
		want error
	}{
		{"nil aad", context.Background(), nil, secretbox.ErrAADRequired},
		{"empty aad", context.Background(), []byte{}, secretbox.ErrAADRequired},
		{"AAD of no parts", context.Background(), secretbox.AAD(), secretbox.ErrAADRequired},
		{"canceled", canceled, aad, context.Canceled},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ct, err := box.Seal(tt.ctx, []byte("x"), tt.aad)
			if !errors.Is(err, tt.want) || ct != nil {
				t.Fatalf("Seal = %x, %v; want nil, %v", ct, err, tt.want)
			}
			s, err := box.SealString(tt.ctx, "x", tt.aad)
			if !errors.Is(err, tt.want) || s != "" {
				t.Fatalf("SealString = %q, %v; want \"\", %v", s, err, tt.want)
			}
		})
	}
	good, err := box.Seal(context.Background(), []byte("x"), aad)
	if err != nil {
		t.Fatal(err)
	}
	if pt, err := box.Open(canceled, good, aad); !errors.Is(err, context.Canceled) || pt != nil {
		t.Fatalf("Open(canceled) = %q, %v", pt, err)
	}
}

func TestRotation(t *testing.T) {
	ctx := context.Background()
	k1, k2 := testKey("2026-06", 1), testKey("2026-12", 2)

	old := newBox(t, "2026-06", k1)
	ctOld, err := old.Seal(ctx, []byte("pii"), aad)
	if err != nil {
		t.Fatal(err)
	}

	// Step 1: the new key is deployed but not active yet.
	staged := newBox(t, "2026-06", k1, k2)
	// Step 2: the new key is active; the old one still opens.
	rotated := newBox(t, "2026-12", k1, k2)
	ctStaged, err := staged.Seal(ctx, []byte("pii"), aad)
	if err != nil {
		t.Fatal(err)
	}
	ctNew, err := rotated.Seal(ctx, []byte("pii"), aad)
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name      string
		box       *secretbox.Box
		value     []byte
		wantID    string
		wantRotat bool
	}{
		{"old value on rotated box", rotated, ctOld, "2026-06", true},
		{"staged value on rotated box", rotated, ctStaged, "2026-06", true},
		{"new value on rotated box", rotated, ctNew, "2026-12", false},
		{"new value on staged box", staged, ctNew, "2026-12", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pt, err := tt.box.Open(ctx, tt.value, aad)
			if err != nil || string(pt) != "pii" {
				t.Fatalf("Open = %q, %v", pt, err)
			}
			id, err := tt.box.KeyID(tt.value)
			if err != nil || id != tt.wantID {
				t.Fatalf("KeyID = %q, %v; want %q", id, err, tt.wantID)
			}
			need, err := tt.box.NeedsRotation(tt.value)
			if err != nil || need != tt.wantRotat {
				t.Fatalf("NeedsRotation = %v, %v; want %v", need, err, tt.wantRotat)
			}
			re, err := tt.box.Rewrap(ctx, tt.value, aad)
			if err != nil {
				t.Fatalf("Rewrap: %v", err)
			}
			if id, _ := tt.box.KeyID(re); id != tt.box.ActiveKeyID() {
				t.Fatalf("Rewrap sealed with %q, want %q", id, tt.box.ActiveKeyID())
			}
			if need, _ := tt.box.NeedsRotation(re); need {
				t.Fatal("rewrapped value still needs rotation")
			}
			if pt, err := tt.box.Open(ctx, re, aad); err != nil || string(pt) != "pii" {
				t.Fatalf("Open(rewrapped) = %q, %v", pt, err)
			}
		})
	}

	// The old box cannot open values sealed by the new key.
	if _, err := old.Open(ctx, ctNew, aad); !errors.Is(err, secretbox.ErrUnknownKey) {
		t.Fatalf("old box Open(new) err = %v, want ErrUnknownKey", err)
	}
	// Removing the old key too early: values sealed with it fail loudly.
	only := newBox(t, "2026-12", k2)
	if _, err := only.Open(ctx, ctOld, aad); !errors.Is(err, secretbox.ErrUnknownKey) {
		t.Fatalf("err = %v, want ErrUnknownKey", err)
	}
	if _, err := only.Rewrap(ctx, ctOld, aad); !errors.Is(err, secretbox.ErrUnknownKey) {
		t.Fatalf("Rewrap err = %v, want ErrUnknownKey", err)
	}
	// Rewrap keeps the AAD binding.
	if _, err := rotated.Rewrap(ctx, ctOld, secretbox.AAD("other")); !errors.Is(err, secretbox.ErrDecrypt) {
		t.Fatalf("Rewrap(wrong aad) err = %v, want ErrDecrypt", err)
	}
	if _, err := rotated.NeedsRotation([]byte{9}); !errors.Is(err, secretbox.ErrMalformed) {
		t.Fatalf("NeedsRotation(malformed) err = %v", err)
	}
	if _, err := rotated.KeyID(nil); !errors.Is(err, secretbox.ErrMalformed) {
		t.Fatalf("KeyID(nil) err = %v", err)
	}
}

func TestConfigErrors(t *testing.T) {
	k1 := testKey("k1", 1)
	tests := []struct {
		name string
		cfg  secretbox.Config
		want string
	}{
		{"no keys", secretbox.Config{ActiveKeyID: "k1"}, "Keys is empty"},
		{"no active", secretbox.Config{Keys: []secretbox.Key{k1}}, "ActiveKeyID is empty"},
		{"unknown active", secretbox.Config{Keys: []secretbox.Key{k1}, ActiveKeyID: "k2"}, "not in Config.Keys"},
		{"short key", secretbox.Config{Keys: []secretbox.Key{{ID: "k1", Secret: make([]byte, 16)}}, ActiveKeyID: "k1"}, "must be 32 bytes, got 16"},
		{"aes-192 length", secretbox.Config{Keys: []secretbox.Key{{ID: "k1", Secret: bytes.Repeat([]byte{1}, 24)}}, ActiveKeyID: "k1"}, "got 24"},
		{"long key", secretbox.Config{Keys: []secretbox.Key{{ID: "k1", Secret: bytes.Repeat([]byte{1}, 64)}}, ActiveKeyID: "k1"}, "got 64"},
		{"nil secret", secretbox.Config{Keys: []secretbox.Key{{ID: "k1"}}, ActiveKeyID: "k1"}, "got 0"},
		{"zero key", secretbox.Config{Keys: []secretbox.Key{{ID: "k1", Secret: make([]byte, 32)}}, ActiveKeyID: "k1"}, "all zeros"},
		{"empty id", secretbox.Config{Keys: []secretbox.Key{testKey("", 1)}, ActiveKeyID: "k1"}, "1 to 32 characters"},
		{"long id", secretbox.Config{Keys: []secretbox.Key{testKey(strings.Repeat("a", 33), 1)}, ActiveKeyID: "k1"}, "1 to 32 characters"},
		{"bad id", secretbox.Config{Keys: []secretbox.Key{testKey("k:1", 1)}, ActiveKeyID: "k:1"}, "may only contain"},
		{"duplicate id", secretbox.Config{Keys: []secretbox.Key{k1, testKey("k1", 2)}, ActiveKeyID: "k1"}, "duplicate key ID"},
		{"reused secret", secretbox.Config{Keys: []secretbox.Key{k1, testKey("k2", 1)}, ActiveKeyID: "k1"}, "reuses the secret"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b, err := secretbox.New(tt.cfg)
			if err == nil || !strings.Contains(err.Error(), tt.want) || b != nil {
				t.Fatalf("New = %v, %v; want error containing %q", b, err, tt.want)
			}
			h, err := secretbox.NewHasher(tt.cfg)
			if err == nil || !strings.Contains(err.Error(), tt.want) || h != nil {
				t.Fatalf("NewHasher = %v, %v; want error containing %q", h, err, tt.want)
			}
		})
	}
}

func TestNewDoesNotAliasCallerKeys(t *testing.T) {
	// Changing the caller's key slice after New does not change the Box.
	ctx := context.Background()
	k := testKey("k1", 1)
	box := newBox(t, "k1", k)
	ct, err := box.Seal(ctx, []byte("x"), aad)
	if err != nil {
		t.Fatal(err)
	}
	clear(k.Secret)
	if _, err := box.Open(ctx, ct, aad); err != nil {
		t.Fatalf("Open after caller cleared its key: %v", err)
	}
}

func TestParseKey(t *testing.T) {
	secret := bytes.Repeat([]byte{0xab}, 32)
	b64 := base64.StdEncoding.EncodeToString(secret)
	tests := []struct {
		name    string
		in      string
		wantID  string
		wantErr string
	}{
		{"ok", "k1:" + b64, "k1", ""},
		{"spaces trimmed", "  k1:" + b64 + "\n", "k1", ""},
		{"no colon", "k1" + b64, "", `"id:base64"`},
		{"empty id", ":" + b64, "", "1 to 32 characters"},
		{"bad id", "k 1:" + b64, "", "may only contain"},
		{"bad base64", "k1:***", "", "not valid base64"},
		{"url base64", "k1:" + base64.URLEncoding.EncodeToString(bytes.Repeat([]byte{0xff}, 32)), "", "not valid base64"},
		{"short", "k1:" + base64.StdEncoding.EncodeToString(secret[:31]), "", "got 31"},
		{"zeros", "k1:" + base64.StdEncoding.EncodeToString(make([]byte, 32)), "", "all zeros"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			k, err := secretbox.ParseKey(tt.in)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("err = %v, want %q", err, tt.wantErr)
				}
				if strings.Contains(err.Error(), b64) {
					t.Fatal("error leaks the key")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if k.ID != tt.wantID || !bytes.Equal(k.Secret, secret) {
				t.Fatalf("got %s %x", k.ID, k.Secret)
			}
			if got := secretbox.EncodeKey(k); got != "k1:"+b64 {
				t.Fatalf("EncodeKey = %q", got)
			}
		})
	}
}

func TestParseKeys(t *testing.T) {
	a, err := secretbox.GenerateKey("a")
	if err != nil {
		t.Fatal(err)
	}
	b, err := secretbox.GenerateKey("b")
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name    string
		in      string
		wantIDs []string
		wantErr string
	}{
		{"one", a, []string{"a"}, ""},
		{"two", a + "," + b, []string{"a", "b"}, ""},
		{"spaces and trailing comma", " " + a + " , " + b + ",", []string{"a", "b"}, ""},
		{"empty", "", nil, "no keys"},
		{"only commas", ",,", nil, "no keys"},
		{"one bad", a + ",b:xx", nil, "key 1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			keys, err := secretbox.ParseKeys(tt.in)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("err = %v, want %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var ids []string
			for _, k := range keys {
				ids = append(ids, k.ID)
			}
			if fmt.Sprint(ids) != fmt.Sprint(tt.wantIDs) {
				t.Fatalf("ids = %v, want %v", ids, tt.wantIDs)
			}
		})
	}
}

func TestGenerateKey(t *testing.T) {
	s1, err := secretbox.GenerateKey("k1")
	if err != nil {
		t.Fatal(err)
	}
	s2, _ := secretbox.GenerateKey("k1")
	if s1 == s2 {
		t.Fatal("two generated keys are equal")
	}
	k, err := secretbox.ParseKey(s1)
	if err != nil || k.ID != "k1" || len(k.Secret) != 32 {
		t.Fatalf("ParseKey(GenerateKey) = %v, %v", k, err)
	}
	if _, err := secretbox.GenerateKey("bad id"); err == nil {
		t.Fatal("GenerateKey accepted a bad ID")
	}
}

func TestRedaction(t *testing.T) {
	k := testKey("k1", 0x41) // 32 x 'A'
	secretHex := hex.EncodeToString(k.Secret)
	secretB64 := base64.StdEncoding.EncodeToString(k.Secret)
	secretRaw := string(k.Secret)
	box := newBox(t, "k1", k)
	h := newHasher(t, "k1", k)

	type cfg struct {
		Keys []secretbox.Key
		Key  secretbox.Key
		Box  *secretbox.Box
		H    *secretbox.Hasher
	}
	c := cfg{Keys: []secretbox.Key{k}, Key: k, Box: box, H: h}

	var logged bytes.Buffer
	logger := log.New(&logged, log.Options{})
	logger.Info("config", log.Any("key", k), log.Any("keys", c.Keys), log.Any("box", box), log.Any("hasher", h))

	js, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}

	outputs := map[string]string{
		"%v key":     fmt.Sprintf("%v", k),
		"%d key":     fmt.Sprintf("%d", k),
		"%x key":     fmt.Sprintf("%x", k),
		"%o *key":    fmt.Sprintf("%o", &k),
		"%b keys":    fmt.Sprintf("%b", c.Keys),
		"%x *Config": fmt.Sprintf("%x", &secretbox.Config{Keys: c.Keys, ActiveKeyID: "k1"}),
		"%+v key":    fmt.Sprintf("%+v", k),
		"%#v key":    fmt.Sprintf("%#v", k),
		"%q key":     fmt.Sprintf("%q", k),
		"%v keys":    fmt.Sprintf("%v", c.Keys),
		"%+v struct": fmt.Sprintf("%+v", c),
		"%#v struct": fmt.Sprintf("%#v", c),
		"%v box":     fmt.Sprintf("%v", box),
		"%#v box":    fmt.Sprintf("%#v", box),
		"%+v *box":   fmt.Sprintf("%+v", *box),
		"%v hasher":  fmt.Sprintf("%v", h),
		"%+v *h":     fmt.Sprintf("%+v", *h),
		"json":       string(js),
		"log":        logged.String(),
	}
	for name, out := range outputs {
		t.Run(name, func(t *testing.T) {
			for _, leak := range []string{secretHex, secretB64, secretRaw, "65 65 65 65", "101 101 101 101", "1000001 1000001", "4141414141414141"} {
				if strings.Contains(out, leak) {
					t.Fatalf("output leaks the key: %s", out)
				}
			}
		})
	}
	if !strings.Contains(outputs["%v key"], "[REDACTED]") || !strings.Contains(outputs["log"], "k1:[REDACTED]") {
		t.Fatalf("redaction marker missing: %q / %q", outputs["%v key"], outputs["log"])
	}

	// JSON decoding reads the text form, so config structs can hold keys.
	var back struct{ Key secretbox.Key }
	if err := json.Unmarshal([]byte(`{"Key":"k1:`+secretB64+`"}`), &back); err != nil {
		t.Fatal(err)
	}
	if back.Key.ID != "k1" || !bytes.Equal(back.Key.Secret, k.Secret) {
		t.Fatalf("Unmarshal = %v", back.Key)
	}
	if err := json.Unmarshal([]byte(`{"Key":"k1:[REDACTED]"}`), &back); err == nil {
		t.Fatal("Unmarshal accepted a redacted key")
	}
}

func TestAAD(t *testing.T) {
	tests := []struct {
		a, b []string
	}{
		{[]string{"ab", "c"}, []string{"a", "bc"}},
		{[]string{"users", "email", "1"}, []string{"users", "email", "10"}},
		{[]string{"\x01a"}, []string{"\x01", "a"}},
		{[]string{"a", "b"}, []string{"b", "a"}},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprintf("%q vs %q", tt.a, tt.b), func(t *testing.T) {
			if bytes.Equal(secretbox.AAD(tt.a...), secretbox.AAD(tt.b...)) {
				t.Fatal("AAD collides")
			}
		})
	}
	// The encoding is a contract (docs/migration/secretbox.md).
	if got, want := hex.EncodeToString(secretbox.AAD("users", "email", "42")), "05757365727305656d61696c023432"; got != want {
		t.Fatalf("AAD = %s, want %s", got, want)
	}
	long := strings.Repeat("x", 300)
	if got := secretbox.AAD(long); !bytes.Equal(got[:2], []byte{0xac, 0x02}) || len(got) != 302 {
		t.Fatalf("AAD(300 bytes) prefix = %x", got[:2])
	}
}

func TestConcurrentUse(t *testing.T) {
	ctx := context.Background()
	box := newBox(t, "k2", testKey("k1", 1), testKey("k2", 2))
	h := newHasher(t, "k1", testKey("k1", 3))
	var wg sync.WaitGroup
	errc := make(chan error, 64)
	for i := range 64 {
		wg.Go(func() {
			msg := fmt.Appendf(nil, "value %d", i)
			a := secretbox.AAD("t", "c", fmt.Sprint(i))
			ct, err := box.Seal(ctx, msg, a)
			if err != nil {
				errc <- err
				return
			}
			pt, err := box.Open(ctx, ct, a)
			if err != nil || !bytes.Equal(pt, msg) {
				errc <- fmt.Errorf("open %d: %q, %w", i, pt, err)
				return
			}
			if !h.Verify(string(msg), h.Hash(string(msg))) {
				errc <- fmt.Errorf("verify %d failed", i)
			}
		})
	}
	wg.Wait()
	close(errc)
	for err := range errc {
		t.Error(err)
	}
}
