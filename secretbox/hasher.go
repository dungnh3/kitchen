package secretbox

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"strings"

	"github.com/dungnh3/kitchen/log"
)

// hashPrefix starts every hash produced by this version. "$" separates the
// parts; it is in neither key IDs nor base64url.
const hashPrefix = "hs1$"

var hashEncoding = base64.RawURLEncoding.Strict()

// Hasher hashes high-entropy secrets (tokens, API keys) with HMAC-SHA256 and
// a pepper key. A hash is "hs1$<keyID>$<base64url HMAC>". Not for passwords.
// It is safe for concurrent use.
type Hasher struct {
	kr *keyring
}

// NewHasher returns a Hasher that hashes with cfg.ActiveKeyID and verifies
// hashes made with any key in cfg.Keys.
func NewHasher(cfg Config) (*Hasher, error) {
	kr, err := newKeyring(cfg, infoHMAC)
	if err != nil {
		return nil, err
	}
	return &Hasher{kr: kr}, nil
}

// ActiveKeyID returns the ID of the key that makes new hashes.
func (h *Hasher) ActiveKeyID() string { return h.kr.active }

// String describes the Hasher by its key IDs.
func (h *Hasher) String() string { return h.kr.describe("Hasher") }

// GoString returns the same as String.
func (h *Hasher) GoString() string { return h.String() }

// LogValue implements slog.LogValuer: a Hasher logs its key IDs only.
func (h *Hasher) LogValue() log.Value { return log.String("", h.String()).Value }

func (h *Hasher) mac(id, secret string) []byte {
	m := hmac.New(sha256.New, h.kr.keys[id])
	m.Write([]byte(secret))
	return m.Sum(nil)
}

func (h *Hasher) hashWith(id, secret string) string {
	return hashPrefix + id + "$" + hashEncoding.EncodeToString(h.mac(id, secret))
}

// Hash returns the hash of secret with the active key.
func (h *Hasher) Hash(secret string) string { return h.hashWith(h.kr.active, secret) }

// Candidates returns the hash of secret under every key, the active key
// first, for lookups during a rotation. It returns nil for an empty secret.
func (h *Hasher) Candidates(secret string) []string {
	if secret == "" {
		return nil
	}
	out := make([]string, len(h.kr.ids))
	for i, id := range h.kr.ids {
		out[i] = h.hashWith(id, secret)
	}
	return out
}

// parseHash splits a stored hash into its key ID and MAC.
func parseHash(stored string) (id string, mac []byte, ok bool) {
	rest, found := strings.CutPrefix(stored, hashPrefix)
	if !found {
		return "", nil, false
	}
	id, b64, found := strings.Cut(rest, "$")
	if !found || checkKeyID(id) != nil {
		return "", nil, false
	}
	// The length check also refuses "\r" and "\n", which the decoder skips:
	// a stored hash has exactly one spelling.
	mac, err := hashEncoding.DecodeString(b64)
	if err != nil || len(mac) != sha256.Size || len(b64) != hashEncoding.EncodedLen(sha256.Size) {
		return "", nil, false
	}
	return id, mac, true
}

// Verify reports, in constant time, whether secret matches stored. An empty
// secret, a malformed hash or an unknown key ID never matches.
func (h *Hasher) Verify(secret, stored string) bool {
	if secret == "" {
		return false
	}
	id, want, ok := parseHash(stored)
	if !ok {
		return false
	}
	if _, known := h.kr.keys[id]; !known {
		return false
	}
	return hmac.Equal(h.mac(id, secret), want)
}

// NeedsRotation reports whether stored was not made with the active key.
func (h *Hasher) NeedsRotation(stored string) bool {
	id, _, ok := parseHash(stored)
	return !ok || id != h.kr.active
}
