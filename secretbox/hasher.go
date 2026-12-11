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
// a pepper key, for storage and lookup. It is safe for concurrent use.
//
// A hash is "hs1$<keyID>$<base64url HMAC>". It is deterministic: store it
// in an indexed column and find a row by the hash of the presented token.
//
// Hasher is not for passwords, PINs or other low-entropy secrets: an
// attacker who obtains the pepper can test guesses at HMAC speed. Those need
// a slow hash (argon2id), which this package does not provide.
type Hasher struct {
	kr *keyring
}

// NewHasher returns a Hasher that hashes with cfg.ActiveKeyID and verifies
// hashes made with any key in cfg.Keys. Prefer keys distinct from a
// [Box]'s; the two derive different subkeys either way.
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

// Hash returns the hash of secret with the active key. The hash of the
// empty secret is never accepted by [Hasher.Verify]; do not issue empty
// tokens.
func (h *Hasher) Hash(secret string) string { return h.hashWith(h.kr.active, secret) }

// Candidates returns the hash of secret under every key, the active key
// first. During a key rotation, look a row up with all of them
// (WHERE token_hash = ANY($1)), then re-hash rows found under an old key.
//
// It returns nil for the empty secret, so a request without a token never
// matches a row.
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

// Verify reports whether secret matches stored, a hash from [Hasher.Hash]
// made with any key in the keyring. The comparison is constant time. A
// malformed hash, an unknown key ID or an empty secret is a mismatch: a
// request without a token never verifies, even against a stored Hash("").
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

// NeedsRotation reports whether stored was made with a key other than the
// active one (or is not a hash from this package), so it should be
// replaced by [Hasher.Hash] the next time the secret is presented.
func (h *Hasher) NeedsRotation(stored string) bool {
	id, _, ok := parseHash(stored)
	return !ok || id != h.kr.active
}
