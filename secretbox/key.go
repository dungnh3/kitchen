package secretbox

import (
	"bytes"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/dungnh3/kitchen/log"
)

// KeySize is the size of a key's secret, in bytes.
const KeySize = 32

// maxKeyIDLen bounds a key ID; it is stored in every value.
const maxKeyIDLen = 32

// redacted replaces a key wherever it would be printed.
const redacted = "[REDACTED]"

// HKDF info strings: one subkey per use, so a key given to both a Box and a
// Hasher is still safe. They are part of the at-rest contract.
const (
	infoAEAD = "kitchen/secretbox/v1/aes-256-gcm"
	infoHMAC = "kitchen/secretbox/v1/hmac-sha256"
)

// Key is one entry of a keyring: a short ID stored next to every value it
// seals, and 32 random bytes.
//
// A Key prints as [REDACTED] through fmt, kitchen/log and MarshalText
// (JSON, YAML), so a config struct holding keys can be logged. It parses
// from the text form "id:base64" (UnmarshalText, [ParseKey]).
type Key struct {
	// ID names the key in stored values: 1 to 32 characters from
	// [A-Za-z0-9._-]. It is not secret.
	ID string
	// Secret is 32 random bytes. Keep it in a secret manager.
	Secret []byte
}

// String returns the key ID and [REDACTED].
func (k Key) String() string { return k.ID + ":" + redacted }

// GoString returns the same as String, so %#v does not print the secret.
func (k Key) GoString() string { return k.String() }

// LogValue implements slog.LogValuer: the key logs as "id:[REDACTED]".
func (k Key) LogValue() log.Value { return log.String("", k.String()).Value }

// Format implements fmt.Formatter: every verb (%v, %d, %x, %q, ...) prints
// the redacted form, so no verb can show the secret, also when a Key sits
// inside a slice or struct.
func (k Key) Format(f fmt.State, verb rune) {
	if verb == 'q' {
		_, _ = fmt.Fprintf(f, "%q", k.String())
		return
	}
	_, _ = io.WriteString(f, k.String())
}

// errGob is returned by GobEncode.
var errGob = errors.New("secretbox: a Key cannot be gob-encoded; use EncodeKey to write a key out")

// GobEncode always fails: encoding/gob would otherwise write the raw
// secret. Use [EncodeKey] in tools that must write a key out.
func (k Key) GobEncode() ([]byte, error) { return nil, errGob }

// MarshalText returns "id:[REDACTED]". It is one-way on purpose: encoding a
// config struct to JSON or YAML never writes the secret. Use [EncodeKey] to
// write a key out.
func (k Key) MarshalText() ([]byte, error) { return []byte(k.String()), nil }

// UnmarshalText parses the text form "id:base64", as [ParseKey].
func (k *Key) UnmarshalText(b []byte) error {
	p, err := ParseKey(string(b))
	if err != nil {
		return err
	}
	*k = p
	return nil
}

// ParseKey parses a key in the text form "id:base64", where base64 is the
// standard encoding of 32 bytes (e.g. "openssl rand -base64 32").
func ParseKey(s string) (Key, error) {
	k, err := parseKey(s)
	if err != nil {
		return Key{}, fmt.Errorf("secretbox: %w", err)
	}
	return k, nil
}

// parseKey is ParseKey with errors that carry no "secretbox:" prefix.
func parseKey(s string) (Key, error) {
	id, b64, ok := strings.Cut(strings.TrimSpace(s), ":")
	if !ok {
		return Key{}, errors.New(`key must be "id:base64"`)
	}
	if err := checkKeyID(id); err != nil {
		return Key{}, err
	}
	raw, err := base64.StdEncoding.Strict().DecodeString(b64)
	if err != nil {
		// The decoder's error quotes an offset, never the input; still,
		// say nothing about the bytes.
		return Key{}, fmt.Errorf("key %q is not valid base64", id)
	}
	k := Key{ID: id, Secret: raw}
	if err := checkSecret(k); err != nil {
		return Key{}, err
	}
	return k, nil
}

// ParseKeys parses comma-separated keys ("id1:base64,id2:base64"), the
// usual form for one environment variable. Empty entries are skipped.
func ParseKeys(s string) ([]Key, error) {
	var keys []Key
	for i, part := range strings.Split(s, ",") {
		if strings.TrimSpace(part) == "" {
			continue
		}
		k, err := parseKey(part)
		if err != nil {
			return nil, fmt.Errorf("secretbox: key %d: %w", i, err)
		}
		keys = append(keys, k)
	}
	if len(keys) == 0 {
		return nil, errors.New("secretbox: no keys")
	}
	return keys, nil
}

// EncodeKey returns the text form "id:base64" of k, including the secret.
// It is meant for tools that generate keys; never log its result.
func EncodeKey(k Key) string {
	return k.ID + ":" + base64.StdEncoding.EncodeToString(k.Secret)
}

// GenerateKey returns a new random key in the text form "id:base64". Store
// it in a secret manager and pass it to [ParseKey].
func GenerateKey(id string) (string, error) {
	if err := checkKeyID(id); err != nil {
		return "", fmt.Errorf("secretbox: %w", err)
	}
	b := make([]byte, KeySize)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return EncodeKey(Key{ID: id, Secret: b}), nil
}

// checkKeyID accepts 1 to 32 characters from [A-Za-z0-9._-].
func checkKeyID(id string) error {
	if id == "" || len(id) > maxKeyIDLen {
		return fmt.Errorf("key ID must be 1 to %d characters", maxKeyIDLen)
	}
	for i := range len(id) {
		c := id[i]
		ok := c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '.' || c == '_' || c == '-'
		if !ok {
			return fmt.Errorf("key ID %q may only contain [A-Za-z0-9._-]", id)
		}
	}
	return nil
}

// checkSecret refuses a wrong length and an all-zero key (a placeholder
// left in a config file).
func checkSecret(k Key) error {
	if len(k.Secret) != KeySize {
		return fmt.Errorf("key %q must be %d bytes, got %d", k.ID, KeySize, len(k.Secret))
	}
	if subtle.ConstantTimeCompare(k.Secret, make([]byte, KeySize)) == 1 {
		return fmt.Errorf("key %q is all zeros", k.ID)
	}
	return nil
}

// Config configures [New] and [NewHasher].
type Config struct {
	// Keys is the keyring: every key that may have sealed (or hashed) a
	// stored value. Required.
	Keys []Key
	// ActiveKeyID is the ID of the key that seals (or hashes) new values.
	// It must be one of Keys. Required.
	ActiveKeyID string
}

// keyring is a validated Config with derived subkeys.
type keyring struct {
	active string
	ids    []string // active first, then config order
	keys   map[string][]byte
}

// newKeyring validates cfg and derives one subkey per key with info.
func newKeyring(cfg Config, info string) (*keyring, error) {
	if len(cfg.Keys) == 0 {
		return nil, errors.New("secretbox: Config.Keys is empty")
	}
	if cfg.ActiveKeyID == "" {
		return nil, errors.New("secretbox: Config.ActiveKeyID is empty")
	}
	kr := &keyring{active: cfg.ActiveKeyID, keys: make(map[string][]byte, len(cfg.Keys))}
	seen := make([][]byte, 0, len(cfg.Keys))
	for i, k := range cfg.Keys {
		if err := checkKeyID(k.ID); err != nil {
			return nil, fmt.Errorf("secretbox: key %d: %w", i, err)
		}
		if err := checkSecret(k); err != nil {
			return nil, fmt.Errorf("secretbox: %w", err)
		}
		if _, dup := kr.keys[k.ID]; dup {
			return nil, fmt.Errorf("secretbox: duplicate key ID %q", k.ID)
		}
		for _, s := range seen {
			if bytes.Equal(s, k.Secret) {
				return nil, fmt.Errorf("secretbox: key %q reuses the secret of another key", k.ID)
			}
		}
		seen = append(seen, k.Secret)
		sub, err := hkdf.Key(sha256.New, k.Secret, nil, info, KeySize)
		if err != nil {
			return nil, fmt.Errorf("secretbox: derive key %q: %w", k.ID, err)
		}
		kr.keys[k.ID] = sub
	}
	if _, ok := kr.keys[cfg.ActiveKeyID]; !ok {
		return nil, fmt.Errorf("secretbox: active key %q is not in Config.Keys", cfg.ActiveKeyID)
	}
	kr.ids = append(kr.ids, cfg.ActiveKeyID)
	for _, k := range cfg.Keys {
		if k.ID != cfg.ActiveKeyID {
			kr.ids = append(kr.ids, k.ID)
		}
	}
	return kr, nil
}

// describe is the redacted description shared by Box and Hasher.
func (kr *keyring) describe(kind string) string {
	return fmt.Sprintf("secretbox.%s{active: %s, keys: %s}", kind, kr.active, strings.Join(kr.ids, ","))
}
