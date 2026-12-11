package secretbox

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"errors"
	"fmt"

	"github.com/dungnh3/kitchen/log"
)

// Errors returned by [Box.Open] and the helpers built on it. None of them
// carries plaintext or key material.
var (
	// ErrAADRequired is returned when the associated data is empty,
	// including the nil that [AAD] returns when a part is empty.
	ErrAADRequired = errors.New("secretbox: associated data is required")
	// ErrMalformed is returned for a value that is not a secretbox value:
	// too short, an unknown format version, a bad header or bad base64.
	ErrMalformed = errors.New("secretbox: malformed value")
	// ErrUnknownKey is returned when a value names a key that is not in the
	// keyring (a deployment problem: an old key was removed too early).
	ErrUnknownKey = errors.New("secretbox: unknown key ID")
	// ErrDecrypt is returned when authentication fails: a wrong key,
	// tampered bytes or a wrong AAD. The three are not told apart.
	ErrDecrypt = errors.New("secretbox: decryption failed")
)

// formatV1 is the first byte of every value sealed by this version.
const formatV1 = 0x01

// gcmOverhead is the random nonce (12) plus the tag (16).
const gcmOverhead = 12 + 16

// boxEncoding is the text form of SealString / OpenString.
var boxEncoding = base64.RawURLEncoding.Strict()

// Box encrypts and decrypts values with AES-256-GCM and a keyring. It is
// safe for concurrent use.
//
// A Box prints its key IDs, never its keys, through fmt and kitchen/log.
type Box struct {
	kr    *keyring
	aeads map[string]cipher.AEAD
}

// New returns a Box that seals with cfg.ActiveKeyID and opens values sealed
// by any key in cfg.Keys. It validates every key (32 bytes, not all zeros,
// unique IDs and secrets).
func New(cfg Config) (*Box, error) {
	kr, err := newKeyring(cfg, infoAEAD)
	if err != nil {
		return nil, err
	}
	b := &Box{kr: kr, aeads: make(map[string]cipher.AEAD, len(kr.keys))}
	for id, sub := range kr.keys {
		block, err := aes.NewCipher(sub)
		if err != nil {
			return nil, fmt.Errorf("secretbox: key %q: %w", id, err)
		}
		aead, err := cipher.NewGCMWithRandomNonce(block)
		if err != nil {
			return nil, fmt.Errorf("secretbox: key %q: %w", id, err)
		}
		b.aeads[id] = aead
	}
	return b, nil
}

// ActiveKeyID returns the ID of the key that seals new values.
func (b *Box) ActiveKeyID() string { return b.kr.active }

// String describes the Box by its key IDs.
func (b *Box) String() string { return b.kr.describe("Box") }

// GoString returns the same as String.
func (b *Box) GoString() string { return b.String() }

// LogValue implements slog.LogValuer: a Box logs its key IDs only.
func (b *Box) LogValue() log.Value { return log.String("", b.String()).Value }

// header returns 0x01 | len(id) | id.
func header(id string) []byte {
	h := make([]byte, 0, 2+len(id))
	h = append(h, formatV1, byte(len(id))) //nolint:gosec // G115: key IDs are validated to 1..32 bytes
	return append(h, id...)
}

// additionalData is the header followed by the caller's AAD. The header is
// length-prefixed, so the concatenation is unambiguous.
func additionalData(hdr, aad []byte) []byte {
	ad := make([]byte, 0, len(hdr)+len(aad))
	ad = append(ad, hdr...)
	return append(ad, aad...)
}

// Seal encrypts plaintext with the active key and binds it to aad, which
// must not be empty (build it with [AAD]). The result is
// 0x01 | len(keyID) | keyID | nonce | ciphertext | tag.
func (b *Box) Seal(ctx context.Context, plaintext, aad []byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(aad) == 0 {
		return nil, ErrAADRequired
	}
	hdr := header(b.kr.active)
	aead := b.aeads[b.kr.active]
	out := make([]byte, len(hdr), len(hdr)+gcmOverhead+len(plaintext))
	copy(out, hdr)
	// The nonce is nil because NewGCMWithRandomNonce generates a random one
	// per call and prepends it.
	return aead.Seal(out, nil, plaintext, additionalData(hdr, aad)), nil //nolint:gosec // G407: random nonce, see above
}

// parse splits a value into its key ID, header and sealed part (nonce,
// ciphertext and tag).
func parse(value []byte) (id string, hdr, sealed []byte, err error) {
	if len(value) < 2 || value[0] != formatV1 {
		return "", nil, nil, ErrMalformed
	}
	n := int(value[1])
	if n == 0 || n > maxKeyIDLen || len(value) < 2+n+gcmOverhead {
		return "", nil, nil, ErrMalformed
	}
	id = string(value[2 : 2+n])
	if checkKeyID(id) != nil {
		return "", nil, nil, ErrMalformed
	}
	return id, value[:2+n], value[2+n:], nil
}

// Open decrypts a value sealed by [Box.Seal] with any key in the keyring,
// checking it against aad. It returns [ErrMalformed], [ErrUnknownKey],
// [ErrDecrypt] or [ErrAADRequired], and never partial plaintext.
func (b *Box) Open(ctx context.Context, value, aad []byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(aad) == 0 {
		return nil, ErrAADRequired
	}
	id, hdr, sealed, err := parse(value)
	if err != nil {
		return nil, err
	}
	aead, ok := b.aeads[id]
	if !ok {
		return nil, fmt.Errorf("%w %q", ErrUnknownKey, id)
	}
	pt, err := aead.Open(nil, nil, sealed, additionalData(hdr, aad))
	if err != nil {
		return nil, ErrDecrypt
	}
	return pt, nil
}

// SealString seals plaintext like [Box.Seal] and returns unpadded base64url,
// for TEXT columns.
func (b *Box) SealString(ctx context.Context, plaintext string, aad []byte) (string, error) {
	v, err := b.Seal(ctx, []byte(plaintext), aad)
	if err != nil {
		return "", err
	}
	return boxEncoding.EncodeToString(v), nil
}

// OpenString opens a value from [Box.SealString].
func (b *Box) OpenString(ctx context.Context, value string, aad []byte) (string, error) {
	// The length check refuses "\r" and "\n", which the decoder skips.
	v, err := boxEncoding.DecodeString(value)
	if err != nil || len(value) != boxEncoding.EncodedLen(len(v)) {
		return "", ErrMalformed
	}
	pt, err := b.Open(ctx, v, aad)
	if err != nil {
		return "", err
	}
	return string(pt), nil
}

// KeyID returns the ID of the key that sealed value, without decrypting
// it. The ID is not authenticated until [Box.Open] succeeds.
func (b *Box) KeyID(value []byte) (string, error) {
	id, _, _, err := parse(value)
	return id, err
}

// NeedsRotation reports whether value was sealed by a key other than the
// active one, so [Box.Rewrap] should re-seal it. It returns
// [ErrMalformed] for a value that is not a secretbox value.
func (b *Box) NeedsRotation(value []byte) (bool, error) {
	id, err := b.KeyID(value)
	if err != nil {
		return false, err
	}
	return id != b.kr.active, nil
}

// Rewrap opens value with whichever key sealed it and seals the plaintext
// again with the active key and the same aad. It always produces a new
// value (a fresh nonce); check [Box.NeedsRotation] first to skip writes.
func (b *Box) Rewrap(ctx context.Context, value, aad []byte) ([]byte, error) {
	pt, err := b.Open(ctx, value, aad)
	if err != nil {
		return nil, err
	}
	defer clear(pt)
	return b.Seal(ctx, pt, aad)
}
