package pagination

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"strings"
	"time"
)

// Token format v1 (a wire contract, see docs/migration/pagination.md):
//
//	token     = base64url-nopad(version || key_id || salt || sealed)
//	version   = 0x01
//	key_id    = 1 byte, Key.ID of the encrypting key
//	salt      = 16 random bytes
//	sealed    = AES-256-GCM(k, nonce, plaintext, aad)
//	k, nonce  = HKDF-SHA256(secret, salt, info = "kitchen/pagination/v1", 44 bytes) split 32 + 12
//	plaintext = issued_at (uint64 big-endian Unix seconds) || JSON(cursor)
//	aad       = version || key_id || salt || lp(scope) || uvarint(len(bind)) || lp(bind[i])...
//	lp(s)     = uvarint(len(s)) || s
//
// Each token has its own derived key and nonce, so a nonce is never reused
// under one key, and the 128-bit salt keeps derived-key collisions
// negligible far beyond the 2^32-message limit of random 96-bit GCM nonces.
const (
	tokenVersion = 0x01
	saltSize     = 16
	headerSize   = 2 + saltSize
	iatSize      = 8
	tagSize      = 16
	minRawSize   = headerSize + iatSize + tagSize
	nonceSize    = 12
	hkdfInfo     = "kitchen/pagination/v1"

	// MaxTokenLength is the longest page token Parse accepts and Next
	// issues, in characters. Keep cursors small: a few sort keys.
	MaxTokenLength = 1024

	// maxClockSkew tolerates instances whose clocks run slightly ahead.
	maxClockSkew = time.Minute
)

// enc is strict so one token has exactly one accepted spelling (non-zero
// padding bits are refused); open also refuses CR and LF, which Go's
// decoder would otherwise skip.
var enc = base64.RawURLEncoding.Strict()

// aead derives the per-token key and nonce from the key secret and the
// token's salt.
func (p *Pager[K]) aead(secret, salt []byte) (aead cipher.AEAD, nonce []byte, err error) {
	okm, err := hkdf.Key(sha256.New, secret, salt, hkdfInfo, KeySize+nonceSize)
	if err != nil {
		return nil, nil, err
	}
	block, err := aes.NewCipher(okm[:KeySize])
	if err != nil {
		return nil, nil, err
	}
	aead, err = cipher.NewGCMWithNonceSize(block, nonceSize)
	if err != nil {
		return nil, nil, err
	}
	return aead, okm[KeySize:], nil
}

func (p *Pager[K]) aad(header []byte, bind []string) []byte {
	n := len(header) + len(p.cfg.Scope) + 2*binary.MaxVarintLen64
	for _, b := range bind {
		n += len(b) + binary.MaxVarintLen64
	}
	a := make([]byte, 0, n)
	a = append(a, header...)
	a = binary.AppendUvarint(a, uint64(len(p.cfg.Scope)))
	a = append(a, p.cfg.Scope...)
	a = binary.AppendUvarint(a, uint64(len(bind)))
	for _, b := range bind {
		a = binary.AppendUvarint(a, uint64(len(b)))
		a = append(a, b...)
	}
	return a
}

func (p *Pager[K]) seal(last K, bind []string) (string, error) {
	cur, err := encodeCursor(last)
	if err != nil {
		return "", err
	}
	key := p.cfg.Keys[0]
	header := make([]byte, headerSize, headerSize+iatSize+len(cur)+tagSize)
	header[0] = tokenVersion
	header[1] = key.ID
	if _, err := rand.Read(header[2:]); err != nil {
		return "", fmt.Errorf("pagination: salt: %w", err)
	}
	aead, nonce, err := p.aead(key.Secret, header[2:])
	if err != nil {
		return "", fmt.Errorf("pagination: cipher: %w", err)
	}
	plain := make([]byte, iatSize, iatSize+len(cur))
	binary.BigEndian.PutUint64(plain, uint64(max(time.Now().Unix(), 0)))
	plain = append(plain, cur...)
	raw := aead.Seal(header, nonce, plain, p.aad(header, bind))
	tok := enc.EncodeToString(raw)
	if len(tok) > MaxTokenLength {
		return "", fmt.Errorf("pagination: page token is %d characters, over MaxTokenLength %d: use a smaller cursor", len(tok), MaxTokenLength)
	}
	return tok, nil
}

// open authenticates and decodes token. Its errors are causes for
// errs.ErrInvalidPageToken.
func (p *Pager[K]) open(token string, bind []string) (*K, error) {
	if len(token) > MaxTokenLength || strings.ContainsAny(token, "\r\n") {
		return nil, errMalformed
	}
	raw, err := enc.DecodeString(token)
	if err != nil || len(raw) < minRawSize || raw[0] != tokenVersion {
		return nil, errMalformed
	}
	secret, ok := p.keys[raw[1]]
	if !ok {
		return nil, errUnknownKey
	}
	header := raw[:headerSize]
	aead, nonce, err := p.aead(secret, header[2:])
	if err != nil {
		return nil, fmt.Errorf("pagination: cipher: %w", err)
	}
	plain, err := aead.Open(nil, nonce, raw[headerSize:], p.aad(header, bind))
	if err != nil {
		return nil, errNotAuthentic
	}
	iat := binary.BigEndian.Uint64(plain[:iatSize])
	if iat > 1<<62 {
		return nil, errFuture
	}
	issued := time.Unix(int64(iat), 0)
	now := time.Now()
	if issued.After(now.Add(maxClockSkew)) {
		return nil, errFuture
	}
	if p.cfg.TTL > 0 && now.Sub(issued) > p.cfg.TTL {
		return nil, ErrTokenExpired
	}
	return decodeCursor[K](plain[iatSize:])
}
