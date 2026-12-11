package pagination

import (
	"crypto/rand"
	"errors"
	"fmt"
	"time"
)

// Defaults applied by New to zero Config fields.
const (
	DefaultPageSize    = 50
	DefaultMaxPageSize = 1000
	DefaultTTL         = 24 * time.Hour
)

// NoExpiry is the Config.TTL of tokens that never expire.
const NoExpiry time.Duration = -1

// KeySize is the length of a Key secret in bytes (AES-256).
const KeySize = 32

// Key is one token key of a key ring.
type Key struct {
	// ID identifies the key inside tokens; unique within Config.Keys.
	ID uint8
	// Secret is KeySize random bytes.
	Secret []byte
}

// String returns the key ID with the secret redacted.
func (k Key) String() string { return fmt.Sprintf("pagination.Key{ID: %d, Secret: REDACTED}", k.ID) }

// GoString redacts the secret for %#v.
func (k Key) GoString() string { return k.String() }

// MarshalJSON redacts the secret.
func (k Key) MarshalJSON() ([]byte, error) {
	return fmt.Appendf(nil, `{"id":%d,"secret":"REDACTED"}`, k.ID), nil
}

// GenerateKey returns a new random Key with the given ID.
func GenerateKey(id uint8) (Key, error) {
	s := make([]byte, KeySize)
	if _, err := rand.Read(s); err != nil {
		return Key{}, fmt.Errorf("pagination: generate key: %w", err)
	}
	return Key{ID: id, Secret: s}, nil
}

// Config configures a Pager. Scope and Keys are required.
type Config struct {
	// Scope names the list method, e.g. "orders.v1.OrderService/ListOrders".
	Scope string

	// Keys is the key ring. Keys[0] encrypts; every key decrypts.
	Keys []Key

	// DefaultPageSize is used when page_size is 0. Default 50, or
	// MaxPageSize when that is smaller.
	DefaultPageSize int32

	// MaxPageSize caps page_size; larger values are lowered to it.
	// Default 1000. Must be >= DefaultPageSize.
	MaxPageSize int32

	// TTL is how long a token stays valid after it was issued. Default 24h;
	// NoExpiry disables expiry. Other negative values are invalid.
	TTL time.Duration
}

func (c Config) withDefaults() (Config, error) {
	if c.Scope == "" {
		return c, errors.New("pagination: Config.Scope is required")
	}
	if len(c.Keys) == 0 {
		return c, errors.New("pagination: Config.Keys needs at least one key")
	}
	seen := make(map[uint8]bool, len(c.Keys))
	for i, k := range c.Keys {
		if len(k.Secret) != KeySize {
			return c, fmt.Errorf("pagination: Config.Keys[%d] (id %d): secret must be %d bytes, got %d", i, k.ID, KeySize, len(k.Secret))
		}
		if seen[k.ID] {
			return c, fmt.Errorf("pagination: Config.Keys[%d]: duplicate key id %d", i, k.ID)
		}
		seen[k.ID] = true
	}
	if c.DefaultPageSize < 0 || c.MaxPageSize < 0 {
		return c, errors.New("pagination: page sizes must not be negative")
	}
	switch {
	case c.DefaultPageSize == 0 && c.MaxPageSize == 0:
		c.DefaultPageSize, c.MaxPageSize = DefaultPageSize, DefaultMaxPageSize
	case c.DefaultPageSize == 0:
		c.DefaultPageSize = min(DefaultPageSize, c.MaxPageSize)
	case c.MaxPageSize == 0:
		c.MaxPageSize = max(DefaultMaxPageSize, c.DefaultPageSize)
	}
	if c.DefaultPageSize > c.MaxPageSize {
		return c, fmt.Errorf("pagination: DefaultPageSize %d exceeds MaxPageSize %d", c.DefaultPageSize, c.MaxPageSize)
	}
	switch {
	case c.TTL == 0:
		c.TTL = DefaultTTL
	case c.TTL < 0 && c.TTL != NoExpiry:
		return c, fmt.Errorf("pagination: invalid TTL %v (use NoExpiry to disable expiry)", c.TTL)
	}
	return c, nil
}
