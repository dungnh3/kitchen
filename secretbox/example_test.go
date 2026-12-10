package secretbox_test

import (
	"context"
	"errors"
	"fmt"

	"github.com/dungnh3/kitchen/errs"
	"github.com/dungnh3/kitchen/log"
	"github.com/dungnh3/kitchen/secretbox"
)

// Example keys only. Real keys come from a secret manager: generate one with
// secretbox.GenerateKey or "openssl rand -base64 32".
const (
	exampleKeys       = "2026-06:eXwKBbGKiSy5Gniq7u3FpDWtDPmbHz/TtY4hwQ7oh5E=,2026-12:iTz43P4VCa1GWpaOL03rapyudYV4OTGtso1dZeektBc="
	examplePepperKeys = "p1:as+u2tRgSDcZ2YVb7aqZ7LfPSxmnfT71/vpWUo/ru4U="
)

// Encrypt a column value. The AAD names the table, column and row, so the
// value does not open anywhere else.
func Example() {
	ctx := context.Background()
	keys, err := secretbox.ParseKeys(exampleKeys) // e.g. os.Getenv("PII_KEYS")
	if err != nil {
		panic(err)
	}
	box, err := secretbox.New(secretbox.Config{Keys: keys, ActiveKeyID: "2026-12"})
	if err != nil {
		panic(err)
	}

	aad := secretbox.AAD("users", "email", "42")
	sealed, err := box.Seal(ctx, []byte("alice@example.com"), aad) // store in a bytea column
	if err != nil {
		panic(err)
	}

	email, err := box.Open(ctx, sealed, aad)
	if err != nil {
		panic(err)
	}
	fmt.Println(string(email))

	_, err = box.Open(ctx, sealed, secretbox.AAD("users", "email", "43"))
	fmt.Println(err)
	// Output:
	// alice@example.com
	// secretbox: decryption failed
}

// SealString and OpenString store values in TEXT columns (unpadded
// base64url).
func ExampleBox_SealString() {
	ctx := context.Background()
	keys, err := secretbox.ParseKeys(exampleKeys)
	if err != nil {
		panic(err)
	}
	box, err := secretbox.New(secretbox.Config{Keys: keys, ActiveKeyID: "2026-12"})
	if err != nil {
		panic(err)
	}

	aad := secretbox.AAD("oauth_tokens", "refresh_token", "conn_7")
	s, err := box.SealString(ctx, "1//0gRefreshToken", aad)
	if err != nil {
		panic(err)
	}
	token, err := box.OpenString(ctx, s, aad)
	if err != nil {
		panic(err)
	}
	fmt.Println(token)
	// Output: 1//0gRefreshToken
}

// After a new key becomes active, re-encrypt stored values in a background
// job: NeedsRotation skips values already on the active key.
func ExampleBox_Rewrap() {
	ctx := context.Background()
	keys, err := secretbox.ParseKeys(exampleKeys)
	if err != nil {
		panic(err)
	}
	before, err := secretbox.New(secretbox.Config{Keys: keys, ActiveKeyID: "2026-06"})
	if err != nil {
		panic(err)
	}
	after, err := secretbox.New(secretbox.Config{Keys: keys, ActiveKeyID: "2026-12"})
	if err != nil {
		panic(err)
	}

	aad := secretbox.AAD("users", "phone", "42")
	stored, err := before.Seal(ctx, []byte("+84 90 000 0000"), aad)
	if err != nil {
		panic(err)
	}

	if need, err := after.NeedsRotation(stored); err == nil && need {
		stored, err = after.Rewrap(ctx, stored, aad) // UPDATE ... SET phone = $1
		if err != nil {
			panic(err)
		}
	}
	id, _ := after.KeyID(stored)
	fmt.Println(id)
	// Output: 2026-12
}

// Store only the hash of an API key; find the row by hash, then verify.
func ExampleHasher() {
	keys, err := secretbox.ParseKeys(examplePepperKeys) // e.g. os.Getenv("TOKEN_PEPPER_KEYS")
	if err != nil {
		panic(err)
	}
	h, err := secretbox.NewHasher(secretbox.Config{Keys: keys, ActiveKeyID: "p1"})
	if err != nil {
		panic(err)
	}

	issued := "sk_7Hq2mXc9LwP4vRt8NzKb3YdA" // shown to the user once
	stored := h.Hash(issued)                // INSERT ... token_hash

	// On a request: SELECT ... WHERE token_hash = ANY($1), with
	// h.Candidates(presented), then confirm.
	fmt.Println(h.Verify(issued, stored))
	fmt.Println(h.Verify("sk_guess", stored))
	fmt.Println(h.NeedsRotation(stored))
	// Output:
	// true
	// false
	// false
}

// AAD length-prefixes each part, so different splits never collide.
func ExampleAAD() {
	fmt.Printf("%x\n", secretbox.AAD("users", "email", "42"))
	fmt.Println(string(secretbox.AAD("ab", "c")) == string(secretbox.AAD("a", "bc")))
	// Output:
	// 05757365727305656d61696c023432
	// false
}

// Keys print and log as [REDACTED]; a config struct holding them is safe to
// log.
func ExampleKey() {
	keys, err := secretbox.ParseKeys(exampleKeys)
	if err != nil {
		panic(err)
	}
	fmt.Println(keys[0])
	fmt.Printf("%+v\n", keys)

	// Logs "keys":["2026-06:[REDACTED]","2026-12:[REDACTED]"].
	log.Discard().Info("config loaded", log.Any("keys", keys))
	// Output:
	// 2026-06:[REDACTED]
	// [2026-06:[REDACTED] 2026-12:[REDACTED]]
}

// A tool that provisions a new key prints its text form once, for the
// secret manager.
func ExampleGenerateKey() {
	s, err := secretbox.GenerateKey("2027-06")
	if err != nil {
		panic(err)
	}
	k, err := secretbox.ParseKey(s)
	if err != nil {
		panic(err)
	}
	fmt.Println(k.ID, len(k.Secret))
	// Output: 2027-06 32
}

// A failed Open is a server fault: wrap it in errs.ErrInternal so the client
// sees a sanitised 500, and log the cause. ErrUnknownKey means a key was
// removed from the keyring too early.
func ExampleBox_Open_errors() {
	ctx := context.Background()
	keys, err := secretbox.ParseKeys(exampleKeys)
	if err != nil {
		panic(err)
	}
	old, err := secretbox.New(secretbox.Config{Keys: keys[:1], ActiveKeyID: "2026-06"})
	if err != nil {
		panic(err)
	}
	box, err := secretbox.New(secretbox.Config{Keys: keys[1:], ActiveKeyID: "2026-12"}) // 2026-06 removed
	if err != nil {
		panic(err)
	}
	aad := secretbox.AAD("users", "email", "42")
	stored, err := old.Seal(ctx, []byte("alice@example.com"), aad)
	if err != nil {
		panic(err)
	}

	_, err = box.Open(ctx, stored, aad)
	if err != nil {
		if errors.Is(err, secretbox.ErrUnknownKey) {
			log.Discard().ErrorContext(ctx, "secretbox key missing", log.Err(err))
		}
		err = errs.Wrap(err, errs.ErrInternal)
	}
	fmt.Println(errors.Is(err, secretbox.ErrUnknownKey), errs.Code(err))
	// Output: true Internal
}
