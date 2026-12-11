# secretbox

`secretbox` encrypts sensitive fields before they are stored (PII,
third-party OAuth tokens) and hashes the secrets a service issues (API keys,
tokens) so only their hash is stored. It is the canonical package for both
(D7 row "Encryption at rest" in [decisions](../docs/decisions.md)): do not
call `crypto/aes` or `crypto/cipher` yourself, and do not store plain
`sha256(token)`. Design: [docs/design/secretbox.md](../docs/design/secretbox.md).

## Install

```bash
go get github.com/dungnh3/kitchen
```

`secretbox` is in the core module and uses only the standard library.

## Quick start

### Encrypt a field

```go
keys, err := secretbox.ParseKeys(os.Getenv("PII_KEYS")) // "2026-12:base64,..."
box, err := secretbox.New(secretbox.Config{Keys: keys, ActiveKeyID: "2026-12"})

aad := secretbox.AAD("users", "email", userID)
sealed, err := box.Seal(ctx, []byte(email), aad) // store in a bytea column

email, err := box.Open(ctx, sealed, aad)
```

For a TEXT column use `SealString` / `OpenString` (unpadded base64url):

```go
aad := secretbox.AAD("oauth_tokens", "refresh_token", connID)
s, err := box.SealString(ctx, refreshToken, aad)
token, err := box.OpenString(ctx, s, aad)
```

### Hash an issued token

```go
keys, err := secretbox.ParseKeys(os.Getenv("TOKEN_PEPPER_KEYS"))
h, err := secretbox.NewHasher(secretbox.Config{Keys: keys, ActiveKeyID: "p1"})

stored := h.Hash(issued) // INSERT ... token_hash; show `issued` to the user once

// On a request: find the row by hash, then confirm in constant time.
// An empty presented token has no candidates and never verifies.
//   SELECT ... WHERE token_hash = ANY($1)   -- $1 = h.Candidates(presented)
ok := h.Verify(presented, row.TokenHash)
```

### What the defaults give you

- AES-256-GCM with a random 96-bit nonce per value (stdlib
  `cipher.NewGCMWithRandomNonce`). Sealing the same plaintext twice gives
  two different values.
- Every value names its key, so old keys keep opening while a new key
  seals (rotation, below).
- AAD is required: a value copied to another row or column does not open.
- `Open` fails closed: a wrong key, tampered bytes or a wrong AAD return
  `ErrDecrypt` and no plaintext.
- Keys are validated at `New`: exactly 32 bytes, not all zeros, unique IDs
  and secrets. `New` returns an error; it never panics.
- Keys, `Box` and `Hasher` print as `[REDACTED]` (fmt, kitchen/log, JSON).
- Raw keys are never used directly: `Box` and `Hasher` derive separate
  subkeys with HKDF-SHA256.

## Configuration

`Config` is shared by `New` and `NewHasher`.

| Field | Default | Notes |
|---|---|---|
| `Keys` | required | Every key that may have sealed or hashed a stored value. |
| `ActiveKeyID` | required | The key that seals or hashes new values; must be in `Keys`. |

Keys come from the service's own configuration (kitchen has no config
loader). The text form is `id:base64`, comma-separated for several keys:

```bash
PII_KEYS="2026-06:eXwKBbGK...h5E=,2026-12:iTz43P4V...tBc="
PII_ACTIVE_KEY=2026-12
```

Generate a key with `secretbox.GenerateKey("2026-12")` or
`echo "2026-12:$(openssl rand -base64 32)"`, and keep it in a secret manager.
A config struct may hold `[]secretbox.Key` directly: `Key` implements
`encoding.TextUnmarshaler`, and marshals back as `id:[REDACTED]`.

Use different keys for `Box` and `Hasher`, and for unrelated data sets
(PII vs. OAuth tokens), so one leaked key exposes less.

## Choosing the AAD

The AAD is not secret and is not stored; it is the context the value
belongs to. `Open` succeeds only with the exact same AAD.

- Use parts that identify the slot and never change for that row: table,
  column, primary key (`AAD("users", "email", userID)`).
- Do not use mutable fields (an email address, a status), or the value
  stops opening when they change.
- `AAD` length-prefixes each part, so `AAD("ab", "c")` and
  `AAD("a", "bc")` differ. Build AAD with it rather than joining strings.
- Every part must be non-empty. If any part is empty (a row ID not set
  yet), `AAD` returns nil and `Seal`/`Open` return `ErrAADRequired`, rather
  than binding the value to every row with the same gap.
- Values without a row yet (sealed before the INSERT): use a client-side
  ID (UUID) or a natural key, not a database sequence.

## Integration with kitchen

### Logging

Log key IDs, never values. Keys, `Box` and `Hasher` are safe to log:

```go
fmt.Println(keys[0])         // 2026-06:[REDACTED]
fmt.Printf("%+v\n", keys)    // [2026-06:[REDACTED] 2026-12:[REDACTED]]
logger.Info("config loaded", log.Any("keys", keys))
```

Never log plaintexts or the result of `EncodeKey` / `GenerateKey`.

### errs

A failed `Open` is a server fault. Wrap it in `errs.ErrInternal`: the client
gets a sanitised 500, the cause stays in the logs.

```go
_, err = box.Open(ctx, stored, aad)
if err != nil {
	if errors.Is(err, secretbox.ErrUnknownKey) {
		logger.ErrorContext(ctx, "secretbox key missing", log.Err(err))
	}
	err = errs.Wrap(err, errs.ErrInternal)
}
```

`ErrUnknownKey` means a key was removed from the keyring while values still
name it; alert on it. `ErrDecrypt` means tampering, a wrong key under a
reused ID, or a wrong AAD.

### pgx / mysqlx

Store `Seal` output in `bytea` (PostgreSQL) or `VARBINARY`/`BLOB` (MySQL),
and `SealString` output in `text`. A sealed value is `len(plaintext) + 30 +
len(keyID)` bytes. Encrypted columns cannot be searched or indexed; if you
need lookup by email, add a blind index (see Advanced).

## Advanced

### Rotating an encryption key

1. Generate the new key. Deploy it to every instance as an **inactive** key
   (`Keys: [old, new]`, `ActiveKeyID: old`). Instances that know the new
   key can open what it will seal.
2. Make it active (`ActiveKeyID: new`). New writes use it; old values still
   open.
3. Re-encrypt in a background job (`jobs.PeriodicFunc` or a one-off), in
   batches:

```go
if need, err := box.NeedsRotation(stored); err == nil && need {
	stored, err = box.Rewrap(ctx, stored, aad) // UPDATE ... SET phone = $1
}
```

4. When no row names the old key (`box.KeyID(value)`), remove it.

Rotate at least yearly, and well before 2^32 values are sealed with one key
(the random-nonce limit of AES-GCM).

### Rotating a pepper key

Hashes cannot be re-computed without the token, so old hashes stay until
their token is presented again. Use the same order as for an encryption
key; skipping step 1 locks out tokens issued during the rollout (an
instance that does not know the new key cannot verify their hashes).

1. Deploy the new key to every instance as an **inactive** key
   (`Keys: [old, new]`, `ActiveKeyID: old`).
2. Make it active (`ActiveKeyID: new`). New tokens are hashed with it.
   Look rows up with `Candidates(token)` (active key first), which covers
   both keys.
3. When a token verifies against a hash with `NeedsRotation(stored)`,
   store `Hash(token)` in its place.
4. Remove the old key when no stored hash names it, or when the tokens
   hashed with it have expired.

### Blind index for lookups

An encrypted column cannot be searched. To find a user by an encrypted
email, also store a keyed hash of the normalised email (a "blind index"):

```go
sealed, err := box.Seal(ctx, []byte(email), secretbox.AAD("users", "email", userID))
index := h.Hash(strings.ToLower(strings.TrimSpace(email))) // indexed column
```

This is a keyed lookup, not a verifier, and the trade-off is real:

- It leaks equality: two rows with the same email have the same index.
- An email is guessable. Anyone who holds the index pepper and a database
  dump can recover emails by hashing candidates at HMAC speed. The index is
  only as safe as its pepper.

So give each index its own pepper key (never the one that hashes API
keys), keep it in the secret manager like any other key, and build indexes
only for columns that must be looked up. "Hasher only for ≥128-bit
tokens" in the checklist is about verifying secrets; a blind index is
the one accepted exception, with the risks above.

## Testing

Tests can build a real `Box` with fixed keys; it is fast and has no I/O:

```go
key := secretbox.Key{ID: "test", Secret: bytes.Repeat([]byte{1}, secretbox.KeySize)}
box, err := secretbox.New(secretbox.Config{Keys: []secretbox.Key{key}, ActiveKeyID: "test"})
```

Assert on errors with `errors.Is(err, secretbox.ErrDecrypt)` and friends.
Never use a test key outside tests; an all-zero key is refused.

## Observability

`secretbox` emits no spans, metrics or logs: an operation takes
microseconds and has no I/O. Trace the surrounding database call. The
errors it returns are `ErrAADRequired`, `ErrMalformed`, `ErrUnknownKey`,
`ErrDecrypt` and the context's error.

## Production checklist

- Keys come from a secret manager, never from the repository.
- Separate keys for `Box` and `Hasher`, and per data set.
- AAD names the table, column and an immutable row ID.
- A rotation runbook exists; a key is removed only after a scan shows no
  value names it.
- `Hasher` verifies only tokens with at least 128 random bits. A blind
  index over a guessable column is the one exception, with its own pepper
  (see "Blind index"). Passwords and PINs need a slow hash; ask before
  adding one.
- Never issue an empty token: `Verify("", ...)` is always false and
  `Candidates("")` is empty.
- Alert on `ErrUnknownKey` and `ErrDecrypt`.

## Migrating from the old kitchen

The old kitchen had no such package. Moving hand-rolled encryption onto
`secretbox`, and the at-rest format contract, are in
[docs/migration/secretbox.md](../docs/migration/secretbox.md).
