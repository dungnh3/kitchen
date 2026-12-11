# Migration and contract: `secretbox`

The old kitchen had no encryption or token-hashing package, so there is no
symbol mapping. This file is the **at-rest contract**: values written by
`secretbox` live in databases for years, so every later version must keep
opening and verifying them. Design: `docs/design/secretbox.md`.

## 1. Moving a service onto secretbox

- Hand-rolled AES-GCM / CBC field encryption: add a `Box` with a new key,
  read old values with the old code, write them back with `Box.Seal` (a
  backfill job), then delete the old code. There is no import path for
  foreign ciphertexts on purpose.
- Plain `sha256(token)` columns: on the next successful login with a token,
  store `Hasher.Hash(token)` in a new column; expire tokens that never come
  back. A hash cannot be converted without the token.
- Passwords and PINs stay where they are: `Hasher` is not for them.

## 2. Contract

Changing anything below breaks data at rest. A change needs a new format
version (a new first byte or hash prefix) that is added next to the old one,
never in place of it. `contract_test.go` pins known-answer vectors; they must
never be edited.

### 2.1 Keys

- A key is 32 bytes with an ID of 1 to 32 characters from `[A-Za-z0-9._-]`.
- Text form: `<id>:<standard base64 with padding>`; a list is
  comma-separated.
- Subkeys: HKDF-SHA256 (RFC 5869), no salt, 32-byte output.
  - Box: info `kitchen/secretbox/v1/aes-256-gcm`.
  - Hasher: info `kitchen/secretbox/v1/hmac-sha256`.

### 2.2 Sealed value, format v1

```
offset  size        field
0       1           version = 0x01
1       1           n = len(keyID), 1..32
2       n           keyID (ASCII)
2+n     12          nonce (random)
14+n    len(pt)     AES-256-GCM ciphertext
...     16          GCM tag
```

- GCM additional data = bytes `[0, 2+n)` (version, length, key ID)
  followed by the caller's AAD.
- The text form (`SealString`) is the same bytes in unpadded base64url
  (RFC 4648 §5, no `=`). Only the canonical spelling is accepted.
- Minimum length: `2 + n + 28`.

### 2.3 AAD encoding

`AAD(parts...)` is, for each part, `uvarint(len(part)) || part`
(`encoding/binary` uvarint). `AAD("users", "email", "42")` is
`05 7573657273 05 656d61696c 02 3432`. Callers that build their own AAD
bytes must keep them stable for the life of the row. If any part is empty,
`AAD` returns nil (refused by `Seal`/`Open` as `ErrAADRequired`); the
encoding of non-empty parts is unchanged.

### 2.4 Hash, format hs1

```
hs1$<keyID>$<base64url(HMAC-SHA256(subkey, secret)), unpadded, 43 chars>
```

- Deterministic for a given key and secret, so it may be indexed.
- Only the canonical spelling verifies (no padding, no line breaks).
- The empty secret never verifies, whatever is stored.

### 2.5 Errors

`ErrAADRequired`, `ErrMalformed`, `ErrUnknownKey`, `ErrDecrypt` are matched
with `errors.Is`. Wrong key, tampered value and wrong AAD all return
`ErrDecrypt`; they must never be told apart.

## 3. Changelog

- Unreleased: first version; format v1, hash hs1.
