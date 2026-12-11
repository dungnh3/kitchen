# pagination: package rules

Security-relevant, and the token format is a wire contract. Read `USAGE.md`,
`docs/design/pagination.md` and `docs/migration/pagination.md` first.

## Token format

- The layout in `token.go` (version byte, key ID, salt, HKDF-derived key and
  nonce, AES-256-GCM, issue time + JSON cursor, length-prefixed AAD) is a
  wire contract: instances of different versions must read each other's
  tokens. Any change needs a new version byte, a reader for the old one
  during a rollout, and a note in `docs/migration/pagination.md`.
- Tokens are base64url without padding and at most `MaxTokenLength`
  characters. `Parse` checks the length before decoding, decodes strictly
  and refuses CR/LF: one token, one accepted spelling.
- Cursor strings must be valid UTF-8 (`Next` refuses others). Any cursor
  type change ships with a new `Scope` or a key rotation.
- Never reuse a GCM nonce under one key: the key and nonce are derived per
  token from a random salt. Do not switch to a fixed or counter nonce on the
  master secret.

## Fail closed

- Every token must be authenticated before anything in it is used: the
  cursor, the issue time, everything. No "unverified" or debug decode.
- The AAD binds `Config.Scope` and every bind value, length-prefixed, so
  `("ab")` never equals `("a", "b")`. Keep `Scope` required. Never bind
  `page_size` (AIP-158 lets clients change it).
- Expiry: `TTL` defaults to 24h; only the explicit `NoExpiry` disables it.
  Tokens from more than `maxClockSkew` in the future are refused.
- The cursor decodes strictly (unknown fields and trailing data refused).
- Do not relax any of these checks to make a test pass.

## Errors

- Clients only ever get `errs.ErrInvalidPageToken` or
  `errs.ErrInvalidPageSize`. All token failures look the same to clients;
  the precise cause is wrapped for logs (`errs.Wrap`). Never put the token,
  the cursor or a crypto error in the message or metadata.
- `Next`/`Trim` failures (unencodable cursor, token too long) are server
  bugs: plain errors, never `INVALID_PAGE_TOKEN`.

## Keys

- `Keys[0]` encrypts, every key decrypts by ID; IDs unique, secrets exactly
  `KeySize` bytes, copied by `New`. Never log or expose a secret: `Key`'s
  `String`, `GoString` and `MarshalJSON` redact it; keep them.

## Tests

- For every bug fixed, add an attack-style test: tampered byte, changed
  bind value, other scope, removed key, expired or future token.
- Expiry tests use `testing/synctest`, never `time.Sleep` in real time.
