# Design: `pagination`

Status: accepted (owner, 2026-12-10). The owner chose the recommended option
of every question below. Wire contract: [../migration/pagination.md](../migration/pagination.md).

## 1. Why

Every service has list methods. Done ad hoc, they go wrong in the same ways:

- offset paging (`LIMIT/OFFSET`) that gets slower with each page and skips
  or repeats rows when data changes between pages;
- page tokens that are base64 JSON, so clients read them, build their own,
  and then depend on the format;
- tokens accepted with a different filter, returning a page of another
  query;
- no limit on `page_size`, or a negative value passed straight to SQL.

`pagination` is the canonical package for the concern (D7), so these are
solved once, in the AIP-158 style that matches `errs` (AIP-193).

## 2. API

```go
pager, err := pagination.New[OrderCursor](pagination.Config{
	Scope: "orders.v1.OrderService/ListOrders", // required
	Keys:  []pagination.Key{newKey, oldKey},    // required; Keys[0] encrypts
	// DefaultPageSize 50, MaxPageSize 1000, TTL 24h
})

after, size, err := pager.Parse(req.PageToken, req.PageSize, req.Filter, req.OrderBy)
rows := query(after, size+1)
page, next, err := pagination.Trim(pager, rows, size, keyOf, req.Filter, req.OrderBy)

tok, err := pager.Next(lastKey, req.Filter, req.OrderBy) // lower level than Trim
size, err := pager.Size(req.PageSize)                     // clamping only
key, err := pagination.GenerateKey(id)
```

- `Pager[K]` is generic over the cursor type `K`, the last row's sort
  key(s). `K` round-trips through `encoding/json`.
- `Parse` returns `nil` for the first page (empty token), the effective
  page size, and errors ready for clients.
- The request fields a token is bound to are passed as variadic `bind`
  strings, in a fixed order. They are length-prefixed inside the token's
  authenticated data, so `("ab")` and `("a", "b")` never collide.
- `Next` always returns a token; `Trim` returns `""` on the last page
  (the "fetch size+1" pattern). The extra row is cut with a full slice
  expression, so appending to the page never overwrites it.
- Config struct only (D5: one style per package). No logger, no telemetry:
  the package does no I/O and logs nothing; the caller's errs handler logs
  the wrapped cause.

## 3. Decisions

### 3.1 Token protection: AES-256-GCM (owner)

Options were AES-GCM encryption (recommended), AES-GCM through the
`secretbox` package being built in parallel, and HMAC signing only.

Chosen: AES-256-GCM, stdlib only, inside this package. Tokens hide internal
keys and IDs, and clients cannot depend on their contents. `secretbox` was
not merged when this was written; D5 says not to import an unmerged area.
`pagination` can move onto `secretbox` later if the token bytes stay the
same, or with a version bump (`version` byte, see the wire contract).

Per-token key derivation: each token carries a random 16-byte salt, and the
AES key and the 12-byte GCM nonce are derived from the key secret and the
salt with HKDF-SHA256. Random 96-bit nonces under one key are limited to
about 2^32 messages (NIST SP 800-38D); a busy service could reach that
between rotations. With a fresh derived key per token the limit no longer
applies (a salt collision needs about 2^64 tokens). The cost is one HKDF and
one AES key schedule per token, a few microseconds.

The authenticated data binds the token to its version, key ID, salt,
`Config.Scope` and the `bind` values. A token used with another filter, on
another list method, or altered in any bit fails authentication.

### 3.2 Cursor type: typed generic `Pager[K]` (owner)

Options were `Pager[K]` (recommended) and `[]any` encoded as JSON.

Chosen: `Pager[K]`. Services get compile-time types and no assertions;
`[]any` would decode numbers as `float64` and need runtime checks in each
service. The cursor is decoded with `DisallowUnknownFields` and no trailing
data, so a token from an older cursor shape after a deploy is refused as
`INVALID_PAGE_TOKEN` rather than silently half-decoded. Short JSON tags
keep tokens short.

### 3.3 Keys: key ring with key IDs (owner)

Options were a key ring (recommended) and a single key.

Chosen: `Config.Keys []Key`, each `{ID uint8, Secret []byte}` with a 32-byte secret.
`Keys[0]` encrypts; every key decrypts tokens with its ID. Rotation: deploy
`[new, old]`, wait one TTL, deploy `[new]`. IDs must be unique; secrets must
be exactly 32 bytes; `New` copies them.

### 3.4 Expiry: 24 hours by default (owner)

Options were 24h by default (recommended), no expiry unless configured, and
1h by default.

Chosen: `Config.TTL` defaults to 24h; `NoExpiry` disables it explicitly;
other negative values are rejected. The token stores its issue time, not
its expiry, so lowering TTL also shortens tokens already issued. A token
issued more than one minute in the future (by the verifier's clock) is
refused, since with a valid key it can only come from a broken clock or a
leaked key.

### 3.5 Smaller decisions (taken in implementation)

- **`Config.Scope` is required.** Without it, a token from one list method
  with the same cursor shape and key would be accepted by another. Failing
  closed costs one string per Pager.
- **Page size:** 0 → `DefaultPageSize` (50, or `MaxPageSize` when only that
  is set and smaller), above `MaxPageSize` (1000) →
  `MaxPageSize`, negative → `errs.ErrInvalidPageSize` with metadata
  `max_page_size`. `page_size` is not bound to the token: AIP-158 lets
  clients change it between pages.
- **Errors:** the existing catalog reasons `INVALID_PAGE_TOKEN` and
  `INVALID_PAGE_SIZE` (with en/vi messages already in `i18n`); no new
  reasons. Every token failure is the same client error; the cause is
  wrapped for logs. `ErrTokenExpired` is exported so services can count
  expiries.
- **Length cap:** `MaxTokenLength` = 1024 characters. `Parse` refuses longer
  input before decoding; `Next` refuses to issue a longer token (an error
  for the server, not the client).
- **Canonical tokens:** strict base64url, CR/LF refused, so a token has
  one accepted spelling (review fix, 2026-12-11).
- **UTF-8 cursors:** `Next` refuses a cursor whose encoded strings are not
  valid UTF-8, because JSON would replace them with U+FFFD and resume at
  the wrong row (review fix).
- **Cursor changes:** change `Scope` or rotate the key with any cursor type
  change; adding a field would otherwise be read with its zero value.
- **Secret redaction:** `Key` implements `String`, `GoString` and
  `MarshalJSON` with the secret redacted. kitchen/log has no `LogValuer`
  hook outside `log/`; slog's handlers use these methods.
- **Keyset only.** No offset mode and no previous-page token (AIP-158 has
  neither). Sort direction and the SQL are the service's; USAGE shows the
  row-comparison query.

## 4. Lint (D7)

No library sits behind `pagination`. depguard denies cursor-pagination
libraries in favour of it (`github.com/pilagod/gorm-cursor-paginator`,
`github.com/morkid/paginate`, `github.com/vcraescu/go-paginator`). Hand-rolled
page tokens cannot be detected by lint; reviews catch them.

## 5. Left open

- Moving the AES-GCM code onto `secretbox` once it is merged, if its format
  fits (it would be a token version bump only if the bytes change).
- Metrics (`expired` vs `invalid` token counts) are left to the service's
  errs handler and logs; the package has no telemetry.
