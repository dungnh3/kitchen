# Migration: pagination

The old kitchen library had no pagination package; services built page
tokens themselves. This guide is the wire contract of the new `pagination`
package and the steps to move a list method onto it. Design:
[../design/pagination.md](../design/pagination.md).

## Wire contract

### Request and response fields (AIP-158)

| Field | Meaning |
|---|---|
| `page_size` | 0 → the server default (50, or the maximum if that is smaller, unless configured); above the maximum (1000 unless configured) → the maximum; negative → error. Clients may change it between pages. |
| `page_token` | Empty for the first page; otherwise exactly the `next_page_token` of the previous response, with every other request field unchanged. |
| `next_page_token` | Empty on the last page. |

### Token format, version 1

Clients must treat tokens as opaque strings. The format is fixed for
servers (instances of different versions must read each other's tokens):

```
token     = base64url-nopad(version || key_id || salt || sealed)
version   = 0x01
key_id    = 1 byte, Key.ID of the encrypting key
salt      = 16 random bytes
k, nonce  = HKDF-SHA256(secret, salt, info "kitchen/pagination/v1", 44 bytes), split 32 + 12
sealed    = AES-256-GCM(k, nonce, plaintext, aad), 16-byte tag appended
plaintext = issued_at (uint64 big-endian Unix seconds) || JSON(cursor)
aad       = version || key_id || salt || lp(scope) || uvarint(count(bind)) || lp(bind[0]) || ...
lp(s)     = uvarint(len(s)) || s
```

- Tokens use the URL-safe base64 alphabet without padding, so they need no
  escaping in query strings. They are at most 1024 characters. Decoding is
  strict: non-zero padding bits and CR/LF are refused, so each token has
  exactly one accepted spelling.
- Strings in the cursor are valid UTF-8; the server refuses to issue a
  token otherwise.
- A token is bound to `Config.Scope` and to the bind values (filter,
  order_by, parent, ...) in their order. Changing a bound field, the scope,
  or any byte invalidates it.
- Changing the cursor type `K`: renaming, removing or retyping a field so
  the old JSON no longer decodes makes outstanding tokens
  `INVALID_PAGE_TOKEN`. Adding a field does not: old tokens decode with
  the new field at its zero value, and the listing can silently skip or
  repeat rows. Servers must therefore change `Config.Scope` (or rotate the
  key) in the same deploy as any cursor change, so every old token is
  refused and clients restart the listing.
- Any change to this layout needs a new `version` byte and a note here.

### Errors (AIP-193, through `errs`)

| Case | Code | HTTP | Reason |
|---|---|---|---|
| `page_size` < 0 | `INVALID_ARGUMENT` | 400 | `INVALID_PAGE_SIZE` (metadata `max_page_size`) |
| token malformed, tampered, too long | `INVALID_ARGUMENT` | 400 | `INVALID_PAGE_TOKEN` |
| token used with other filter/order/parent or on another method | `INVALID_ARGUMENT` | 400 | `INVALID_PAGE_TOKEN` |
| token older than TTL (24h default) | `INVALID_ARGUMENT` | 400 | `INVALID_PAGE_TOKEN` |
| token encrypted with a key no longer in the ring | `INVALID_ARGUMENT` | 400 | `INVALID_PAGE_TOKEN` |
| token cursor no longer decodes, or the scope changed with the cursor type | `INVALID_ARGUMENT` | 400 | `INVALID_PAGE_TOKEN` |

Clients cannot tell these token cases apart, on purpose. A client that gets
`INVALID_PAGE_TOKEN` restarts the listing without a token. The cause is
wrapped for server logs (`errors.Is(err, pagination.ErrTokenExpired)`).

## Moving a list method

1. Define the cursor: the columns of the `ORDER BY`, ending with a unique
   column (usually the ID). Keep JSON names short.
2. Build one `Pager` per list method at startup with a `Scope` (the full
   method name) and the key ring from the secret manager.
3. Replace offset queries by keyset queries:
   `WHERE (create_time, id) > ($1, $2) ORDER BY create_time, id LIMIT size+1`.
4. Call `Parse` with the request's filter fields and `Trim` (or `Next`) with
   the same fields in the same order.
5. Tokens issued by the old implementation are not readable. Expect one
   `INVALID_PAGE_TOKEN` per client that was in the middle of a listing at
   deploy time.

| Old pattern | New |
|---|---|
| `base64(json({"offset": n}))` | `pagination.Trim` / `Pager.Next` with a keyset cursor |
| `if pageSize <= 0 { pageSize = 20 }` | `pager.Parse` (or `pager.Size`) |
| `status.Error(codes.InvalidArgument, "bad token")` | the error returned by `Parse` (`errs.ErrInvalidPageToken`) |
