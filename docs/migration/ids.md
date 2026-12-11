# Migration: ids

`ids` is the canonical package for IDs (D7). It generates UUIDv7 IDs (RFC
9562) and parses any RFC 9562 UUID in canonical form. Design and rationale:
[`docs/design/ids.md`](../design/ids.md).

| Import | Module |
|---|---|
| `github.com/dungnh3/kitchen/ids` | core `github.com/dungnh3/kitchen` |

## Symbols

| Before | Now |
|---|---|
| `xid.New().String()` (rs/xid) | `ids.New().String()` |
| `ulid.Make().String()`, `envelope.NewULID(t)` | `ids.New().String()` (`NewULID` is removed) |
| `uuid.New()`, `uuid.NewString()`, `uuid.NewV7()` (google/uuid) | `ids.New()` / `ids.New().String()` |
| `uuid.Parse(s)` | `ids.Parse(s)` (stricter, see below) |
| `uuid.MustParse(s)` | `ids.MustParse(s)` (constants and tests only) |
| `uuid.UUID` in structs and SQL rows | `ids.ID` (`sql.Null[ids.ID]` for nullable columns) |

rs/xid, oklog/ulid, google/uuid, gofrs/uuid and the other ID libraries are
now banned by depguard outside `ids` (messages start with `D7 IDs`).

## Wire format changes

These change what clients and stored data see. Existing values stay valid:
nothing in kitchen parses the old formats.

### Object keys (`objstore.NewObjectKey`)

| | Before | Now |
|---|---|---|
| Layout | `<prefix>/<YYYYMMDD UTC>/<xid><ext>` | `<prefix>/<YYYYMMDD UTC>/<uuidv7><ext>` |
| Example | `image/20251120/d4fh2s3k0lb1o0q5c7u0.png` | `image/20251120/019aa0e5-6a00-7c3e-8f2b-1d4e5a6b7c8d.png` |
| Last segment | 20 characters, base32 `[0-9a-v]` | 36 characters, lowercase hex and `-` |
| Date | `time.Now()` | the ID's own timestamp, so the date and the ID always agree |

Check before you upgrade:

- Code or regexes that match `[0-9a-v]{20}` in a key. Match
  `[0-9a-f-]{36}`, or better, treat the key as opaque.
- Columns that store keys: a key is 16 characters longer. The S3/GCS limit
  (`objstore.MaxKeyLen`, 1024 bytes) is far away.
- Sorting: keys within one prefix and day still sort by creation time.
  An old xid key and a new UUID key of the same day do not sort against each
  other by time; sort by the object's creation time instead if you mix them.

### SSE envelope `event_id` (`sse/envelope`)

| | Before | Now |
|---|---|---|
| `Builder` fills `event_id` with | ULID, 26 characters, Crockford base32 | UUIDv7, 36 characters, lowercase hex |
| Example | `01JD3BHZG0AAAAAAAAAAAAAAAA` | `0193b8a2-7c4e-7d3a-9f1e-2b6c8d0e4f5a` |
| `aisdk` `messageId` | the same ULID | the same UUIDv7 |
| `envelope.NewULID` | exists | removed; use `ids.New().String()` |
| Schema | `v1` | `v1` (unchanged: `event_id` is still a required, opaque string, and `Validate` never checked its shape) |

`WithEventID` still accepts any non-empty string, so replays of stored
events keep their original ULIDs. Consumers that dedupe on
`(run_id, event_id)` are unaffected.

Check before you upgrade:

- Browsers or services that validate `event_id` as a ULID (length 26,
  Crockford alphabet) or decode its timestamp. Treat it as an opaque string,
  or parse it with `ids.Parse` and use `ID.Time`.
- Anything that sorts events by `event_id` across the upgrade: a ULID and a
  UUIDv7 do not compare by time. Within one stream, order by the SSE event
  ID (the Redis stream position), which is unchanged.

`SSE` event framing, the Redis stream IDs used as `Last-Event-ID`, and every
other envelope field are unchanged.

## Parse is stricter than google/uuid

`ids.Parse` accepts only the 36-character form
`xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx` (hex in either case), the RFC 9562
variant and versions 1 to 8. It rejects what `uuid.Parse` accepted:

| Input | google/uuid | ids |
|---|---|---|
| `{…}`, `urn:uuid:…`, 32 hex digits without hyphens | accepted | `INVALID_ID` |
| nil UUID `00000000-…` | accepted | `INVALID_ID` |
| max UUID `ffffffff-…`, other variants | accepted | `INVALID_ID` |

Errors match `ids.ErrInvalid`: InvalidArgument (HTTP 400), reason
`INVALID_ID`, with English and Vietnamese messages in `i18n`. Return it as
is from a handler.

## SQL

- `ID.Value` writes the canonical string; Postgres `uuid`, MySQL `CHAR(36)`
  and text columns accept it. It refuses the zero ID instead of writing the
  nil UUID. Use `sql.Null[ids.ID]` for nullable columns.
- `ID.Scan` reads a string, 36 text bytes or 16 raw bytes. `NULL` is an
  error; scan nullable columns into `sql.Null[ids.ID]`. google/uuid
  silently left a nil UUID for `NULL` and for `""`.

## Recipes

> **Warning: review every call site before you rewrite it.** Some code uses
> `uuid.New()` (a random v4) as a secret: invite codes, password reset
> links, email verification and API tokens, share links. An `ids` ID is not
> a secret. It reveals its creation time to the millisecond and has only
> 62 random bits (a v4 has 122), so the rewrite below would silently make
> those values guessable. Secrets come from `crypto/rand` (for example
> `rand.Text()`), and secrets you store use kitchen `secretbox` (once it lands); never `ids`.
> Rewrite only IDs that name records.

```bash
# google/uuid generation: ONLY after the review above (nil checks, Parse call sites)
gofmt -r 'uuid.NewString() -> ids.New().String()' -w .
gofmt -r 'uuid.New() -> ids.New()' -w .
gofmt -r 'uuid.Parse(a) -> ids.Parse(a)' -w .
gofmt -r 'uuid.MustParse(a) -> ids.MustParse(a)' -w .
# then fix types and imports
grep -rln 'uuid.UUID' --include='*.go' . | xargs sed -i '' 's/uuid\.UUID/ids.ID/g'
goimports -w .
```
