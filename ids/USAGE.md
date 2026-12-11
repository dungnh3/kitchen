# ids

`ids` generates and parses IDs. An ID is a UUIDv7 (RFC 9562): 48 bits of
Unix milliseconds, then random bits. IDs sort by creation time, fit a native
Postgres `uuid` column, and keep B-tree inserts local.

It is the canonical package for IDs (D7 in
[docs/decisions.md](../docs/decisions.md)). Do not import google/uuid,
rs/xid, oklog/ulid or another ID library; depguard rejects them outside
`ids`. Design: [docs/design/ids.md](../docs/design/ids.md).

## Install

```bash
go get github.com/dungnh3/kitchen
```

`ids` is in the core module and has no options.

## Quick start

```go
a, b := ids.New(), ids.New()
fmt.Println(a.Version(), len(a.String()), a.Compare(b) < 0, a.String() < b.String())
// Output: 7 36 true true
```

Parse IDs that come from clients, URLs or other services:

```go
for _, s := range []string{
	"0193B8A2-7C4E-7D3A-9F1E-2B6C8D0E4F5A",   // any case; String is lowercase
	"f47ac10b-58cc-4372-a567-0e02b2c3d479",   // v4 IDs parse too
	"00000000-0000-0000-0000-000000000000",   // nil UUID
	"{0193b8a2-7c4e-7d3a-9f1e-2b6c8d0e4f5a}", // only the canonical form
} {
	id, err := ids.Parse(s)
	fmt.Println(id, errors.Is(err, ids.ErrInvalid), errs.HTTPStatus(err))
}
// Output:
// 0193b8a2-7c4e-7d3a-9f1e-2b6c8d0e4f5a false 200
// f47ac10b-58cc-4372-a567-0e02b2c3d479 false 200
// 00000000-0000-0000-0000-000000000000 true 400
// 00000000-0000-0000-0000-000000000000 true 400
```

What you get by default:

- **New never fails** and never returns the zero ID.
- **Ordering.** IDs from one process strictly increase, also within one
  millisecond (a 12-bit sub-millisecond counter). Across processes they are
  ordered to the millisecond. If the wall clock moves backwards, IDs still
  increase: the generator never reuses an earlier timestamp. `Time` then
  runs ahead of the wall clock, as it also does by up to n/4096 ms after a
  burst of n IDs in one millisecond.
- **Strict parsing.** Only the 36-character hyphenated form, in any case,
  with the RFC 9562 variant and a version from 1 to 8. Braces, `urn:uuid:`,
  32 hex digits, the nil UUID and the max UUID are rejected. So one ID has
  one spelling in logs, caches and URLs.
- **Safe errors.** Parse errors match `ids.ErrInvalid`: InvalidArgument
  (400), reason `INVALID_ID`. The rejected input is only in the wrapped
  cause, which `errs` keeps for logs and never sends to clients.

## Integration with kitchen

### errs and handlers

Return the Parse error as is. `errs` renders it as a 400 with reason
`INVALID_ID` and a localized message (`i18n` ships English and Vietnamese).

```go
mux := http.NewServeMux()
mux.HandleFunc("GET /items/{id}", func(w http.ResponseWriter, r *http.Request) {
	id, err := ids.Parse(r.PathValue("id"))
	if err != nil {
		errs.WriteHTTP(w, r, err)
		return
	}
	_ = id // load and write the item
	w.WriteHeader(http.StatusNoContent)
})

rec := httptest.NewRecorder()
mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/items/42", nil))
fmt.Print(rec.Code, " ", rec.Body.String())
// Output: 400 {"error":{"code":400,"message":"invalid ID","status":"INVALID_ARGUMENT","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"INVALID_ID"}]}}
```

In a gRPC service behind `server`, return the error from the method the same
way; the `errs.Handler` maps it to `INVALID_ARGUMENT`. To point at the
field, wrap it in a field violation:

```go
agentID := "agent-42"
if _, err := ids.Parse(agentID); err != nil {
	err = errs.BadRequest(errs.FieldViolation{Field: "agent_id", Description: "must be a UUID"})
	fmt.Println(errs.HTTPStatus(err), errors.Is(err, errs.ErrInvalidArgument))
}
// Output: 400 true
```

### JSON

`ID` implements `encoding.TextMarshaler`, so in JSON it is a string, parsed
with the same strict rules. Optional fields use `omitzero` or `*ids.ID`.
Never use `omitempty` on an `ids.ID`: it does not omit an array, so a zero ID
is written as the nil UUID `00000000-…`, which `Unmarshal` then rejects with
`INVALID_ID`.

```go
type Item struct {
	ID     ids.ID  `json:"id"`
	Owner  ids.ID  `json:"owner,omitzero"`   // optional: omitzero, never omitempty
	Parent *ids.ID `json:"parent,omitempty"` // optional: a pointer
}
b, _ := json.Marshal(Item{ID: ids.MustParse("0193b8a2-7c4e-7d3a-9f1e-2b6c8d0e4f5a")})
fmt.Println(string(b))

var it Item
err := json.Unmarshal([]byte(`{"id":"not-an-id"}`), &it)
fmt.Println(errors.Is(err, ids.ErrInvalid))
// Output:
// {"id":"0193b8a2-7c4e-7d3a-9f1e-2b6c8d0e4f5a"}
// true
```

JSON `null` leaves an `ids.ID` unchanged (zero), as `encoding/json` does for
every non-pointer type. Check `IsZero` when the field is required.

### pgx, mysqlx and database/sql

`ID` implements `driver.Valuer` and `sql.Scanner`, so it works as a query
argument and a scan target with `pgx` (native or `database/sql`), `mysqlx`
and gorm.

```go
v, _ := ids.MustParse("0193b8a2-7c4e-7d3a-9f1e-2b6c8d0e4f5a").Value()
fmt.Println(v)

_, err := ids.ID{}.Value()
fmt.Println(errors.Is(err, ids.ErrInvalid))

var parent sql.Null[ids.ID]
_ = parent.Scan(nil) // a NULL column
fmt.Println(parent.Valid)
// Output:
// 0193b8a2-7c4e-7d3a-9f1e-2b6c8d0e4f5a
// true
// false
```

- `Value` writes the canonical string. It refuses the zero ID, because
  writing the nil UUID is almost always a missing assignment.
- `Scan` reads a string, 36 text bytes or 16 raw bytes. `NULL` is an error;
  use `sql.Null[ids.ID]` for nullable columns.

Column types:

| Database | Column | Notes |
|---|---|---|
| PostgreSQL | `uuid` | 16 bytes; sorts in byte order, which is creation order for v7. |
| MySQL | `CHAR(36) CHARACTER SET ascii COLLATE ascii_bin` | Text order equals byte order, so keys stay time-ordered. |
| MySQL | `BINARY(16)` | Smaller; write `id[:]`, scan into `ids.ID` (16 raw bytes). |
| MongoDB | string | Store `id.String()`. |

Generate the ID in Go (`ids.New()`), not with a database default:
`gen_random_uuid()` makes v4 IDs, which are random and spread inserts over
the whole index.

### objstore

`objstore.NewObjectKey` builds keys from an `ids.ID`:
`<prefix>/<YYYYMMDD UTC>/<uuidv7><ext>`, where the date is the ID's own
creation date. See [objstore](../objstore/USAGE.md).

### sse

`envelope.Builder` sets `event_id` to `ids.New().String()` unless
`WithEventID` fixes one. Consumers treat `event_id` as an opaque string.
See [sse](../sse/USAGE.md).

### Logging

Log an ID as a string attribute: `log.String("item_id", id.String())`.

## Advanced

### The creation time of an ID

`Time` returns the creation time of a v7 ID, to the millisecond, in UTC; it
returns the zero time for other versions.

```go
id := ids.MustParse("0193b8a2-7c4e-7d3a-9f1e-2b6c8d0e4f5a")
fmt.Println(id.Time())
// Output: 2024-12-12 02:11:16.686 +0000 UTC
```

Use it for display, partitioning or a day prefix. Do not use it for access
control or expiry: whoever creates an ID chooses its timestamp.

### Ordering and keyset pagination

For v7 IDs, `Compare`, string order and Postgres `uuid` order all agree with
creation order. An ID primary key can therefore serve as the keyset cursor
for "newest first" or "oldest first" lists without a separate `created_at`
index. Two limits:

- Across processes, IDs created in the same millisecond have no defined
  order.
- An ID is not secret. It reveals its creation time to the millisecond.
  Never use one as a password reset token, an API key or anything else that
  must be unguessable.

### Raw bytes

`ID` is a `[16]byte`: `id[:]` gives the bytes, and `ids.FromBytes(b)` checks
16 bytes with the same rules as `Parse`.

### Older IDs

`Parse` accepts every RFC 9562 version from 1 to 8, so tables that already
hold v4 IDs keep working with `ids.ID`. `Version` tells them apart.

## Testing

- Use `ids.MustParse` for fixed IDs in tests and golden files. Never use it
  on input; it panics.
- Compare IDs with `==`. They are comparable and can be map keys.
- Assert on errors with `errors.Is(err, ids.ErrInvalid)` and on the client
  status with `errs.HTTPStatus(err)`.
- Do not assert on generated values; check `Version() == 7` and order.

## Observability

`ids` emits no spans, metrics or logs. Its one error reason:

| Error | gRPC / HTTP | Reason |
|---|---|---|
| `ids.ErrInvalid` | InvalidArgument / 400 | `INVALID_ID` |

## Production checklist

- Generate IDs in Go with `ids.New()`, not with a database default.
- Use the Postgres `uuid` type, or `CHAR(36)` with `ascii_bin` in MySQL.
- Parse every ID from a client with `ids.Parse` and return its error as is.
- Use `sql.Null[ids.ID]` or `*ids.ID` for optional IDs, never the zero ID.
- Do not use IDs as secrets or for authorization.

## Migrating from the old kitchen

The old library had no ID package; services called google/uuid, rs/xid or
oklog/ulid directly. Object keys and SSE event IDs changed format. See
[docs/migration/ids.md](../docs/migration/ids.md).
