# pagination

`pagination` implements AIP-158 list pagination: opaque, encrypted page
tokens bound to the request, `page_size` clamping, and keyset (cursor)
paging. It is the canonical pagination package (D7 row "Pagination" in
[decisions](../docs/decisions.md)): do not build page tokens by hand or use
offset paging. Design: [docs/design/pagination.md](../docs/design/pagination.md).

## Install

```bash
go get github.com/dungnh3/kitchen
```

The package is in the core module and uses only the standard library.

## Quick start

Define the cursor (the sort key of the list), build one `Pager` per list
method at startup, then call `Parse` and `Trim` in the handler:

```go
// OrderCursor is the sort key of the list: create_time, then id to break
// ties. Short JSON names keep tokens short.
type OrderCursor struct {
	CreateTime time.Time `json:"t"`
	ID         string    `json:"id"`
}

pager, err := pagination.New[OrderCursor](pagination.Config{
	Scope: "orders.v1.OrderService/ListOrders",
	Keys:  []pagination.Key{key}, // from the secret manager, see Configuration
})

func (s *orderServer) ListOrders(ctx context.Context, req *ListOrdersRequest) (*ListOrdersResponse, error) {
	after, size, err := s.pager.Parse(req.PageToken, req.PageSize, req.Filter)
	if err != nil {
		return nil, err // INVALID_PAGE_TOKEN or INVALID_PAGE_SIZE, ready for clients
	}
	rows, err := s.store.list(ctx, req.Filter, after, size+1) // one extra row: is there a next page?
	if err != nil {
		return nil, err
	}
	page, next, err := pagination.Trim(s.pager, rows, size, func(o Order) OrderCursor {
		return OrderCursor{CreateTime: o.CreateTime, ID: o.ID}
	}, req.Filter)
	if err != nil {
		return nil, err
	}
	return &ListOrdersResponse{Orders: page, NextPageToken: next}, nil
}
```

`after` is `nil` on the first page. `Trim` cuts the extra row and returns
`next == ""` when there is no more data. The full program is the package
`Example`.

The defaults are safe:

- tokens are AES-256-GCM encrypted and authenticated: clients can neither
  read the cursor nor build or alter a token;
- a token is bound to `Scope` and to the bind values (`req.Filter` above):
  reusing it with another filter, or on another list method, is
  `INVALID_PAGE_TOKEN`;
- tokens expire after 24 hours;
- `page_size` 0 means 50, anything above 1000 is lowered to 1000, a
  negative value is `INVALID_PAGE_SIZE`;
- input longer than 1024 characters is refused before it is decoded, and
  a token has exactly one accepted spelling (strict base64url, no CR/LF);
- `Key` values print and marshal with the secret redacted.

## Configuration

`pagination.Config`:

| Field | Default | When to change |
|---|---|---|
| `Scope` | required | the full method name, unique per list method |
| `Keys` | required | two keys during a rotation (new first) |
| `DefaultPageSize` | 50 (or `MaxPageSize` if smaller) | the API's documented default |
| `MaxPageSize` | 1000 (or `DefaultPageSize` if larger) | lower it for expensive rows; setting it alone is enough |
| `TTL` | 24h | shorter for sensitive lists; `NoExpiry` only with a reason |

Keys are 32 random bytes with a one-byte ID. Keep them in the secret
manager as base64 and decode them at startup (config loading stays in the
service):

```go
secret, err := base64.StdEncoding.DecodeString(stored)
if err != nil {
	panic(err)
}
pager, err := pagination.New[OrderCursor](pagination.Config{
	Scope:           "orders.v1.OrderService/ListOrders",
	Keys:            []pagination.Key{{ID: 1, Secret: secret}},
	DefaultPageSize: 20,
	MaxPageSize:     100,
	TTL:             6 * time.Hour,
})
```

Generate a key with `pagination.GenerateKey(id)` or
`openssl rand -base64 32`. One key ring can serve every list method of a
service: the `Scope` keeps their tokens apart.

## Integration with kitchen

- **errs**: `Parse` returns `errs.ErrInvalidPageToken` and
  `errs.ErrInvalidPageSize` (INVALID_ARGUMENT, HTTP 400). Return them as
  they are; the server's `errs.Handler` renders AIP-193 JSON or a gRPC
  status, and `i18n` localizes them (en and vi ship with kitchen):

  ```go
  _, _, err = pager.Parse(token, 10, `status = "OPEN"`) // filter changed
  fmt.Println(errors.Is(err, errs.ErrInvalidPageToken), errs.Code(err), errs.HTTPStatus(err))
  // true InvalidArgument 400
  ```

  The precise cause (expired, tampered, unknown key, wrong filter) is
  wrapped for logs only; clients never see it.
- **server**: no wiring. Build the `Pager`s when you build the service and
  call them in the handlers. Request validation (protovalidate) can still
  check `page_size` bounds, but `Parse` already enforces them.
- **pgx / mysqlx**: the keyset query uses a row comparison on an index
  that matches the sort order:

  ```go
  query := "SELECT id, create_time, status FROM orders"
  args := []any{}
  if after != nil {
  	query += " WHERE (create_time, id) > ($1, $2)"
  	args = append(args, after.CreateTime, after.ID)
  }
  query += fmt.Sprintf(" ORDER BY create_time, id LIMIT $%d", len(args)+1)
  args = append(args, size+1)
  ```

  MySQL supports the same row comparison with `?` placeholders. For a
  descending list, use `<` and `ORDER BY create_time DESC, id DESC`.
- **mongox**: express the comparison as
  `{$or: [{t: {$gt: T}}, {t: T, _id: {$gt: ID}}]}` with the matching sort.
- **log / otelx**: the package does no I/O and emits no logs, spans or
  metrics. Count `errors.Is(err, pagination.ErrTokenExpired)` yourself if
  you want to tell expired tokens from forged ones.

## Advanced

### Binding the request

Pass every request field that changes the result set, in a fixed order, to
both `Parse` and `Trim`/`Next`: `filter`, `order_by`, `parent`,
`show_deleted`, and so on. Do not pass `page_size`: AIP-158 lets clients
change it between pages. Values are length-prefixed, so `("ab")` and
`("a", "b")` never match each other.

If `order_by` is client-controlled, the cursor must hold every sort column
of every allowed order, or use one cursor type per order and one `Pager`
per (method, order) pair with distinct scopes.

### Key rotation

Put the new key first, keep the old one for one TTL, then remove it:

```go
// Step 1: deploy with the new key first; old tokens still decrypt.
cfg.Keys = []pagination.Key{newKey, oldKey}
during, _ := pagination.New[string](cfg)
_, _, err = during.Parse(issued, 0)
fmt.Println("old token during rotation:", err)

// Step 2, one TTL later: remove the old key.
cfg.Keys = []pagination.Key{newKey}
after, _ := pagination.New[string](cfg)
_, _, err = after.Parse(issued, 0)
fmt.Println("old token after removal:", errs.Code(err))
// old token during rotation: <nil>
// old token after removal: InvalidArgument
```

Key IDs must be unique within the ring. Removing a key revokes every token
issued under it: use that after a leak.

### Changing the cursor type

Tokens hold the cursor as JSON and are decoded strictly: unknown fields and
trailing data are refused. What happens to outstanding tokens depends on the
change:

- renaming or removing a field, or changing its type so the old JSON no
  longer decodes: `INVALID_PAGE_TOKEN`, and clients restart the listing;
- adding a field: old tokens still decode, with the new field at its zero
  value. The next query then resumes from a cursor that never existed and
  can skip or repeat rows. Nothing reports it.

Safe procedure for any cursor change: change `Config.Scope` in the same
deploy (for example `orders.v1.OrderService/ListOrders#v2`), or rotate the
key. Every old token is then refused with `INVALID_PAGE_TOKEN` instead of
being read with the wrong meaning.

### Cursor strings must be valid UTF-8

JSON cannot carry invalid UTF-8: `encoding/json` would replace it with
U+FFFD, and the next page would start at the wrong row. `Next` and `Trim`
therefore return an error (a plain error, a server bug, not
`INVALID_PAGE_TOKEN`) when a string the cursor encodes is not valid UTF-8:
exported struct fields, map keys and values, slice elements, through
pointers and interfaces. Types with their own `MarshalJSON` or `MarshalText`
are not inspected. For binary or Latin-1 keys use a `[]byte` field (it is
base64-encoded) or the row's unique ID.

### Without Trim

`Pager.Next(last, bind...)` always returns a token. Use it when the "is
there more" answer comes from elsewhere (a total count, a stream). `Size`
clamps a page size without reading a token:

```go
size, err := pager.Size(2)
if err != nil {
	panic(err)
}
page, remaining := []int{10, 20}, 5 // from the query and a count

var next string
if remaining > 0 {
	if next, err = pager.Next(page[len(page)-1]); err != nil {
		panic(err) // a server bug, e.g. a cursor string that is not valid UTF-8
	}
}
after, _, err := pager.Parse(next, 2) // the client sends the token back
fmt.Println(size, *after, err)
// 2 20 <nil>
```

`Trim` is the usual helper; `ExampleTrim` shows it on its own.

### Multiple instances

All instances of a service need the same key ring and clocks within a
minute of each other. A token whose issue time is more than one minute
ahead of the verifier's clock is refused.

## Testing

- Generate keys in tests with `pagination.GenerateKey`; never commit a
  production key.
- Assert on client errors with `errors.Is(err, errs.ErrInvalidPageToken)`
  and `errs.Code(err)`; on expiry with
  `errors.Is(err, pagination.ErrTokenExpired)`.
- Test expiry with `testing/synctest`: issue a token, `time.Sleep(ttl +
  time.Second)` inside the bubble, then `Parse`.
- Walk a whole list in a test (`Parse` → query → `Trim` until `next == ""`)
  with ties in the first sort column, to check the cursor includes a unique
  tie-breaker.

## Observability

No spans, metrics or logs. Errors returned:

| Reason | Code | When |
|---|---|---|
| `INVALID_PAGE_SIZE` | INVALID_ARGUMENT (400) | `page_size` < 0 (metadata `max_page_size`) |
| `INVALID_PAGE_TOKEN` | INVALID_ARGUMENT (400) | malformed, tampered, expired, other filter or scope, unknown key, cursor no longer decodes |

`Next` and `Trim` return a plain (non-`errs`) error only when the cursor
cannot be JSON-encoded, holds a string that is not valid UTF-8, or the token
would exceed `MaxTokenLength`: a server bug, sanitized to INTERNAL by the
errs handler.

## Production checklist

- Keys come from the secret manager, 32 random bytes each, never from a
  password or the repository.
- One `Scope` per list method (the full gRPC method name).
- The cursor ends with a unique column, and the SQL `ORDER BY` matches the
  cursor exactly, backed by an index.
- Every filter-like request field is passed to both `Parse` and `Trim`, in
  the same order.
- Rotate keys new-first, and remove the old key only after one TTL.
- Keep `TTL` finite.

## Migrating from the old kitchen

The old kitchen had no pagination package. The wire contract and the steps
to move an offset-based list method are in
[docs/migration/pagination.md](../docs/migration/pagination.md).
