// Package pagination implements AIP-158 list pagination with opaque,
// encrypted page tokens and keyset (cursor) paging.
//
// A list method reads page_token and page_size from the request, fetches one
// row more than the page size after the cursor, and returns
// next_page_token:
//
//	pager, err := pagination.New[OrderKey](pagination.Config{
//		Scope: "orders.v1.OrderService/ListOrders",
//		Keys:  []pagination.Key{key},
//	})
//
//	after, size, err := pager.Parse(req.PageToken, req.PageSize, req.Filter, req.OrderBy)
//	rows := query(after, size+1) // WHERE (created_at, id) > (after...) ORDER BY ... LIMIT size+1
//	page, next, err := pagination.Trim(pager, rows, size, keyOf, req.Filter, req.OrderBy)
//
// The cursor K is the last row's sort key(s), a type the service defines
// (for example struct{ CreatedAt time.Time; ID string }). It round-trips
// through encoding/json inside the token.
//
// Tokens are opaque to clients: they are encrypted and authenticated with
// AES-256-GCM, under a key derived per token with HKDF-SHA256, so a client
// can neither read the cursor nor forge or alter a token. Each token is
// bound to the Pager's Scope and to the request fields passed as bind
// arguments (filter, order_by, parent, ...): a token used with a different
// filter, or on another list method, is refused. Tokens expire after
// Config.TTL (24 hours by default).
//
// Every token problem (malformed, tampered, expired, bound to another
// request, issued under a removed key) is reported to clients as
// errs.ErrInvalidPageToken (INVALID_ARGUMENT, reason INVALID_PAGE_TOKEN),
// and a negative page_size as errs.ErrInvalidPageSize. The precise cause is
// wrapped for logs only. page_size 0 means Config.DefaultPageSize, and a
// value above Config.MaxPageSize is lowered to it, as AIP-158 requires.
//
// Config.Keys is a key ring: the first key encrypts new tokens, every key
// decrypts, and a one-byte key ID in the token selects the key. Rotate by
// putting a new key first and removing the old one after TTL.
//
// The token format is a wire contract; see docs/migration/pagination.md.
package pagination
