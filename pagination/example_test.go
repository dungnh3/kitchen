package pagination_test

import (
	"cmp"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/dungnh3/kitchen/errs"
	"github.com/dungnh3/kitchen/pagination"
)

// Order and the request/response types stand in for generated protobuf
// messages (AIP-132 List).
type Order struct {
	ID         string
	CreateTime time.Time
	Status     string
}

type ListOrdersRequest struct {
	PageSize  int32
	PageToken string
	Filter    string
}

type ListOrdersResponse struct {
	Orders        []Order
	NextPageToken string
}

// OrderCursor is the sort key of the list: create_time, then id to break
// ties. Short JSON names keep tokens short.
type OrderCursor struct {
	CreateTime time.Time `json:"t"`
	ID         string    `json:"id"`
}

func (c OrderCursor) less(o Order) bool {
	if d := c.CreateTime.Compare(o.CreateTime); d != 0 {
		return d < 0
	}
	return c.ID < o.ID
}

// orderStore is an in-memory stand-in for a table with an index on
// (create_time, id).
type orderStore []Order

// list returns up to limit orders after the cursor in (create_time, id)
// order: the keyset query.
func (s orderStore) list(_ context.Context, status string, after *OrderCursor, limit int) ([]Order, error) {
	var out []Order
	for _, o := range s {
		if status != "" && o.Status != status {
			continue
		}
		if after != nil && !after.less(o) {
			continue
		}
		out = append(out, o)
	}
	slices.SortFunc(out, func(a, b Order) int {
		return cmp.Or(a.CreateTime.Compare(b.CreateTime), cmp.Compare(a.ID, b.ID))
	})
	return out[:min(limit, len(out))], nil
}

type orderServer struct {
	store orderStore
	pager *pagination.Pager[OrderCursor]
}

// ListOrders is a complete AIP-158 list method.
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

func exampleStore() orderStore {
	base := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	var s orderStore
	for i := range 7 {
		s = append(s, Order{
			ID:         fmt.Sprintf("ord_%d", i+1),
			CreateTime: base.Add(time.Duration(i/2) * time.Minute), // pairs share a timestamp
			Status:     []string{"PAID", "OPEN"}[i%2],
		})
	}
	return s
}

func exampleKey() pagination.Key {
	// In a service the key comes from the secret manager; see ExampleNew.
	k, err := pagination.GenerateKey(1)
	if err != nil {
		panic(err)
	}
	return k
}

// A client walks every page until next_page_token is empty.
func Example() {
	pager, err := pagination.New[OrderCursor](pagination.Config{
		Scope: "orders.v1.OrderService/ListOrders",
		Keys:  []pagination.Key{exampleKey()},
	})
	if err != nil {
		panic(err)
	}
	srv := &orderServer{store: exampleStore(), pager: pager}

	req := &ListOrdersRequest{PageSize: 3}
	for {
		resp, err := srv.ListOrders(context.Background(), req)
		if err != nil {
			panic(err)
		}
		var ids []string
		for _, o := range resp.Orders {
			ids = append(ids, o.ID)
		}
		fmt.Println(strings.Join(ids, " "), "| more:", resp.NextPageToken != "")
		if resp.NextPageToken == "" {
			break
		}
		req.PageToken = resp.NextPageToken
	}
	// Output:
	// ord_1 ord_2 ord_3 | more: true
	// ord_4 ord_5 ord_6 | more: true
	// ord_7 | more: false
}

// Load the key ring from configuration: a secret manager or an environment
// variable holds the base64 secret (generate one with GenerateKey or
// `openssl rand -base64 32`).
func ExampleNew() {
	stored := base64.StdEncoding.EncodeToString(exampleKey().Secret) // what the secret manager holds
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
	if err != nil {
		panic(err)
	}
	_, size, _ := pager.Parse("", 0)
	fmt.Println("default:", size)
	_, size, _ = pager.Parse("", 5000)
	fmt.Println("clamped:", size)
	// Output:
	// default: 20
	// clamped: 100
}

// Parse returns errs errors that the server sends to clients as they are.
func ExamplePager_Parse() {
	pager, err := pagination.New[OrderCursor](pagination.Config{
		Scope: "orders.v1.OrderService/ListOrders",
		Keys:  []pagination.Key{exampleKey()},
	})
	if err != nil {
		panic(err)
	}
	token, err := pager.Next(OrderCursor{ID: "ord_3"}, `status = "PAID"`)
	if err != nil {
		panic(err)
	}

	after, size, err := pager.Parse(token, 10, `status = "PAID"`)
	fmt.Println(after.ID, size, err)

	// The client changed the filter but kept the token.
	_, _, err = pager.Parse(token, 10, `status = "OPEN"`)
	fmt.Println(errors.Is(err, errs.ErrInvalidPageToken), errs.Code(err), errs.HTTPStatus(err))

	_, _, err = pager.Parse("forged", 10, `status = "PAID"`)
	fmt.Println(errors.Is(err, errs.ErrInvalidPageToken))

	_, _, err = pager.Parse("", -1)
	fmt.Println(errors.Is(err, errs.ErrInvalidPageSize))
	// Output:
	// ord_3 10 <nil>
	// true InvalidArgument 400
	// true
	// true
}

// Trim implements "fetch size+1": the extra row only says that a next page
// exists.
func ExampleTrim() {
	pager, err := pagination.New[int](pagination.Config{
		Scope: "numbers.v1.Numbers/ListNumbers",
		Keys:  []pagination.Key{exampleKey()},
	})
	if err != nil {
		panic(err)
	}
	identity := func(n int) int { return n }

	page, next, _ := pagination.Trim(pager, []int{1, 2, 3, 4}, 3, identity)
	fmt.Println(page, next != "")

	page, next, _ = pagination.Trim(pager, []int{4, 5}, 3, identity)
	fmt.Println(page, next != "")
	// Output:
	// [1 2 3] true
	// [4 5] false
}

// The keyset query for a SQL database. The row comparison uses the
// (create_time, id) index; the sort order must match the cursor.
func Example_sql() {
	pager, err := pagination.New[OrderCursor](pagination.Config{
		Scope: "orders.v1.OrderService/ListOrders",
		Keys:  []pagination.Key{exampleKey()},
	})
	if err != nil {
		panic(err)
	}
	after, size, err := pager.Parse("", 25)
	if err != nil {
		panic(err)
	}

	query := "SELECT id, create_time, status FROM orders"
	args := []any{}
	if after != nil {
		query += " WHERE (create_time, id) > ($1, $2)"
		args = append(args, after.CreateTime, after.ID)
	}
	query += fmt.Sprintf(" ORDER BY create_time, id LIMIT $%d", len(args)+1)
	args = append(args, size+1)
	fmt.Println(query)
	fmt.Println(args...)
	// Output:
	// SELECT id, create_time, status FROM orders ORDER BY create_time, id LIMIT $1
	// 26
}

// Rotate keys without breaking clients in the middle of a listing: put the
// new key first, keep the old one for one TTL, then remove it.
func Example_keyRotation() {
	oldKey, err := pagination.GenerateKey(1)
	if err != nil {
		panic(err)
	}
	newKey, err := pagination.GenerateKey(2)
	if err != nil {
		panic(err)
	}
	cfg := pagination.Config{Scope: "orders.v1.OrderService/ListOrders", Keys: []pagination.Key{oldKey}}
	before, _ := pagination.New[string](cfg)
	issued, _ := before.Next("ord_9")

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
	// Output:
	// old token during rotation: <nil>
	// old token after removal: InvalidArgument
}

// Next issues a token directly when the "is there more" answer comes from
// elsewhere, here a remaining count; Size clamps page_size without a token.
func ExamplePager_Next() {
	pager, err := pagination.New[int](pagination.Config{
		Scope: "numbers.v1.Numbers/ListNumbers",
		Keys:  []pagination.Key{exampleKey()},
	})
	if err != nil {
		panic(err)
	}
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
	// Output: 2 20 <nil>
}
