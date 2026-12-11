package ids_test

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"

	"github.com/dungnh3/kitchen/errs"
	"github.com/dungnh3/kitchen/ids"
)

func ExampleNew() {
	a, b := ids.New(), ids.New()
	fmt.Println(a.Version(), len(a.String()), a.Compare(b) < 0, a.String() < b.String())
	// Output: 7 36 true true
}

func ExampleParse() {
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
}

// A handler parses a path ID and returns the error as is: errs turns it
// into a 400 with reason INVALID_ID, without echoing the input.
func ExampleParse_handler() {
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
}

// To name the field in a gRPC or REST response, report a field violation
// instead of the bare Parse error.
func ExampleParse_fieldViolation() {
	agentID := "agent-42"
	if _, err := ids.Parse(agentID); err != nil {
		err = errs.BadRequest(errs.FieldViolation{Field: "agent_id", Description: "must be a UUID"})
		fmt.Println(errs.HTTPStatus(err), errors.Is(err, errs.ErrInvalidArgument))
	}
	// Output: 400 true
}

func ExampleID_Time() {
	id := ids.MustParse("0193b8a2-7c4e-7d3a-9f1e-2b6c8d0e4f5a")
	fmt.Println(id.Time())
	// Output: 2024-12-12 02:11:16.686 +0000 UTC
}

func ExampleID_MarshalText() {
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
}

// Value writes the canonical string (Postgres uuid, MySQL CHAR(36)) and
// refuses the zero ID; nullable columns use sql.Null[ids.ID].
func ExampleID_Value() {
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
}
