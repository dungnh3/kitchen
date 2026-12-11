package pagination_test

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/dungnh3/kitchen/errs"
	"github.com/dungnh3/kitchen/pagination"
)

type orderKey struct {
	CreatedAt time.Time `json:"c"`
	ID        string    `json:"i"`
}

const scope = "orders.v1.OrderService/ListOrders"

func testKey(t testing.TB, id uint8) pagination.Key {
	t.Helper()
	k, err := pagination.GenerateKey(id)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func newPager[K any](t testing.TB, cfg pagination.Config) *pagination.Pager[K] {
	t.Helper()
	if cfg.Scope == "" {
		cfg.Scope = scope
	}
	if cfg.Keys == nil {
		cfg.Keys = []pagination.Key{testKey(t, 1)}
	}
	p, err := pagination.New[K](cfg)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func wantInvalidToken(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, errs.ErrInvalidPageToken) {
		t.Fatalf("err = %v, want INVALID_PAGE_TOKEN", err)
	}
	if errs.Code(err) != codes.InvalidArgument {
		t.Fatalf("code = %v, want InvalidArgument", errs.Code(err))
	}
}

func TestNewConfig(t *testing.T) {
	k1, k2 := testKey(t, 1), testKey(t, 2)
	tests := []struct {
		name    string
		cfg     pagination.Config
		wantErr string
	}{
		{"valid", pagination.Config{Scope: scope, Keys: []pagination.Key{k1}}, ""},
		{"valid ring", pagination.Config{Scope: scope, Keys: []pagination.Key{k1, k2}}, ""},
		{"no expiry", pagination.Config{Scope: scope, Keys: []pagination.Key{k1}, TTL: pagination.NoExpiry}, ""},
		{"default above implicit max", pagination.Config{Scope: scope, Keys: []pagination.Key{k1}, DefaultPageSize: 2000}, ""},
		{"no scope", pagination.Config{Keys: []pagination.Key{k1}}, "Scope"},
		{"no keys", pagination.Config{Scope: scope}, "Keys"},
		{"short key", pagination.Config{Scope: scope, Keys: []pagination.Key{{ID: 1, Secret: make([]byte, 16)}}}, "32 bytes"},
		{"nil secret", pagination.Config{Scope: scope, Keys: []pagination.Key{{ID: 1}}}, "32 bytes"},
		{"duplicate id", pagination.Config{Scope: scope, Keys: []pagination.Key{k1, {ID: 1, Secret: k2.Secret}}}, "duplicate"},
		{"negative default", pagination.Config{Scope: scope, Keys: []pagination.Key{k1}, DefaultPageSize: -1}, "negative"},
		{"negative max", pagination.Config{Scope: scope, Keys: []pagination.Key{k1}, MaxPageSize: -1}, "negative"},
		{"default above max", pagination.Config{Scope: scope, Keys: []pagination.Key{k1}, DefaultPageSize: 20, MaxPageSize: 10}, "exceeds"},
		{"negative ttl", pagination.Config{Scope: scope, Keys: []pagination.Key{k1}, TTL: -time.Hour}, "TTL"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := pagination.New[orderKey](tt.cfg)
			switch {
			case tt.wantErr == "" && err != nil:
				t.Fatalf("New: %v", err)
			case tt.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErr)):
				t.Fatalf("New err = %v, want containing %q", err, tt.wantErr)
			}
		})
	}
}

func TestNewCopiesSecrets(t *testing.T) {
	k := testKey(t, 1)
	p := newPager[string](t, pagination.Config{Keys: []pagination.Key{k}})
	tok, err := p.Next("x")
	if err != nil {
		t.Fatal(err)
	}
	clear(k.Secret) // the caller reuses its buffer
	if _, _, err := p.Parse(tok, 0); err != nil {
		t.Fatalf("Parse after caller cleared its key: %v", err)
	}
}

func TestPageSize(t *testing.T) {
	tests := []struct {
		name     string
		def, max int32
		in       int32
		want     int
		wantErr  bool
	}{
		{name: "zero uses default", in: 0, want: pagination.DefaultPageSize},
		{name: "in range", in: 10, want: 10},
		{name: "one", in: 1, want: 1},
		{name: "at max", in: pagination.DefaultMaxPageSize, want: pagination.DefaultMaxPageSize},
		{name: "above max clamps", in: pagination.DefaultMaxPageSize + 1, want: pagination.DefaultMaxPageSize},
		{name: "huge clamps", in: 1<<31 - 1, want: pagination.DefaultMaxPageSize},
		{name: "negative", in: -1, wantErr: true},
		{name: "min int32", in: -1 << 31, wantErr: true},
		{name: "custom default", def: 20, max: 100, in: 0, want: 20},
		{name: "custom max", def: 20, max: 100, in: 101, want: 100},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := newPager[orderKey](t, pagination.Config{DefaultPageSize: tt.def, MaxPageSize: tt.max})
			after, size, err := p.Parse("", tt.in)
			if tt.wantErr {
				if !errors.Is(err, errs.ErrInvalidPageSize) || errs.Code(err) != codes.InvalidArgument {
					t.Fatalf("err = %v, want INVALID_PAGE_SIZE", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if after != nil {
				t.Fatalf("after = %v, want nil for an empty token", after)
			}
			if size != tt.want {
				t.Fatalf("size = %d, want %d", size, tt.want)
			}
		})
	}
}

func TestRoundTrip(t *testing.T) {
	p := newPager[orderKey](t, pagination.Config{})
	want := orderKey{CreatedAt: time.Date(2026, 12, 10, 8, 30, 0, 123456789, time.UTC), ID: "ord_42"}
	tests := []struct {
		name string
		bind []string
	}{
		{"no bind", nil},
		{"filter and order", []string{`status = "PAID"`, "create_time desc"}},
		{"empty strings", []string{"", ""}},
		{"unicode", []string{"tên = \"Dũng\""}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tok, err := p.Next(want, tt.bind...)
			if err != nil {
				t.Fatal(err)
			}
			if tok == "" {
				t.Fatal("empty token")
			}
			after, size, err := p.Parse(tok, 5, tt.bind...)
			if err != nil {
				t.Fatal(err)
			}
			if size != 5 {
				t.Fatalf("size = %d", size)
			}
			if after == nil || !after.CreatedAt.Equal(want.CreatedAt) || after.ID != want.ID {
				t.Fatalf("after = %+v, want %+v", after, want)
			}
		})
	}
}

func TestPageSizeMayChangeBetweenPages(t *testing.T) {
	p := newPager[int64](t, pagination.Config{})
	tok, err := p.Next(7, "f")
	if err != nil {
		t.Fatal(err)
	}
	for _, ps := range []int32{0, 1, 500, 5000} {
		if _, _, err := p.Parse(tok, ps, "f"); err != nil {
			t.Fatalf("page_size %d: %v", ps, err)
		}
	}
}

func TestTokenIsOpaque(t *testing.T) {
	p := newPager[orderKey](t, pagination.Config{})
	internalID := "cust_very_internal_identifier"
	tok, err := p.Next(orderKey{ID: internalID}, "filter")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(tok, internalID) {
		t.Fatal("token contains the cursor in clear")
	}
	raw, err := base64.RawURLEncoding.DecodeString(tok)
	if err != nil {
		t.Fatalf("token is not base64url: %v", err)
	}
	if bytes.Contains(raw, []byte(internalID)) || bytes.Contains(raw, []byte(`"i"`)) {
		t.Fatal("decoded token contains the cursor in clear")
	}
	if strings.ContainsAny(tok, "+/=") {
		t.Fatalf("token %q is not URL-safe", tok)
	}
	tok2, err := p.Next(orderKey{ID: internalID}, "filter")
	if err != nil {
		t.Fatal(err)
	}
	if tok == tok2 {
		t.Fatal("two tokens for the same cursor are equal: salt not random")
	}
}

func TestParseRejects(t *testing.T) {
	p := newPager[orderKey](t, pagination.Config{})
	bind := []string{"a", "b"}
	good, err := p.Next(orderKey{ID: "x"}, bind...)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := base64.RawURLEncoding.DecodeString(good)
	reencode := func(f func([]byte) []byte) string {
		return base64.RawURLEncoding.EncodeToString(f(bytes.Clone(raw)))
	}
	other := newPager[orderKey](t, pagination.Config{Keys: []pagination.Key{testKey(t, 1)}})
	otherTok, _ := other.Next(orderKey{ID: "x"}, bind...)

	tests := []struct {
		name  string
		token string
		bind  []string
	}{
		{"garbage", "not a token", bind},
		{"bad base64", good + "!", bind},
		{"padded base64", good + "==", bind},
		{"std base64 alphabet", strings.NewReplacer("-", "+", "_", "/").Replace(good) + "+", bind},
		{"too long", strings.Repeat("A", pagination.MaxTokenLength+1), bind},
		{"truncated", good[:len(good)-4], bind},
		{"header only", reencode(func(b []byte) []byte { return b[:18] }), bind},
		{"empty raw", reencode(func(b []byte) []byte { return b[:0] }) + "A", bind},
		{"wrong version", reencode(func(b []byte) []byte { b[0] = 2; return b }), bind},
		{"unknown key id", reencode(func(b []byte) []byte { b[1] = 9; return b }), bind},
		{"flipped salt", reencode(func(b []byte) []byte { b[5] ^= 1; return b }), bind},
		{"flipped ciphertext", reencode(func(b []byte) []byte { b[20] ^= 1; return b }), bind},
		{"flipped tag", reencode(func(b []byte) []byte { b[len(b)-1] ^= 1; return b }), bind},
		{"appended byte", reencode(func(b []byte) []byte { return append(b, 0) }), bind},
		{"other key same id", otherTok, bind},
		{"filter changed", good, []string{"a2", "b"}},
		{"order changed", good, []string{"a", "c"}},
		{"bind dropped", good, []string{"a"}},
		{"bind added", good, []string{"a", "b", ""}},
		{"no bind", good, nil},
		{"bind concatenated", good, []string{"ab"}},
		{"bind shifted", good, []string{"a", "", "b"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			after, _, err := p.Parse(tt.token, 0, tt.bind...)
			wantInvalidToken(t, err)
			if after != nil {
				t.Fatal("cursor returned with an error")
			}
		})
	}
}

func TestEveryBitFlipIsRejected(t *testing.T) {
	p := newPager[orderKey](t, pagination.Config{})
	good, err := p.Next(orderKey{ID: "x"})
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := base64.RawURLEncoding.DecodeString(good)
	for i := range raw {
		for bit := range 8 {
			b := bytes.Clone(raw)
			b[i] ^= 1 << bit
			_, _, err := p.Parse(base64.RawURLEncoding.EncodeToString(b), 0)
			if !errors.Is(err, errs.ErrInvalidPageToken) {
				t.Fatalf("byte %d bit %d flipped: err = %v", i, bit, err)
			}
		}
	}
}

func TestScopeBinding(t *testing.T) {
	k := testKey(t, 1)
	orders := newPager[string](t, pagination.Config{Scope: "ListOrders", Keys: []pagination.Key{k}})
	users := newPager[string](t, pagination.Config{Scope: "ListUsers", Keys: []pagination.Key{k}})
	tok, err := orders.Next("id_1", "f")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := users.Parse(tok, 0, "f"); !errors.Is(err, errs.ErrInvalidPageToken) {
		t.Fatalf("token of another scope accepted: %v", err)
	}
	if _, _, err := orders.Parse(tok, 0, "f"); err != nil {
		t.Fatal(err)
	}
}

func TestCursorTypeMismatch(t *testing.T) {
	type v1 struct {
		ID   string `json:"i"`
		Rank int    `json:"r"`
	}
	type v2 struct {
		ID string `json:"i"`
	}
	k := testKey(t, 1)
	old := newPager[v1](t, pagination.Config{Keys: []pagination.Key{k}})
	tok, err := old.Next(v1{ID: "a", Rank: 3})
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name  string
		parse func() error
	}{
		{"field removed", func() error {
			_, _, err := newPager[v2](t, pagination.Config{Keys: []pagination.Key{k}}).Parse(tok, 0)
			return err
		}},
		{"different kind", func() error {
			_, _, err := newPager[int](t, pagination.Config{Keys: []pagination.Key{k}}).Parse(tok, 0)
			return err
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { wantInvalidToken(t, tt.parse()) })
	}
}

func TestNextEncodeError(t *testing.T) {
	p := newPager[any](t, pagination.Config{})
	tests := []struct {
		name string
		key  any
	}{
		{"unencodable", make(chan int)},
		{"too large", strings.Repeat("x", pagination.MaxTokenLength)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tok, err := p.Next(tt.key)
			if err == nil || tok != "" {
				t.Fatalf("Next = %q, %v; want an error", tok, err)
			}
			if errors.Is(err, errs.ErrInvalidPageToken) {
				t.Fatal("encode failure reported as a client error")
			}
		})
	}
}

func TestKeyRotation(t *testing.T) {
	oldKey, newKey := testKey(t, 1), testKey(t, 2)
	before := newPager[string](t, pagination.Config{Keys: []pagination.Key{oldKey}})
	during := newPager[string](t, pagination.Config{Keys: []pagination.Key{newKey, oldKey}})
	after := newPager[string](t, pagination.Config{Keys: []pagination.Key{newKey}})

	oldTok, err := before.Next("a")
	if err != nil {
		t.Fatal(err)
	}
	newTok, err := during.Next("b")
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name  string
		pager *pagination.Pager[string]
		token string
		ok    bool
	}{
		{"old token, ring with both", during, oldTok, true},
		{"new token, ring with both", during, newTok, true},
		{"new token, new key only", after, newTok, true},
		{"old token, old key removed", after, oldTok, false},
		{"new token, old instance", before, newTok, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, _, err := tt.pager.Parse(tt.token, 0)
			if tt.ok && err != nil {
				t.Fatal(err)
			}
			if !tt.ok {
				wantInvalidToken(t, err)
			}
		})
	}
}

func TestTrim(t *testing.T) {
	p := newPager[int](t, pagination.Config{})
	seq := func(n int) []int {
		s := make([]int, n)
		for i := range s {
			s[i] = i + 1
		}
		return s
	}
	tests := []struct {
		name     string
		items    []int
		size     int32
		wantLen  int
		wantNext bool
		wantLast int
	}{
		{"empty", nil, 3, 0, false, 0},
		{"fewer than size", seq(2), 3, 2, false, 0},
		{"exactly size", seq(3), 3, 3, false, 0},
		{"one more than size", seq(4), 3, 3, true, 3},
		{"many more", seq(10), 3, 3, true, 3},
		{"size one", seq(2), 1, 1, true, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			page, next, err := pagination.Trim(p, tt.items, int(tt.size), func(v int) int { return v }, "f")
			if err != nil {
				t.Fatal(err)
			}
			if len(page) != tt.wantLen {
				t.Fatalf("len(page) = %d, want %d", len(page), tt.wantLen)
			}
			if (next != "") != tt.wantNext {
				t.Fatalf("next = %q, wantNext %v", next, tt.wantNext)
			}
			if !tt.wantNext {
				return
			}
			after, _, err := p.Parse(next, tt.size, "f")
			if err != nil {
				t.Fatal(err)
			}
			if *after != tt.wantLast {
				t.Fatalf("cursor = %d, want %d", *after, tt.wantLast)
			}
			// Appending to the page must not overwrite the caller's extra row.
			_ = append(page, -1)
			if tt.items[int(tt.size)] == -1 {
				t.Fatal("page shares capacity with the extra row")
			}
		})
	}
}

func TestTrimInvalidSize(t *testing.T) {
	p := newPager[int](t, pagination.Config{})
	for _, size := range []int{0, -1} {
		if _, _, err := pagination.Trim(p, []int{1}, size, func(v int) int { return v }); err == nil {
			t.Fatalf("Trim size %d: no error", size)
		}
	}
}

// TestWalk pages through a sorted data set and checks that every item is
// returned exactly once, in order.
func TestWalk(t *testing.T) {
	data := make([]orderKey, 103)
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := range data {
		// Duplicate timestamps: the ID breaks ties.
		data[i] = orderKey{CreatedAt: base.Add(time.Duration(i/3) * time.Second), ID: string(rune('a'+i%3)) + "-" + time.Duration(i).String()}
	}
	less := func(a, b orderKey) bool {
		if !a.CreatedAt.Equal(b.CreatedAt) {
			return a.CreatedAt.Before(b.CreatedAt)
		}
		return a.ID < b.ID
	}
	sorted := append([]orderKey(nil), data...)
	for i := range sorted { // insertion sort keeps the test free of helpers
		for j := i; j > 0 && less(sorted[j], sorted[j-1]); j-- {
			sorted[j], sorted[j-1] = sorted[j-1], sorted[j]
		}
	}
	query := func(after *orderKey, limit int) []orderKey {
		var out []orderKey
		for _, r := range sorted {
			if after != nil && !less(*after, r) {
				continue
			}
			if out = append(out, r); len(out) == limit {
				break
			}
		}
		return out
	}

	p := newPager[orderKey](t, pagination.Config{})
	for _, pageSize := range []int32{1, 7, 10, 103, 500} {
		var got []orderKey
		token, pages := "", 0
		for {
			after, size, err := p.Parse(token, pageSize, "filter")
			if err != nil {
				t.Fatal(err)
			}
			page, next, err := pagination.Trim(p, query(after, size+1), size, func(r orderKey) orderKey { return r }, "filter")
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, page...)
			pages++
			if next == "" {
				break
			}
			token = next
		}
		if len(got) != len(sorted) {
			t.Fatalf("page_size %d: got %d items, want %d", pageSize, len(got), len(sorted))
		}
		for i := range got {
			if !got[i].CreatedAt.Equal(sorted[i].CreatedAt) || got[i].ID != sorted[i].ID {
				t.Fatalf("page_size %d: item %d = %+v, want %+v", pageSize, i, got[i], sorted[i])
			}
		}
		if want := (len(sorted) + int(pageSize) - 1) / int(pageSize); pages != want {
			t.Fatalf("page_size %d: %d pages, want %d", pageSize, pages, want)
		}
	}
}

func TestConcurrentUse(t *testing.T) {
	p := newPager[int](t, pagination.Config{})
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Go(func() {
			for j := range 50 {
				tok, err := p.Next(i*100+j, "f")
				if err != nil {
					t.Error(err)
					return
				}
				after, _, err := p.Parse(tok, 0, "f")
				if err != nil || *after != i*100+j {
					t.Errorf("Parse = %v, %v", after, err)
					return
				}
			}
		})
	}
	wg.Wait()
}

func TestNextRefusesInvalidUTF8(t *testing.T) {
	type inner struct {
		Name string `json:"n"`
	}
	type cursor struct {
		ID      string            `json:"id"`
		Tags    []string          `json:"tags,omitempty"`
		Labels  map[string]string `json:"labels,omitempty"`
		Inner   *inner            `json:"inner,omitempty"`
		Any     any               `json:"any,omitempty"`
		Raw     []byte            `json:"raw,omitempty"`
		Skipped string            `json:"-"`
		hidden  string
	}
	bad := "id_\x80"
	tests := []struct {
		name    string
		key     cursor
		wantErr string // path in the error, "" for success
	}{
		{"valid", cursor{ID: "ord_1", Tags: []string{"ä"}, Inner: &inner{Name: "Dũng"}}, ""},
		{"top-level field", cursor{ID: bad}, "cursor.ID"},
		{"slice element", cursor{ID: "a", Tags: []string{"ok", bad}}, "cursor.Tags[1]"},
		{"map key", cursor{ID: "a", Labels: map[string]string{bad: "v"}}, "cursor.Labels[key]"},
		{"map value", cursor{ID: "a", Labels: map[string]string{"k": bad}}, "cursor.Labels[k]"},
		{"through pointer", cursor{ID: "a", Inner: &inner{Name: bad}}, "cursor.Inner.Name"},
		{"through interface", cursor{ID: "a", Any: bad}, "cursor.Any"},
		{"bytes are base64, allowed", cursor{ID: "a", Raw: []byte{0x80, 0xff}}, ""},
		{"json:\"-\" field ignored", cursor{ID: "a", Skipped: bad}, ""},
		{"unexported field ignored", cursor{ID: "a", hidden: bad}, ""},
	}
	p := newPager[cursor](t, pagination.Config{})
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_ = tt.key.hidden
			tok, err := p.Next(tt.key)
			if tt.wantErr == "" {
				if err != nil {
					t.Fatal(err)
				}
				if _, _, err := p.Parse(tok, 0); err != nil {
					t.Fatal(err)
				}
				return
			}
			if err == nil || tok != "" {
				t.Fatalf("Next = %q, %v; want an error", tok, err)
			}
			if !strings.Contains(err.Error(), tt.wantErr) || strings.Contains(err.Error(), "\x80") {
				t.Fatalf("err = %q, want path %q and no raw bytes", err, tt.wantErr)
			}
			if errors.Is(err, errs.ErrInvalidPageToken) {
				t.Fatal("server-side encode failure reported as a client error")
			}
			// Trim reports the same failure.
			if _, _, err := pagination.Trim(p, []cursor{tt.key, tt.key}, 1, func(c cursor) cursor { return c }); err == nil {
				t.Fatal("Trim accepted an invalid UTF-8 cursor")
			}
		})
	}
}

func TestKeyRedactsSecret(t *testing.T) {
	k := pagination.Key{ID: 7, Secret: bytes.Repeat([]byte{0xAB}, pagination.KeySize)}
	b64 := base64.StdEncoding.EncodeToString(k.Secret)
	type holder struct{ Key pagination.Key }
	tests := []struct {
		name string
		out  func() (string, error)
	}{
		{"%v", func() (string, error) { return fmt.Sprintf("%v", k), nil }},
		{"%+v", func() (string, error) { return fmt.Sprintf("%+v", k), nil }},
		{"%#v", func() (string, error) { return fmt.Sprintf("%#v", k), nil }},
		{"pointer %+v", func() (string, error) { return fmt.Sprintf("%+v", &k), nil }},
		{"slice %+v", func() (string, error) { return fmt.Sprintf("%+v", []pagination.Key{k}), nil }},
		{"nested %+v", func() (string, error) { return fmt.Sprintf("%+v", holder{k}), nil }},
		{"nested %#v", func() (string, error) { return fmt.Sprintf("%#v", holder{k}), nil }},
		{"json", func() (string, error) { b, err := json.Marshal(holder{k}); return string(b), err }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			out, err := tt.out()
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(out, b64) || strings.Contains(strings.ToLower(out), "abab") ||
				strings.Contains(out, "171") || !strings.Contains(out, "REDACTED") || !strings.Contains(out, "7") {
				t.Fatalf("output %q leaks the secret or lacks the redacted ID", out)
			}
		})
	}
}

func TestMaxPageSizeOnly(t *testing.T) {
	tests := []struct {
		name     string
		def, max int32
		wantDef  int
		wantMax  int
	}{
		{"max below default", 0, 20, 20, 20},
		{"max above default", 0, 200, pagination.DefaultPageSize, 200},
		{"max equals default", 0, pagination.DefaultPageSize, pagination.DefaultPageSize, pagination.DefaultPageSize},
		{"neither", 0, 0, pagination.DefaultPageSize, pagination.DefaultMaxPageSize},
		{"default only", 10, 0, 10, pagination.DefaultMaxPageSize},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := newPager[int](t, pagination.Config{DefaultPageSize: tt.def, MaxPageSize: tt.max})
			if got, _ := p.Size(0); got != tt.wantDef {
				t.Fatalf("default = %d, want %d", got, tt.wantDef)
			}
			if got, _ := p.Size(1 << 30); got != tt.wantMax {
				t.Fatalf("max = %d, want %d", got, tt.wantMax)
			}
		})
	}
}
