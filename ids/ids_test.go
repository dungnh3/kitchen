package ids_test

import (
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dungnh3/kitchen/errs"
	"github.com/dungnh3/kitchen/ids"
)

const (
	v7      = "0193b8a2-7c4e-7d3a-9f1e-2b6c8d0e4f5a"
	v4      = "f47ac10b-58cc-4372-a567-0e02b2c3d479"
	nilUUID = "00000000-0000-0000-0000-000000000000"
)

func TestNew(t *testing.T) {
	before := time.Now().Truncate(time.Millisecond)
	id := ids.New()
	after := time.Now()

	tests := []struct {
		name string
		ok   bool
	}{
		{"not zero", !id.IsZero()},
		{"version 7", id.Version() == 7},
		{"RFC 9562 variant", id[8]&0xc0 == 0x80},
		{"time in range", !id.Time().Before(before) && !id.Time().After(after)},
		{"time is UTC", id.Time().Location() == time.UTC},
		{"round-trips through Parse", mustParse(t, id.String()) == id},
		{"lowercase canonical", id.String() == strings.ToLower(id.String()) && len(id.String()) == 36},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !tt.ok {
				t.Fatalf("id %s: %s failed", id, tt.name)
			}
		})
	}
}

func mustParse(t *testing.T, s string) ids.ID {
	t.Helper()
	id, err := ids.Parse(s)
	if err != nil {
		t.Fatalf("Parse(%q): %v", s, err)
	}
	return id
}

// TestNewOrdering checks that sequential IDs strictly increase, both as
// bytes and as strings, including many within one millisecond.
func TestNewOrdering(t *testing.T) {
	const n = 100_000
	prev := ids.New()
	for range n {
		next := ids.New()
		if next.Compare(prev) <= 0 || next.String() <= prev.String() {
			t.Fatalf("not increasing: %s then %s", prev, next)
		}
		prev = next
	}
}

// TestNewConcurrent checks uniqueness across goroutines and that each
// goroutine still sees increasing IDs.
func TestNewConcurrent(t *testing.T) {
	const workers, per = 16, 5_000
	results := make([][]ids.ID, workers)
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			out := make([]ids.ID, per)
			for i := range out {
				out[i] = ids.New()
			}
			results[w] = out
		})
	}
	wg.Wait()

	seen := make(map[ids.ID]struct{}, workers*per)
	for w, out := range results {
		if !slices.IsSortedFunc(out, ids.ID.Compare) {
			t.Fatalf("worker %d: IDs not increasing", w)
		}
		for _, id := range out {
			if _, dup := seen[id]; dup {
				t.Fatalf("duplicate ID %s", id)
			}
			seen[id] = struct{}{}
		}
	}
}

func TestParse(t *testing.T) {
	tests := []struct {
		name, in string
		want     string // canonical form; "" means an error
	}{
		{"v7", v7, v7},
		{"v4", v4, v4},
		{"uppercase", strings.ToUpper(v7), v7},
		{"mixed case", "0193B8A2-7c4e-7D3A-9f1e-2B6C8D0E4F5A", v7},
		{"v1", "6ba7b810-9dad-11d1-80b4-00c04fd430c8", "6ba7b810-9dad-11d1-80b4-00c04fd430c8"},
		{"v8", "0193b8a2-7c4e-8d3a-bf1e-2b6c8d0e4f5a", "0193b8a2-7c4e-8d3a-bf1e-2b6c8d0e4f5a"},
		{"empty", "", ""},
		{"nil UUID", nilUUID, ""},
		{"max UUID", "ffffffff-ffff-ffff-ffff-ffffffffffff", ""},
		{"version 0", "0193b8a2-7c4e-0d3a-9f1e-2b6c8d0e4f5a", ""},
		{"version 9", "0193b8a2-7c4e-9d3a-9f1e-2b6c8d0e4f5a", ""},
		{"NCS variant", "0193b8a2-7c4e-7d3a-1f1e-2b6c8d0e4f5a", ""},
		{"Microsoft variant", "0193b8a2-7c4e-7d3a-cf1e-2b6c8d0e4f5a", ""},
		{"32 hex", strings.ReplaceAll(v7, "-", ""), ""},
		{"braces", "{" + v7 + "}", ""},
		{"urn", "urn:uuid:" + v7, ""},
		{"misplaced hyphen", "0193b8a27-c4e-7d3a-9f1e-2b6c8d0e4f5a", ""},
		{"non-hex", "0193b8a2-7c4e-7d3a-9f1e-2b6c8d0e4f5g", ""},
		{"space", " " + v7[1:], ""},
		{"plus sign in hex", "+193b8a2-7c4e-7d3a-9f1e-2b6c8d0e4f5a", ""},
		{"too long", v7 + "0", ""},
		{"non-ASCII", "0193b8a2-7c4e-7d3a-9f1e-2b6c8d0e4f5é", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			id, err := ids.Parse(tt.in)
			if tt.want == "" {
				if !errors.Is(err, ids.ErrInvalid) {
					t.Fatalf("Parse(%q) = %s, %v; want ErrInvalid", tt.in, id, err)
				}
				if !id.IsZero() {
					t.Fatalf("Parse(%q) returned non-zero ID on error", tt.in)
				}
				return
			}
			if err != nil {
				t.Fatalf("Parse(%q): %v", tt.in, err)
			}
			if got := id.String(); got != tt.want {
				t.Fatalf("Parse(%q).String() = %q, want %q", tt.in, got, tt.want)
			}
		})
	}
}

func TestParseError(t *testing.T) {
	long := strings.Repeat("x", 10_000)
	tests := []struct {
		name, in    string
		maxErrLen   int
		wantInCause string
	}{
		{"input in cause", "not-an-id", 200, `"not-an-id"`},
		{"long input truncated", long, 200, "..."},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ids.Parse(tt.in)
			var e *errs.Error
			if !errors.As(err, &e) {
				t.Fatalf("not an errs error: %v", err)
			}
			if e.Reason() != "INVALID_ID" || errs.HTTPStatus(err) != http.StatusBadRequest {
				t.Fatalf("reason %q status %d", e.Reason(), errs.HTTPStatus(err))
			}
			if !errors.Is(err, errs.ErrInvalidArgument) {
				t.Fatal("must match errs.ErrInvalidArgument")
			}
			if len(err.Error()) > tt.maxErrLen || !strings.Contains(err.Error(), tt.wantInCause) {
				t.Fatalf("error = %q", err)
			}
			if strings.Contains(e.Message(), tt.in) {
				t.Fatalf("client message leaks input: %q", e.Message())
			}
		})
	}
}

func TestMustParse(t *testing.T) {
	if got := ids.MustParse(v7).String(); got != v7 {
		t.Fatalf("MustParse = %s", got)
	}
	defer func() {
		if recover() == nil {
			t.Fatal("MustParse did not panic on invalid input")
		}
	}()
	ids.MustParse("bad")
}

func TestFromBytes(t *testing.T) {
	id := ids.MustParse(v7)
	tests := []struct {
		name string
		in   []byte
		ok   bool
	}{
		{"valid", id[:], true},
		{"short", id[:15], false},
		{"long", append(id[:], 0), false},
		{"nil UUID", make([]byte, 16), false},
		{"empty", nil, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ids.FromBytes(tt.in)
			if tt.ok != (err == nil) {
				t.Fatalf("FromBytes err = %v, want ok=%v", err, tt.ok)
			}
			if tt.ok && got != id {
				t.Fatalf("FromBytes = %s", got)
			}
			if !tt.ok && !errors.Is(err, ids.ErrInvalid) {
				t.Fatalf("err %v does not match ErrInvalid", err)
			}
		})
	}
}

func TestTimeAndVersion(t *testing.T) {
	tests := []struct {
		name    string
		id      ids.ID
		version int
		time    time.Time
	}{
		{"v7", ids.MustParse(v7), 7, time.UnixMilli(0x0193b8a27c4e).UTC()},
		{"v4 has no time", ids.MustParse(v4), 4, time.Time{}},
		{"zero", ids.ID{}, 0, time.Time{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if v := tt.id.Version(); v != tt.version {
				t.Fatalf("Version = %d, want %d", v, tt.version)
			}
			if got := tt.id.Time(); !got.Equal(tt.time) {
				t.Fatalf("Time = %v, want %v", got, tt.time)
			}
		})
	}
}

func TestCompare(t *testing.T) {
	a, b := ids.MustParse(v7), ids.MustParse("0193b8a2-7c4e-7d3a-9f1e-2b6c8d0e4f5b")
	tests := []struct {
		name string
		x, y ids.ID
		want int
	}{
		{"less", a, b, -1},
		{"greater", b, a, 1},
		{"equal", a, a, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.x.Compare(tt.y); got != tt.want {
				t.Fatalf("Compare = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestJSON(t *testing.T) {
	type doc struct {
		ID  ids.ID  `json:"id"`
		Opt *ids.ID `json:"opt,omitempty"`
	}
	id := ids.MustParse(v7)

	b, err := json.Marshal(doc{ID: id})
	if err != nil || string(b) != `{"id":"`+v7+`"}` {
		t.Fatalf("Marshal = %s, %v", b, err)
	}

	tests := []struct {
		name, in string
		want     ids.ID
		ok       bool
	}{
		{"string", `{"id":"` + v7 + `"}`, id, true},
		{"uppercase", `{"id":"` + strings.ToUpper(v7) + `"}`, id, true},
		{"null leaves zero", `{"id":null}`, ids.ID{}, true},
		{"invalid", `{"id":"nope"}`, ids.ID{}, false},
		{"nil UUID", `{"id":"` + nilUUID + `"}`, ids.ID{}, false},
		{"number", `{"id":1}`, ids.ID{}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var d doc
			err := json.Unmarshal([]byte(tt.in), &d)
			if tt.ok != (err == nil) {
				t.Fatalf("Unmarshal(%s) err = %v, want ok=%v", tt.in, err, tt.ok)
			}
			if tt.ok && d.ID != tt.want {
				t.Fatalf("Unmarshal(%s) = %s", tt.in, d.ID)
			}
		})
	}
}

func TestValue(t *testing.T) {
	tests := []struct {
		name string
		v    driver.Valuer
		want driver.Value
		ok   bool
	}{
		{"id", ids.MustParse(v7), v7, true},
		{"zero refused", ids.ID{}, nil, false},
		{"null valid", sql.Null[ids.ID]{V: ids.MustParse(v7), Valid: true}, v7, true},
		{"null invalid", sql.Null[ids.ID]{}, nil, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.v.Value()
			if tt.ok != (err == nil) {
				t.Fatalf("Value err = %v, want ok=%v", err, tt.ok)
			}
			if !tt.ok && !errors.Is(err, ids.ErrInvalid) {
				t.Fatalf("err %v does not match ErrInvalid", err)
			}
			if got != tt.want {
				t.Fatalf("Value = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestScan(t *testing.T) {
	id := ids.MustParse(v7)
	tests := []struct {
		name string
		src  any
		ok   bool
	}{
		{"string", v7, true},
		{"text bytes", []byte(v7), true},
		{"uppercase", strings.ToUpper(v7), true},
		{"raw bytes", id[:], true},
		{"NULL", nil, false},
		{"empty string", "", false},
		{"nil UUID", nilUUID, false},
		{"raw nil UUID", make([]byte, 16), false},
		{"int", int64(1), false},
		{"bad text", "nope", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got ids.ID
			err := got.Scan(tt.src)
			if tt.ok != (err == nil) {
				t.Fatalf("Scan(%v) err = %v, want ok=%v", tt.src, err, tt.ok)
			}
			if !tt.ok {
				if !errors.Is(err, ids.ErrInvalid) || !got.IsZero() {
					t.Fatalf("Scan(%v) = %s, %v", tt.src, got, err)
				}
				return
			}
			if got != id {
				t.Fatalf("Scan(%v) = %s", tt.src, got)
			}
		})
	}
}

func TestScanNull(t *testing.T) {
	tests := []struct {
		name  string
		src   any
		valid bool
	}{
		{"NULL", nil, false},
		{"value", v7, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var n sql.Null[ids.ID]
			if err := n.Scan(tt.src); err != nil {
				t.Fatal(err)
			}
			if n.Valid != tt.valid {
				t.Fatalf("Valid = %v", n.Valid)
			}
		})
	}
}

func FuzzParse(f *testing.F) {
	for _, s := range []string{v7, v4, nilUUID, "", strings.ToUpper(v7), "{" + v7 + "}"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		id, err := ids.Parse(s)
		if err != nil {
			if !errors.Is(err, ids.ErrInvalid) {
				t.Fatalf("error %v does not match ErrInvalid", err)
			}
			return
		}
		if !strings.EqualFold(id.String(), s) {
			t.Fatalf("Parse(%q).String() = %q", s, id)
		}
		if again := ids.MustParse(id.String()); again != id {
			t.Fatalf("round trip %s != %s", again, id)
		}
	})
}

func BenchmarkNew(b *testing.B) {
	for b.Loop() {
		_ = ids.New()
	}
}

func BenchmarkParse(b *testing.B) {
	for b.Loop() {
		_, _ = ids.Parse(v7)
	}
}

func BenchmarkString(b *testing.B) {
	id := ids.New()
	for b.Loop() {
		_ = id.String()
	}
}
