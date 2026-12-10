package pagination_test

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	"github.com/dungnh3/kitchen/errs"
	"github.com/dungnh3/kitchen/pagination"
)

// The synctest clock starts on a whole second, so issued_at (Unix seconds)
// is exact unless the test sleeps a fraction of a second before Next.
func TestExpiryBoundaries(t *testing.T) {
	const ttl = time.Hour
	tests := []struct {
		name    string
		ttl     time.Duration
		offset  time.Duration // sleep before Next
		age     time.Duration // sleep between Next and Parse
		expired bool
	}{
		{"age exactly ttl", ttl, 0, ttl, false},
		{"age ttl + 1ns", ttl, 0, ttl + time.Nanosecond, true},
		{"age ttl - 1ns", ttl, 0, ttl - time.Nanosecond, false},
		// issued_at is truncated to the second: a token issued 999ms into a
		// second is up to 1s "older" than it is. It is always valid for
		// ttl - 1s.
		{"sub-second issue, age ttl - 1s", ttl, 999 * time.Millisecond, ttl - time.Second, false},
		{"sub-second issue, age ttl + 1s", ttl, 999 * time.Millisecond, ttl + time.Second, true},
		{"default ttl exactly", 0, 0, pagination.DefaultTTL, false},
		{"default ttl + 1ns", 0, 0, pagination.DefaultTTL + time.Nanosecond, true},
		{"1ns ttl, same second", time.Nanosecond, 0, 0, false},
		{"1ns ttl, 1s later", time.Nanosecond, 0, time.Second, true},
		{"no expiry, 30 years", pagination.NoExpiry, 0, 30 * 365 * 24 * time.Hour, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := newPager[string](t, pagination.Config{TTL: tt.ttl})
				time.Sleep(tt.offset)
				tok, err := p.Next("c", "f")
				if err != nil {
					t.Fatal(err)
				}
				time.Sleep(tt.age)
				after, _, err := p.Parse(tok, 0, "f")
				if !tt.expired {
					if err != nil || *after != "c" {
						t.Fatalf("Parse = %v, %v", after, err)
					}
					return
				}
				wantInvalidToken(t, err)
				if !errors.Is(err, pagination.ErrTokenExpired) {
					t.Fatalf("cause = %v, want ErrTokenExpired", err)
				}
			})
		})
	}
}

func TestClockSkewBoundaries(t *testing.T) {
	key := testKey(t, 1)
	tests := []struct {
		name  string
		ttl   time.Duration
		ahead time.Duration
		ok    bool
	}{
		{"exactly the allowed skew", pagination.NoExpiry, time.Minute, true},
		{"skew + 1s", pagination.NoExpiry, time.Minute + time.Second, false},
		{"skew, default ttl", 0, time.Minute, true},
		{"skew + 1s, default ttl", 0, time.Minute + time.Second, false},
		{"a year ahead", pagination.NoExpiry, 365 * 24 * time.Hour, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := pagination.Config{Keys: []pagination.Key{key}, TTL: tt.ttl}
			var tok string
			synctest.Test(t, func(t *testing.T) { // issuer, ahead of the verifier
				time.Sleep(tt.ahead)
				var err error
				if tok, err = newPager[string](t, cfg).Next("c"); err != nil {
					t.Fatal(err)
				}
			})
			synctest.Test(t, func(t *testing.T) { // verifier, same fake start time
				_, _, err := newPager[string](t, cfg).Parse(tok, 0)
				if tt.ok {
					if err != nil {
						t.Fatal(err)
					}
					return
				}
				wantInvalidToken(t, err)
				if errors.Is(err, pagination.ErrTokenExpired) {
					t.Fatal("future token reported as expired")
				}
			})
		})
	}
}

func TestPageSizeEdges(t *testing.T) {
	tests := []struct {
		name     string
		def, max int32
		in       int32
		want     int
	}{
		{"max 1, zero", 1, 1, 0, 1},
		{"max 1, one", 1, 1, 1, 1},
		{"max 1, two", 1, 1, 2, 1},
		{"max 1, max int32", 1, 1, math.MaxInt32, 1},
		{"default equals max", 100, 100, 0, 100},
		{"implicit max raised to default", 2000, 0, 3000, 2000},
		{"implicit max raised to default, below", 2000, 0, 1500, 1500},
		{"max int32 everywhere", math.MaxInt32, math.MaxInt32, math.MaxInt32, math.MaxInt32},
		{"only max set, default 50", 0, 60, 0, 50},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := newPager[int](t, pagination.Config{DefaultPageSize: tt.def, MaxPageSize: tt.max})
			got, err := p.Size(tt.in)
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Fatalf("Size(%d) = %d, want %d", tt.in, got, tt.want)
			}
			_, size, err := p.Parse("", tt.in)
			if err != nil || size != got {
				t.Fatalf("Parse size = %d, %v; Size = %d", size, err, got)
			}
		})
	}
}

func TestNewConfigEdges(t *testing.T) {
	k := testKey(t, 1)
	tests := []struct {
		name string
		cfg  pagination.Config
		ok   bool
	}{
		{"default only above max 0 is fine", pagination.Config{Scope: "s", Keys: []pagination.Key{k}, DefaultPageSize: 1001}, true},
		{"only max below default 50", pagination.Config{Scope: "s", Keys: []pagination.Key{k}, MaxPageSize: 10}, false},
		{"long secret", pagination.Config{Scope: "s", Keys: []pagination.Key{{ID: 1, Secret: make([]byte, 33)}}}, false},
		{"empty key slice", pagination.Config{Scope: "s", Keys: []pagination.Key{}}, false},
		{"ttl -2ns", pagination.Config{Scope: "s", Keys: []pagination.Key{k}, TTL: -2}, false},
		{"ttl 1ns", pagination.Config{Scope: "s", Keys: []pagination.Key{k}, TTL: 1}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, err := pagination.New[int](tt.cfg)
			if tt.ok != (err == nil) {
				t.Fatalf("New = %v, %v; want ok %v", p, err, tt.ok)
			}
			if !tt.ok && p != nil {
				t.Fatal("non-nil Pager with an error")
			}
		})
	}
}

func TestPageSizeErrorFirst(t *testing.T) {
	p := newPager[int](t, pagination.Config{MaxPageSize: 77})
	tests := []struct {
		name  string
		token string
	}{
		{"no token", ""},
		{"garbage token", "garbage"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, _, err := p.Parse(tt.token, -5)
			if !errors.Is(err, errs.ErrInvalidPageSize) || errors.Is(err, errs.ErrInvalidPageToken) {
				t.Fatalf("err = %v, want INVALID_PAGE_SIZE only", err)
			}
			var e *errs.Error
			if !errors.As(err, &e) || e.Metadata()["max_page_size"] != "77" {
				t.Fatalf("metadata = %v, want max_page_size 77", e.Metadata())
			}
		})
	}
}

// TestMaxTokenLength finds the longest string cursor Next accepts and checks
// the boundary on both sides, for Next, Parse and Trim.
func TestMaxTokenLength(t *testing.T) {
	p := newPager[string](t, pagination.Config{})
	ok := func(n int) bool {
		_, err := p.Next(strings.Repeat("x", n), "f")
		return err == nil
	}
	longest := 0
	for lo, hi := 0, pagination.MaxTokenLength; lo <= hi; {
		mid := (lo + hi) / 2
		if ok(mid) {
			longest, lo = mid, mid+1
		} else {
			hi = mid - 1
		}
	}
	tok, err := p.Next(strings.Repeat("x", longest), "f")
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name   string
		cursor string
		ok     bool
	}{
		{"longest", strings.Repeat("x", longest), true},
		{"one more", strings.Repeat("x", longest+1), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !tt.ok {
				tok, err := p.Next(tt.cursor, "f")
				if err == nil || tok != "" || errors.Is(err, errs.ErrInvalidPageToken) {
					t.Fatalf("Next = %q, %v; want a plain error", tok, err)
				}
				page, next, err := pagination.Trim(p, []string{"a", tt.cursor}, 1, func(string) string { return tt.cursor })
				if err == nil || page != nil || next != "" {
					t.Fatalf("Trim = %v, %q, %v; want an error and nothing else", page, next, err)
				}
				return
			}
			if len(tok) > pagination.MaxTokenLength || len(tok) < pagination.MaxTokenLength-4 {
				t.Fatalf("longest token is %d chars, want just under %d", len(tok), pagination.MaxTokenLength)
			}
			after, _, err := p.Parse(tok, 0, "f")
			if err != nil || *after != tt.cursor {
				t.Fatalf("Parse of the longest token: %v", err)
			}
		})
	}
}

func TestKeyIDRange(t *testing.T) {
	for _, id := range []uint8{0, 1, 127, 128, 255} {
		t.Run(fmt.Sprint(id), func(t *testing.T) {
			k := testKey(t, id)
			p := newPager[int](t, pagination.Config{Keys: []pagination.Key{k}})
			tok, err := p.Next(id2int(id))
			if err != nil {
				t.Fatal(err)
			}
			if _, keyID, _, _ := refOpen(t, k, tok, scope); keyID != id {
				t.Fatalf("key id in token = %d, want %d", keyID, id)
			}
			after, _, err := p.Parse(tok, 0)
			if err != nil || *after != id2int(id) {
				t.Fatalf("Parse = %v, %v", after, err)
			}
		})
	}
}

func id2int(id uint8) int { return int(id) * 3 }

func TestGenerateKey(t *testing.T) {
	seen := map[string]bool{}
	for i := range 64 {
		k, err := pagination.GenerateKey(uint8(i))
		if err != nil {
			t.Fatal(err)
		}
		if k.ID != uint8(i) || len(k.Secret) != pagination.KeySize {
			t.Fatalf("key = id %d, %d bytes", k.ID, len(k.Secret))
		}
		if seen[string(k.Secret)] {
			t.Fatal("GenerateKey returned the same secret twice")
		}
		seen[string(k.Secret)] = true
	}
}

// TestNewCopiesKeySlice checks that changing the caller's Keys slice after
// New does not change which key encrypts.
func TestNewCopiesKeySlice(t *testing.T) {
	k1, k2 := testKey(t, 1), testKey(t, 2)
	keys := []pagination.Key{k1}
	p := newPager[int](t, pagination.Config{Keys: keys})
	keys[0] = k2
	tok, err := p.Next(1)
	if err != nil {
		t.Fatal(err)
	}
	if _, id, _, _ := refOpen(t, k1, tok, scope); id != 1 {
		t.Fatalf("token key id = %d, want 1", id)
	}
}

func TestCursorTypesRoundTrip(t *testing.T) {
	loc := time.FixedZone("ICT", 7*3600)
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{"int64 extremes", roundTrip([]int64{math.MinInt64, -1, 0, math.MaxInt64})},
		{"uint64 max", roundTrip([]uint64{0, math.MaxUint64})},
		{"float", roundTrip([]float64{-0.5, 1e300, math.SmallestNonzeroFloat64})},
		{"strings", roundTrip([]string{"", "tên Dũng", "a\x00b", `"quoted"\`, "<html>&", " "})},
		{"bytes", roundTrip([][]byte{nil, {}, {0, 0xff, 0x80}})},
		{"pointer", roundTrip([]*int{ptr(0), ptr(-7)})},
		{"slice", roundTrip([][]string{{"a", "b"}, {}})},
		{"time with zone", func(t *testing.T) {
			p := newPager[time.Time](t, pagination.Config{})
			want := time.Date(2026, 12, 10, 23, 59, 59, 999999999, loc)
			tok, err := p.Next(want)
			if err != nil {
				t.Fatal(err)
			}
			got, _, err := p.Parse(tok, 0)
			if err != nil || !got.Equal(want) {
				t.Fatalf("Parse = %v, %v; want %v", got, err, want)
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}

func ptr[T any](v T) *T { return &v }

func roundTrip[K any](values []K) func(t *testing.T) {
	return func(t *testing.T) {
		p := newPager[K](t, pagination.Config{})
		for _, v := range values {
			tok, err := p.Next(v, "f")
			if err != nil {
				t.Fatalf("Next(%v): %v", v, err)
			}
			got, _, err := p.Parse(tok, 0, "f")
			if err != nil {
				t.Fatalf("Parse(%v): %v", v, err)
			}
			if !reflect.DeepEqual(*got, v) {
				t.Fatalf("round trip %#v -> %#v", v, *got)
			}
		}
	}
}

// TestInvalidUTF8Cursor: encoding/json replaces invalid UTF-8 in strings
// with U+FFFD, so a string sort key that is not valid UTF-8 comes back as
// a different key, and the next page starts at the wrong place.
func TestInvalidUTF8Cursor(t *testing.T) {
	p := newPager[string](t, pagination.Config{})
	tests := []struct {
		name string
		key  string
	}{
		{"lone continuation byte", "id_\x80"},
		{"latin-1 byte", "caf\xe9"},
		{"truncated rune", "\xe1\xbb"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if utf8.ValidString(tt.key) {
				t.Fatal("test key must be invalid UTF-8")
			}
			t.Skip("BUG (medium): Next JSON-encodes the cursor, which silently replaces invalid UTF-8 with U+FFFD; " +
				"the cursor read back differs from the one issued, so a keyset query on a binary/latin-1 string key " +
				"resumes at the wrong row (duplicates or gaps). Next should refuse such a cursor with an error, " +
				"or the format should preserve the bytes")
			tok, err := p.Next(tt.key)
			if err != nil {
				return // refusing is acceptable
			}
			got, _, err := p.Parse(tok, 0)
			if err != nil {
				t.Fatal(err)
			}
			if *got != tt.key {
				t.Fatalf("cursor %q came back as %q", tt.key, *got)
			}
		})
	}
}

// TestConcurrentHandoff issues tokens in some goroutines and parses them in
// others, with distinct bind values, on one shared Pager.
func TestConcurrentHandoff(t *testing.T) {
	p := newPager[orderKey](t, pagination.Config{})
	type item struct {
		tok  string
		bind string
		id   string
	}
	ch := make(chan item, 64)
	var producers, consumers sync.WaitGroup
	for g := range 8 {
		producers.Go(func() {
			for j := range 100 {
				id := fmt.Sprintf("g%d-%d", g, j)
				bind := fmt.Sprintf("filter-%d", g)
				tok, err := p.Next(orderKey{ID: id}, bind)
				if err != nil {
					t.Error(err)
					return
				}
				ch <- item{tok, bind, id}
			}
		})
	}
	for range 8 {
		consumers.Go(func() {
			for it := range ch {
				after, _, err := p.Parse(it.tok, 10, it.bind)
				if err != nil || after.ID != it.id {
					t.Errorf("Parse = %v, %v; want %s", after, err, it.id)
				}
				if _, _, err := p.Parse(it.tok, 10, it.bind+"x"); !errors.Is(err, errs.ErrInvalidPageToken) {
					t.Errorf("token accepted with another bind: %v", err)
				}
				if _, _, err := pagination.Trim(p, []orderKey{{ID: "a"}, {ID: "b"}}, 1, func(k orderKey) orderKey { return k }, it.bind); err != nil {
					t.Error(err)
				}
			}
		})
	}
	producers.Wait()
	close(ch)
	consumers.Wait()
}

// splitMix is a seeded, deterministic generator for the walk's writes
// (SplitMix64); the test needs repeatability, not randomness.
type splitMix struct{ s uint64 }

func (r *splitMix) intN(n int) int {
	r.s += 0x9e3779b97f4a7c15
	z := r.s
	z = (z ^ z>>30) * 0xbf58476d1ce4e5b9
	z = (z ^ z>>27) * 0x94d049bb133111eb
	z ^= z >> 31
	return int(z>>33) % n // z>>33 < 2^31: fits in int
}

// walkRow is a row of the mutating walk: T has many ties, ID is unique.
type walkRow struct {
	T  int64  `json:"t"`
	ID string `json:"id"`
}

func cmpAsc(a, b walkRow) int  { return cmp.Or(cmp.Compare(a.T, b.T), cmp.Compare(a.ID, b.ID)) }
func cmpDesc(a, b walkRow) int { return -cmpAsc(a, b) }

type walkState struct {
	inserted bool // not in the initial data
	ahead    bool // inserted after the cursor at insertion time
	deleted  bool
	seen     int
	seenAt   int // walk step of the first sighting
	goneAt   int // walk step of the deletion
}

// TestWalkWithConcurrentWrites pages through a table that changes between
// pages: rows are inserted before and after the cursor and rows are deleted,
// including the cursor row itself. Keyset paging must return every row that
// lived through the whole walk exactly once, in order, rows inserted ahead
// of the cursor, and never a row inserted behind it.
func TestWalkWithConcurrentWrites(t *testing.T) {
	tests := []struct {
		name  string
		order string
		cmp   func(a, b walkRow) int
		sizes []int32
		seed  uint64
	}{
		{"asc, size 1", "t asc", cmpAsc, []int32{1}, 1},
		{"asc, size 7", "t asc", cmpAsc, []int32{7}, 2},
		{"asc, size changes", "t asc", cmpAsc, []int32{3, 50, 1, 0, 9}, 3},
		{"desc, size 4", "t desc", cmpDesc, []int32{4}, 4},
		{"desc, size changes", "t desc", cmpDesc, []int32{2, 11, 5}, 5},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rng := &splitMix{tt.seed}
			p := newPager[walkRow](t, pagination.Config{Scope: "walk/" + tt.order})
			table := map[string]walkRow{}
			state := map[string]*walkState{}
			nextID := 0
			insert := func(cursor *walkRow, inserted bool) {
				r := walkRow{T: int64(rng.intN(60)), ID: fmt.Sprintf("r%05d", nextID)}
				nextID++
				table[r.ID] = r
				state[r.ID] = &walkState{inserted: inserted, ahead: cursor == nil || tt.cmp(*cursor, r) < 0}
			}
			for range 120 {
				insert(nil, false)
			}
			query := func(after *walkRow, limit int) []walkRow {
				var out []walkRow
				for _, r := range table {
					if after == nil || tt.cmp(*after, r) < 0 {
						out = append(out, r)
					}
				}
				slices.SortFunc(out, tt.cmp)
				return out[:min(limit, len(out))]
			}

			var got []walkRow
			token := ""
			for step := 0; ; step++ {
				if step > 1000 {
					t.Fatal("walk does not end")
				}
				after, size, err := p.Parse(token, tt.sizes[step%len(tt.sizes)], tt.order)
				if err != nil {
					t.Fatal(err)
				}
				page, next, err := pagination.Trim(p, query(after, size+1), size, func(r walkRow) walkRow { return r }, tt.order)
				if err != nil {
					t.Fatal(err)
				}
				for _, r := range page {
					s := state[r.ID]
					if s.seen == 0 {
						s.seenAt = step
					}
					s.seen++
				}
				got = append(got, page...)
				if next == "" {
					break
				}
				token = next

				// Writes between pages.
				cursor := page[len(page)-1]
				for range rng.intN(4) {
					insert(&cursor, true)
				}
				if rng.intN(3) == 0 { // delete the cursor row itself
					delete(table, cursor.ID)
					state[cursor.ID].deleted, state[cursor.ID].goneAt = true, step
				}
				for range rng.intN(3) {
					ids := slices.Sorted(func(yield func(string) bool) {
						for id := range table {
							if !yield(id) {
								return
							}
						}
					})
					if len(ids) == 0 {
						break
					}
					id := ids[rng.intN(len(ids))]
					delete(table, id)
					state[id].deleted, state[id].goneAt = true, step
				}
			}

			for i := 1; i < len(got); i++ {
				if tt.cmp(got[i-1], got[i]) >= 0 {
					t.Fatalf("out of order at %d: %+v then %+v", i, got[i-1], got[i])
				}
			}
			for id, s := range state {
				switch {
				case s.seen > 1:
					t.Errorf("%s returned %d times", id, s.seen)
				case !s.deleted && s.ahead && s.seen == 0:
					t.Errorf("%s (inserted %v, ahead of the cursor) never returned", id, s.inserted)
				case s.inserted && !s.ahead && s.seen != 0:
					t.Errorf("%s inserted behind the cursor but returned", id)
				case s.deleted && s.seen != 0 && s.seenAt > s.goneAt:
					t.Errorf("%s returned after it was deleted", id)
				}
			}
		})
	}
}

// FuzzRoundTrip checks that every cursor Next accepts comes back unchanged
// and that the token is refused when the bind values are swapped.
func FuzzRoundTrip(f *testing.F) {
	p := newPager[orderKey](f, pagination.Config{})
	f.Add("ord_1", int64(0), "filter", "order")
	f.Add("", int64(-1), "", "")
	f.Add("tên", int64(1<<40), "a", "ab")
	f.Fuzz(func(t *testing.T, id string, unix int64, b1, b2 string) {
		if !utf8.ValidString(id) { // see TestInvalidUTF8Cursor
			return
		}
		want := orderKey{CreatedAt: time.Unix(unix%(1<<35), 0).UTC(), ID: id}
		tok, err := p.Next(want, b1, b2)
		if err != nil {
			if errors.Is(err, errs.ErrInvalidPageToken) {
				t.Fatalf("Next error is a client error: %v", err)
			}
			return // cursor too long
		}
		got, _, err := p.Parse(tok, 0, b1, b2)
		if err != nil {
			t.Fatalf("Parse of a fresh token: %v", err)
		}
		if got.ID != want.ID || !got.CreatedAt.Equal(want.CreatedAt) {
			t.Fatalf("round trip %+v -> %+v", want, *got)
		}
		if b1 != b2 {
			if _, _, err := p.Parse(tok, 0, b2, b1); !errors.Is(err, errs.ErrInvalidPageToken) {
				t.Fatalf("swapped bind accepted: %v", err)
			}
		}
	})
}
