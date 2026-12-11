package ids_test

import (
	"bytes"
	"database/sql"
	"encoding"
	"encoding/json"
	"errors"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/dungnh3/kitchen/ids"
)

// stamp returns the 60-bit value google/uuid keeps monotonic for a v7 ID:
// 48 bits of Unix milliseconds, then the 12-bit rand_a sequence.
func stamp(id ids.ID) int64 {
	ms := int64(id[0])<<40 | int64(id[1])<<32 | int64(id[2])<<24 | int64(id[3])<<16 | int64(id[4])<<8 | int64(id[5])
	return ms<<12 | int64(id[6]&0x0f)<<8 | int64(id[7])
}

// TestNewBitsMany checks the version and variant bits and the timestamp on
// many IDs, not only one.
func TestNewBitsMany(t *testing.T) {
	const n = 20_000
	before := time.Now().Truncate(time.Millisecond)
	got := make([]ids.ID, n)
	for i := range got {
		got[i] = ids.New()
	}
	// Sub-millisecond bursts can push the timestamp ahead of the clock by
	// n/4096 ms at most (google/uuid carries the 12-bit sequence into it).
	after := time.Now().Add(time.Duration(n/4096+1) * time.Millisecond)

	tests := []struct {
		name string
		ok   func(ids.ID) bool
	}{
		{"version nibble is 7", func(id ids.ID) bool { return id[6]>>4 == 7 && id.Version() == 7 }},
		{"variant bits are 10", func(id ids.ID) bool { return id[8]&0xc0 == 0x80 }},
		{"not zero", func(id ids.ID) bool { return !id.IsZero() }},
		{"time in range", func(id ids.ID) bool { return !id.Time().Before(before) && !id.Time().After(after) }},
		{"text has version and variant chars", func(id ids.ID) bool {
			s := id.String()
			return s[14] == '7' && strings.ContainsRune("89ab", rune(s[19]))
		}},
		{"FromBytes accepts it", func(id ids.ID) bool { got, err := ids.FromBytes(id[:]); return err == nil && got == id }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, id := range got {
				if !tt.ok(id) {
					t.Fatalf("id %s: %s failed", id, tt.name)
				}
			}
		})
	}
}

// TestNewGlobalOrder checks that IDs generated across many goroutines are
// strictly increasing in generation order (serialised by a mutex, so the
// order is known), and that sorting them by string, by bytes or with
// Compare all give that same order.
func TestNewGlobalOrder(t *testing.T) {
	const workers, per = 32, 2_000
	var (
		mu  sync.Mutex
		gen []ids.ID
		wg  sync.WaitGroup
	)
	for range workers {
		wg.Go(func() {
			for range per {
				mu.Lock()
				gen = append(gen, ids.New())
				mu.Unlock()
			}
		})
	}
	wg.Wait()

	for i := 1; i < len(gen); i++ {
		if gen[i].Compare(gen[i-1]) <= 0 {
			t.Fatalf("generation %d: %s after %s", i, gen[i], gen[i-1])
		}
	}

	// A fixed scramble: reversed, then the two halves interleaved.
	rev := slices.Clone(gen)
	slices.Reverse(rev)
	shuffled := make([]ids.ID, 0, len(rev))
	for i, half := 0, len(rev)/2; i < half; i++ {
		shuffled = append(shuffled, rev[half+i], rev[i])
	}
	shuffled = append(shuffled, rev[2*(len(rev)/2):]...)
	tests := []struct {
		name string
		sort func([]ids.ID)
	}{
		{"Compare", func(s []ids.ID) { slices.SortFunc(s, ids.ID.Compare) }},
		{"bytes", func(s []ids.ID) { slices.SortFunc(s, func(a, b ids.ID) int { return bytes.Compare(a[:], b[:]) }) }},
		{"string", func(s []ids.ID) {
			slices.SortFunc(s, func(a, b ids.ID) int { return strings.Compare(a.String(), b.String()) })
		}},
		{"uppercase string", func(s []ids.ID) {
			slices.SortFunc(s, func(a, b ids.ID) int {
				return strings.Compare(strings.ToUpper(a.String()), strings.ToUpper(b.String()))
			})
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := slices.Clone(shuffled)
			tt.sort(s)
			if !slices.Equal(s, gen) {
				t.Fatal("sorted order differs from generation order")
			}
		})
	}
}

// TestNewFrozenClock runs New under a frozen fake clock (synctest), so every
// call lands in the same millisecond. google/uuid then increments the
// 12-bit sequence and carries it into the millisecond field when it
// overflows. IDs must stay strictly increasing through the overflow.
func TestNewFrozenClock(t *testing.T) {
	const n = 3 * 4096 // at least two sequence overflows
	got := make([]ids.ID, n)
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		for i := range got {
			got[i] = ids.New()
		}
		if !time.Now().Equal(start) {
			t.Fatal("fake clock moved; the test no longer covers one millisecond")
		}
	})

	tests := []struct {
		name string
		ok   func(prev, next ids.ID) bool
	}{
		{"strictly increasing", func(p, n ids.ID) bool { return n.Compare(p) > 0 && n.String() > p.String() }},
		{"sequence advances by one", func(p, n ids.ID) bool { return stamp(n) == stamp(p)+1 }},
		{"still version 7", func(_, n ids.ID) bool { return n.Version() == 7 && n[8]&0xc0 == 0x80 }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for i := 1; i < n; i++ {
				if !tt.ok(got[i-1], got[i]) {
					t.Fatalf("at %d: %s then %s", i, got[i-1], got[i])
				}
			}
		})
	}
	if !got[n-1].Time().After(got[0].Time()) {
		t.Fatalf("sequence overflow did not carry into the millisecond: %v .. %v", got[0].Time(), got[n-1].Time())
	}
}

// TestNewClockBackwards generates an ID on the real clock, then more inside
// a synctest bubble whose clock reads 2000-01-01, far in the past.
// google/uuid keeps its last timestamp in the process, so IDs keep
// increasing, as the package doc says, and their Time is the last
// timestamp, not the clock.
func TestNewClockBackwards(t *testing.T) {
	before := ids.New()
	synctest.Test(t, func(t *testing.T) {
		if now := time.Now(); !now.Before(before.Time()) {
			t.Skipf("bubble clock %v is not behind %v", now, before.Time())
		}
		prev := before
		for range 1000 {
			next := ids.New()
			if next.Compare(prev) <= 0 {
				t.Fatalf("clock went backwards and IDs did too: %s then %s", prev, next)
			}
			if next.Time().Before(before.Time()) {
				t.Fatalf("Time %v is before the earlier ID's %v", next.Time(), before.Time())
			}
			prev = next
		}
	})
}

// TestParseRejects covers rejections TestParse does not list: every
// version nibble, every variant nibble, each wrong length, and each hyphen
// moved or replaced.
func TestParseRejects(t *testing.T) {
	type tc struct {
		name, in string
		ok       bool
	}
	var tests []tc
	const hexd = "0123456789abcdef"
	for v := range 16 {
		s := v7[:14] + string(hexd[v]) + v7[15:]
		tests = append(tests, tc{"version " + string(hexd[v]), s, v >= 1 && v <= 8})
	}
	for _, c := range hexd + "ABCDEF" {
		s := v7[:19] + string(c) + v7[20:]
		tests = append(tests, tc{"variant " + string(c), s, strings.ContainsRune("89abAB", c)})
	}
	for _, n := range []int{0, 1, 35, 37, 38, 72} {
		s := strings.Repeat(v7, 3)[:n]
		tests = append(tests, tc{"length " + strconv.Itoa(n), s, false})
	}
	for _, pos := range []int{8, 13, 18, 23} {
		tests = append(tests,
			tc{"hyphen " + strconv.Itoa(pos) + " is hex", v7[:pos] + "0" + v7[pos+1:], false},
			tc{"hyphen " + strconv.Itoa(pos) + " is underscore", v7[:pos] + "_" + v7[pos+1:], false},
			tc{"hyphen " + strconv.Itoa(pos) + " shifted left", v7[:pos-1] + "-" + v7[pos-1:pos] + v7[pos+1:], false},
		)
	}
	tests = append(tests,
		tc{"all hyphens", strings.Repeat("-", 36), false},
		tc{"leading hyphen", "-" + v7[:35], false},
		tc{"trailing newline", v7[:35] + "\n", false},
		tc{"NUL byte", v7[:35] + "\x00", false},
		tc{"fullwidth digit", "０" + v7[3:], false},
		tc{"max with v7 nibble", "ffffffff-ffff-7fff-bfff-ffffffffffff", true},
		tc{"min valid v7", "00000000-0000-7000-8000-000000000000", true},
	)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			id, err := ids.Parse(tt.in)
			if tt.ok {
				if err != nil || id.String() != strings.ToLower(tt.in) {
					t.Fatalf("Parse(%q) = %s, %v; want ok", tt.in, id, err)
				}
				return
			}
			if !errors.Is(err, ids.ErrInvalid) || !id.IsZero() {
				t.Fatalf("Parse(%q) = %s, %v; want ErrInvalid", tt.in, id, err)
			}
			var u ids.ID
			if err := u.UnmarshalText([]byte(tt.in)); !errors.Is(err, ids.ErrInvalid) {
				t.Fatalf("UnmarshalText(%q) = %v; want ErrInvalid", tt.in, err)
			}
			if len(tt.in) != 16 {
				if err := u.Scan([]byte(tt.in)); !errors.Is(err, ids.ErrInvalid) {
					t.Fatalf("Scan(%q) = %v; want ErrInvalid", tt.in, err)
				}
			}
		})
	}
}

// TestRoundTrips runs each encoding both ways on a v7 ID, a v4 ID and the
// zero ID.
func TestRoundTrips(t *testing.T) {
	type wrap struct {
		ID  ids.ID           `json:"id"`
		Opt ids.ID           `json:"opt,omitzero"`
		Ptr *ids.ID          `json:"ptr,omitempty"`
		Nul sql.Null[ids.ID] `json:"-"`
	}
	tests := []struct {
		name string
		id   ids.ID
	}{
		{"v7", ids.MustParse(v7)},
		{"v4", ids.MustParse(v4)},
		{"new", ids.New()},
	}
	for _, tt := range tests {
		t.Run(tt.name+"/text", func(t *testing.T) {
			b, err := tt.id.MarshalText()
			if err != nil {
				t.Fatal(err)
			}
			var got ids.ID
			if err := got.UnmarshalText(b); err != nil || got != tt.id {
				t.Fatalf("UnmarshalText(%s) = %s, %v", b, got, err)
			}
			var _ encoding.TextAppender = tt.id
			if app, _ := tt.id.AppendText([]byte("k:")); string(app) != "k:"+tt.id.String() {
				t.Fatalf("AppendText = %s", app)
			}
		})
		t.Run(tt.name+"/json", func(t *testing.T) {
			id := tt.id
			in := wrap{ID: id, Opt: id, Ptr: &id}
			b, err := json.Marshal(in)
			if err != nil {
				t.Fatal(err)
			}
			var out wrap
			if err := json.Unmarshal(b, &out); err != nil {
				t.Fatalf("Unmarshal(%s): %v", b, err)
			}
			if out.ID != id || out.Opt != id || out.Ptr == nil || *out.Ptr != id {
				t.Fatalf("round trip %s -> %+v", b, out)
			}
		})
		t.Run(tt.name+"/sql", func(t *testing.T) {
			v, err := tt.id.Value()
			if err != nil {
				t.Fatal(err)
			}
			var got ids.ID
			if err := got.Scan(v); err != nil || got != tt.id {
				t.Fatalf("Scan(Value()) = %s, %v", got, err)
			}
			raw := tt.id
			buf := raw[:]
			if err := got.Scan(buf); err != nil || got != tt.id {
				t.Fatalf("Scan(raw) = %s, %v", got, err)
			}
			buf[0] ^= 0xff // drivers reuse buffers; the scanned ID must not alias it
			if got != tt.id {
				t.Fatal("scanned ID aliases the driver buffer")
			}
			n := sql.Null[ids.ID]{V: tt.id, Valid: true}
			nv, err := n.Value()
			if err != nil {
				t.Fatal(err)
			}
			var back sql.Null[ids.ID]
			if err := back.Scan(nv); err != nil || back != n {
				t.Fatalf("Null round trip = %+v, %v", back, err)
			}
		})
	}

	t.Run("zero/json omitzero", func(t *testing.T) {
		b, err := json.Marshal(struct {
			ID ids.ID `json:"id,omitzero"`
		}{})
		if err != nil || string(b) != `{}` {
			t.Fatalf("Marshal = %s, %v", b, err)
		}
	})
	t.Run("zero/json optional fields", func(t *testing.T) {
		// Documented behaviour: optional IDs use omitzero or *ids.ID. Both
		// round-trip a missing ID. omitempty never omits an array, so it
		// writes the nil UUID, which Unmarshal rejects (I4).
		type doc struct {
			Zero  ids.ID  `json:"zero,omitzero"`
			Ptr   *ids.ID `json:"ptr,omitempty"`
			Empty ids.ID  `json:"empty,omitempty"`
		}
		b, err := json.Marshal(doc{})
		if err != nil {
			t.Fatal(err)
		}
		if want := `{"empty":"` + nilUUID + `"}`; string(b) != want {
			t.Fatalf("Marshal = %s, want %s", b, want)
		}
		var back struct {
			Zero ids.ID  `json:"zero,omitzero"`
			Ptr  *ids.ID `json:"ptr,omitempty"`
		}
		if err := json.Unmarshal([]byte(`{}`), &back); err != nil || !back.Zero.IsZero() || back.Ptr != nil {
			t.Fatalf("omitzero/pointer round trip = %+v, %v", back, err)
		}
		var empty doc
		if err := json.Unmarshal(b, &empty); !errors.Is(err, ids.ErrInvalid) {
			t.Fatalf("omitempty output must be rejected, got %v", err)
		}
	})
	t.Run("zero/text does not round-trip", func(t *testing.T) {
		// MarshalText writes the nil UUID, which UnmarshalText refuses (I4).
		// Kept explicit so a change on either side is noticed.
		b, err := ids.ID{}.MarshalText()
		if err != nil || string(b) != nilUUID {
			t.Fatalf("MarshalText(zero) = %s, %v", b, err)
		}
		var got ids.ID
		if err := got.UnmarshalText(b); !errors.Is(err, ids.ErrInvalid) {
			t.Fatalf("UnmarshalText(nil UUID) = %v; want ErrInvalid", err)
		}
	})
	t.Run("zero/sql NULL", func(t *testing.T) {
		var n sql.Null[ids.ID]
		v, err := n.Value()
		if err != nil || v != nil {
			t.Fatalf("Null{}.Value() = %v, %v", v, err)
		}
		n = sql.Null[ids.ID]{V: ids.New(), Valid: true}
		if err := n.Scan(nil); err != nil || n.Valid || !n.V.IsZero() {
			t.Fatalf("Null.Scan(nil) = %+v, %v", n, err)
		}
		if _, err := (sql.Null[ids.ID]{Valid: true}).Value(); !errors.Is(err, ids.ErrInvalid) {
			t.Fatalf("Null{Valid, zero}.Value() = %v; want ErrInvalid", err)
		}
	})
	t.Run("failed unmarshal keeps old value", func(t *testing.T) {
		id := ids.MustParse(v7)
		got := id
		if err := got.UnmarshalText([]byte("nope")); err == nil || got != id {
			t.Fatalf("UnmarshalText changed the ID to %s (err %v)", got, err)
		}
		if err := got.Scan("nope"); err == nil || got != id {
			t.Fatalf("Scan changed the ID to %s (err %v)", got, err)
		}
	})
}

// canonical is an independent model of I4: 36 characters in 8-4-4-4-12
// groups of hex in either case, a version digit 1..8 and variant 8, 9, a
// or b, and not the nil or max UUID (both already fail the version check).
var canonical = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[1-8][0-9a-fA-F]{3}-[89abAB][0-9a-fA-F]{3}-[0-9a-fA-F]{12}$`)

// FuzzParseModel checks Parse against the regular-expression model, and
// that UnmarshalText and Scan agree with Parse.
func FuzzParseModel(f *testing.F) {
	for _, s := range []string{v7, v4, nilUUID, strings.ToUpper(v4), v7[:35] + "G", "ffffffff-ffff-ffff-ffff-ffffffffffff", strings.Repeat("-", 36)} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		id, err := ids.Parse(s)
		if want := canonical.MatchString(s); want != (err == nil) {
			t.Fatalf("Parse(%q) err = %v; model says ok=%v", s, err, want)
		}
		var u ids.ID
		uerr := u.UnmarshalText([]byte(s))
		if (uerr == nil) != (err == nil) || u != id {
			t.Fatalf("UnmarshalText(%q) = %s, %v; Parse = %s, %v", s, u, uerr, id, err)
		}
		var sc ids.ID
		serr := sc.Scan(s)
		if (serr == nil) != (err == nil) || sc != id {
			t.Fatalf("Scan(%q) = %s, %v; Parse = %s, %v", s, sc, serr, id, err)
		}
	})
}

// FuzzFromBytes checks that FromBytes accepts exactly the 16-byte values
// whose canonical text Parse accepts.
func FuzzFromBytes(f *testing.F) {
	f.Add(ids.MustParse(v7).String())
	f.Add(nilUUID)
	f.Fuzz(func(t *testing.T, s string) {
		b := []byte(s)
		id, err := ids.FromBytes(b)
		if len(b) != 16 {
			if !errors.Is(err, ids.ErrInvalid) {
				t.Fatalf("FromBytes(len %d) err = %v", len(b), err)
			}
			return
		}
		var raw ids.ID
		copy(raw[:], b)
		_, perr := ids.Parse(raw.String())
		if (err == nil) != (perr == nil) {
			t.Fatalf("FromBytes(%x) err = %v, Parse(String) err = %v", b, err, perr)
		}
		if err == nil && !bytes.Equal(id[:], b) {
			t.Fatalf("FromBytes(%x) = %x", b, id[:])
		}
	})
}
