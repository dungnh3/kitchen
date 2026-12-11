package pagination_test

import (
	"errors"
	"testing"

	"github.com/dungnh3/kitchen/errs"
	"github.com/dungnh3/kitchen/pagination"
)

// FuzzParse checks that Parse never panics and reports every bad token as
// INVALID_PAGE_TOKEN.
func FuzzParse(f *testing.F) {
	p := newPager[orderKey](f, pagination.Config{})
	good, err := p.Next(orderKey{ID: "x"}, "f")
	if err != nil {
		f.Fatal(err)
	}
	f.Add(good, "f")
	f.Add(good, "g")
	f.Add("", "")
	f.Add("AQE", "")
	f.Add(good[:len(good)/2], "f")
	f.Fuzz(func(t *testing.T, token, bind string) {
		after, _, err := p.Parse(token, 0, bind)
		if err == nil {
			if token != "" && (token != good || bind != "f") {
				t.Fatalf("forged token accepted: %q bind %q -> %+v", token, bind, after)
			}
			return
		}
		if !errors.Is(err, errs.ErrInvalidPageToken) {
			t.Fatalf("err = %v, want INVALID_PAGE_TOKEN", err)
		}
	})
}
