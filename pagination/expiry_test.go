package pagination_test

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/dungnh3/kitchen/pagination"
)

func TestExpiry(t *testing.T) {
	tests := []struct {
		name    string
		ttl     time.Duration
		age     time.Duration
		expired bool
	}{
		{"fresh, default ttl", 0, 0, false},
		{"just before default ttl", 0, pagination.DefaultTTL - time.Second, false},
		{"just after default ttl", 0, pagination.DefaultTTL + time.Second, true},
		{"custom ttl, valid", time.Hour, 59 * time.Minute, false},
		{"custom ttl, expired", time.Hour, time.Hour + time.Second, true},
		{"no expiry, a year later", pagination.NoExpiry, 365 * 24 * time.Hour, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := newPager[string](t, pagination.Config{TTL: tt.ttl})
				tok, err := p.Next("cursor")
				if err != nil {
					t.Fatal(err)
				}
				time.Sleep(tt.age)
				_, _, err = p.Parse(tok, 0)
				if !tt.expired {
					if err != nil {
						t.Fatalf("Parse after %v: %v", tt.age, err)
					}
					return
				}
				wantInvalidToken(t, err)
				if !errors.Is(err, pagination.ErrTokenExpired) {
					t.Fatalf("err = %v, want ErrTokenExpired as the cause", err)
				}
			})
		})
	}
}

// A token whose issue time is ahead of the verifier's clock by more than the
// allowed skew is refused: with a valid key it can only come from a broken
// clock or a leaked key.
func TestFutureToken(t *testing.T) {
	key := testKey(t, 1)
	cfg := pagination.Config{Keys: []pagination.Key{key}, TTL: pagination.NoExpiry}
	tests := []struct {
		name  string
		ahead time.Duration
		ok    bool
	}{
		{"within skew", 30 * time.Second, true},
		{"beyond skew", time.Hour, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var tok string
			// Each synctest bubble starts at the same fake time, so a token
			// issued after a sleep in one bubble is "from the future" in the
			// next.
			synctest.Test(t, func(t *testing.T) {
				time.Sleep(tt.ahead)
				var err error
				if tok, err = newPager[string](t, cfg).Next("c"); err != nil {
					t.Fatal(err)
				}
			})
			synctest.Test(t, func(t *testing.T) {
				_, _, err := newPager[string](t, cfg).Parse(tok, 0)
				if tt.ok && err != nil {
					t.Fatal(err)
				}
				if !tt.ok {
					wantInvalidToken(t, err)
				}
			})
		})
	}
}
