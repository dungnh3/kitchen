package pagination_test

import (
	"testing"
	"time"

	"github.com/dungnh3/kitchen/pagination"
)

func BenchmarkNext(b *testing.B) {
	p := newPager[orderKey](b, pagination.Config{})
	k := orderKey{CreatedAt: time.Now(), ID: "ord_0123456789"}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := p.Next(k, `status = "PAID"`, "create_time"); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkParse(b *testing.B) {
	p := newPager[orderKey](b, pagination.Config{})
	tok, err := p.Next(orderKey{CreatedAt: time.Now(), ID: "ord_0123456789"}, `status = "PAID"`, "create_time")
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, _, err := p.Parse(tok, 0, `status = "PAID"`, "create_time"); err != nil {
			b.Fatal(err)
		}
	}
}
