package objstore_test

import (
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/dungnh3/kitchen/ids"
	"github.com/dungnh3/kitchen/objstore"
)

// TestNewObjectKeyOrderConcurrent checks that keys made from many
// goroutines are unique, valid and, within one prefix, sort by string in
// the order they were made (the order is fixed by a mutex).
func TestNewObjectKeyOrderConcurrent(t *testing.T) {
	const workers, per = 8, 500
	re := regexp.MustCompile(`^(a/b|x)/(\d{8})/([0-9a-f-]{36})\.bin$`)
	tests := []struct {
		name   string
		prefix []string
	}{
		{"two-level prefix", []string{"a", "b"}},
		{"one-level prefix", []string{"x"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var (
				mu  sync.Mutex
				gen []string
				wg  sync.WaitGroup
			)
			for range workers {
				wg.Go(func() {
					for range per {
						mu.Lock()
						gen = append(gen, objstore.NewObjectKey("bin", tt.prefix...))
						mu.Unlock()
					}
				})
			}
			wg.Wait()

			if !slices.IsSortedFunc(gen, strings.Compare) {
				t.Fatal("keys do not sort in creation order")
			}
			if len(slices.Compact(slices.Clone(gen))) != len(gen) {
				t.Fatal("duplicate keys")
			}
			for _, k := range gen {
				m := re.FindStringSubmatch(k)
				if m == nil {
					t.Fatalf("key %q has the wrong format", k)
				}
				id, err := ids.Parse(m[3])
				if err != nil || id.Version() != 7 || id.Time().Format("20060102") != m[2] {
					t.Fatalf("key %q: id %s, err %v", k, id, err)
				}
				if err := objstore.ValidKey(k); err != nil {
					t.Fatalf("ValidKey(%q): %v", k, err)
				}
			}
		})
	}
}
