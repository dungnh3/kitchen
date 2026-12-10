package ids_test

import (
	"context"
	"database/sql"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dungnh3/kitchen/ids"
)

// TestPostgresRoundTrip checks ID as a pgx argument and scan target for a
// native uuid column, NULL through sql.Null, and that Postgres orders v7
// IDs by creation time. It skips unless KITCHEN_TEST_PG_DSN is set.
func TestPostgresRoundTrip(t *testing.T) {
	dsn := os.Getenv("KITCHEN_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("KITCHEN_TEST_PG_DSN not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	a, b := ids.New(), ids.New()
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{"uuid round trip", func(t *testing.T) {
			var got ids.ID
			if err := pool.QueryRow(ctx, "SELECT $1::uuid", a).Scan(&got); err != nil {
				t.Fatal(err)
			}
			if got != a {
				t.Fatalf("got %s, want %s", got, a)
			}
		}},
		{"text form", func(t *testing.T) {
			var s string
			if err := pool.QueryRow(ctx, "SELECT $1::uuid::text", a).Scan(&s); err != nil {
				t.Fatal(err)
			}
			if s != a.String() {
				t.Fatalf("got %s, want %s", s, a)
			}
		}},
		{"NULL into sql.Null", func(t *testing.T) {
			var n sql.Null[ids.ID]
			if err := pool.QueryRow(ctx, "SELECT NULL::uuid").Scan(&n); err != nil {
				t.Fatal(err)
			}
			if n.Valid {
				t.Fatal("NULL scanned as valid")
			}
		}},
		{"NULL into ID fails", func(t *testing.T) {
			var id ids.ID
			if err := pool.QueryRow(ctx, "SELECT NULL::uuid").Scan(&id); err == nil {
				t.Fatal("NULL scanned into ids.ID without error")
			}
		}},
		{"postgres order is creation order", func(t *testing.T) {
			var less bool
			if err := pool.QueryRow(ctx, "SELECT $1::uuid < $2::uuid", a, b).Scan(&less); err != nil {
				t.Fatal(err)
			}
			if !less {
				t.Fatalf("postgres orders %s after %s", a, b)
			}
		}},
		{"v4 from gen_random_uuid", func(t *testing.T) {
			var id ids.ID
			if err := pool.QueryRow(ctx, "SELECT gen_random_uuid()").Scan(&id); err != nil {
				t.Fatal(err)
			}
			if id.Version() != 4 {
				t.Fatalf("version %d", id.Version())
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}
