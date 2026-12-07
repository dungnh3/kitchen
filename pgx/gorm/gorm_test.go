package pgxgorm_test

import (
	"context"
	"errors"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"

	"gorm.io/gorm"

	"github.com/dungnh3/kitchen/errs"
	pgxgorm "github.com/dungnh3/kitchen/pgx/gorm"
)

func TestMapError(t *testing.T) {
	if !errors.Is(pgxgorm.MapError(gorm.ErrRecordNotFound), errs.ErrNotFound) {
		t.Fatal("record not found")
	}
	if !errors.Is(pgxgorm.MapError(&pgconn.PgError{Code: "23505"}), errs.ErrAlreadyExists) {
		t.Fatal("duplicate")
	}
}

func TestOpenNilPool(t *testing.T) {
	if _, err := pgxgorm.Open(nil, pgxgorm.Options{}); err == nil {
		t.Fatal("want error")
	}
}

type Item struct {
	ID   int64
	Name string
}

func TestSharedPool(t *testing.T) {
	if testing.Short() || os.Getenv("KITCHEN_SKIP_DOCKER") != "" {
		t.Skip("docker tests disabled")
	}
	testcontainers.SkipIfProviderIsNotHealthy(t)
	ctx := context.Background()
	c, err := tcpostgres.Run(ctx, "postgres:18-alpine",
		tcpostgres.WithDatabase("app"), tcpostgres.WithUsername("app"), tcpostgres.WithPassword("app"),
		tcpostgres.BasicWaitStrategies())
	testcontainers.CleanupContainer(t, c)
	if err != nil {
		t.Fatal(err)
	}
	url, err := c.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	db, err := pgxgorm.Open(pool, pgxgorm.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.AutoMigrate(&Item{}); err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&Item{Name: "a"}).Error; err != nil {
		t.Fatal(err)
	}
	// Closing gorm's *sql.DB must leave the pool usable.
	sqlDB, _ := db.DB()
	if err := sqlDB.Close(); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM items").Scan(&n); err != nil || n != 1 {
		t.Fatalf("count = %d, %v", n, err)
	}
}

func TestOpenNilReplica(t *testing.T) {
	// The nil replica is refused before the primary pool is touched.
	if _, err := pgxgorm.Open(&pgxpool.Pool{}, pgxgorm.Options{Replicas: []*pgxpool.Pool{nil}}); err == nil {
		t.Fatal("want error")
	}
}

func TestCloseNil(t *testing.T) {
	if err := pgxgorm.Close(nil); err != nil {
		t.Fatal(err)
	}
}

// TestReplicas routes reads to the replica pool and writes, transactions and
// Primary(db) to the primary. Both pools point at one server and differ only
// in application_name, which tells which pool ran a query.
func TestReplicas(t *testing.T) {
	if testing.Short() || os.Getenv("KITCHEN_SKIP_DOCKER") != "" {
		t.Skip("docker tests disabled")
	}
	testcontainers.SkipIfProviderIsNotHealthy(t)
	ctx := context.Background()
	c, err := tcpostgres.Run(ctx, "postgres:18-alpine",
		tcpostgres.WithDatabase("app"), tcpostgres.WithUsername("app"), tcpostgres.WithPassword("app"),
		tcpostgres.BasicWaitStrategies())
	testcontainers.CleanupContainer(t, c)
	if err != nil {
		t.Fatal(err)
	}
	newPool := func(name string) *pgxpool.Pool {
		url, err := c.ConnectionString(ctx, "sslmode=disable", "application_name="+name)
		if err != nil {
			t.Fatal(err)
		}
		pool, err := pgxpool.New(ctx, url)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pool.Close)
		return pool
	}
	primary, replica := newPool("primary"), newPool("replica")

	db, err := pgxgorm.Open(primary, pgxgorm.Options{Replicas: []*pgxpool.Pool{replica}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := pgxgorm.Close(db); err != nil {
			t.Error(err)
		}
	})
	if err := db.AutoMigrate(&Item{}); err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&Item{Name: "a"}).Error; err != nil {
		t.Fatal(err)
	}

	appName := func(q *gorm.DB) string {
		t.Helper()
		var name string
		if err := q.Model(&Item{}).Select("current_setting('application_name')").Limit(1).Scan(&name).Error; err != nil {
			t.Fatal(err)
		}
		return name
	}
	tests := []struct {
		name string
		got  func() string
		want string
	}{
		{"read", func() string { return appName(db.WithContext(ctx)) }, "replica"},
		{"primary", func() string { return appName(pgxgorm.Primary(db.WithContext(ctx))) }, "primary"},
		{"transaction", func() string {
			var name string
			if err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
				name = appName(tx)
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			return name
		}, "primary"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.got(); got != tt.want {
				t.Fatalf("query ran on %q, want %q", got, tt.want)
			}
		})
	}
}
