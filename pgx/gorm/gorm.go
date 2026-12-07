// Package pgxgorm opens a *gorm.DB on top of an existing *pgxpool.Pool.
//
// gorm and pgx then share one pool: one set of connections, one pool size to
// tune, and the pool's otelpgx tracer (set by pgx.Open) traces gorm queries
// too, so no gorm tracing plugin is needed. Logging goes through
// github.com/dungnh3/kitchen/log/gormlog.
//
//	pool, _ := pgx.Open(ctx, pgx.Config{URL: dsn})
//	db, _ := pgxgorm.Open(pool, pgxgorm.Options{})
//	defer pgxgorm.Close(db)
//
// Read replicas are pools of their own, also from pgx.Open, passed in
// Options.Replicas. Reads outside a transaction then go to a random replica;
// writes, transactions and queries built on Primary(db) use the primary pool.
package pgxgorm

import (
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/plugin/dbresolver"

	"github.com/dungnh3/kitchen/errs"
	"github.com/dungnh3/kitchen/log/gormlog"
	"github.com/dungnh3/kitchen/pgx"
)

// noEvictionTTL is gorm's internal/lru.noEvictionTTL: a statement cache with
// this TTL starts no cleanup goroutine.
const noEvictionTTL = 24 * time.Hour * 365 * 10

// Options configures Open.
type Options struct {
	// Log configures the gorm logger. nil means the gormlog defaults (errors
	// and queries slower than 200ms to log.Default(), SQL without parameter
	// values) with IgnoreRecordNotFound set, so First() misses are not logged
	// as errors.
	Log *gormlog.Config
	// Config is the base gorm config. Its Logger, when set, wins over Log.
	Config *gorm.Config
	// Replicas are read-only pools, one per replica, each opened with
	// pgx.Open so TLS and telemetry match the primary. Reads outside a
	// transaction go to a random replica; writes, transactions and queries on
	// Primary(db) go to the primary. The caller keeps owning the pools.
	Replicas []*pgxpool.Pool
}

// Open returns a *gorm.DB using pool, and Options.Replicas for reads. It never
// closes the pools: the caller keeps owning them. Close releases the
// database/sql handles that Open wraps around them.
func Open(pool *pgxpool.Pool, opts Options) (*gorm.DB, error) {
	if pool == nil {
		return nil, errors.New("pgxgorm: nil pool")
	}
	for i, r := range opts.Replicas {
		if r == nil {
			return nil, fmt.Errorf("pgxgorm: nil replica %d", i)
		}
	}
	cfg := &gorm.Config{}
	if opts.Config != nil {
		c := *opts.Config
		cfg = &c
	}
	if len(opts.Replicas) > 0 && !cfg.PrepareStmt && cfg.PrepareStmtTTL == 0 {
		// dbresolver builds a prepared-statement cache per replica even when
		// PrepareStmt is off, with this TTL, and a cache that expires entries
		// runs a goroutine that never stops. Without PrepareStmt the cache is
		// unused, so use gorm's "no eviction" TTL, which starts no goroutine.
		cfg.PrepareStmtTTL = noEvictionTTL
	}
	if cfg.Logger == nil {
		lc := gormlog.Config{IgnoreRecordNotFound: true}
		if opts.Log != nil {
			lc = *opts.Log
		}
		cfg.Logger = gormlog.New(lc)
	}
	sqlDB := stdlib.OpenDBFromPool(pool)
	db, err := gorm.Open(postgres.New(postgres.Config{Conn: sqlDB}), cfg)
	if err != nil {
		_ = sqlDB.Close()
		return nil, fmt.Errorf("pgxgorm: open: %w", err)
	}
	if len(opts.Replicas) == 0 {
		return db, nil
	}
	res := &resolver{}
	dialectors := make([]gorm.Dialector, 0, len(opts.Replicas))
	for _, r := range opts.Replicas {
		rdb := stdlib.OpenDBFromPool(r)
		res.replicas = append(res.replicas, rdb)
		dialectors = append(dialectors, postgres.New(postgres.Config{Conn: rdb}))
	}
	res.DBResolver = dbresolver.Register(dbresolver.Config{
		Replicas: dialectors,
		Policy:   dbresolver.RandomPolicy{},
	})
	if err := db.Use(res); err != nil {
		_ = sqlDB.Close()
		_ = res.close()
		return nil, fmt.Errorf("pgxgorm: replicas: %w", err)
	}
	return db, nil
}

// Primary returns db routed to the primary pool, for reads that must see a
// write made just before (replicas lag behind the primary).
func Primary(db *gorm.DB) *gorm.DB {
	return db.Clauses(dbresolver.Write)
}

// Close releases the database/sql handles that Open wrapped around the
// primary and replica pools. It does not close the pools.
func Close(db *gorm.DB) error {
	if db == nil {
		return nil
	}
	var errList []error
	if r, ok := db.Plugins[resolverName].(*resolver); ok {
		errList = append(errList, r.close())
	}
	if sqlDB, err := db.DB(); err == nil {
		errList = append(errList, sqlDB.Close())
	}
	return errors.Join(errList...)
}

const resolverName = "gorm:db_resolver"

// resolver is the dbresolver plugin plus the database/sql handles of the
// replicas, so Close can find and release them.
type resolver struct {
	*dbresolver.DBResolver
	replicas []*sql.DB
}

func (r *resolver) close() error {
	var errList []error
	for _, db := range r.replicas {
		errList = append(errList, db.Close())
	}
	return errors.Join(errList...)
}

// MapError is pgx.MapError plus gorm.ErrRecordNotFound → errs.ErrNotFound.
func MapError(err error) error {
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return errs.Wrap(err, errs.ErrNotFound)
	}
	return pgx.MapError(err)
}
