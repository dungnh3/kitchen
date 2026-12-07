// Package mysqlgorm opens a *gorm.DB on top of an existing *sql.DB from
// github.com/dungnh3/kitchen/mysqlx.
//
// gorm then shares that database/sql pool and its otelsql tracing, so no gorm
// tracing plugin is needed. Logging goes through
// github.com/dungnh3/kitchen/log/gormlog.
//
//	db, _ := mysqlx.Open(ctx, mysqlx.Config{DSN: dsn})
//	gdb, _ := mysqlgorm.Open(db, mysqlgorm.Options{})
//
// Read replicas are *sql.DB handles of their own, also from mysqlx.Open,
// passed in Options.Replicas. Reads outside a transaction then go to a random
// replica; writes, transactions and queries built on Primary(db) use db.
package mysqlgorm

import (
	"database/sql"
	"errors"
	"fmt"
	"time"

	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/plugin/dbresolver"

	"github.com/dungnh3/kitchen/errs"
	"github.com/dungnh3/kitchen/log/gormlog"
	"github.com/dungnh3/kitchen/mysqlx"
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
	// Replicas are read-only databases, one per replica, each opened with
	// mysqlx.Open so TLS and telemetry match the primary. Reads outside a
	// transaction go to a random replica; writes, transactions and queries on
	// Primary(db) go to the primary. The caller keeps owning them.
	Replicas []*sql.DB
}

// Open returns a *gorm.DB using db. gorm's DB() returns this same *sql.DB:
// the caller keeps owning it and closes it once.
func Open(db *sql.DB, opts Options) (*gorm.DB, error) {
	if db == nil {
		return nil, errors.New("mysqlgorm: nil db")
	}
	for i, r := range opts.Replicas {
		if r == nil {
			return nil, fmt.Errorf("mysqlgorm: nil replica %d", i)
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
	gdb, err := gorm.Open(mysql.New(mysql.Config{Conn: db}), cfg)
	if err != nil {
		return nil, fmt.Errorf("mysqlgorm: open: %w", err)
	}
	if len(opts.Replicas) == 0 {
		return gdb, nil
	}
	dialectors := make([]gorm.Dialector, 0, len(opts.Replicas))
	for _, r := range opts.Replicas {
		dialectors = append(dialectors, mysql.New(mysql.Config{Conn: r}))
	}
	if err := gdb.Use(dbresolver.Register(dbresolver.Config{
		Replicas: dialectors,
		Policy:   dbresolver.RandomPolicy{},
	})); err != nil {
		return nil, fmt.Errorf("mysqlgorm: replicas: %w", err)
	}
	return gdb, nil
}

// Primary returns db routed to the primary, for reads that must see a write
// made just before (replicas lag behind the primary).
func Primary(db *gorm.DB) *gorm.DB {
	return db.Clauses(dbresolver.Write)
}

// MapError is mysqlx.MapError plus gorm.ErrRecordNotFound → errs.ErrNotFound.
func MapError(err error) error {
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return errs.Wrap(err, errs.ErrNotFound)
	}
	return mysqlx.MapError(err)
}
