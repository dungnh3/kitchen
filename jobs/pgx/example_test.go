package pgx_test

import (
	"context"

	"gorm.io/gorm"

	"github.com/dungnh3/kitchen/jobs"
	jobspgx "github.com/dungnh3/kitchen/jobs/pgx"
	"github.com/dungnh3/kitchen/pgx"
	pgxgorm "github.com/dungnh3/kitchen/pgx/gorm"
)

type SendWelcome struct {
	UserID string `json:"user_id"`
}

func (SendWelcome) Kind() string { return "send_welcome" }

func Example() {
	ctx := context.Background()
	pool, err := pgx.Open(ctx, pgx.Config{URL: "postgres://app:secret@db.internal:5432/app"}) //nolint:gosec // example fixture.
	if err != nil {
		panic(err)
	}
	defer pool.Close()
	db, err := pgxgorm.Open(pool, pgxgorm.Options{})
	if err != nil {
		panic(err)
	}
	defer func() { _ = pgxgorm.Close(db) }()

	// The table comes from a migration: jobspgx.New(db).Schema() is its SQL.
	// A second driver on another table is a second, independent queue set.
	drv, err := jobspgx.New(db, jobspgx.WithTable("emails_jobs"))
	if err != nil {
		panic(err)
	}
	client, err := jobs.NewClient[*gorm.DB](drv)
	if err != nil {
		panic(err)
	}

	// The job is committed with the business write, or not at all.
	err = db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// tx.Create(&user)
		_, err := client.InsertTx(ctx, tx, SendWelcome{UserID: "u-42"}, nil)
		return err
	})
	if err != nil {
		panic(err)
	}
}
