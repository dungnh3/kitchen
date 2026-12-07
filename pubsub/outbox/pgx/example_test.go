package pgx_test

import (
	"context"

	"gorm.io/gorm"

	"github.com/dungnh3/kitchen/log"
	"github.com/dungnh3/kitchen/pgx"
	pgxgorm "github.com/dungnh3/kitchen/pgx/gorm"
	"github.com/dungnh3/kitchen/pubsub"
	"github.com/dungnh3/kitchen/pubsub/memory"
	"github.com/dungnh3/kitchen/pubsub/outbox"
	outboxpgx "github.com/dungnh3/kitchen/pubsub/outbox/pgx"
)

func Example() {
	ctx := context.Background()
	logger := log.Default() // main calls log.Setup once
	// pgx.Open: TLS, pool sizing, tracing (otelpgx) and metrics, ping on open.
	pool, err := pgx.Open(ctx, pgx.Config{URL: "postgres://localhost/app"})
	if err != nil {
		logger.ErrorContext(ctx, "startup failed", log.Err(err))
		return
	}
	defer pool.Close()
	db, err := pgxgorm.Open(pool, pgxgorm.Options{})
	if err != nil {
		logger.ErrorContext(ctx, "startup failed", log.Err(err))
		return
	}
	store, _ := outboxpgx.New(db)

	// Business write and message in one transaction.
	err = db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec("UPDATE accounts SET balance = balance - 10 WHERE id = 1").Error; err != nil {
			return err
		}
		return store.Enqueue(ctx, tx, "payments", &pubsub.Message{Key: "account-1", Data: []byte(`{"debit":10}`)})
	})
	if err != nil {
		logger.ErrorContext(ctx, "transfer failed", log.Err(err))
		return
	}

	var publisher pubsub.Publisher = memory.New() // e.g. gcp.NewPublisher(client)
	relay, _ := outbox.NewRelay(store, publisher) // polls every second by default
	_ = relay.Run(ctx)
}
