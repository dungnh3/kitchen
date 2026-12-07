package mysql_test

import (
	"context"

	"gorm.io/gorm"

	"github.com/dungnh3/kitchen/jobs"
	jobsmysql "github.com/dungnh3/kitchen/jobs/mysql"
	"github.com/dungnh3/kitchen/mysqlx"
	mysqlgorm "github.com/dungnh3/kitchen/mysqlx/gorm"
)

type SendWelcome struct {
	UserID string `json:"user_id"`
}

func (SendWelcome) Kind() string { return "send_welcome" }

func Example() {
	ctx := context.Background()
	db, err := mysqlx.Open(ctx, mysqlx.Config{Addr: "db.internal:3306", User: "app", Password: "secret", Database: "app"})
	if err != nil {
		panic(err)
	}
	defer func() { _ = db.Close() }()
	gdb, err := mysqlgorm.Open(db, mysqlgorm.Options{})
	if err != nil {
		panic(err)
	}

	// The table comes from a migration: jobsmysql.New(gdb).Schema() is its SQL.
	drv, err := jobsmysql.New(gdb, jobsmysql.WithTable("emails_jobs"))
	if err != nil {
		panic(err)
	}
	client, err := jobs.NewClient[*gorm.DB](drv)
	if err != nil {
		panic(err)
	}

	// The job is committed with the business write, or not at all.
	err = gdb.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// tx.Create(&user)
		_, err := client.InsertTx(ctx, tx, SendWelcome{UserID: "u-42"}, nil)
		return err
	})
	if err != nil {
		panic(err)
	}
}
