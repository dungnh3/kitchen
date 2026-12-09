// Package mysql is the MySQL 8 driver of
// [github.com/dungnh3/kitchen/jobs], on a *gorm.DB from
// [github.com/dungnh3/kitchen/mysqlx/gorm.Open].
//
//	drv, err := jobsmysql.New(gdb, jobsmysql.WithTable("emails_jobs"))
//	client, err := jobs.NewClient[*gorm.DB](drv, jobs.WithRegistry(reg))
//
//	err = gdb.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
//	    // business writes ...
//	    _, err := client.InsertTx(ctx, tx, SendWelcome{UserID: id}, nil)
//	    return err
//	})
//
// Every statement is built with gorm's query builder, so it goes through
// gorm's callbacks, logger and transactions. Only the database's own clock
// and JSON functions (UTC_TIMESTAMP, JSON_ARRAY_APPEND, ...) appear as
// gorm.Expr fragments, because the queue compares times with the database's
// clock. The driver always uses the primary when the DB has read replicas,
// and the transaction for InsertTx. The one SQL text the package keeps is the
// DDL of [Driver.Schema]. Jobs are claimed with FOR UPDATE SKIP LOCKED in a READ COMMITTED
// transaction, so MySQL 8.0.1 or later is required. MySQL has no
// notifications: idle workers poll ([jobs.WithPollInterval], default 1s), but
// a client wakes its own fetchers when it inserts. The database must be
// opened with parseTime (mysqlx does) and all times are UTC. Create the table
// with the SQL of [Driver.Schema] in a migration.
package mysql

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/dungnh3/kitchen/jobs"
	"github.com/dungnh3/kitchen/mysqlx"
	mysqlgorm "github.com/dungnh3/kitchen/mysqlx/gorm"
)

// Option configures a Driver.
type Option func(*Driver)

// WithTable sets the table name, optionally qualified by a database
// (default "jobs"). Each part must match [A-Za-z_][A-Za-z0-9_]{0,39}.
// Several drivers on several tables give several independent queues in one
// database.
func WithTable(name string) Option { return func(d *Driver) { d.table = name } }

// Driver is a MySQL job store. It implements [jobs.Driver] for *gorm.DB.
type Driver struct {
	db    *gorm.DB
	table string
	ident string
}

var _ jobs.Driver[*gorm.DB] = (*Driver)(nil)

var identRE = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,39}(\.[A-Za-z_][A-Za-z0-9_]{0,39})?$`)

// New returns a Driver using db, which the caller owns.
func New(db *gorm.DB, opts ...Option) (*Driver, error) {
	if db == nil {
		return nil, errors.New("jobs/mysql: nil db")
	}
	d := &Driver{db: db, table: "jobs"}
	for _, o := range opts {
		o(d)
	}
	if !identRE.MatchString(d.table) {
		return nil, fmt.Errorf("jobs/mysql: invalid table name %q", d.table)
	}
	parts := strings.Split(d.table, ".")
	for i, p := range parts {
		parts[i] = "`" + p + "`" // the name matched identRE: no backtick can be in it
	}
	d.ident = strings.Join(parts, ".")
	return d, nil
}

// Schema returns the DDL of the job table and its indexes. It is idempotent.
// Run it from a migration.
func (d *Driver) Schema() string {
	base := strings.ReplaceAll(d.table, ".", "_")
	return fmt.Sprintf("CREATE TABLE IF NOT EXISTS %[1]s (\n"+
		"    id           BIGINT       NOT NULL AUTO_INCREMENT PRIMARY KEY,\n"+
		"    kind         VARCHAR(255) NOT NULL,\n"+
		"    queue        VARCHAR(64)  NOT NULL DEFAULT 'default',\n"+
		"    args         JSON         NOT NULL,\n"+
		"    metadata     JSON         NOT NULL,\n"+
		"    state        VARCHAR(16)  NOT NULL DEFAULT 'available',\n"+
		"    priority     SMALLINT     NOT NULL DEFAULT 1,\n"+
		"    attempt      INT          NOT NULL DEFAULT 0,\n"+
		"    max_attempts INT          NOT NULL,\n"+
		"    scheduled_at DATETIME(6)  NOT NULL,\n"+
		"    locked_until DATETIME(6)  NULL,\n"+
		"    claim        BIGINT       NOT NULL DEFAULT 0,\n"+
		"    errors       JSON         NOT NULL,\n"+
		"    unique_key   VARCHAR(255) NULL,\n"+
		"    unique_keep  BOOLEAN      NOT NULL DEFAULT FALSE,\n"+
		"    created_at   DATETIME(6)  NOT NULL,\n"+
		"    finalized_at DATETIME(6)  NULL,\n"+
		"    UNIQUE KEY `%[2]s_unique_idx` (unique_key),\n"+
		"    KEY `%[2]s_fetch_idx` (queue, state, priority, scheduled_at, id),\n"+
		"    KEY `%[2]s_finalized_idx` (state, finalized_at)\n"+
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;", d.ident, base)
}

// CreateTable executes Schema.
func (d *Driver) CreateTable(ctx context.Context) error {
	return mysqlx.MapError(d.primary(ctx).Exec(d.Schema()).Error)
}

// primary returns the DB for ctx, routed to the primary: the queue must never
// read from a replica.
func (d *Driver) primary(ctx context.Context) *gorm.DB {
	return mysqlgorm.Primary(d.db).WithContext(ctx)
}

// tbl starts a query on the job table of db (a DB, or the tx of a
// transaction), clear of any condition db may carry.
func (d *Driver) tbl(db *gorm.DB) *gorm.DB {
	return db.Session(&gorm.Session{NewDB: true}).Table(d.table)
}

// inTx runs fn in a READ COMMITTED transaction of its own.
func (d *Driver) inTx(ctx context.Context, fn func(tx *gorm.DB) error) error {
	err := d.primary(ctx).Transaction(fn, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	return mysqlx.MapError(err)
}

// Database clock fragments. The queue compares times with the database's
// UTC clock, so a skewed application clock cannot shift schedules or leases.
var now = gorm.Expr("UTC_TIMESTAMP(6)")

// after is the database time d from now.
func after(d time.Duration) clause.Expr {
	return gorm.Expr("DATE_ADD(UTC_TIMESTAMP(6), INTERVAL ? MICROSECOND)", d.Microseconds())
}

// before is the database time d ago.
func before(d time.Duration) clause.Expr {
	return gorm.Expr("DATE_SUB(UTC_TIMESTAMP(6), INTERVAL ? MICROSECOND)", d.Microseconds())
}

var skipLocked = clause.Locking{Strength: "UPDATE", Options: "SKIP LOCKED"}

// dbExpr is a column value computed by the database.
type dbExpr struct{ clause.Expr }

// GormValue implements [gorm.Valuer].
func (e dbExpr) GormValue(context.Context, *gorm.DB) clause.Expr { return e.Expr }

// GormDataType names the column type for gorm's schema parser.
func (dbExpr) GormDataType() string { return "datetime" }

// Insert implements [jobs.Store].
func (d *Driver) Insert(ctx context.Context, in []jobs.NewJob) (out []jobs.InsertResult, err error) {
	err = d.inTx(ctx, func(tx *gorm.DB) (err error) {
		out, err = d.insert(tx, in)
		return err
	})
	return out, err
}

// InsertTx implements [jobs.Driver]. tx must be in a transaction (the tx of
// gorm's Transaction or Begin), at any isolation level.
func (d *Driver) InsertTx(ctx context.Context, tx *gorm.DB, in []jobs.NewJob) ([]jobs.InsertResult, error) {
	if tx == nil {
		return nil, errors.New("jobs/mysql: nil tx")
	}
	tx = tx.WithContext(ctx)
	if _, ok := tx.Statement.ConnPool.(gorm.TxCommitter); !ok {
		return nil, errors.New("jobs/mysql: tx is not in a transaction")
	}
	out, err := d.insert(tx, in)
	return out, mysqlx.MapError(err)
}

// newRow is the columns Insert writes; the others keep their defaults.
type newRow struct {
	ID          int64 `gorm:"column:id;primaryKey"`
	Kind        string
	Queue       string
	Args        string
	Metadata    string
	Priority    int
	MaxAttempts int
	ScheduledAt dbExpr `gorm:"column:scheduled_at"`
	UniqueKey   *string
	UniqueKeep  bool
	Errors      string
	CreatedAt   dbExpr `gorm:"column:created_at"`
}

var newRowCols = []string{
	"kind", "queue", "args", "metadata", "priority", "max_attempts", "scheduled_at",
	"unique_key", "unique_keep", "errors", "created_at",
}

// insertTries bounds the repeats of an insert whose duplicate was deleted
// between the conflict and the lookup.
const insertTries = 3

func (d *Driver) insert(tx *gorm.DB, in []jobs.NewJob) ([]jobs.InsertResult, error) {
	out := make([]jobs.InsertResult, len(in))
	for i, n := range in {
		var key *string
		if n.UniqueKey != "" {
			key = &n.UniqueKey
		}
		found := false
		for try := 0; try < insertTries && !found; try++ {
			row := newRow{
				Kind: n.Kind, Queue: n.Queue, Args: string(n.Args), Metadata: string(n.Metadata),
				Priority: n.Priority, MaxAttempts: n.MaxAttempts, ScheduledAt: dbExpr{after(n.Delay)},
				UniqueKey: key, UniqueKeep: n.KeepUnique, Errors: "[]", CreatedAt: dbExpr{now},
			}
			res := d.tbl(tx).Select(newRowCols).Clauses(clause.OnConflict{DoNothing: true}).Create(&row)
			if res.Error != nil {
				return nil, mysqlx.MapError(res.Error)
			}
			if res.RowsAffected > 0 {
				out[i].ID, found = row.ID, true
				continue
			}
			if key == nil {
				return nil, errors.New("jobs/mysql: insert changed no row")
			}
			// The unique key is taken: report its job.
			var ids []int64
			if err := d.tbl(tx).Where("unique_key = ?", *key).Limit(1).Pluck("id", &ids).Error; err != nil {
				return nil, mysqlx.MapError(err)
			}
			if len(ids) == 1 {
				out[i].ID, out[i].Duplicate, found = ids[0], true, true
			}
		}
		if !found {
			return nil, fmt.Errorf("jobs/mysql: job %d: unique key %q conflicts with a row this transaction cannot see", i, n.UniqueKey)
		}
	}
	return out, nil
}

// record is a row of the job table.
type record struct {
	ID          int64 `gorm:"column:id;primaryKey"`
	Kind        string
	Queue       string
	Args        string
	Metadata    string
	State       string
	Priority    int
	Attempt     int
	MaxAttempts int
	ScheduledAt time.Time `gorm:"autoCreateTime:false"`
	CreatedAt   time.Time `gorm:"autoCreateTime:false"`
	FinalizedAt *time.Time
	Claim       int64
	UniqueKey   *string
	Errors      string
	// Lag is how long the job waited past its schedule; only Claim selects it.
	Lag int64 `gorm:"column:wait_us;->"`
}

var cols = []string{
	"id", "kind", "queue", "args", "metadata", "state", "priority", "attempt", "max_attempts",
	"scheduled_at", "created_at", "finalized_at", "claim", "unique_key", "errors",
}

// lagColumn is the microseconds a claimed job waited past scheduled_at.
const lagColumn = "TIMESTAMPDIFF(MICROSECOND, scheduled_at, UTC_TIMESTAMP(6)) AS wait_us"

func (r record) row() (jobs.Row, error) {
	row := jobs.Row{
		ID: r.ID, Kind: r.Kind, Queue: r.Queue, RawArgs: []byte(r.Args), Metadata: []byte(r.Metadata),
		Priority: r.Priority, Attempt: r.Attempt, MaxAttempts: r.MaxAttempts,
		ScheduledAt: r.ScheduledAt, CreatedAt: r.CreatedAt, Claim: r.Claim,
	}
	var err error
	if row.State, err = jobs.ParseState(r.State); err != nil {
		return jobs.Row{}, err
	}
	if r.FinalizedAt != nil {
		row.FinalizedAt = *r.FinalizedAt
	}
	if r.UniqueKey != nil {
		row.UniqueKey = *r.UniqueKey
	}
	if r.Errors != "" {
		if err := json.Unmarshal([]byte(r.Errors), &row.Errors); err != nil {
			return jobs.Row{}, fmt.Errorf("decode errors column: %w", err)
		}
	}
	return row, nil
}

// Claim implements [jobs.Store].
func (d *Driver) Claim(ctx context.Context, queue string, kinds []string, limit int, lease time.Duration) ([]jobs.Claimed, error) {
	if limit < 1 || len(kinds) == 0 {
		return nil, nil
	}
	var recs []record
	err := d.inTx(ctx, func(tx *gorm.DB) error {
		recs = nil
		var ids []int64
		err := d.tbl(tx).
			Where("queue = ? AND kind IN ?", queue, kinds).
			Where("(state = 'available' AND scheduled_at <= ?) OR (state = 'running' AND locked_until < ? AND attempt < max_attempts)", now, now).
			Order("priority, scheduled_at, id").Limit(limit).
			Clauses(skipLocked).Pluck("id", &ids).Error
		if err != nil || len(ids) == 0 {
			return err
		}
		err = d.tbl(tx).Where("id IN ?", ids).Updates(map[string]any{
			"state":        "running",
			"attempt":      gorm.Expr("attempt + 1"),
			"claim":        gorm.Expr("claim + 1"),
			"locked_until": after(lease),
		}).Error
		if err != nil {
			return err
		}
		return d.tbl(tx).Select(strings.Join(cols, ", ")+", "+lagColumn).Where("id IN ?", ids).
			Order("priority, scheduled_at, id").Find(&recs).Error
	})
	if err != nil {
		return nil, err
	}
	out := make([]jobs.Claimed, 0, len(recs))
	for _, r := range recs {
		row, err := r.row()
		if err != nil {
			return nil, mysqlx.MapError(err)
		}
		out = append(out, jobs.Claimed{Row: row, Lag: max(time.Duration(r.Lag)*time.Microsecond, 0)})
	}
	return out, nil
}

// Extend implements [jobs.Store].
func (d *Driver) Extend(ctx context.Context, refs []jobs.Ref, lease time.Duration) ([]jobs.Ref, error) {
	if len(refs) == 0 {
		return nil, nil
	}
	pairs := make([][]any, len(refs))
	for i, r := range refs {
		pairs[i] = []any{r.ID, r.Claim}
	}
	var lost []jobs.Ref
	err := d.inTx(ctx, func(tx *gorm.DB) error {
		lost = nil
		err := d.tbl(tx).Where("(id, claim) IN ?", pairs).Where("state = ?", "running").
			Update("locked_until", after(lease)).Error
		if err != nil {
			return err
		}
		var held []record
		err = d.tbl(tx).Select("id", "claim").Where("(id, claim) IN ?", pairs).Where("state = ?", "running").Find(&held).Error
		if err != nil {
			return err
		}
		heldRefs := map[jobs.Ref]bool{}
		for _, r := range held {
			heldRefs[jobs.Ref{ID: r.ID, Claim: r.Claim}] = true
		}
		for _, r := range refs {
			if !heldRefs[r] {
				lost = append(lost, r)
			}
		}
		return nil
	})
	return lost, err
}

// Settle implements [jobs.Store].
func (d *Driver) Settle(ctx context.Context, ref jobs.Ref, s jobs.Settlement) error {
	if err := s.Validate(); err != nil {
		return err
	}
	giveBack := 0
	if s.GiveBackAttempt {
		giveBack = 1
	}
	// No assignment reads a column that another one changes: MySQL evaluates
	// them left to right on the updated row.
	set := map[string]any{
		"state":        string(s.State),
		"attempt":      gorm.Expr("attempt - ?", giveBack),
		"locked_until": nil,
	}
	if s.State == jobs.StateAvailable {
		set["scheduled_at"] = after(s.Delay)
		set["finalized_at"] = nil
	} else {
		set["finalized_at"] = now
		set["unique_key"] = gorm.Expr("IF(unique_keep, unique_key, NULL)")
	}
	if s.Error != nil {
		b, err := json.Marshal(s.Error)
		if err != nil {
			return err
		}
		// Keep the latest 10 errors.
		set["errors"] = gorm.Expr("JSON_ARRAY_APPEND(IF(JSON_LENGTH(errors) >= 10, JSON_REMOVE(errors, '$[0]'), errors), '$', CAST(? AS JSON))", string(b))
	}
	res := d.tbl(d.primary(ctx)).
		Where("id = ? AND claim = ? AND state = ?", ref.ID, ref.Claim, "running").Updates(set)
	if res.Error != nil {
		return mysqlx.MapError(res.Error)
	}
	if res.RowsAffected == 0 {
		return jobs.ErrClaimLost
	}
	return nil
}

// Reap implements [jobs.Store].
func (d *Driver) Reap(ctx context.Context) (int, error) {
	res := d.tbl(d.primary(ctx)).
		Where("state = ? AND locked_until < ? AND attempt >= max_attempts", "running", now).
		Order("id").Limit(1000).
		Updates(map[string]any{
			"errors": gorm.Expr("JSON_ARRAY_APPEND(errors, '$', JSON_OBJECT(" +
				"'at', DATE_FORMAT(UTC_TIMESTAMP(6), '%Y-%m-%dT%H:%i:%s.%fZ'), " +
				"'attempt', attempt, 'error', 'lease expired on the last attempt'))"),
			"unique_key":   gorm.Expr("IF(unique_keep, unique_key, NULL)"),
			"finalized_at": now,
			"locked_until": nil,
			"state":        "discarded",
		})
	return int(res.RowsAffected), mysqlx.MapError(res.Error)
}

// Cleanup implements [jobs.Store].
func (d *Driver) Cleanup(ctx context.Context, p jobs.CleanupParams) (int, error) {
	var n int64
	err := d.inTx(ctx, func(tx *gorm.DB) error {
		var ids []int64
		err := d.tbl(tx).
			Where("(state = ? AND finalized_at <= ?) OR (state IN ? AND finalized_at <= ?)",
				"completed", before(p.Completed), []string{"cancelled", "discarded"}, before(p.Discarded)).
			Order("id").Limit(p.Limit).Clauses(skipLocked).Pluck("id", &ids).Error
		if err != nil || len(ids) == 0 {
			return err
		}
		res := d.tbl(tx).Where("id IN ?", ids).Delete(&record{})
		n = res.RowsAffected
		return res.Error
	})
	return int(n), err
}

// Get implements [jobs.Store].
func (d *Driver) Get(ctx context.Context, id int64) (*jobs.Row, error) {
	var rec record
	err := d.tbl(d.primary(ctx)).Select(cols).Where("id = ?", id).Take(&rec).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, jobs.ErrNotFound
	}
	if err != nil {
		return nil, mysqlx.MapError(err)
	}
	row, err := rec.row()
	if err != nil {
		return nil, mysqlx.MapError(err)
	}
	return &row, nil
}
