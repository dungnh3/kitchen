// Package pgx is the PostgreSQL driver of [github.com/dungnh3/kitchen/jobs],
// on a *gorm.DB from [github.com/dungnh3/kitchen/pgx/gorm.Open].
//
//	drv, err := jobspgx.New(db, jobspgx.WithTable("emails_jobs"))
//	client, err := jobs.NewClient[*gorm.DB](drv, jobs.WithRegistry(reg))
//
//	err = db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
//	    // business writes ...
//	    _, err := client.InsertTx(ctx, tx, SendWelcome{UserID: id}, nil)
//	    return err
//	})
//
// Every statement is built with gorm's query builder, so it goes through
// gorm's callbacks, logger and transactions. Only the database's own clock
// and JSON functions (now(), jsonb_build_array, ...) appear as gorm.Expr
// fragments, because the queue compares times with the database's now(). The
// driver always uses the primary when the DB has read replicas, and the
// transaction for InsertTx. Jobs are claimed with FOR UPDATE SKIP LOCKED; idle
// workers poll ([jobs.WithPollInterval], default 1s) and a client wakes its
// own fetchers when it inserts. Create the table with the SQL of
// [Driver.Schema] in a migration; that DDL is the one piece of SQL text the
// package keeps.
package pgx

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	jpgx "github.com/jackc/pgx/v5"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/dungnh3/kitchen/jobs"
	"github.com/dungnh3/kitchen/pgx"
	pgxgorm "github.com/dungnh3/kitchen/pgx/gorm"
)

// Option configures a Driver.
type Option func(*Driver)

// WithTable sets the table name, optionally schema-qualified (default
// "jobs"). Each part must match [A-Za-z_][A-Za-z0-9_]{0,39}. Several
// drivers on several tables give several independent queues in one
// database.
func WithTable(name string) Option { return func(d *Driver) { d.table = name } }

// Driver is a PostgreSQL job store. It implements [jobs.Driver] for
// *gorm.DB.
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
		return nil, errors.New("jobs/pgx: nil db")
	}
	d := &Driver{db: db, table: "jobs"}
	for _, o := range opts {
		o(d)
	}
	if !identRE.MatchString(d.table) {
		return nil, fmt.Errorf("jobs/pgx: invalid table name %q", d.table)
	}
	d.ident = jpgx.Identifier(strings.Split(d.table, ".")).Sanitize()
	return d, nil
}

// primary returns the DB for ctx, routed to the primary: the queue must never
// read from a replica.
func (d *Driver) primary(ctx context.Context) *gorm.DB {
	return pgxgorm.Primary(d.db).WithContext(ctx)
}

// tbl starts a query on the job table of db (a DB, or the tx of a
// transaction), clear of any condition db may carry.
func (d *Driver) tbl(db *gorm.DB) *gorm.DB {
	return db.Session(&gorm.Session{NewDB: true}).Table(d.table)
}

// checkTx refuses a nil DB and one that is not in a transaction, where
// InsertTx would silently commit on its own.
func checkTx(ctx context.Context, tx *gorm.DB) error {
	if tx == nil {
		return errors.New("jobs/pgx: nil tx")
	}
	if _, ok := tx.WithContext(ctx).Statement.ConnPool.(gorm.TxCommitter); !ok {
		return errors.New("jobs/pgx: tx is not in a transaction")
	}
	return nil
}

// Database clock fragments. The queue compares times with the database's
// now(), so a skewed application clock cannot shift schedules or leases.
var now = gorm.Expr("now()")

// after is the database time d from now.
func after(d time.Duration) clause.Expr {
	return gorm.Expr("now() + ?::bigint * interval '1 microsecond'", d.Microseconds())
}

// before is the database time d ago.
func before(d time.Duration) clause.Expr {
	return gorm.Expr("now() - ?::bigint * interval '1 microsecond'", d.Microseconds())
}

var skipLocked = clause.Locking{Strength: "UPDATE", Options: "SKIP LOCKED"}

// Schema returns the DDL of the job table and its indexes. It is idempotent.
// Run it from a migration.
func (d *Driver) Schema() string {
	base := strings.ReplaceAll(d.table, ".", "_")
	idx := func(suffix string) string { return jpgx.Identifier{base + suffix}.Sanitize() }
	return fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %[1]s (
    id           bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kind         varchar(255) NOT NULL,
    queue        varchar(64) NOT NULL DEFAULT 'default',
    args         jsonb       NOT NULL DEFAULT '{}',
    metadata     jsonb       NOT NULL DEFAULT '{}',
    state        varchar(16) NOT NULL DEFAULT 'available',
    priority     smallint    NOT NULL DEFAULT 1,
    attempt      integer     NOT NULL DEFAULT 0,
    max_attempts integer     NOT NULL,
    scheduled_at timestamptz NOT NULL DEFAULT now(),
    locked_until timestamptz,
    claim        bigint      NOT NULL DEFAULT 0,
    errors       jsonb       NOT NULL DEFAULT '[]',
    unique_key   varchar(255),
    unique_keep  boolean     NOT NULL DEFAULT false,
    created_at   timestamptz NOT NULL DEFAULT now(),
    finalized_at timestamptz
);
CREATE UNIQUE INDEX IF NOT EXISTS %[2]s ON %[1]s (unique_key);
CREATE INDEX IF NOT EXISTS %[3]s ON %[1]s (queue, priority, scheduled_at, id) WHERE state IN ('available', 'running');
CREATE INDEX IF NOT EXISTS %[4]s ON %[1]s (finalized_at) WHERE finalized_at IS NOT NULL;`,
		d.ident, idx("_unique_idx"), idx("_fetch_idx"), idx("_finalized_idx"))
}

// CreateTable executes Schema.
func (d *Driver) CreateTable(ctx context.Context) error {
	return pgx.MapError(d.primary(ctx).Exec(d.Schema()).Error)
}

// Insert implements [jobs.Store].
func (d *Driver) Insert(ctx context.Context, in []jobs.NewJob) (out []jobs.InsertResult, err error) {
	err = d.primary(ctx).Transaction(func(tx *gorm.DB) error {
		out, err = d.InsertTx(ctx, tx, in)
		return err
	})
	return out, pgx.MapError(err)
}

// dbExpr is a column value computed by the database.
type dbExpr struct{ clause.Expr }

// GormValue implements [gorm.Valuer].
func (e dbExpr) GormValue(context.Context, *gorm.DB) clause.Expr { return e.Expr }

// GormDataType names the column type for gorm's schema parser.
func (dbExpr) GormDataType() string { return "timestamptz" }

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
}

var newRowCols = []string{"kind", "queue", "args", "metadata", "priority", "max_attempts", "scheduled_at", "unique_key", "unique_keep"}

// insertTries bounds the repeats of an insert whose duplicate was deleted
// between the conflict and the lookup.
const insertTries = 3

// InsertTx implements [jobs.Driver]. tx must be in a transaction (the tx of
// gorm's Transaction or Begin).
func (d *Driver) InsertTx(ctx context.Context, tx *gorm.DB, in []jobs.NewJob) ([]jobs.InsertResult, error) {
	if err := checkTx(ctx, tx); err != nil {
		return nil, err
	}
	tx = tx.WithContext(ctx)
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
				UniqueKey: key, UniqueKeep: n.KeepUnique,
			}
			res := d.tbl(tx).Select(newRowCols).Clauses(
				clause.OnConflict{Columns: []clause.Column{{Name: "unique_key"}}, DoNothing: true},
				clause.Returning{Columns: []clause.Column{{Name: "id"}}},
			).Create(&row)
			if res.Error != nil {
				return nil, pgx.MapError(res.Error)
			}
			if res.RowsAffected > 0 {
				out[i].ID, found = row.ID, true
				continue
			}
			if key == nil {
				return nil, errors.New("jobs/pgx: insert changed no row")
			}
			// The unique key is taken: report its job.
			var ids []int64
			if err := d.tbl(tx).Where("unique_key = ?", *key).Limit(1).Pluck("id", &ids).Error; err != nil {
				return nil, pgx.MapError(err)
			}
			if len(ids) == 1 {
				out[i].ID, out[i].Duplicate, found = ids[0], true, true
			}
		}
		if !found {
			return nil, fmt.Errorf("jobs/pgx: job %d: unique key %q conflicts with a row this transaction cannot see", i, n.UniqueKey)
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
	Lag int64 `gorm:"->"`
}

var cols = []string{
	"id", "kind", "queue", "args", "metadata", "state", "priority", "attempt", "max_attempts",
	"scheduled_at", "created_at", "finalized_at", "claim", "unique_key", "errors",
}

func columns(names []string, extra ...clause.Column) []clause.Column {
	out := make([]clause.Column, 0, len(names)+len(extra))
	for _, n := range names {
		out = append(out, clause.Column{Name: n})
	}
	return append(out, extra...)
}

// lagColumn is the microseconds a claimed job waited past scheduled_at.
var lagColumn = clause.Column{Name: "(extract(epoch FROM (now() - scheduled_at)) * 1000000)::bigint AS lag", Raw: true}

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
	err := d.primary(ctx).Transaction(func(tx *gorm.DB) error {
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
		return d.tbl(tx).Model(&recs).
			Clauses(clause.Returning{Columns: columns(cols, lagColumn)}).
			Where("id IN ?", ids).
			Updates(map[string]any{
				"state":        "running",
				"attempt":      gorm.Expr("attempt + 1"),
				"claim":        gorm.Expr("claim + 1"),
				"locked_until": after(lease),
			}).Error
	})
	if err != nil {
		return nil, pgx.MapError(err)
	}
	out := make([]jobs.Claimed, 0, len(recs))
	for _, r := range recs {
		row, err := r.row()
		if err != nil {
			return nil, pgx.MapError(err)
		}
		out = append(out, jobs.Claimed{Row: row, Lag: max(time.Duration(r.Lag)*time.Microsecond, 0)})
	}
	slices.SortFunc(out, func(a, b jobs.Claimed) int {
		return cmp.Or(cmp.Compare(a.Priority, b.Priority), a.ScheduledAt.Compare(b.ScheduledAt), cmp.Compare(a.ID, b.ID))
	})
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
	var recs []record
	err := d.tbl(d.primary(ctx)).Model(&recs).
		Clauses(clause.Returning{Columns: columns([]string{"id", "claim"})}).
		Where("(id, claim) IN ?", pairs).Where("state = ?", "running").
		Update("locked_until", after(lease)).Error
	if err != nil {
		return nil, pgx.MapError(err)
	}
	extended := map[jobs.Ref]bool{}
	for _, r := range recs {
		extended[jobs.Ref{ID: r.ID, Claim: r.Claim}] = true
	}
	var lost []jobs.Ref
	for _, r := range refs {
		if !extended[r] {
			lost = append(lost, r)
		}
	}
	return lost, nil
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
	set := map[string]any{
		"state":        string(s.State),
		"attempt":      gorm.Expr("attempt - ?::int", giveBack),
		"locked_until": nil,
	}
	if s.State == jobs.StateAvailable {
		set["scheduled_at"] = after(s.Delay)
		set["finalized_at"] = nil
	} else {
		set["finalized_at"] = now
		set["unique_key"] = gorm.Expr("CASE WHEN unique_keep THEN unique_key ELSE NULL END")
	}
	if s.Error != nil {
		b, err := json.Marshal(s.Error)
		if err != nil {
			return err
		}
		// Keep the latest 10 errors.
		set["errors"] = gorm.Expr("CASE WHEN jsonb_array_length(errors) >= 10 THEN (errors - 0) || jsonb_build_array(?::jsonb) "+
			"ELSE errors || jsonb_build_array(?::jsonb) END", string(b), string(b))
	}
	res := d.tbl(d.primary(ctx)).
		Where("id = ? AND claim = ? AND state = ?", ref.ID, ref.Claim, "running").Updates(set)
	if res.Error != nil {
		return pgx.MapError(res.Error)
	}
	if res.RowsAffected == 0 {
		return jobs.ErrClaimLost
	}
	return nil
}

// Reap implements [jobs.Store].
func (d *Driver) Reap(ctx context.Context) (int, error) {
	db := d.primary(ctx)
	due := d.tbl(db).Select("id").
		Where("state = ? AND locked_until < ? AND attempt >= max_attempts", "running", now).
		Limit(1000).Clauses(skipLocked)
	res := d.tbl(db).Where("id IN (?)", due).Updates(map[string]any{
		"state":        "discarded",
		"finalized_at": now,
		"locked_until": nil,
		"unique_key":   gorm.Expr("CASE WHEN unique_keep THEN unique_key ELSE NULL END"),
		"errors": gorm.Expr("errors || jsonb_build_array(jsonb_build_object(" +
			"'at', to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"'), " +
			"'attempt', attempt, 'error', 'lease expired on the last attempt'))"),
	})
	return int(res.RowsAffected), pgx.MapError(res.Error)
}

// Cleanup implements [jobs.Store].
func (d *Driver) Cleanup(ctx context.Context, p jobs.CleanupParams) (int, error) {
	db := d.primary(ctx)
	old := d.tbl(db).Select("id").
		Where("(state = ? AND finalized_at <= ?) OR (state IN ? AND finalized_at <= ?)",
			"completed", before(p.Completed), []string{"cancelled", "discarded"}, before(p.Discarded)).
		Order("id").Limit(p.Limit).Clauses(skipLocked)
	res := d.tbl(db).Where("id IN (?)", old).Delete(&record{})
	return int(res.RowsAffected), pgx.MapError(res.Error)
}

// Get implements [jobs.Store].
func (d *Driver) Get(ctx context.Context, id int64) (*jobs.Row, error) {
	var rec record
	err := d.tbl(d.primary(ctx)).Select(cols).Where("id = ?", id).Take(&rec).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, jobs.ErrNotFound
	}
	if err != nil {
		return nil, pgx.MapError(err)
	}
	row, err := rec.row()
	if err != nil {
		return nil, pgx.MapError(err)
	}
	return &row, nil
}
