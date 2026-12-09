// Package pgx implements an [outbox.Store] on PostgreSQL through gorm
// (open the *gorm.DB with [github.com/dungnh3/kitchen/pgx/gorm.Open]).
//
// Write messages in the same transaction as the business data:
//
//	err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
//	    if err := tx.Create(&order).Error; err != nil {
//	        return err
//	    }
//	    return store.Enqueue(ctx, tx, "orders", msg)
//	})
//
// and run an [outbox.Relay], which polls the table (see
// [outbox.WithPollInterval]). Every statement goes through gorm (callbacks,
// logger, transactions) and, with read replicas, runs on the primary. The
// store uses gorm's query builder for all of its statements but two, which the
// builder cannot express and which run through gorm's Raw and Exec: the
// claim (a recursive CTE, see [Store.Claim]) and the advisory key locks. The
// DDL of [Store.Schema] is the third piece of SQL text.
// Rows are claimed with FOR UPDATE SKIP LOCKED; for a non-empty ordering key
// a relay claims a run of rows only by locking the key's oldest row, so
// per-key order holds with any number of relays. Each claim gets a new
// claim_token, and Sent, Failed, Release and Dead change a row only while
// its claim_token is the one the caller claimed, so a relay whose lease
// lapsed cannot settle a row another relay has claimed since. Enqueue
// serialises writers of the same key with an advisory lock (see
// [Store.KeyLockID]), so per-key order is commit order. Sent rows are
// deleted; dead rows (see [outbox.Store]) are kept with dead_at set.
package pgx

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"maps"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	jpgx "github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/dungnh3/kitchen/errs"
	"github.com/dungnh3/kitchen/pgx"
	pgxgorm "github.com/dungnh3/kitchen/pgx/gorm"
	"github.com/dungnh3/kitchen/pubsub"
	"github.com/dungnh3/kitchen/pubsub/outbox"
)

// Option configures a Store.
type Option func(*Store)

// WithTable sets the table name, optionally schema-qualified (default
// "kitchen_outbox"). It must match [A-Za-z_][A-Za-z0-9_]* per part.
func WithTable(name string) Option { return func(s *Store) { s.table = name } }

// WithPropagator sets the propagator used to store the trace context of the
// enqueuing transaction in the message attributes (default: the global one).
func WithPropagator(p propagation.TextMapPropagator) Option { return func(s *Store) { s.prop = p } }

// Store is a Postgres outbox store.
type Store struct {
	db    *gorm.DB
	table string
	ident string // sanitized table identifier
	prop  propagation.TextMapPropagator

	mu     sync.Mutex
	cursor string // ordering key after which the next claim's key scan starts
}

var _ outbox.Store = (*Store)(nil)

var identRE = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,62}(\.[A-Za-z_][A-Za-z0-9_]{0,62})?$`)

// New returns a Store using db, which the caller owns. Open it with
// [github.com/dungnh3/kitchen/pgx/gorm.Open] on a pool from
// [github.com/dungnh3/kitchen/pgx.Open] (TLS, tracing, metrics, sane pool
// limits).
func New(db *gorm.DB, opts ...Option) (*Store, error) {
	if db == nil {
		return nil, errors.New("outbox/pgx: nil db")
	}
	s := &Store{db: db, table: "kitchen_outbox"}
	for _, o := range opts {
		o(s)
	}
	if !identRE.MatchString(s.table) {
		return nil, fmt.Errorf("outbox/pgx: invalid table name %q", s.table)
	}
	s.ident = jpgx.Identifier(strings.Split(s.table, ".")).Sanitize()
	if s.prop == nil {
		s.prop = otel.GetTextMapPropagator()
	}
	return s, nil
}

// primary returns the DB for ctx, routed to the primary: the outbox must
// never read from a replica.
func (s *Store) primary(ctx context.Context) *gorm.DB {
	return pgxgorm.Primary(s.db).WithContext(ctx)
}

// tbl starts a query on the outbox table of db (a DB, or the tx of a
// transaction), clear of any condition db may carry.
func (s *Store) tbl(db *gorm.DB) *gorm.DB {
	return db.Session(&gorm.Session{NewDB: true}).Table(s.table)
}

// row is a row of the outbox table, as far as the store reads or writes it.
type row struct {
	ID          int64 `gorm:"column:id;primaryKey"`
	Topic       string
	OrderingKey string
	Payload     []byte
	Attributes  string
	Attempts    int
	ClaimToken  int64
	// ByKey is whether the claim found the row through the key scan; only
	// Claim selects it.
	ByKey bool `gorm:"->"`
}

// after is the database time d from now. Claims compare available_at with the
// database's now(), so a skewed application clock cannot shift retries.
func after(d time.Duration) clause.Expr {
	return gorm.Expr("now() + ?::bigint * interval '1 microsecond'", d.Microseconds())
}

var now = gorm.Expr("now()")

// Schema returns the DDL for the outbox table and its indexes. It is
// idempotent: on an existing table it adds the claim_token column and any
// missing index.
//
// The store reads and writes claim_token, so the column must exist before
// the store runs against the table. Schema builds indexes with a lock that
// blocks writes; on a large existing table, add the column and the unkeyed
// index without blocking writes:
//
//	ALTER TABLE <table> ADD COLUMN IF NOT EXISTS claim_token bigint NOT NULL DEFAULT 0;
//	CREATE INDEX CONCURRENTLY IF NOT EXISTS <table>_free_idx ON <table> (id) WHERE ordering_key = '' AND dead_at IS NULL;
//	DROP INDEX CONCURRENTLY IF EXISTS <table>_due_idx;
//
// Adding a column with a constant default does not rewrite the table
// (Postgres 11+). claim_token fences settle calls to the claim (see
// [outbox.Ref]); only claims that incremented it are fenced.
// <table>_free_idx serves unkeyed rows. The store does not use
// <table>_due_idx; the DROP statement removes it where it exists.
func (s *Store) Schema() string {
	t := s.ident
	base := strings.ReplaceAll(s.table, ".", "_")
	return fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %[1]s (
    id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    topic         text        NOT NULL,
    ordering_key  text        NOT NULL DEFAULT '',
    payload       bytea       NOT NULL,
    attributes    jsonb       NOT NULL DEFAULT '{}',
    attempts      integer     NOT NULL DEFAULT 0,
    available_at  timestamptz NOT NULL DEFAULT now(),
    claimed_until timestamptz,
    last_error    text,
    dead_at       timestamptz,
    created_at    timestamptz NOT NULL DEFAULT now(),
    claim_token   bigint      NOT NULL DEFAULT 0
);
ALTER TABLE %[1]s ADD COLUMN IF NOT EXISTS claim_token bigint NOT NULL DEFAULT 0;
CREATE INDEX IF NOT EXISTS %[2]s ON %[1]s (ordering_key, id) WHERE ordering_key <> '' AND dead_at IS NULL;
CREATE INDEX IF NOT EXISTS %[3]s ON %[1]s (id) WHERE ordering_key = '' AND dead_at IS NULL;`,
		t, jpgx.Identifier{base + "_key_idx"}.Sanitize(), jpgx.Identifier{base + "_free_idx"}.Sanitize())
}

// CreateTable executes Schema. Prefer running Schema through your migration
// tool in production.
func (s *Store) CreateTable(ctx context.Context) error {
	return pgx.MapError(s.primary(ctx).Exec(s.Schema()).Error)
}

// Enqueue inserts msgs for topic within tx, a *gorm.DB inside a transaction
// (the tx argument of gorm's Transaction); it refuses a DB that is not in
// one. The trace context of ctx is stored in the attributes (unless a
// message already carries one). msgs are not modified.
//
// Before inserting, Enqueue takes a transaction-level advisory lock for each
// distinct non-empty ordering key of msgs (see [KeyLockID]), in ascending
// lock-ID order. Writers of the same key are thereby serialised until
// commit, so for every key the row IDs follow the commit order and a relay
// never sees a later record of a key before an earlier one commits. The
// cost: a transaction that enqueues for a key waits for any other open
// transaction that enqueued for that key. To avoid deadlocks, enqueue all
// keyed messages of a transaction in one call, or across calls take keys in
// a consistent order (Postgres aborts one side of a deadlock with SQLSTATE
// 40P01).
func (s *Store) Enqueue(ctx context.Context, tx *gorm.DB, topic string, msgs ...*pubsub.Message) error {
	if tx == nil || topic == "" {
		return errors.New("outbox/pgx: nil tx or empty topic")
	}
	tx = tx.WithContext(ctx)
	if _, ok := tx.Statement.ConnPool.(gorm.TxCommitter); !ok {
		return errors.New("outbox/pgx: tx is not in a transaction")
	}
	if len(msgs) == 0 {
		return nil
	}
	rows := make([]row, len(msgs))
	var locks []int64
	for i, m := range msgs {
		if m == nil {
			return errs.Wrap(fmt.Errorf("outbox/pgx: message %d is nil", i), errs.ErrInvalidArgument)
		}
		a := maps.Clone(m.Attributes)
		if a == nil {
			a = map[string]string{}
		}
		if !slices.ContainsFunc(s.prop.Fields(), func(f string) bool { _, ok := a[f]; return ok }) {
			s.prop.Inject(ctx, propagation.MapCarrier(a))
		}
		b, err := json.Marshal(a)
		if err != nil {
			return err
		}
		rows[i] = row{Topic: topic, OrderingKey: m.Key, Payload: m.Data, Attributes: string(b)}
		if rows[i].Payload == nil {
			rows[i].Payload = []byte{}
		}
		if m.Key != "" {
			locks = append(locks, s.KeyLockID(m.Key))
		}
	}
	slices.Sort(locks)
	for _, l := range slices.Compact(locks) { // ascending order: no deadlock between enqueuers
		// gorm's builder has no advisory lock.
		if err := tx.Exec("SELECT pg_advisory_xact_lock(?)", l).Error; err != nil {
			return pgx.MapError(fmt.Errorf("outbox/pgx: lock keys: %w", err))
		}
	}
	// One INSERT: the identity values follow the order of the rows.
	err := s.tbl(tx).Select("topic", "ordering_key", "payload", "attributes").Create(&rows).Error
	if err != nil {
		return pgx.MapError(fmt.Errorf("outbox/pgx: enqueue: %w", err))
	}
	return nil
}

// keyLockNamespace prefixes the input of every key lock ID, so the IDs of
// different users of the 64-bit advisory lock space cannot be equal unless
// their inputs share this prefix.
const keyLockNamespace = "kitchen/pubsub/outbox\x00"

// KeyLockID returns the 64-bit Postgres advisory lock ID that Enqueue takes
// (with pg_advisory_xact_lock) for ordering key: the FNV-1a 64-bit hash of
// "kitchen/pubsub/outbox\x00" + table + "\x00" + key, as a signed bigint.
// The namespace prefix keeps these IDs apart from other advisory lock users
// of the database; the table name keeps outbox tables apart. A collision
// only serialises two unrelated keys, it never breaks order. Take the same
// lock to serialise other writers with Enqueue.
func (s *Store) KeyLockID(key string) int64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(keyLockNamespace))
	_, _ = h.Write([]byte(s.table))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(key))
	return int64(h.Sum64()) //nolint:gosec // reinterpreting the hash bits as a bigint is intended
}

// claimQuery returns the claim statement, with the named arguments @limit,
// @lease (milliseconds), @cursor (the key cursor) and @window (the age
// window). It returns the claimed rows plus whether each was found by the key
// scan. gorm's builder cannot express a recursive CTE with lateral joins and
// FOR UPDATE SKIP LOCKED, so this statement runs through gorm's Raw.
//
// Heads (the oldest live row of a key, due and unleased) come from two
// sources, so the cost does not grow with the rows queued behind a key:
//
//   - by_age: the oldest @window due keyed rows in id order, kept if no older live
//     row of the key exists (an index probe of _key_idx). This keeps the
//     claim oldest-first.
//   - by_key: a loose index scan of _key_idx over the distinct keys after
//     the cursor, one probe per key, until @limit due heads are found. Keys
//     behind a long or blocked key (whose queued rows fill the age window)
//     are still served; the cursor rotates the scan over the key space.
//
// heads locks the chosen heads (FOR UPDATE SKIP LOCKED: a key whose head
// another relay is claiming is skipped). runs adds, for each locked head, the
// next rows of its key in id order while they are due, unleased and of the
// head's topic (bool_and stops the run at the first row that is not). Rows
// after the head are only claimed by the relay holding the head's lock, so
// runs can neither overlap nor overtake each other. free takes due unkeyed
// rows through _free_idx. The union is cut to @limit rows in id order, which
// keeps every run a prefix of itself.
func (s *Store) claimQuery() string {
	return fmt.Sprintf(`WITH RECURSIVE keys(k) AS (
    (SELECT n.ordering_key FROM %[1]s n
     WHERE n.ordering_key > @cursor AND n.ordering_key <> '' AND n.dead_at IS NULL
     ORDER BY n.ordering_key LIMIT 1)
    UNION ALL
    SELECT (SELECT n.ordering_key FROM %[1]s n
            WHERE n.ordering_key > keys.k AND n.ordering_key <> '' AND n.dead_at IS NULL
            ORDER BY n.ordering_key LIMIT 1)
    FROM keys WHERE keys.k IS NOT NULL
), by_key AS (
    SELECT h.id FROM keys CROSS JOIN LATERAL (
        SELECT n.id, n.available_at, n.claimed_until FROM %[1]s n
        WHERE n.ordering_key = keys.k AND n.ordering_key <> '' AND n.dead_at IS NULL
        ORDER BY n.id LIMIT 1
    ) h
    WHERE keys.k IS NOT NULL AND h.available_at <= now()
      AND (h.claimed_until IS NULL OR h.claimed_until < now())
    LIMIT @limit
), by_age AS (
    SELECT w.id FROM (
        SELECT o.id, o.ordering_key FROM %[1]s o
        WHERE o.ordering_key <> '' AND o.dead_at IS NULL
          AND o.available_at <= now()
          AND (o.claimed_until IS NULL OR o.claimed_until < now())
        ORDER BY o.id
        LIMIT @window
    ) w
    WHERE NOT EXISTS (SELECT 1 FROM %[1]s h
        WHERE h.ordering_key = w.ordering_key AND h.ordering_key <> ''
          AND h.dead_at IS NULL AND h.id < w.id)
), heads AS (
    SELECT o.id, o.ordering_key, o.topic, c.by_key FROM %[1]s o
    JOIN (SELECT u.id, bool_or(u.by_key) AS by_key FROM (
              SELECT id, false AS by_key FROM by_age UNION ALL SELECT id, true FROM by_key
          ) u GROUP BY u.id) c ON c.id = o.id
    WHERE o.dead_at IS NULL AND o.available_at <= now()
      AND (o.claimed_until IS NULL OR o.claimed_until < now())
    ORDER BY o.id
    LIMIT @limit
    FOR UPDATE OF o SKIP LOCKED
), runs AS (
    SELECT r.id FROM heads hd CROSS JOIN LATERAL (
        SELECT f.id, bool_and(f.ok) OVER (ORDER BY f.id) AS contiguous FROM (
            SELECT n.id, (n.topic = hd.topic AND n.available_at <= now()
                    AND (n.claimed_until IS NULL OR n.claimed_until < now())) AS ok
            FROM %[1]s n
            WHERE n.ordering_key = hd.ordering_key AND n.ordering_key <> ''
              AND n.dead_at IS NULL AND n.id > hd.id
            ORDER BY n.id
            LIMIT @limit - 1
        ) f
    ) r
    WHERE r.contiguous
), free AS (
    SELECT o.id FROM %[1]s o
    WHERE o.ordering_key = '' AND o.dead_at IS NULL
      AND o.available_at <= now()
      AND (o.claimed_until IS NULL OR o.claimed_until < now())
    ORDER BY o.id
    LIMIT @limit
    FOR UPDATE SKIP LOCKED
), cand AS (
    SELECT id, by_key FROM heads
    UNION ALL SELECT id, false FROM runs
    UNION ALL SELECT id, false FROM free
    ORDER BY id
    LIMIT @limit
)
UPDATE %[1]s t SET claimed_until = now() + (CAST(@lease AS bigint) * interval '1 millisecond'),
    attempts = t.attempts + 1, claim_token = t.claim_token + 1
FROM cand WHERE t.id = cand.id
RETURNING t.id, t.topic, t.ordering_key, t.payload, t.attributes, t.attempts, t.claim_token, cand.by_key`, s.ident)
}

// ageWindowFactor sizes the by_age window of a claim: limit times this.
const ageWindowFactor = 4

// Claim implements [outbox.Store].
func (s *Store) Claim(ctx context.Context, limit int, lease time.Duration) ([]outbox.Record, error) {
	s.mu.Lock()
	cursor := s.cursor
	s.mu.Unlock()
	recs, next, err := s.claim(ctx, limit, lease, cursor)
	if err != nil {
		return nil, pgx.MapError(fmt.Errorf("outbox/pgx: claim: %w", err))
	}
	// Continue the key scan after the last key it supplied; when it supplied
	// none, start over from the first key.
	s.mu.Lock()
	s.cursor = next
	s.mu.Unlock()
	slices.SortFunc(recs, func(a, b outbox.Record) int { return cmp.Compare(a.ID, b.ID) })
	return recs, nil
}

// claim runs the claim statement and returns the records plus the next key
// cursor.
func (s *Store) claim(ctx context.Context, limit int, lease time.Duration, cursor string) ([]outbox.Record, string, error) {
	var rows []row
	err := s.primary(ctx).Raw(s.claimQuery(),
		sql.Named("limit", limit), sql.Named("lease", lease.Milliseconds()),
		sql.Named("cursor", cursor), sql.Named("window", limit*ageWindowFactor)).Scan(&rows).Error
	if err != nil {
		return nil, "", err
	}
	next := ""
	var recs []outbox.Record
	for _, x := range rows {
		var attrs map[string]string
		if err := json.Unmarshal([]byte(x.Attributes), &attrs); err != nil {
			return nil, "", fmt.Errorf("attributes of row %d: %w", x.ID, err)
		}
		if x.ByKey && x.OrderingKey > next {
			next = x.OrderingKey
		}
		payload := x.Payload
		if payload == nil {
			payload = []byte{}
		}
		recs = append(recs, outbox.Record{
			ID: x.ID, Topic: x.Topic, Attempts: x.Attempts, Claim: x.ClaimToken,
			Message: &pubsub.Message{Key: x.OrderingKey, Data: payload, Attributes: attrs},
		})
	}
	return recs, next, nil
}

// Sent implements [outbox.Store]: sent rows are deleted.
func (s *Store) Sent(ctx context.Context, refs []outbox.Ref) error {
	return s.settle(ctx, "sent", refs, func(q *gorm.DB, done *[]row) *gorm.DB {
		return q.Delete(done)
	})
}

// Failed implements [outbox.Store]. retryAt is applied as a delay from the
// database clock.
func (s *Store) Failed(ctx context.Context, ref outbox.Ref, cause error, retryAt time.Time) error {
	return s.settle(ctx, "failed", []outbox.Ref{ref}, func(q *gorm.DB, done *[]row) *gorm.DB {
		return q.Model(done).Updates(map[string]any{
			"available_at":  after(until(retryAt)),
			"claimed_until": nil,
			"last_error":    truncErr(cause),
		})
	})
}

// Release implements [outbox.Store]: the rows are due again at retryAt
// (applied as a delay from the database clock) and the current attempt is
// not counted.
func (s *Store) Release(ctx context.Context, refs []outbox.Ref, cause error, retryAt time.Time) error {
	return s.settle(ctx, "release", refs, func(q *gorm.DB, done *[]row) *gorm.DB {
		set := map[string]any{
			"available_at":  after(until(retryAt)),
			"claimed_until": nil,
			"attempts":      gorm.Expr("greatest(attempts - 1, 0)"),
		}
		if cause != nil {
			set["last_error"] = truncErr(cause)
		}
		return q.Model(done).Updates(set)
	})
}

// Dead implements [outbox.Store]: the row is kept with dead_at set and is
// never claimed again. Inspect dead rows with "WHERE dead_at IS NOT NULL";
// replay one by setting dead_at = NULL, attempts = 0.
func (s *Store) Dead(ctx context.Context, ref outbox.Ref, cause error) error {
	return s.settle(ctx, "dead", []outbox.Ref{ref}, func(q *gorm.DB, done *[]row) *gorm.DB {
		return q.Model(done).Updates(map[string]any{
			"dead_at":       now,
			"claimed_until": nil,
			"last_error":    truncErr(cause),
		})
	})
}

// settleChunk bounds the refs of one statement (two parameters each).
const settleChunk = 5000

// settle applies change to the rows of refs whose claim_token still equals
// the claim, and reports the refs it did not change as an
// [*outbox.ClaimLostError]. change runs on a query already limited to those
// rows and returning their ids into done.
func (s *Store) settle(ctx context.Context, op string, refs []outbox.Ref, change func(q *gorm.DB, done *[]row) *gorm.DB) error {
	var lost []int64
	for chunk := range slices.Chunk(refs, settleChunk) {
		pairs := make([][]any, len(chunk))
		for i, r := range chunk {
			pairs[i] = []any{r.ID, r.Claim}
		}
		var done []row
		q := s.tbl(s.primary(ctx)).Clauses(clause.Returning{Columns: []clause.Column{{Name: "id"}}}).
			Where("(id, claim_token) IN ?", pairs)
		if err := change(q, &done).Error; err != nil {
			return pgx.MapError(fmt.Errorf("outbox/pgx: %s: %w", op, err))
		}
		if len(done) == len(chunk) {
			continue
		}
		changed := make(map[int64]bool, len(done))
		for _, d := range done {
			changed[d.ID] = true
		}
		for _, r := range chunk {
			if !changed[r.ID] {
				lost = append(lost, r.ID)
			}
		}
	}
	if len(lost) > 0 {
		return &outbox.ClaimLostError{IDs: lost}
	}
	return nil
}

// until converts retryAt into a delay from now, which the store adds to the
// database clock: claims compare available_at with the database's now(), so a
// skewed application clock cannot shift retries.
func until(retryAt time.Time) time.Duration {
	return max(time.Until(retryAt), 0)
}

func truncErr(err error) string {
	if err == nil {
		return ""
	}
	msg := err.Error()
	if len(msg) > 1000 {
		msg = msg[:1000] // may split a rune; Postgres text must be valid UTF-8
	}
	return strings.ToValidUTF8(msg, "")
}
