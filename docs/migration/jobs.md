# Migration: jobs

Design and rationale: [docs/design/jobs.md](../design/jobs.md). kitchen had no
background job queue before `jobs`, so there is no symbol map. This page
records the wire contracts the package introduces and how to move periodic
work that runs on `lease.Elector`.

## Contracts

These are stored in the database or sent on the wire; changing one needs a
migration.

| Contract | Value |
|---|---|
| Table | one per driver (`WithTable`, default `jobs`), columns as in `Driver.Schema()` |
| States | `available`, `running`, `completed`, `cancelled`, `discarded` |
| Job kind | `Args.Kind()`, at most 255 bytes of `[A-Za-z0-9_.:/-]`; stored in `kind` |
| Args | `encoding/json` of the args struct, in `args` |
| Trace context | the propagator's text map as a JSON object, in `metadata` |
| Error record | `{"at": RFC 3339 UTC, "attempt": n, "error": "..."}`, the latest 10 in `errors` |
| Periodic unique key | `periodic:<kind>:<slot start, Unix seconds>` |
| Log keys | `job_id`, `job_kind`, `queue`, `attempt`, `max_attempts` |
| Metrics | `kitchen.jobs.inserted`, `.finished`, `.duration`, `.queue_lag`, attributes `kitchen.jobs.kind`, `.queue`, `.outcome` |

## Drivers on gorm (2026-12)

`jobs/pgx` and `jobs/mysql` moved to gorm and became submodules
(`go get github.com/dungnh3/kitchen/jobs/pgx`, `.../jobs/mysql`). The table,
states and every other contract above are unchanged.

| Before | After |
|---|---|
| `jobspgx.New(pool *pgxpool.Pool, ...)` | `jobspgx.New(db *gorm.DB, ...)`, `db` from `pgxgorm.Open` |
| `jobsmysql.New(db *sql.DB, ...)` | `jobsmysql.New(db *gorm.DB, ...)`, `db` from `mysqlgorm.Open` |
| `jobs.NewClient[jpgx.Tx]`, `jobs.NewClient[*sql.Tx]` | `jobs.NewClient[*gorm.DB]` |
| `InsertTx(ctx, tx jpgx.Tx / *sql.Tx, ...)` | `InsertTx(ctx, tx *gorm.DB, ...)`; a DB not in a transaction is refused |
| `jobspgx.WithLogger` | removed (the driver no longer logs) |
| PostgreSQL `LISTEN`/`NOTIFY` wake-up (`Driver.Listen`, `Driver.Wake`) | removed: workers poll (`WithPollInterval`, default 1s); a client still wakes its own workers when it inserts |

Every statement of both drivers is now built with gorm's query builder
instead of SQL strings run on the connection (2026-12). The table, states and
fencing are unchanged, and `Schema()` is still the one SQL text. What changes:

- The drivers' queries go through gorm's callbacks, so `log/gormlog` logs
  their errors and slow queries, and they always run on the primary (the
  drivers route through `Primary`).
- Database-clock and JSON fragments (`now()`, `UTC_TIMESTAMP(6)`,
  `jsonb_build_array`, `JSON_ARRAY_APPEND`, ...) remain as `gorm.Expr`.
- `jobs/pgx` `Claim` is two statements in one transaction (lock with `FOR
  UPDATE SKIP LOCKED`, then `UPDATE ... RETURNING`) instead of one CTE; it
  claims the same rows, with one more round trip.
- `jobs/mysql` `Insert` finds the existing job of a unique key with a
  lookup instead of `LAST_INSERT_ID(id)`; it retries up to three times, like
  `jobs/pgx`.

A job inserted by another process can now wait up to one poll interval
before it starts. Lower `WithPollInterval` if that matters; each idle queue
then queries the table more often.

## From `lease.Elector` jobs

A periodic function that runs under `lease.Elector` (the generated
`internal/job` package) becomes a typed job with a schedule:

| Before | After |
|---|---|
| a `job.Job` with an interval and a function, run by the elected replica | `jobs.Every(interval, newArgs)` and a `jobs.Worker` registered in the registry |
| a failed run is lost | a failed run is retried with backoff and kept as a row |
| runs only while the replica holds the lease | any replica runs it; one row per slot has a unique key |
| needs Redis (`lease/redis`) | needs the service database |

Differences to plan for:

- The interval is aligned to the Unix epoch (`24*time.Hour` runs at 00:00 UTC),
  not to the start of the process.
- A slot that passes while every replica is down is skipped, as a missed
  tick was before.
- Each slot is its own job, so a run that is slower than the interval can
  overlap the next slot's run, on any replica; keep the worker idempotent and
  safe to run concurrently.

`-with lease` and `zen add job` still exist for services that have no SQL
database.
