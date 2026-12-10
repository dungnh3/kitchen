# zen v2: a vulgen-style service generator

Status: **approved and implemented** (2026-12-07). The open points at the
end were accepted as proposed.

zen v2 generates one thing: a gRPC + REST service server shaped like
`vulgen-service` (layout, file names, Makefile targets, proto split), built
on the kitchen canonical packages (D7) instead of the libraries vulgen calls
directly.

## Revision (2026-12-09): leaner, closer to vulgen's ease of use

The owner compared zen with `vulgen-service` again: zen asked too much,
shipped too many tooling files, and its templates were hard to maintain.
Decisions, superseding the table below where they differ:

| Topic | Decision |
|---|---|
| Template engine | Keep `text/template` with `{% %}` and the golden files. Each optional dependency gets a file of its own in `internal/bootstrap/<dep>.go`; the configuration stays in one `config/config.go`. |
| `go.mod` | Only the kitchen modules and the protoc-plugin libraries are written; `go mod tidy` adds the rest. |
| Features | Remove `cache`, `lease`, `outbox` and `webhooks`. Keep `redis`, `pubsub` (gcp, kafka, sqs) and `jobs`; `-db postgres\|mysql\|none`. The kitchen packages stay; only zen stops generating them. |
| Questions | Module, database, features, and the broker with `pubsub`. Name and directory follow from the module. No final confirmation. |
| Flags | Remove `-name`, `-description`, `-dry-run` and `-no-generate`. Keep `-module`, `-dir`, `-db`, `-with`, `-pubsub`, `-kitchen-version`, `-yes`. |
| Tooling files | Remove `compose.yaml`, `docs/ENV.md` and the PR template. `.golangci.yml` keeps only the D5/D7 depguard/forbidigo rules. |
| Local dependencies | `make init-db` starts the database, Redis and the broker with `docker run` (vulgen style) and waits for them; `make down` removes them. |
| Auth | Unchanged: fail-closed for every method, internal ones included. |
| From vulgen | Mock users: `X-Mock-User-Id` is the caller when `auth.disabled` and `auth.mock_users` are both set; `config.ValidateAuth` refuses either in production; `make run` sets both. Blocked methods: `blocked_methods` lists gRPC full method names answered with PERMISSION_DENIED (`METHOD_DISABLED`); the interceptor runs after auth and rate limits. |
| Config | viper as in vulgen (embedded `default.yaml`, `KEY__SUB`), keeping `Load` returning an error, `Validate`, TLS on by default. |
| Migrations | goose (unchanged). |
| Tests | `TestGeneratedServiceRuns` (`ZEN_TEST_E2E=1`) generates each golden case, adds a `Ping` method, a subscriber and a task the way a team would, runs `make init-db` and `make migrate-up`, starts the server and the worker with the environment of `make run`, and calls the API with real auth (fake RFC 7662 endpoint), mock users and blocked methods. |
| Processes (sample review) | Two binaries, no arguments: `cmd/server` serves, `cmd/worker` runs the tasks and subscribers (with `pubsub` or `jobs`). Both start with `bootstrap.Run(version, serve, options()...)`: logging, signals, `config.Load`, the checks, the dependencies, and `serve(ctx, deps)`. Every cmd names these two functions `serve` and `options`. The worker runs its runners with `errgroup` and refuses to start with nothing to run. |
| Dependencies per binary (sample review) | Not every binary needs every dependency, and more binaries are expected. `Run` stays in `internal/bootstrap`; each `main.go` declares its needs in `options()` (`WithCheck`, `WithPostgres`/`WithMySQL`, `WithRedis`, `WithBroker`, `WithJobs`). Only those are opened and have their configuration validated (`config.Validate<Dep>`). Using an undeclared one returns an error (`Auth`, `Subscribe`, `JobsRunner`). |
| Wiring in `main` (sample review) | No middleware decisions in `main`: `middleware.Auth` and `middleware.Blocked` return `server` options. The telemetry options are gone, because `server` uses the globals that `otelx/sdk` installs. The error handler is `errH`. The sample dropped rate limiting for now; the template keeps it, as a security default. |
| Tasks (sample review) | `scheduler.RegisterTasks` only; `PeriodicTasks` is gone. A periodic task is one `jobs.PeriodicFunc` call, a new kitchen helper chosen over adding a scheduler library. |
| Package names (sample review) | `internal/must` becomes `internal/bootstrap`. `Dependencies` carries `Config`, `Logger` and `Version`, so the middleware and services take only `deps`. |
| Examples (sample review) | No examples: no `Greetings` RPC, no `GreetingSent` event, no consumer or heartbeat task, no `ERR_GREETING_NOT_FOUND`. The services are empty and have no `RegisterGateway` until their first `google.api.http` method (the README shows it). The wiring stays: `deps.Broker` publishes, `deps.Subscribe` consumes (Kafka dead-letters to `<topic>.dlq`), `scheduler.RegisterTasks` registers tasks. |
| Comments (sample review) | Only comments that say what the code cannot: no doc comment that repeats a name, so readers (and AI tools) are not misled by stale prose. |

## Owner decisions (2026-12-07)

| Topic | Decision |
|---|---|
| CLI scope | Only `zen new service`. Remove `zen new mcp`, `zen add`, `zen check`, `.zen.yaml` and the managed-file headers. |
| Template engine | Keep `text/template` with `{% %}` delimiters. |
| Layout | vulgen directory names; drop the vulgen directories that a kitchen package already covers. |
| Uncommitted work in `zen/` | Discard it (`git restore` inside `zen/` only) and rewrite from HEAD. |
| Database access | gorm, through `pgx/gorm` and `mysqlx/gorm`. |
| Read replicas | Add to both `pgx/gorm` and `mysqlx/gorm`. |
| Flags | Keep `-db postgres\|mysql\|none`, `-with redis,cache,lease,pubsub,outbox,jobs,webhooks`, `-pubsub gcp\|kafka\|sqs`. |
| `-auth` | Removed. Every service uses token introspection (RFC 7662, kitchen `auth`). |
| outbox / jobs drivers | Replace the pgx/sql drivers with gorm. **Everything** goes through gorm; LISTEN/NOTIFY is dropped and the runners poll. |
| Migrations | goose files; the Makefile calls the goose CLI. No `migrate` subcommand in the binary. |
| Proto | vulgen's flat five-file split, validated with protovalidate (`buf.validate`). |
| Example API | Empty `Greetings` / `InternalGreetings`, as in vulgen. |
| Feature examples | Each `-with` flag wires its package and adds one small example. |
| Config | vulgen's nested keys (viper, embedded `default.yaml`, `KEY__SUB` env), TLS required by default, `Load` returns an error. |
| Tooling | Mixed: vulgen's `deploy/docker/Dockerfile`, Makefile targets and PR template; zen's `compose.yaml`, `.golangci.yml` and `docs/ENV.md`; no Vulcan CI workflows. |
| Generated tests | None, as in vulgen. |

## Part A: kitchen changes (done first, each in its own commit)

### A1. Replicas in `pgx/gorm` and `mysqlx/gorm`

- `pgxgorm.Options.Replicas []*pgxpool.Pool`;
  `mysqlxgorm.Options.Replicas []*sql.DB`.
- Inside, `gorm.io/plugin/dbresolver` with `RandomPolicy`. Writes and
  transactions use the primary. Reads use a replica unless the query adds
  `dbresolver.Write`.
- The caller opens every replica pool with `pgx.Open` / `mysqlx.Open`, so TLS
  and telemetry defaults apply to replicas too, and keeps owning them.
- D7 row: `dbresolver` is allowed only inside `pgx/gorm` and `mysqlx/gorm`.
- Tests: Postgres and MySQL tests skip without their DSN, as today.

### A2. `jobs/pgx` and `jobs/mysql` on gorm (breaking)

- `New(db *gorm.DB, opts...)`. Every query (`Insert`, `Claim`, `Extend`,
  `Settle`, `Reap`, `Cleanup`, `Get`) runs through gorm `Raw`/`Exec` with the
  same SQL as today (`FOR UPDATE SKIP LOCKED` and so on).
- `InsertTx(ctx, tx *gorm.DB, ...)`, so a service uses
  `jobs.Client[*gorm.DB]` inside its repository transaction.
- `Listen` and `Wake` are removed. `jobs.Run` already falls back to polling
  (`WithPollInterval`, default 1s) when a driver has no `Listener`/`Waker`.
- The package paths stay `jobs/pgx` and `jobs/mysql`; they now depend on gorm.
- `docs/migration/jobs.md` records the API change and the extra latency
  (up to one poll interval instead of NOTIFY).

### A3. `pubsub/outbox/pgx` on gorm (breaking)

- `New(db *gorm.DB, opts...)`. `Enqueue(ctx, tx *gorm.DB, topic, msgs...)`.
  `Claim`, `Sent`, `Failed`, `Release` and `Dead` keep their SQL, including
  the advisory-lock key fencing, through gorm.
- `Listen` and `Wake` are removed; the relay polls (`WithPollInterval`).
- The ordering and fencing tests (`claim_order_test.go`, `fence_test.go`)
  must stay green unchanged apart from the setup.
- `docs/migration/messaging.md` records the change. Settlement semantics do
  not change.

### A4. Docs

`USAGE.md` of every changed package, the D7 table, and the D1 tag order if
a new dependency changes it.

## Part B: the generated service

Example: `zen new service -module github.com/acme/orders` (Postgres, no
`-with`). Names: kebab `orders`, snake `orders`, Pascal `Orders`.

```text
.github/pull_request_template.md
.dockerignore  .gitignore  .golangci.yml
Makefile  README.md  compose.yaml
buf.yaml  buf.lock  buf.gen.yaml
cmd/server/main.go
config/config.go  config/default.yaml
deploy/docker/Dockerfile
docs/ENV.md
internal/errors/errors.go  internal/errors/langs/en.json
internal/middleware/auth.go  internal/middleware/ratelimit.go
internal/models/models.go
internal/must/dependencies.go  internal/must/postgres.go
internal/repositories/repositories.go
internal/repositories/postgres/postgres.go
internal/services/service.go  internal/services/greetings.go
migrations/00001_initdb.sql
proto/orders_service.proto  proto/orders_message.proto  proto/orders_data.proto
proto/orders_internal_service.proto  proto/orders_internal_message.proto
pb/   docs/*.swagger.json   (generated by `make gen`)
```

### What each part does

| Path | Content |
|---|---|
| `cmd/server/main.go` | `log.Setup`, `config.Load`, `must.InitDependencies`, `services.NewService`, `middleware.Auth`, `middleware.RateLimit`, `server.New(...).Run(ctx)`. Subcommands: `serve` (default) and `worker` (with `pubsub`, `lease` or `jobs`). No globals, no `log.Fatal`. |
| `config/` | vulgen keys: `environment`, `server.grpc.port`, `server.http.port`, `admin.port`, `postgres.{host,port,database,username,password,sslmode,max_open_conns,...}`, `replicas` (list), `redis.{address,username,password,db,tls}`, `auth.{introspection_url,client_id,client_secret,audience,disabled}`, `rate_limit.{enabled,dry_run,whitelist}`, `reflection_enabled`, `pubsub.*`, `workers.*`. `sslmode` defaults to `require`; only the Makefile and compose set `disable`. `Validate` refuses `auth.disabled` when `environment=production`. |
| `internal/must/` | `Dependencies` (gorm DB, replicas, repository, Redis, publisher, jobs client, ...) with `InitDependencies(ctx, cfg, logger)` and an idempotent `Close(ctx)`. One file per dependency: `postgres.go` or `mysql.go`, `redis.go`, `broker.go`, `jobs.go`. |
| `internal/middleware/` | `auth.go`: `auth.NewIntrospection` + `auth.New`, fail-closed, cached (in Redis with `-with redis`); the public list is the gRPC health service. `ratelimit.go`: `RateLimitPolicy()` in vulgen's shape, built on kitchen `ratelimit` (`ratelimit/redis` with `-with redis`). Recovery, tracing and validation come from `server`, so vulgen's own interceptors are not generated. |
| `internal/services/` | `Service` implements `server.Service` and registers both `<Pascal>Service` and `Internal<Pascal>Service`. `greetings.go`: `Greetings` and `InternalGreetings` return empty responses. |
| `internal/repositories/` | `Repository` interface (`Ping`, `Transaction`), sentinels mapped to `errs` (no `pkg/errors`), sort helpers. `postgres/` (or `mysql/`): `Queries` with `Transaction`, `ReadDB`, `WriteDB`, errors through `pgxgorm.MapError`. With `-db none` this package and `migrations/` are not generated. |
| `internal/models/` | gorm models (empty to start). |
| `internal/errors/` | Service error sentinels (`errs`) and `langs/en.json`, embedded and loaded into the `i18n` bundle. |
| `proto/` | Package `<snake>.v1`; public RPC `GET /greetings`, internal RPC `GET /internal/greetings` (vulgen maps both to `/greetings`, which collides). Go code in `pb/`, OpenAPI in `docs/`. |
| `migrations/` | goose `00001_initdb.sql` (empty Up/Down); outbox and jobs tables as the next files when enabled. |
| `Makefile` | vulgen targets: `gen` (`buf_gen` + `swagger_gen` with redocly), `init-db` (now `docker compose up -d --wait`), `migrate-up`, `migrate-down` (goose CLI, DSN from `DB_*` variables), `mock` (mockery), `tools` (`go get` the kitchen modules at `-kitchen-version`); plus `run`, `run-worker`, `build`, `lint`, `docker`. |

### Feature examples

| Flag | Adds |
|---|---|
| `redis` | `internal/must/redis.go` (`redisx.Open`, TLS by default); shared rate limits and introspection cache. |
| `cache` | `internal/cache/` wrapper of kitchen `cache` on Redis. Adds `redis`. |
| `lease` | `internal/scheduler/` with a heartbeat job under `lease.Elector`, run by `worker`. Adds `redis`. |
| `pubsub` | `Greetings` publishes a `GreetingSent` event; `internal/consumers/greeting_sent.go` consumes it in `worker`. |
| `outbox` | `Greetings` writes `GreetingSent` with `outbox.Enqueue` in a repository transaction; `worker` relays. Needs `-db postgres` and `pubsub`. |
| `jobs` | `internal/scheduler/` with one example task (`jobs.Client[*gorm.DB]`), run by `worker`. Needs a SQL database. |
| `webhooks` | `internal/webhooks/` producer example on `webhook/delivery`. Needs `jobs`. |

### zen itself

- Files kept and simplified: `main.go`, `ask.go` (survey prompts),
  `project.go`, `kitchenref.go`, `internal/scaffold`, `newservice.go`.
- Files removed: `newmcp.go`, `add.go`, `domain.go`, `check.go`,
  `manifest.go`, the `mcp`, `add` and `domain` templates, and their tests and
  golden files.
- Golden files are rebuilt for each `-db` and for the feature sets in use
  today. The build test generates, runs `make gen`, builds, vets and lints
  each variant.
- `zen/USAGE.md`, `zen/CLAUDE.md` and `docs/migration/zen.md` are rewritten.

## Open points (accepted as proposed)

1. Where consumers live: `internal/consumers/` (proposed; vulgen has no
   consumer directory).
2. vulgen asks for a Buf org and writes `buf.build/<org>/<name>` in
   `buf.yaml`. Proposal: no `-buf-org` flag and no module name, because
   nothing pushes to the BSR.
3. vulgen asks for the Go version. Proposal: always the Go version of D2.
4. `make mock` (mockery) without generated tests. Proposal: keep the target,
   as in vulgen, for the tests teams write themselves.
