# zen

`zen` generates gRPC + REST service servers built on kitchen. The layout,
file names, Makefile targets and proto split follow `vulgen-service`; the
code uses the kitchen canonical packages (D7 in
[docs/decisions.md](../docs/decisions.md)) instead of the libraries vulgen
calls directly.

zen generates services only: `zen new service`. There is no `add` or
`check` command and no `.zen.yaml`; the generated project is ordinary code
that the team owns from the first commit.

## Install

```bash
go install github.com/dungnh3/kitchen/zen@latest
zen version
```

From a checkout of this repository (for example before a tag exists):

```bash
cd zen
make install    # zen in $(go env GOPATH)/bin
```

`zen` is its own module, so installing it does not pull the kitchen
libraries. The generated project requires them in its own `go.mod`.

## Quick start

```bash
zen new service -module github.com/acme/orders
cd orders
make init-db      # Postgres in Docker
make migrate-up   # goose migrations/
make run          # gRPC :10000, REST :8080, mock users instead of tokens
curl -s localhost:8080/readyz
```

With a terminal, `zen new service` without `-module` asks at most four
questions: the module, the database, the features and, with `pubsub`, the
broker. Flags skip their questions. The last element of the module names the
service and its directory. With `-yes` or without a terminal it uses flags
only, which suits CI.

After writing the files zen runs `go get` (when the kitchen modules follow a
branch), `go mod tidy` and `buf generate`, so `pb/` and `docs/*.swagger.json`
exist and the project builds. If that fails, zen prints the commands to
finish by hand.

The defaults are the safe ones:

- auth is on and fail-closed (RFC 7662 introspection) for every method,
  internal ones included; only `make run` sets `AUTH__DISABLED=true` and
  `AUTH__MOCK_USERS=true`, and both are refused when
  `environment=production`;
- Postgres `sslmode: require`, MySQL `tls_mode: skip-verify` (encrypted) and
  Redis `tls: true`; only the Makefile turns TLS off locally;
- rate limiting is on;
- errors reach clients through `errs`, sanitised and localised by `i18n`.

## Configuration

### Flags

| Flag | Default | Use |
|---|---|---|
| `-module` | (asked) | Go module path. Required with `-yes`. Its last element is the service name (lower-case kebab); proto files and the package use its snake form. |
| `-dir` | last element of `-module` | Output directory. Must not exist or be empty apart from `.git` and IDE folders. `.` writes into the current directory. |
| `-db` | `postgres` | `postgres`, `mysql` or `none`. |
| `-with` | none | Comma-separated features, see below. |
| `-pubsub` | `gcp` | Broker with `-with pubsub`: `gcp`, `kafka` or `sqs`. |
| `-kitchen-version` | `main` | A release (`v0.1.0`) is written into `go.mod`; a branch or commit is resolved by `go get` into pseudo-versions. |
| `-yes` | false | Never prompt. |

### Features (`-with`)

| Feature | Adds | Needs |
|---|---|---|
| `redis` | `internal/bootstrap/redis.go` (`redisx`); shared rate limits (`ratelimit/redis`) and a Redis cache of introspection results | |
| `pubsub` | `internal/bootstrap/broker.go`: publish with `deps.Broker`, consume in `cmd/worker` with `deps.Subscribe` | |
| `jobs` | `internal/bootstrap/jobs.go` (`jobs.Client[*gorm.DB]`); register tasks in `internal/scheduler`, run by `cmd/worker` | a SQL database |

`jobs` adds its table as the second goose migration. With `pubsub` or
`jobs` zen adds `cmd/worker`; it refuses to start until a task or a
subscriber is registered. zen generates no example methods, events or
tasks.

### Examples

```bash
# No database, custom directory.
zen new service -yes -module github.com/acme/edge-gw -db none -dir gw

# Kafka events and shared rate limits.
zen new service -yes -module github.com/acme/billing -with pubsub,redis -pubsub kafka

# MySQL with background tasks.
zen new service -yes -module github.com/acme/shop -db mysql -with jobs
```

## What you get

`zen new service -module github.com/acme/orders` (Postgres, no `-with`):

```text
.dockerignore  .gitignore  .golangci.yml
Makefile  README.md
buf.yaml  buf.lock  buf.gen.yaml
cmd/server/main.go
config/config.go  config/default.yaml
deploy/docker/Dockerfile
internal/errors/errors.go  internal/errors/langs/en.json
internal/middleware/auth.go  internal/middleware/mock_users.go
internal/middleware/blocked.go  internal/middleware/ratelimit.go
internal/models/models.go
internal/bootstrap/bootstrap.go  internal/bootstrap/postgres.go
internal/repositories/repositories.go  internal/repositories/postgres/postgres.go
internal/services/service.go
migrations/00001_initdb.sql
proto/orders_{service,message,data,internal_service,internal_message}.proto
pb/  docs/*.swagger.json      (make gen)
```

| Path | Content |
|---|---|
| `cmd/server`, `cmd/worker` | `main` calls `bootstrap.Run(version, serve, options()...)`; no arguments. `options()` lists what the binary needs. `cmd/worker` exists with `pubsub` or `jobs`. |
| `config` | viper, as in vulgen: nested keys in an embedded `default.yaml`, every key overridable as `KEY__SUB` (for example `SERVER__GRPC__PORT`). `Load` returns an error and validates. One file. |
| `internal/bootstrap` | `Run(version, serve, options...)`: logging, signals, `config.Load`, the checks of the options, then `Dependencies` (config, logger, telemetry, and what the options declare: `WithPostgres` or `WithMySQL`, `WithRedis`, `WithBroker`, `WithJobs`) with an idempotent `Close`. |
| `internal/middleware` | Auth (`auth.NewIntrospection` + `auth.New`), mock users for local runs (`X-Mock-User-Id`), rate limits (`RateLimitPolicy`) and `blocked_methods` (PERMISSION_DENIED, `METHOD_DISABLED`). `Auth` and `Blocked` return `server` options. Recovery, tracing and validation come from `server`. |
| `internal/services` | `Service` registers the empty `<Pascal>Service` and `Internal<Pascal>Service` on gRPC. Add `RegisterGateway` with the first REST method (see the generated README). |
| `internal/repositories` | `Repository` (`Ping`, `Transaction`) and its gorm implementation: `ReadDB` goes to a replica outside a transaction, `WriteDB` to the primary. |
| `internal/errors` | Service errors (`errs.New(codes.X, "REASON")`) and their messages in `langs/*.json`. |
| `proto` | Package `<snake>.v1`, both services empty. protovalidate rules apply on both transports. |
| `migrations` | goose files; `make migrate-up/down/status/create` run the goose CLI. |

## Integration with kitchen

Read the generated files; each one names the package it wires:

- **Logging.** `bootstrap.Run` calls `log.OptionsFromEnv` and `log.Setup`
  first; the logger is `deps.Logger`. `LOG_LEVEL`, `LOG_FORMAT`, `LOG_SCHEMA` and
  `LOG_OUTPUT` configure it.
- **Server.** `server.New` with the service, `errs` handler, rate limiter,
  authenticator, readiness checks (`Dependencies.Checks`) and an optional
  admin port with pprof and Prometheus `/metrics`.
- **Telemetry.** `otelx/sdk` installs the global providers, which `server`
  uses by default. It exports traces over OTLP only when
  `OTEL_EXPORTER_OTLP_ENDPOINT` is set, serves metrics through
  `otelx/prometheus` on the admin port, and ignores the caller's sampling
  decision.
- **Database.** `pgx.Open` / `mysqlx.Open` for the primary and every replica
  (TLS and telemetry defaults apply to all), then `pgx/gorm` or
  `mysqlx/gorm` with `Options.Replicas`.
- **Auth.** Token introspection with `auth.RFC7662`; with `redis` the results
  are cached in Redis under `auth.cache_key`. The gRPC health service is
  public; add public methods in `middleware.PublicMethods`. Internal methods
  need a token too. With `auth.disabled` and `auth.mock_users` (local only)
  the caller is the `X-Mock-User-Id` header.
- **Events.** `pubsub/gcp`, `pubsub/kafka` or `pubsub/sqs` behind the
  `bootstrap.Broker` interface. `deps.Subscribe` builds a
  `pubsub.NewSubscriber` runner for the worker; with Kafka it dead-letters to
  `<topic>.dlq`. `LOCAL_SUBSCRIPTIONS`, `LOCAL_TOPICS` or `LOCAL_QUEUES` in
  the Makefile list what `make init-db` creates.
- **Jobs.** `jobs/pgx` or `jobs/mysql` on gorm (insert in a transaction
  with `InsertTx`). In `internal/scheduler`, `jobs.PeriodicFunc` adds a
  periodic task in one call.
- **Lint.** `.golangci.yml` holds the kitchen D5/D7 rules (depguard,
  forbidigo). Keep it when you change the project.

## Advanced

### Add an RPC

1. Add the RPC and messages to `proto/<snake>_service.proto` and
   `<snake>_message.proto` (or the internal pair), with an
   `google.api.http` option and protovalidate rules.
2. `make gen`.
3. Implement it on `Service` in a new file under `internal/services`; for
   the first REST method, add `RegisterGateway` too.
4. Add a rate-limit policy for it in `middleware.RateLimitPolicy` if the
   default does not fit.

### Add a binary

Add `cmd/<name>/main.go` that calls `bootstrap.Run` with its own `serve` and
`options()`, declaring only what it needs. A dependency that is not declared
is not opened, its configuration is not required and its field in
`Dependencies` is nil. `WithJobs` also opens the database. A binary that
serves the API adds `bootstrap.WithCheck((*config.Config).ValidateAuth)`,
and `WithRedis` when the service has Redis.

### Read replicas

Set `replicas` to a JSON list of objects with the keys of `postgres` (or
`mysql`):

```bash
REPLICAS='[{"host":"replica-1","port":5432,"database":"orders","username":"orders","password":"...","sslmode":"require"}]'
```

Reads outside a transaction then go to a random replica. Use
`WriteDB(ctx)` for a read that must see its own write.

### Following main, or a release

`-kitchen-version main` (the default) leaves the kitchen modules out of
`go.mod` and lets `go get` pin pseudo-versions. Move them later with:

```bash
make tools KITCHEN_VERSION=v0.2.0
```

## Testing

zen generates no tests, as vulgen. `make test` runs `go test -race`;
`make mock` generates mockery mocks of the interfaces under `internal/`.

zen's own tests:

```bash
go test -short ./...           # golden files and CLI
go test ./... -update          # accept template changes, then review the diff
go test -run TestGeneratedServiceBuilds ./...   # generate, build, vet and lint every variant
ZEN_TEST_E2E=1 go test -run TestGeneratedServiceRuns ./...   # run every variant against Docker
```

## Production checklist

- Set `environment: production`; it refuses `auth.disabled` and
  `auth.mock_users`.
- Set `auth.introspection_url`, `client_id`, `client_secret`, `audience` and,
  with Redis, a random `auth.cache_key` of at least 32 bytes.
- Keep `sslmode: require` (or `verify-full`) and `redis.tls: true`.
- Never expose `admin.port` publicly.
- Set `server.trusted_proxies` to the CIDRs of your load balancers.
- Run `make migrate-up` before rolling out a version that needs it.

## Migrating from the old kitchen

Projects generated by earlier zen versions keep working; zen v2 does not
touch them. See [docs/migration/zen.md](../docs/migration/zen.md).
