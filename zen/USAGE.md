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
make init-db      # Postgres in Docker (compose.yaml)
make migrate-up   # goose migrations/
make run          # gRPC :10000, REST :8080, auth disabled
curl -s localhost:8080/greetings
```

With a terminal, `zen new service` without `-module` asks for the missing
values one question at a time and skips those given as flags. With `-yes`
or without a terminal it uses flags only, which suits CI.

After writing the files zen runs `go get` (when the kitchen modules follow a
branch), `go mod tidy` and `buf generate`, so `pb/` and `docs/*.swagger.json`
exist and the project builds. `-no-generate` skips this step; zen then
prints the commands to run.

The defaults are the safe ones:

- auth is on and fail-closed (RFC 7662 introspection); only `make run` sets
  `AUTH__DISABLED=true`, and `auth.disabled` is refused when
  `environment=production`;
- Postgres `sslmode: require`, MySQL `tls_mode: skip-verify` (encrypted) and
  Redis `tls: true`; only the Makefile and compose turn TLS off locally;
- rate limiting is on;
- errors reach clients through `errs`, sanitised and localised by `i18n`.

## Configuration

### Flags

| Flag | Default | Use |
|---|---|---|
| `-module` | (asked) | Go module path. Required with `-yes`. |
| `-name` | last element of `-module` | Service name (lower-case kebab). Proto files and the package use its snake form. |
| `-dir` | last element of `-module` | Output directory. Must not exist or be empty apart from `.git` and IDE folders. `.` writes into the current directory. |
| `-description` | empty | One line for the README. |
| `-db` | `postgres` | `postgres`, `mysql` or `none`. |
| `-with` | none | Comma-separated features, see below. |
| `-pubsub` | `gcp` | Broker with `-with pubsub`: `gcp`, `kafka` or `sqs`. |
| `-kitchen-version` | `main` | A release (`v0.1.0`) is written into `go.mod`; a branch or commit is resolved by `go get` into pseudo-versions. |
| `-yes` | false | Never prompt. |
| `-dry-run` | false | List the files; write nothing. |
| `-no-generate` | false | Skip `go mod tidy` and `buf generate`. |

### Features (`-with`)

| Feature | Adds | Needs |
|---|---|---|
| `redis` | `internal/must/redis.go` (`redisx`); shared rate limits (`ratelimit/redis`) and a Redis cache of introspection results | |
| `cache` | `internal/cache` on kitchen `cache`; `Greetings` reads its text through it | adds `redis` |
| `lease` | `internal/scheduler` with a heartbeat job under a `lease` elector, run by `worker` | adds `redis` |
| `pubsub` | `Greetings` publishes `GreetingSent`; `internal/consumers/greeting_sent.go` consumes it in `worker` | |
| `outbox` | `Greetings` enqueues `GreetingSent` in a repository transaction (`pubsub/outbox/pgx`); `worker` relays it | `-db postgres`, `pubsub` |
| `jobs` | `internal/must/jobs.go` (`jobs.Client[*gorm.DB]`) and an example task in `internal/scheduler`, run by `worker` | a SQL database |
| `webhooks` | `internal/webhooks` (outgoing deliveries on `webhook/delivery`), run as a jobs task | `jobs` |

`outbox` and `jobs` add their tables as the next goose migrations.

### Examples

```bash
# No database, custom name and directory.
zen new service -yes -module github.com/acme/edge-gw -db none -dir gw

# Kafka events with an outbox and periodic jobs.
zen new service -yes -module github.com/acme/billing -with pubsub,outbox,lease -pubsub kafka

# MySQL with background tasks, outgoing webhooks and a cache.
zen new service -yes -module github.com/acme/shop -db mysql -with jobs,webhooks,cache
```

## What you get

`zen new service -module github.com/acme/orders` (Postgres, no `-with`):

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
internal/repositories/repositories.go  internal/repositories/postgres/postgres.go
internal/services/service.go  internal/services/greetings.go
migrations/00001_initdb.sql
proto/orders_{service,message,data,internal_service,internal_message}.proto
pb/  docs/*.swagger.json      (make gen)
```

| Path | Content |
|---|---|
| `cmd/server` | `log.Setup`, `config.Load`, then `serve` (default) or `worker` (with `pubsub`, `lease` or `jobs`). |
| `config` | vulgen's nested keys in an embedded `default.yaml`; every key can be overridden as `KEY__SUB` (for example `SERVER__GRPC__PORT`). `Load` returns an error. `docs/ENV.md` lists the variables. |
| `internal/must` | `Dependencies` (telemetry, gorm DB with replicas, repository, Redis, broker, jobs client) with `InitDependencies` and an idempotent `Close`. |
| `internal/middleware` | Auth (`auth.NewIntrospection` + `auth.New`) and rate limits (`RateLimitPolicy`). Recovery, tracing and validation come from `server`. |
| `internal/services` | `Service` registers `<Pascal>Service` and `Internal<Pascal>Service` on gRPC and the gateway. `Greetings` and `InternalGreetings` are the empty examples. |
| `internal/repositories` | `Repository` (`Ping`, `Transaction`) and its gorm implementation: `ReadDB` goes to a replica outside a transaction, `WriteDB` to the primary. |
| `internal/errors` | Service errors (`errs.New(codes.X, "REASON")`) and their messages in `langs/*.json`. |
| `proto` | Package `<snake>.v1`. `GET /greetings` (public) and `GET /internal/greetings` (internal). protovalidate rules apply on both transports. |
| `migrations` | goose files; `make migrate-up/down/status/create` run the goose CLI. |

## Integration with kitchen

Read the generated files; each one names the package it wires:

- **Logging.** `main` calls `log.OptionsFromEnv` and `log.Setup` first and
  passes the `*log.Logger` down. `LOG_LEVEL`, `LOG_FORMAT`, `LOG_SCHEMA` and
  `LOG_OUTPUT` configure it.
- **Server.** `server.New` with the service, `errs` handler, rate limiter,
  authenticator, readiness checks (`Dependencies.Checks`) and an optional
  admin port with pprof and Prometheus `/metrics`.
- **Telemetry.** `otelx/sdk` exports traces over OTLP only when
  `OTEL_EXPORTER_OTLP_ENDPOINT` is set, serves metrics through
  `otelx/prometheus` on the admin port, and ignores the caller's sampling
  decision.
- **Database.** `pgx.Open` / `mysqlx.Open` for the primary and every replica
  (TLS and telemetry defaults apply to all), then `pgx/gorm` or
  `mysqlx/gorm` with `Options.Replicas`.
- **Auth.** Token introspection with `auth.RFC7662`; with `redis` the results
  are cached in Redis under `auth.cache_key`. The gRPC health service is
  public; add public methods in `middleware.PublicMethods`.
- **Events.** `pubsub/gcp`, `pubsub/kafka` or `pubsub/sqs` behind the
  `must.Broker` interface; consumers use `pubsub.NewSubscriber` with a JSON
  handler. With `outbox` the event is written in the business transaction
  and the worker relays it (polling).
- **Jobs and leases.** `jobs/pgx` or `jobs/mysql` on gorm (insert in a
  transaction with `InsertTx`); `lease/redis` keeps one replica on each
  periodic job.
- **Lint.** `.golangci.yml` mirrors the kitchen D5/D7 rules (depguard,
  forbidigo) plus layer rules: models import nothing of the service,
  repositories do not import handlers, handlers do not import repository
  implementations. Keep it when you change the project.

## Advanced

### Add an RPC

1. Add the RPC and messages to `proto/<snake>_service.proto` and
   `<snake>_message.proto` (or the internal pair), with an
   `google.api.http` option and protovalidate rules.
2. `make gen`.
3. Implement it on `Service` in a new file under `internal/services`.
4. Add a rate-limit policy for it in `middleware.RateLimitPolicy` if the
   default does not fit.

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
```

## Production checklist

- Set `environment: production`; it refuses `auth.disabled` and
  `workers.webhooks.allow_http`.
- Set `auth.introspection_url`, `client_id`, `client_secret`, `audience` and,
  with Redis, a random `auth.cache_key` of at least 32 bytes.
- Keep `sslmode: require` (or `verify-full`) and `redis.tls: true`.
- Never expose `admin.port` publicly.
- Set `server.trusted_proxies` to the CIDRs of your load balancers.
- Run `make migrate-up` before rolling out a version that needs it.

## Migrating from the old kitchen

Projects generated by earlier zen versions keep working; zen v2 does not
touch them. See [docs/migration/zen.md](../docs/migration/zen.md).
