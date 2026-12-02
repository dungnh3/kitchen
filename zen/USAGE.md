# zen

`zen` is the code generator for projects built on kitchen. It has two
templates, an `add` command that grows a generated service, and a `check`
command that keeps it in line with its template:

- `zen new service`: a gRPC + REST (grpc-gateway) service, with
  PostgreSQL or without a database, and optional Redis, events (Pub/Sub,
  Kafka or SQS), a transactional outbox and leader-elected jobs in a
  worker.
- `zen new mcp`: an MCP server that speaks Streamable HTTP and stdio.

The output already follows the kitchen rules: `log.Setup` in `main`, the
canonical packages from D7 ([docs/decisions.md](../docs/decisions.md)),
fail-closed auth, and a `.golangci.yml` that keeps it that way. Use it to
start a new project instead of copying an old one.

## Install

```bash
go install github.com/dungnh3/kitchen/zen@latest
zen version
```

`go install` puts the binary `zen` in `$(go env GOBIN)`, or in
`$(go env GOPATH)/bin` (usually `~/go/bin`) when GOBIN is not set. Add that
directory to `PATH` once, then open a new terminal and run `zen`. From a
checkout of this repository, for example before the first tag exists, use
the Makefile in `zen/`:

```bash
cd zen
make build      # bin/zen, without installing it
make install    # zen in $(go env GOPATH)/bin
```

`make test` runs the tests and `make clean` removes `bin/zen`.

`zen` is its own module (`github.com/dungnh3/kitchen/zen`),
so installing it does not pull the kitchen libraries. The generated
project requires them in its own `go.mod`.

## Quick start

A service with PostgreSQL (the default):

```bash
zen new service -module github.com/acme/orders
cd orders
make up           # local Postgres in Docker (compose.yaml)
make run          # gRPC on :10000, REST on :8080, auth disabled
make test
curl -s localhost:8080/v1/items
```

A service with events, a transactional outbox and periodic jobs:

```bash
zen new service -module github.com/acme/billing -with pubsub,outbox,lease -pubsub gcp
cd billing
make up           # Postgres, Redis and the Pub/Sub emulator, with the topic and subscription
make run          # the API; creating an item writes an ItemCreated event to the outbox
make run-worker   # the worker: relays the outbox, consumes the events, runs the jobs
```

An MCP server:

```bash
zen new mcp -module github.com/acme/mcp-notes
cd mcp-notes
go mod tidy
make test
make run          # HTTP on :8080, endpoint /mcp
make run-stdio    # stdio, for desktop clients and the MCP Inspector
```

What the defaults give you:

- The directory and the name are the last element of `-module`. The
  description is empty.
- `zen new service` runs code generation for you: `go mod tidy -e`,
  `buf generate`, `go mod tidy`. The first run downloads modules and buf.
- The CLI never overwrites anything. It refuses a non-empty directory (`.git`,
  `.idea`, `.vscode` and `.DS_Store` do not count) and writes only inside it. With `-dir .` the
  project goes straight into the current directory: `cmd/`, `internal/`,
  `config/` and the rest, with no folder of their own.
- `.go` output is gofmt'd. A template error fails generation, not your build.
- `make run` sets `AUTH_DISABLED=true` for local runs only. Without it the
  service refuses to start until `AUTH_*` is set. (With `-auth none` there is
  no authentication to switch off.)

### Interactive prompts

With a terminal on stdin, no `-module` and no `-yes`, `zen new` asks for
the values one question at a time, like a survey: each question shows its
default, and once answered it is echoed on one line before the next one.
Questions whose flag you gave are skipped, so `zen new service -db mysql`
asks everything but the database. The order is:

1. module path, name, output directory and description. The output
   directory is a choice: "A new directory", which then asks for its name, or
   "The current directory", which writes `cmd/`, `internal/` and the rest
   straight into it. The description may stay empty;
2. `service` only: database, optional features, message broker (only
   with `pubsub`) and token verification. Optional features has a "None"
   entry (selecting nothing means none too), and token verification
   can be "None: no authentication, every caller is anonymous";
3. a last "Create the project in <dir>?"; answer no and nothing is
   written (not asked with `-dry-run`).

Each answer is checked as you give it: an invalid name, a module path that
`module.CheckPath` refuses or a non-empty directory is reported at once.
Spaces around a typed answer are dropped; `-dir` given as a flag with spaces
at its start or end is refused rather than creating a directory named so.
The features list offers only what the chosen database supports (`outbox`
with PostgreSQL, `jobs` and `webhooks` with a SQL database), refuses
`outbox` without `pubsub` and `webhooks` without `jobs`, and adds `redis`
with a note when you pick `lease` or `cache`. Ctrl+C cancels without
writing anything.

Without a terminal, or with `-yes`, it uses flags only and fails on
missing or invalid values. Use `-yes` in scripts and CI. With `-module`
it uses flags only too, so the commands in Quick start never ask.

## Configuration

Run `zen new service -h` or `zen new mcp -h` for the same list.

### Flags of both templates

| Flag | Default | When to change it |
|---|---|---|
| `-module` | (required) | Always. The Go module path, checked with `module.CheckPath` |
| `-dir` | last element of `-module` | To write somewhere else, or `.` to generate into the current directory with no folder of its own. It must not exist or must be empty (`.git`, `.idea`, `.vscode` and `.DS_Store` do not count) |
| `-name` | last element of `-module` | When the module path ends in something else, for example `mcp-tickets` with name `tickets`. Lower-case letters, digits and dashes |
| `-description` | empty | One line for the README |
| `-kitchen-version` | `main` | A semantic version (`v0.1.0`) to require that release, or a branch or commit. A branch or commit is not written into `go.mod`: zen runs `go get <module>@<ref>` for each kitchen module, which records a pseudo-version of that commit |
| `-yes` | `false` | Never prompt; use flags only |

### `zen new service` only

| Flag | Default | When to change it |
|---|---|---|
| `-db` | `postgres` | `mysql` for MySQL (`mysqlx`, database/sql, sqlc, goose; `internal/repository/mysql/`). `none` for a service without a database: an in-memory repository, no `migrations/`, `sqlc.yaml` or `internal/bootstrap/migrate.go` |
| `-auth` | `jwks` | `introspection` for opaque tokens checked at an RFC 7662 endpoint (`auth.NewIntrospection`, cached; shared through Redis with `-with redis`), or `none` for a service without authentication: no `AUTH_*` settings and every caller is anonymous. Use `none` only behind a gateway or mesh that authenticates |
| `-no-generate` | `false` | Skip `go mod tidy` and `buf generate`, for example offline or in a sandbox. The CLI prints the steps to run by hand |
| `-with` | | Comma-separated optional features, see below |
| `-dry-run` | `false` | List the files that would be generated, marking the managed ones; write nothing |
| `-pubsub` | `gcp` | Message broker with `-with pubsub`: `gcp` (Google Cloud Pub/Sub), `kafka` or `sqs`. Refused without `-with pubsub` |

Each `-with` feature wires one kitchen package, with its configuration,
readiness check, local container in `compose.yaml` and tests:

| Feature | Package | What it adds |
|---|---|---|
| `redis` | `redisx`, `ratelimit/redis` | A Redis client (TLS by default) with a readiness check; rate limits shared by every instance |
| `cache` | `cache` | A read-through Redis cache in front of the item repository (`internal/repository/cached`, `CACHE_TTL`). Adds `redis` |
| `lease` | `lease`, `lease/redis` | Periodic jobs in the worker (`internal/scheduler`), each on one replica at a time. Adds `redis` |
| `pubsub` | `pubsub` and the broker adapter | An `ItemCreated` event per new item (wire format in `internal/events`, published by `internal/producers`), a consumer in the worker (`internal/subscribers`) |
| `outbox` | `pubsub/outbox/pgx` | The event is written in the item's transaction and the worker relays it. Needs `-db postgres` and `pubsub` |
| `jobs` | `jobs`, `jobs/pgx` or `jobs/mysql` | Durable background tasks in the service's database (`internal/scheduler`, the `jobs` table migration, `JOBS_WORKERS`): enqueue in a transaction, retries with backoff, periodic runs once across replicas. Needs `-db postgres` or `-db mysql` |
| `webhooks` | `webhook/delivery` | Webhooks sent to customers' endpoints (`internal/producers`, `WEBHOOK_DELIVERY_*`): one job per message and endpoint in its own queue, signed (Standard Webhooks), SSRF guard on, retried for about 17 hours. Implement `producers.WebhookEndpoints` with your endpoints table. Needs `jobs` |

With `pubsub`, `lease` or `jobs` the binary gets a `worker` command (`server
worker`): deploy it from the same image as a second Deployment.

What `-name` controls in a service: the proto package (dashes become
underscores, so `edge-gw` gives `proto/edge_gw/v1/`), the telemetry service
name and the default `ERROR_DOMAIN`. The example domain is always `item`
(`ItemService`); add others with `zen add domain`.

### `zen new mcp` only

| Flag | Default | When to change it |
|---|---|---|
| `-mcpkit-version` | `main` | Same as `-kitchen-version`, for `github.com/dungnh3/kitchen/mcpkit` |

In an MCP server, `-name` is the server name reported to clients and the
telemetry service name.

### Examples

```bash
# No database, custom name and directory.
zen new service -module example.com/team/edge-gateway -name edge-gw -dir ./edge -db none -yes

# Kafka events without a database, plus periodic jobs.
zen new service -module example.com/team/notify -db none -with pubsub,lease -pubsub kafka -yes

# Into the current directory (an empty one, or one that only has .git or IDE folders).
zen new service -module example.com/team/orders -dir . -yes
```

## What you get

### `zen new service`

The exact trees are in [testdata/golden](testdata/golden):
`service-postgres` and `service-nodb` (no features), `service-events`
(Postgres, `lease,pubsub,outbox`, Pub/Sub), `service-kafka` (no database,
`pubsub`, Kafka), `service-sqs` (Postgres, `redis,pubsub`, SQS),
`service-jobs` (Postgres, `jobs,webhooks`) and `service-mysql` (MySQL,
`cache,jobs,webhooks`, `-auth introspection`).

| Path | What |
|---|---|
| `proto/<name>/v1/item_service.proto` | The API: an AIP CRUD example (Get, List, Create, Delete), protovalidate rules, REST mapping |
| `pb/` | Generated by `make generate` (protobuf, grpc, gateway, OpenAPI in `pb/openapi/`); committed |
| `cmd/server/main.go` | `log.Setup`, config, then `serve`, `worker` (with `pubsub`, `lease` or `jobs`) or `migrate up\|down\|status` |
| `config/` | Environment config (caarlos0/env); `ValidateServer` enforces auth and the settings of each dependency |
| `internal/bootstrap/deps.go` | Opens and closes what the server and the worker share: telemetry, database, Redis, broker, clients; readiness checks |
| `internal/bootstrap/bootstrap.go` | Wiring of `serve`: per domain a repository, its use cases and its service; i18n + errs, rate limits, auth, admin port, server |
| `internal/bootstrap/worker.go` | Wiring of `worker`: subscribers, outbox relay, jobs, tasks, admin port (with `pubsub`, `lease` or `jobs`) |
| `internal/bootstrap/jobs.go` | The job client and runner (`jobs`) |
| `internal/bootstrap/redis.go`, `broker.go` | `redisx.Open`; the broker client handed to the kitchen adapter (with `redis`, `pubsub`) |
| `internal/bootstrap/migrate.go` | goose migrations through kitchen `migrate`, with an advisory lock |
| `internal/bootstrap/bootstrap_test.go` | Integration test of the whole service on random ports (Postgres via testcontainers) |
| `internal/domain/` | The types and business rules, one file per domain (`item.go`): plain Go, no struct tags, no transport or storage imports |
| `internal/usecases/` | What the service does: one type per domain (`usecases.Items`: `Get`, `List`, `Create`, `Delete`) and its unit tests on `memstore`; `ports.go` holds the interfaces the adapters implement (`ItemsRepository`, and `ItemEvents` with `pubsub` without `outbox`) |
| `internal/services/` | The gRPC and REST handlers, one file per domain (`item_service.go`: proto to domain and back, opaque page tokens); received webhooks, one `webhook_<name>.go` per `zen add webhook` |
| `internal/repository/` | The repositories: `memstore`, and `postgres` or `mysql` with `queries/<domain>.sql` and sqlc output (`sqlcdb`, committed); `cached` with `cache` |
| `internal/events/` | The events on the wire (`ItemCreated`, JSON), shared by the producers, the subscribers and the outbox (`pubsub`) |
| `internal/producers/` | What the service sends: `ItemEvents` (`pubsub` without `outbox`); sent webhooks: `WebhookDeliveries` builds the jobs, `WebhookEndpoints` looks endpoints up, `NewWebhookWorker` is registered by the jobs runner (`webhooks`) |
| `internal/subscribers/` | The event handlers of the worker (`pubsub`) |
| `internal/scheduler/` | Periodic jobs (`Job`, `RunJobs`, `HeartbeatJob`; `lease`) and background tasks (typed args and workers, registered in `RegisterTasks` and scheduled in `PeriodicTasks`; `jobs`) |
| `internal/external/` | Clients of other services, one package per `zen add client` (`Open` makes the `grpcx` connection) |
| `migrations/` | goose SQL, embedded in the binary; `00002_create_outbox.sql` with `outbox`, and the `jobs` table with `jobs` (the number after the outbox's) |
| `compose.yaml` | Local Postgres, Redis and broker (emulator) for `make up` |
| `.zen.yaml` | How the project was generated and the hash of each managed file; read by `zen check` |
| `docs/ENV.md` | Every environment variable and what production needs |
| `buf.yaml`, `buf.lock`, `buf.gen.yaml`, `sqlc.yaml` | Code generation; protoc plugins are `tool` deps in `go.mod` |
| `Dockerfile`, `Makefile`, `.golangci.yml`, `.github/` | Build, tasks, lint rules and a PR template |

The generated `docs/ENV.md` lists every environment variable with its
default. Read it first; this file does not repeat it.

### `zen new mcp`

The exact tree is in [testdata/golden/default](testdata/golden/default)
and [testdata/golden/named](testdata/golden/named).

| Path | What |
|---|---|
| `cmd/server/main.go` | `log.Setup` (stderr), config, `otelx/sdk`, mcpkit, then HTTP on kitchen `server` or stdio |
| `config/` | Environment config (stdlib), validated: https resource URL, issuers required with auth |
| `internal/tools/` | A typed example tool (`greet`) and its test with the `mcpkittest` in-memory client |
| `Dockerfile`, `Makefile`, `.golangci.yml` | Build, tasks, lint rules |

## Managed files and `zen check`

zen owns a few files of a generated service: `.golangci.yml` (the D5/D7
rules), `Dockerfile`, `.dockerignore` and `buf.gen.yaml`. They start with a "Managed by zen" header, and
`.zen.yaml` records the answers used to generate the project and the
sha256 of each managed file. Every other file belongs to the project.

```bash
zen check            # in the project; or: make check
zen check -write     # update the unedited managed files to the current template
```

| Finding | Result |
|---|---|
| A managed file was edited or deleted | Error, exit 1. Restore it, or remove it from `managed` in `.zen.yaml` to own it |
| The current template writes a managed file differently | Warning; `-write` updates it and the hash |
| A managed file is new in the template and absent from the project | Warning; `-write` creates it |
| A newer zen is released | Warning with the command to run (skipped with `-offline` or when the module proxy is unreachable) |

`-write` never touches an edited file. `make check` runs `zen check` at the
version that generated the project, so it fails on hand edits but not on a
new zen release. The generated projects have no CI workflow: add
`make check` to your own pipeline.

| Flag | Default | When to change it |
|---|---|---|
| `-dir` | `.` | To check another directory |
| `-write` | `false` | To update the managed files to the current template |
| `-offline` | `false` | To skip the lookup of the latest zen version |

Seeded files (code, README, Makefile, `compose.yaml`, `docs/ENV.md`) are
not compared; there is no upgrade of seeded files yet.

## Integration with kitchen

Both templates wire the same packages the same way. Read the generated
files rather than copies here:

- **Logging.** `main` calls `log.OptionsFromEnv` and `log.Setup` before
  anything else, then passes the `*log.Logger` down. The service logs to
  stdout. The MCP server logs to stderr, because stdout carries the
  protocol in stdio mode. `LOG_LEVEL`, `LOG_FORMAT`, `LOG_SCHEMA` and
  `LOG_OUTPUT` configure it.
- **Server.** The service builds `server.New` with `WithServices`,
  `WithErrors`, `WithRateLimit`, `WithAuth`, readiness checks and an
  optional admin port. The MCP server mounts `srv.Service("/mcp")` on an
  HTTP-only `server` (`server.WithGRPCAddr("")`). See
  [server/USAGE.md](../server/USAGE.md) and
  [mcpkit/USAGE.md](../mcpkit/USAGE.md).
- **Telemetry.** `otelx/sdk.Setup` exports over OTLP only when
  `OTEL_EXPORTER_OTLP_ENDPOINT` is set. The service also serves Prometheus
  `/metrics` on `ADMIN_ADDR` through `otelx/prometheus`, and sets
  `IgnoreRemoteSampled` so callers cannot force sampling.
- **Errors.** Return `errs` errors from methods and tools. The service maps
  them to the same `google.rpc.Status` on gRPC and the AIP-193 JSON error on
  REST, localized by `i18n`. In a tool, only the message of an `errs` error
  reaches the model; any other error is logged and becomes "internal
  error".
- **Auth.** The service verifies JWTs with `auth.NewJWKS`, or with
  `-auth introspection` opaque tokens with `auth.NewIntrospection` and
  `auth.RFC7662`; both are fail-closed. The MCP server enables auth when `MCP_RESOURCE_URL` is set.
- **Database.** The service opens Postgres with `pgx.Open` (TLS required
  unless the URL sets `sslmode`, UTC session time zone) and maps errors
  with `pgx.MapError`, or MySQL with `mysqlx.Open` (TLS required unless the
  DSN sets `tls`) and `mysqlx.MapError`. Migrations run through
  `migrate.NewPostgres` (advisory lock) or `migrate.NewMySQL` (lock table).
- **Cache.** `cache.New` on the Redis client; `cached.Items` serves
  `GetItem` through `GetOrLoad` and deletes the entry after `DeleteItem`.
- **Redis.** `redisx.Open` with TLS unless `REDIS_TLS=false`; the client
  backs the shared rate limits (`ratelimit/redis`) and the job leases
  (`lease/redis`). See [redisx](../redisx) and [lease](../lease).
- **Events.** The service publishes through a `pubsub.Publisher` from the
  broker adapter (`pubsub/gcp`, `pubsub/kafka`, `pubsub/sqs`). Without
  `outbox` the use case publishes through the `ItemEvents` port
  (`internal/producers`) after the item is stored and logs a failed publish;
  with `outbox` it writes the event in the item's transaction
  (`outboxpgx.Store.Enqueue`) and the worker relays it. The worker consumes
  with `pubsub.NewSubscriber` and a `pubsub.JSON` handler; on Kafka a poison
  message goes to a dead-letter topic after `PUBSUB_MAX_DELIVERY_ATTEMPTS`.
  See [pubsub/USAGE.md](../pubsub/USAGE.md).
- **Jobs.** Each job runs under its own `lease.Elector`, so one replica
  runs it at a time; a run is cancelled when the lease is lost.
- **Tasks.** With `jobs`, `internal/scheduler` holds typed tasks stored in the
  `jobs` table. Insert one in the transaction of the change that needs it
  (`client.InsertTx`) and the worker runs it with retries and backoff; a
  task with an interval also runs on a schedule, once across all worker
  replicas, with no Redis. A task can run twice, so it must be idempotent.
  See [jobs/USAGE.md](../jobs/USAGE.md).
- **Webhooks.** With `webhooks`, `producers.WebhookDeliveries` returns the jobs of
  one event for its endpoints; insert them with `InsertManyTx` in the
  transaction of the change. Received webhooks come from `zen add webhook`.
  Both use the Standard Webhooks format; see
  [webhook/USAGE.md](../webhook/USAGE.md).
- **Lint.** `.golangci.yml` mirrors the repo's D5/D7 rules with depguard,
  forbidigo and sloglint. It denies `log/slog`, raw Redis, SQL, HTTP and gRPC
  clients, `http.Server`, `status.New`, OTel SDK setup and so on. Tests may
  use the libraries directly. Keep the file when you change the project.
- **Layers.** Dependencies point inwards, to `internal/domain`, and
  depguard enforces it outside tests: `domain` imports nothing of the
  service and no transport, storage or broker; `usecases` imports only
  `domain` (no `pb`, `config`, adapters, gRPC, SQL, Redis or pubsub) and
  reaches the outside through the interfaces in `ports.go`; the handlers
  (`services`, `subscribers`) call `usecases` and never a repository,
  producer or client; the adapters (`repository`, `producers`, `external`)
  never call a handler; only `main` imports `bootstrap`, which wires
  everything.

## `zen add`

Run it in a generated service; it reads `.zen.yaml` for the module,
database and features. Names are lower-case words separated by dashes.

With a terminal, a missing kind or name starts the questions: `zen add`
alone asks what to add, offering only the kinds the service was generated
for (`consumer` with `pubsub`, `job` with `lease`, `task` with `jobs`),
then the name, then the kind's flags you did not give (`-plural` for a
domain, `-every` for a job or a task). `zen add job cleanup` asks nothing.
Without a terminal a missing name is a usage error.

```bash
zen add domain order-item          # or: -plural people for an irregular plural
zen add consumer payments          # needs -with pubsub
zen add job cleanup -every 5m      # needs -with lease
zen add task send-email            # needs -with jobs; add -every 1h to run it on a schedule
zen add client billing             # a gRPC client of the billing service
zen add webhook payments           # a receiver of signed webhooks on POST /webhooks/payments
```

| Command | Writes | Changes |
|---|---|---|
| `add domain <name>` | `proto/<pkg>/v1/<name>_service.proto` (same proto package; CRUD with protovalidate and REST at `/v1/<plural>`), `internal/domain/<name>.go`, `internal/usecases/<name>.go` and test, `internal/services/<name>_service.go` and test, `internal/repository/memstore/<name>.go`, and with Postgres `repository/postgres/<name>.go`, `postgres/queries/<name>.sql` and the next migration | `internal/usecases/ports.go` (the repository interface), `internal/bootstrap/bootstrap.go` (repository, use cases and service); then runs `buf generate` and `sqlc generate` (`-no-generate` to skip) |
| `add consumer <name>` | `internal/subscribers/<name>.go` (a `pubsub.JSON` handler over a message type to adapt) and test | `config.go` (a `PUBSUB_<NAME>_*` subscription, validated), `worker.go` (subscribe), the tests' config, `docs/ENV.md`, the `Makefile` local settings and the topic, subscription or queue that `make up` creates |
| `add job <name>` | `internal/scheduler/<name>_job.go` (`<Name>Job`) and test | `worker.go` (the job list) |
| `add task <name>` | `internal/scheduler/<name>_task.go` (typed args `<Name>Task`, its worker, `Register<Name>Task`, and `<Name>TaskEvery` with `-every`) and test | `internal/scheduler/tasks.go` (`RegisterTasks`, and `PeriodicTasks` with `-every`) |
| `add client <name>` | `internal/external/<name>/conn.go` (package `<name>` without dashes; `Open` makes a `grpcx.Conn`: TLS with the system roots or `<NAME>_CA_FILE`, plaintext only with `<NAME>_INSECURE=true`, the service's logger and telemetry, `<NAME>_TIMEOUT`, the circuit breaker on) and test | `config.go` (a `config.Client` under `Clients` with `<NAME>_ADDR` required, validated), `deps.go` (the `d.<name>` field, opened with `<name>.Open` with the other dependencies and closed after them), the tests' config, `docs/ENV.md` and the `Makefile` local settings |
| `add webhook <name>` | `internal/services/webhook_<name>.go` (`<Name>Webhook`, a `server.Service` with the route `POST /webhooks/<name>` behind `webhook.NewMiddleware`: signature, 1 MiB body limit, and with `redis` one run per message id) and test; `internal/services/webhook.go` the first time | `config.go` (a `config.Webhook` under `Webhooks` with `<NAME>_WEBHOOK_SECRET` required and parsed), `bootstrap.go` (the receiver, and its route in `webhookRoutes`, which the authenticator lets through), the tests' config, `docs/ENV.md` and the `Makefile` local secret |

Changes go before marker comments such as `// zen:services` in the
generated files; keep the markers. Every file and marker is checked before
anything is written: an existing file, a taken name or a missing marker
stops the command and changes nothing, with the error naming the file. The
names of the services, stores, consumers and jobs come from `<name>`, so
`order-item` gives `OrderItemService`, `store.OrderItems`, the table
`order_items` and the REST collection `/v1/orderItems`.

| Flag | Commands | Default | Meaning |
|---|---|---|---|
| `-dir` | all | `.` | Project directory |
| `-plural` | `domain` | regular English plural | Plural for an irregular noun, for example `-plural people` |
| `-no-generate` | `domain` | `false` | Skip `buf generate` and `sqlc generate`; run `make generate` later |
| `-every` | `job` | `1m` | Time between two runs |
| `-every` | `task` | none | Also run the task on a schedule: time between two runs (at least `1s`, counted from the Unix epoch) |

`zen add client` does not touch readiness: the connection is made on the
first call, so the service starts and stays ready while the downstream is
down, and calls fail with `Unavailable` instead. Build the downstream's
generated client from `d.<name>` (for example
`billingv1.NewBillingServiceClient(d.billing)`) and pass it to your
services. The `Makefile` points it at `localhost:10001` in plaintext for
`make run`; change the port to your local server. Names that would clash
with the service's own settings (`redis`, `db`, `grpc`, `auth`, ...) are
refused. See [grpcx/USAGE.md](../grpcx/USAGE.md) for the defaults.

Add an RPC to an existing service, or a migration, by hand: see below.
`buf` and `goose` already do those, so there is no `zen add rpc` or
`zen add migration`.

## Advanced

### Add an RPC to a service

1. Edit `proto/<name>/v1/*.proto`. Validation rules go in the proto file;
   `server` enforces them before your method runs.
2. With Postgres, add a migration in `migrations/` and queries in
   `internal/repository/postgres/queries/<domain>.sql`, and the method on
   the domain's repository interface in `internal/usecases/ports.go`.
3. Run `make generate`. It runs `buf generate` and `sqlc generate`.
4. Add the use case to the domain's type in `internal/usecases`, then the
   handler in `internal/services` that maps proto to domain and calls it.
5. Run `make lint` (golangci-lint, `buf lint`, `sqlc vet`) and
   `make breaking` to compare the API with `main`.

`pb/` and `sqlcdb/` are committed. Run `make generate` in your pipeline and
fail if `git diff` is not empty. A new gRPC service type is registered in the `svcs` list
of `internal/bootstrap/bootstrap.go` (`zen add domain` does it for you):

```go
svcs := []server.Service{
	services.NewItemService(usecases.NewItems(items)),
	// zen:services
}
```

### Consumers, jobs and tasks

Task workers must be idempotent too: a task can run twice. Keep a task's
`Kind` stable while jobs of it are queued.

Consumer handlers must be idempotent: return `nil` to ack, an error to
retry and `pubsub.Permanent(err)` to dead-letter. Keep a job's `Name`
stable (it names the lease) and stop the run when its context is
cancelled.

### Run the dependencies locally

`make up` starts `compose.yaml` and waits for it: Postgres, Redis and the
broker of `-pubsub` (Pub/Sub emulator, Kafka, or an SQS-compatible queue
server). It also creates the topic and subscription (Pub/Sub), the topics
(Kafka) or the queue (SQS). `make run` and `make run-worker` point the
service at them; `make down` stops them. Production creates topics,
subscriptions and queues with its infrastructure tool, never the service.

### Add a tool to an MCP server

Add a typed input struct, an output struct and a handler in
`internal/tools`, and register it in `Register`. The JSON schema comes from
the `json` and `jsonschema` tags, and input is validated before the
handler runs. From the generated `tools.go`:

```go
mcpkit.AddTool(srv, &mcp.Tool{
	Name:        "greet",
	Description: "Return a greeting for the given name.",
	Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
}, greet)
```

Test it the way `tools_test.go` does: `mcpkittest.Connect(t, srv, "")`
gives an in-memory client.

### Migrations

```bash
make migrate-up         # or: server migrate up, as a deploy step or init container
make migrate-down       # roll back the last one
make migrate-status
```

`make run` sets `DB_MIGRATE_ON_START=true`. In production keep it `false`
and run `server migrate up` as a separate step. The worker never migrates:
start it after the migrations. Add a migration with
`goose create <name> sql` or by hand as `NNNNN_name.sql` in `migrations/`.

### Add a database to a `-db none` service

The simplest way is to generate a second project with `-db postgres` (or
`-db mysql`) and copy `internal/bootstrap/migrate.go`, `internal/repository/postgres/`
(or `mysql/`), `migrations/`, `sqlc.yaml`, and the `Database` config
and `openDB` wiring from [service-postgres](testdata/golden/service-postgres)
(or [service-mysql](testdata/golden/service-mysql)).

For MongoDB there is no template. Implement the repository interfaces of
`internal/usecases/ports.go` in `internal/repository/mongo` and open the
client in `internal/bootstrap` with `mongox.Open`; never call the driver
directly (the lint config denies it). See [mongox](../mongox).

### Auth

A service needs `AUTH_ISSUER`, `AUTH_JWKS_URL` (https, http only for
localhost) and `AUTH_AUDIENCE`. An unreachable JWKS stops startup. Only
`/grpc.health.v1.Health/` is public. To require scopes per method, set
`Authorizer: auth.RequireScopes(...)` in the `auth.Config` built by
`newAuthenticator` in `internal/bootstrap/bootstrap.go`.

With `-auth introspection` a service needs `AUTH_INTROSPECTION_URL` (https,
http only for localhost), `AUTH_CLIENT_ID`, `AUTH_CLIENT_SECRET` and
`AUTH_AUDIENCE`; with Redis also `AUTH_INTROSPECTION_CACHE_KEY` (at least 32
random bytes, the same on every instance). Answers are cached for up to
30s, so a revoked token stops working within that time. An unreachable
endpoint makes requests fail with 503, never pass. JWT access tokens are
rejected in this mode; use `-auth jwks` for them.

> `AUTH_DISABLED=true` makes every caller anonymous. It exists for local
> runs and tests only, and the service refuses it when `APP_ENV=production`.
> Do not set it in a shared environment.

An MCP server turns auth on with `MCP_RESOURCE_URL` (the public https URL
of `/mcp`) and `MCP_AUTH_SERVERS`. The template uses `mcpkit.PassThrough()`:
the bearer token is the upstream API's OAuth token, and tools read it with
`mcpkit.TokenFrom(ctx)`. To verify tokens from your own identity provider,
build a verifier with kitchen `auth` and pass it through `mcpkit.Verifier`.
In stdio mode the upstream token comes from `UPSTREAM_TOKEN`.

### Telemetry

| Variable | Effect |
|---|---|
| `OTEL_EXPORTER_OTLP_ENDPOINT` | Turns on OTLP export of traces (and metrics, logs) |
| other `OTEL_*` | Standard OpenTelemetry settings, read by `otelx/sdk` |
| `ADMIN_ADDR` (service) | Private admin port: `/readyz` with details, `/version`, Prometheus `/metrics`, `/debug/pprof/` |

Keep `ADMIN_ADDR` off the public network.

### Following main, or a release

By default the kitchen modules follow `main`. `go.mod` cannot hold a branch,
so zen leaves the kitchen requirements out of it and runs, for the modules
the project uses:

```bash
go get github.com/dungnh3/kitchen@main github.com/dungnh3/kitchen/auth@main ...
```

`go.mod` then pins the pseudo-version of the commit `main` had at that
moment. It does not follow later commits: run the same `go get` again, or
`go get -u github.com/dungnh3/kitchen/...@main`, to move it. With
`-no-generate` (and for `zen new mcp`) zen prints the `go get` line as a
next step. `make check` runs `zen check` at the same ref.

Pass `-kitchen-version v0.1.0` (and `-mcpkit-version`) to require a release.
That needs the release to exist: kitchen publishes its modules as tags in
the order of D1 in `docs/decisions.md`, and a branch needs the tags its
submodules require too (`go get` fails with "requires
github.com/dungnh3/kitchen@v0.1.0, not ...@main" before the first tag).
Private repositories need `GOPRIVATE=github.com/dungnh3`.

To build against a local checkout, add a `replace` for each kitchen module
the project requires, then tidy:

```bash
go mod edit -replace github.com/dungnh3/kitchen=../kitchen
go mod tidy
```

## Testing

The generated projects:

- `make test` runs `go test -race -count=1 ./...`.
- The service's integration test starts the whole service on random ports
  and, with Postgres, a database through testcontainers. It needs Docker.
  With a worker it also runs the worker; Redis is miniredis and the broker
  is the in-memory `pubsub/memory`, so it checks that creating an item
  publishes its event (through the outbox with `outbox`).
- `memstore` is the fake for the store interfaces; there are no mocks to
  generate.
- Config tests cover the environment parsing and validation.
- Lint: `make lint` runs golangci-lint v2.15.0 with `go run` in both
  generated projects, so nothing has to be installed.

The generator itself, from `zen`:

```bash
go test ./...            # golden files, validation, exit codes, generated builds
go test -short ./...     # skip the builds of generated projects (no network)
go test ./... -update    # rewrite testdata/golden after a template change
```

The check tests generate a service and edit, delete, own and age its
managed files; the build tests also run `zen check` on every generated
service after code generation. The add tests compare what `zen add`
writes with `testdata/golden/add-*`, check every refusal, and that a missing
marker writes nothing; the build tests run the adds on the events, Kafka,
SQS and MySQL services (two clients on MySQL) before building them.

The build tests generate every golden variant, build, vet, test and lint
them. They need the network and, for the service, Docker. A matrix test
renders every valid combination of `-db`, `-with` and `-pubsub` and checks
the file set. Review a golden diff the way you would review real code.

## Production checklist

- Set `APP_ENV=production` so unsafe settings such as `AUTH_DISABLED` are
  refused.
- Set `AUTH_ISSUER`, `AUTH_JWKS_URL` and `AUTH_AUDIENCE`; never
  `AUTH_DISABLED`.
- Use a TLS `DB_URL`; `sslmode=disable` is for the local database only.
- Run `server migrate up` as a deploy step; keep `DB_MIGRATE_ON_START=false`.
- Set `TRUSTED_PROXIES` to the CIDRs of your load balancer, so rate limits
  see the real client IP. For several instances, generate with
  `-with redis` (or pass a `ratelimit/redis` store as
  `ratelimit.Config.Store`).
- Deploy `server worker` as its own Deployment with `ADMIN_ADDR` set, and
  point its probes at the admin port.
- Create topics, subscriptions and queues (with their dead-letter
  policies) with your infrastructure tool; follow the Production section of
  the generated `docs/ENV.md`.
- Keep `ADMIN_ADDR` private, and point the probes at `/livez` and `/readyz`.
- For an MCP server over HTTP, set `MCP_RESOURCE_URL` and
  `MCP_AUTH_SERVERS`, and list browser origins in `MCP_ALLOWED_ORIGINS`.
- Keep `.golangci.yml`; `zen check` fails when a managed file is edited.
- `make docker` builds a distroless nonroot image. For private modules pass
  `--build-arg GOPRIVATE=...` and `--secret id=netrc,src=$HOME/.netrc`.

## Migrating from the old kitchen

The old generators (the interactive MCP scaffolder, the service scaffolder
and `gen`) are replaced by `zen new mcp` and `zen new service`;
`gen` has no replacement. See
[docs/migration/codegen-mcp.md](../docs/migration/codegen-mcp.md).
