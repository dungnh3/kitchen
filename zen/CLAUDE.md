# zen: generator rules

`zen` generates gRPC + REST service servers (`zen new service`) from
`templates/service/`, in the layout of vulgen-service. The code it generates is
what teams copy into production, so templates must follow every kitchen rule
in the root `CLAUDE.md` and `docs/decisions.md`.

## What generated code must do

- Start every binary with `bootstrap.Run`, which calls `log.Setup` first.
- Use the canonical packages (D7) and never raw libraries:
  - `server`
  - `errs`
  - `auth` (fail-closed)
  - `otelx/sdk`
  - `redisx`
  - `pgx` / `mysqlx`
  - `httpx`
  - others as they come up
- Ship a `.golangci.yml` with the same depguard/forbidigo D5/D7 rules as the
  repo, so generated services keep following them.

## Golden files

`testdata/golden/` holds the expected output for every variant. When you
change a template:

1. Regenerate the golden files with `go test ./... -update`.
2. Review the golden diff the way you would review real code.
3. Check that every generated variant builds, vets and lints:
   `go test -run TestGeneratedServiceBuilds ./...`.
4. When the change affects runtime behaviour (config, auth, Makefile,
   dependencies), run the variants for real against Docker:
   `ZEN_TEST_E2E=1 go test -run TestGeneratedServiceRuns ./...`
   (`ZEN_TEST_E2E_CASE=service-postgres` runs one).

## Template syntax

Templates use `{% %}` delimiters so they don't collide with Go's `{{ }}`.
Keep the template logic minimal; put decisions in Go code (helper methods
on `serviceParams` in `newservice.go`), not in the templates. Give an
optional dependency a file of its own (`internal/bootstrap/<dep>.go`,
listed in `fileRules`) rather than `{% if %}`
blocks in shared files. The configuration is the exception: it stays in one
`config/config.go`.

Generated code carries no examples and few comments: only what the code
cannot say (a security reason, a non-obvious contract). A comment that
repeats a name misleads readers and AI tools once the code changes.

The design and the owner's decisions are in `docs/design/zen.md`. zen
generates services only; do not bring back `new mcp`, `add`, `check` or
`.zen.yaml`, or the removed features, flags and files (see the 2026-12-09
revision in the design) without asking the owner.
