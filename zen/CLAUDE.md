# zen: generator rules

`zen` generates gRPC + REST service servers (`zen new service`) from
`templates/service/`, in the layout of vulgen-service. The code it generates is
what teams copy into production, so templates must follow every kitchen rule
in the root `CLAUDE.md` and `docs/decisions.md`.

## What generated code must do

- Call `log.Setup` first in `main`.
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

## Template syntax

Templates use `{% %}` delimiters so they don't collide with Go's `{{ }}`.
Keep the template logic minimal; put decisions in Go code (helper methods
on `serviceParams` in `newservice.go`), not in the templates.

The design and the owner's decisions are in `docs/design/zen.md`. zen
generates services only; do not bring back `new mcp`, `add`, `check` or
`.zen.yaml` without asking the owner.
