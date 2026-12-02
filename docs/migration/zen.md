# Migration: zen (`zen new`, `zen check`)

Changes to the flags, the questions and the generated output of `zen`.
Generated projects are copied into production, so their content is a
contract with the teams that own them. This file lists every change that
can affect a project generated before it, and what to do.

Background: [docs/migration/codegen-mcp.md](codegen-mcp.md) (§5 and §6) for
the scaffolders themselves, and [zen/USAGE.md](../../zen/USAGE.md) for the
current behaviour.

## 1. CI workflow removed

zen no longer generates a CI workflow, and no longer asks about one. This
is temporary; it comes back when the owner decides how CI should be
generated.

| Before | Now |
|---|---|
| `-ci standalone\|reusable` | removed; passing it fails with "flag provided but not defined" |
| `-ci-workflow owner/repo/.github/workflows/f.yml@<sha>` | removed |
| Survey: "CI workflow", "Reusable workflow" | removed |
| `.github/workflows/ci.yml` in `new service` and `new mcp` | not generated |
| `.github/pull_request_template.md` (service) | unchanged |
| `ci.yml` in the managed files of `zen check` | no longer managed |
| `ci:` and `ci_workflow:` in `.zen.yaml` | no longer written |

Scripts that pass `-ci` or `-ci-workflow` must drop them.

### Projects generated before this change

`.zen.yaml` is decoded strictly, so `zen check` now fails on an old
manifest with a `field ci not found` error. For each existing service:

1. Remove the `ci:` and `ci_workflow:` lines from `answers` in `.zen.yaml`.
2. Remove `.github/workflows/ci.yml` from `managed` in `.zen.yaml`. If you
   do not, `zen check` only warns that the template no longer generates
   it; the file itself is yours and stays.
3. Keep the workflow, or replace it. A standalone workflow that ran
   `zen check` keeps working, since `make check` is unchanged. If you used
   `-ci reusable`, nothing else changes.

Without a CI workflow, run `make check` (it runs `zen check`) and
`make generate` followed by `git diff --exit-code` in your own pipeline.

## 2. Output directory: `-dir .`

`-dir .` generates straight into the current directory: `cmd/`,
`internal/`, `config/` and the rest, with no folder of their own. It worked
before only when the directory was completely empty and was not offered by
the survey.

| Before | Now |
|---|---|
| Survey: "Output directory" (a text input, default last element of the module) | "Output directory" is a choice: "A new directory" (then "Directory name") or "The current directory" |
| A directory holding only `.git` was "not empty" | `.git`, `.idea`, `.vscode` and `.DS_Store` do not count; any other entry still does |
| Next steps always printed `cd <dir>` | No `cd` line when the directory is `.` |

zen still refuses to write into a directory that holds anything else, and
never overwrites a file.

## 3. Description is empty by default

| Before | Now |
|---|---|
| `-description` default `A gRPC and REST service.` / `An MCP server.` | empty |
| README line under the title always present | printed only when a description is given |

An existing project is not affected: `.zen.yaml` keeps the description it
was generated with, and no managed file contains it.

## 4. `-auth none`: a service without authentication

New value of `-auth`, and a new entry of the survey question "Token
verification". The default is still `jwks`, so a service has no
authentication only when it is asked for.

With `-auth none` the generated service:

- has no `Auth` section in `config/` and reads no `AUTH_*` variable;
- does not import or require the kitchen `auth` module, and
  `internal/bootstrap` wires no authenticator: every caller is anonymous;
- has no `auth` subtest in the integration test and no auth cases in the
  config tests;
- says so in its README, and `docs/ENV.md` lists no `AUTH_*` variable;
- keeps `webhookRoutes` in `internal/bootstrap` (`zen add webhook` fills
  it) with a `//nolint:unused`, since only the authenticator reads it.

The auth defaults of the library are unchanged: `auth` still denies by
default. `-auth none` omits the package instead of weakening it. Use it
only behind a gateway or mesh that authenticates, and add `auth` before
exposing the service directly.

The manifest records `auth: none`. `zen check` renders the same service
from it.

## 5. Optional features: "None"

The survey question "Optional features" has a "None: no optional
features" entry. Selecting it, or selecting nothing, generates a service
without optional features. It cannot be combined with other features. The
flag `-with ""` already did this; its behaviour is unchanged.

## 6. Survey order

Questions are asked one at a time. A question whose flag was given is
skipped. The order now is:

1. Go module path
2. Name
3. Output directory (new directory or the current one), and its name
4. Description
5. `service` only: Database, Optional features, Message broker (only with
   `pubsub`), Token verification
6. "Create the project in `<dir>`?"

The ids that scripted tests use change: `location` is new, and `ci` and
`ci-workflow` are gone.

## 7. Golden files

`testdata/golden/standalone` is now `default` and `testdata/golden/reusable`
is now `named` (the MCP cases). `service-nodb` is generated with
`-auth none` and no description. Regenerate with
`cd zen && go test ./... -update` after changing a template.

## 8. Kitchen modules follow `main` by default

`-kitchen-version` and `-mcpkit-version` default to `main` instead of
`v0.1.0`, and accept a branch or a commit as well as a semantic version.

| Before | Now |
|---|---|
| `go.mod` requires `github.com/dungnh3/kitchen... v0.1.0` | With a branch or commit, `go.mod` has no kitchen requirement until `go get <module>@<ref>` adds it as a pseudo-version. With a release, unchanged |
| `zen new service` ran `go mod tidy -e`, `buf generate`, `go mod tidy` | Runs `go get <kitchen modules>@<ref>` first when the version is a branch or commit |
| `zen new mcp` printed `go mod tidy` as the first step | Prints the `go get` line first in that case |
| `Makefile` and README ran `zen@v0.1.0` | `zen@<ref>` when this CLI is not a release and the project follows a branch |
| `.zen.yaml` `kitchen_version: v0.1.0` | `kitchen_version: main`; a project with a release keeps it |

Scripts that pass `-kitchen-version v0.1.0` are unchanged. Before kitchen
publishes its first tag, `go get <module>@main` fails because the
submodules' `go.mod` files require `github.com/dungnh3/kitchen v0.1.0`:
tag the modules in the order of D1 first.

An existing project is unaffected. To follow `main` in a project that
requires a release, run `go get github.com/dungnh3/kitchen@main` (and the
other kitchen modules it requires) and set `kitchen_version` in `.zen.yaml`.

