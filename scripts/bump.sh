#!/usr/bin/env bash
# Point every kitchen pin at one version, before "make tag".
#
# Rewrites:
#   - every "github.com/dungnh3/kitchen[/sub] vX" requirement in all go.mod files;
#   - zen's default version (defaultKitchenVersion in zen/main.go);
#   - zen's golden files (go test ./... -update).
# It does not tidy, commit, tag or push: the new tags do not exist yet, so
# "go mod tidy" would fail. After "make tag" and pushing, run "make tidy".
#
#   scripts/bump.sh                 # next patch after the latest core tag
#   BUMP=minor scripts/bump.sh
#   VERSION=v0.2.0 scripts/bump.sh
#   DRY_RUN=1 scripts/bump.sh       # list the lines that would change
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

VERSION=${VERSION:-$(PRINT_VERSION=1 scripts/tag.sh)}
[[ $VERSION =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]] || { echo "bad VERSION: $VERSION (want vX.Y.Z)" >&2; exit 2; }
echo "bumping kitchen pins to $VERSION"

pat='(github\.com/dungnh3/kitchen(/[A-Za-z0-9_./-]+)?) v[0-9][^ ]*'
mods=$(find . -name go.mod -not -path './.git/*' -not -path './.claude/*')

if [ -n "${DRY_RUN:-}" ]; then
  # shellcheck disable=SC2086
  grep -nE "$pat" $mods || true
  grep -n 'defaultKitchenVersion *=' zen/main.go || true
  exit 0
fi

for f in $mods; do
  # Only requirements carry a version; the "module" line does not match.
  sed -E -i.bak "s#^([[:space:]]*)$pat#\\1\\2 $VERSION#" "$f"
  rm -f "$f.bak"
done
sed -E -i.bak "s#^([[:space:]]*defaultKitchenVersion[[:space:]]*=[[:space:]]*)\"v[^\"]*\"#\1\"$VERSION\"#" zen/main.go
rm -f zen/main.go.bak

(cd zen && GOWORK=off go test -count=1 ./... -update >/dev/null)
echo "done. Review with: git diff --stat"
echo "next: commit, make tag VERSION=$VERSION, push the tags, then make tidy"
