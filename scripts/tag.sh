#!/usr/bin/env bash
# Create the release tags for every module at one version, in the D1 tag order.
# Local only: it never pushes (the owner pushes tags by hand).
#
#   scripts/tag.sh                 # next patch after the latest core tag
#   BUMP=minor scripts/tag.sh      # next minor
#   VERSION=v0.2.0 scripts/tag.sh  # explicit
#   DRY_RUN=1 scripts/tag.sh       # print the tags, create nothing
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

latest=$(git tag --list 'v[0-9]*' --sort=-v:refname | head -n1)
latest=${latest:-v0.0.0}

if [ -z "${VERSION:-}" ]; then
  IFS=. read -r major minor patch <<<"${latest#v}"
  case "${BUMP:-patch}" in
    major) VERSION="v$((major + 1)).0.0" ;;
    minor) VERSION="v${major}.$((minor + 1)).0" ;;
    patch) VERSION="v${major}.${minor}.$((patch + 1))" ;;
    *) echo "BUMP must be major, minor or patch" >&2; exit 2 ;;
  esac
fi
[[ $VERSION =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]] || { echo "bad VERSION: $VERSION (want vX.Y.Z)" >&2; exit 2; }
[ -z "${PRINT_VERSION:-}" ] || { echo "$VERSION"; exit 0; }

if [ -z "${DRY_RUN:-}" ]; then
  [ -z "$(git status --porcelain)" ] || { echo "working tree is not clean; commit first" >&2; exit 1; }
fi

# Submodule directories, in D1 order: core, then log/gormlog and auth, then the rest.
dirs=$(find . -name go.mod -not -path './.git/*' -not -path './.claude/*' -exec dirname {} \; |
  sed 's|^\./||' | grep -vx '\.' | sort)
first=$(printf '%s\n' "$dirs" | grep -xE 'log/gormlog|auth' || true)
rest=$(printf '%s\n' "$dirs" | grep -vxE 'log/gormlog|auth' || true)

tags=("$VERSION")
while read -r d; do [ -n "$d" ] && tags+=("$d/$VERSION"); done <<<"$first
$rest"

echo "latest core tag: $latest -> $VERSION on $(git rev-parse --short HEAD)"
for t in "${tags[@]}"; do
  if git rev-parse -q --verify "refs/tags/$t" >/dev/null; then
    echo "tag already exists: $t" >&2; exit 1
  fi
done
for t in "${tags[@]}"; do
  if [ -n "${DRY_RUN:-}" ]; then echo "would tag $t"; else git tag "$t" && echo "tagged $t"; fi
done
[ -n "${DRY_RUN:-}" ] || printf '\nPush when ready:\n  git push origin %s\n' "${tags[*]}"
