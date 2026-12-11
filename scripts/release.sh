#!/usr/bin/env bash
# Release every module at one version. Run by the owner: it pushes to origin.
#
#   scripts/release.sh                    # all steps, next patch
#   BUMP=minor scripts/release.sh         # next minor
#   VERSION=v0.4.0 scripts/release.sh     # explicit
#   DRY_RUN=1 scripts/release.sh          # show the version and tags, change nothing
#   scripts/release.sh push               # retry the push, then finish
#   scripts/release.sh finish             # retry "make tidy" after the push
#
# Steps: preflight, "make work vet test lint", bump, commit, tag, push (asks
# first), tidy, commit, push. "push" and "finish" default to the latest local
# core tag.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

MAKE=${MAKE:-make}
step=${1:-all}

die() { echo "release: $*" >&2; exit 1; }
say() { printf '\n==> %s\n' "$*"; }

[[ $step =~ ^(all|push|finish)$ ]] || die "unknown step: $step (want push or finish)"
[ "$(git symbolic-ref --short HEAD)" = main ] || die "not on main"
[ -n "${DRY_RUN:-}" ] || [ -z "$(git status --porcelain)" ] || die "working tree is not clean; commit first"

if [ "$step" = all ]; then
  VERSION=${VERSION:-$(PRINT_VERSION=1 scripts/tag.sh)}
else
  VERSION=${VERSION:-$(git tag --list 'v[0-9]*' --sort=-v:refname | head -n1)}
fi
[[ $VERSION =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]] || die "bad VERSION: $VERSION (want vX.Y.Z)"
export VERSION

push_release() {
  [ "$(git rev-parse "$VERSION^{commit}")" = "$(git rev-parse HEAD)" ] || die "tag $VERSION is not on HEAD"
  local tags
  tags=$(git tag --list "$VERSION" "*/$VERSION")
  say "push main and $(echo "$tags" | wc -l | tr -d ' ') tags for $VERSION to origin"
  git log --oneline origin/main..main
  read -r -p "Push? Published tags cannot be changed. [y/N] " answer
  [[ $answer = [yY] ]] || return 1
  # --atomic: GitHub accepts everything or nothing.
  # shellcheck disable=SC2086
  git push --atomic origin main $tags
}

recovery() {
  cat >&2 <<EOF

release: $VERSION is committed and tagged locally, but NOT pushed.
  retry:  make release-push VERSION=$VERSION
  abort:  git tag -d \$(git tag --list '$VERSION' '*/$VERSION') && git reset --keep HEAD~1
If GitHub blocked a secret, it must be removed from every unpushed commit, not
only from the latest one. Abort first, fix the history, then release again.
EOF
}

# The Go proxy and checksum database can answer "unknown revision" for about 30
# minutes if anything asked for the version before it was pushed.
finish() {
  say "tidy (waits for the Go proxy if needed)"
  local try=1 tries=${TRIES:-8}
  until $MAKE tidy; do
    [ "$try" -lt "$tries" ] || die "tidy still fails; run later: make release-finish VERSION=$VERSION"
    echo "release: tidy failed (try $try/$tries), retrying in ${WAIT:-300}s; Ctrl-C is safe"
    sleep "${WAIT:-300}"
    try=$((try + 1))
  done
  git add -A -- '*go.mod' '*go.sum'
  if ! git diff --cached --quiet; then
    git commit -m "release: tidy after $VERSION"
  fi
  git push origin main
  say "released $VERSION"
}

case $step in
  finish) finish; exit ;;
  push)
    push_release || { recovery; exit 1; }
    finish
    exit
    ;;
esac

if [ -n "${DRY_RUN:-}" ]; then
  say "would release $VERSION"
  scripts/tag.sh
  exit
fi

say "preflight for $VERSION"
git fetch --quiet origin
git merge-base --is-ancestor origin/main HEAD || die "main is behind origin/main; pull first"
[ -z "$(git tag --list "$VERSION" "*/$VERSION")" ] || die "$VERSION is already tagged locally"
[ -z "$(git ls-remote --tags origin "$VERSION" "*/$VERSION")" ] || die "$VERSION is already on origin"

say "go.work, vet, test, lint"
$MAKE work
# Two packages at a time by default, to keep the machine cool.
GOFLAGS=${GOFLAGS:--p=2} $MAKE vet test lint
[ -z "$(git status --porcelain)" ] || die "the checks changed files; review and commit them"

# From here until the push, run no "go" command in the workspace: $VERSION does
# not exist yet, and asking for it makes the Go proxy cache "not found".
say "bump, commit, tag"
scripts/bump.sh
git add -A
git commit -m "release: $VERSION"
scripts/tag.sh >/dev/null

push_release || { recovery; exit 1; }
finish
