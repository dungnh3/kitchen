# Every directory containing a go.mod is a module (core + adapter submodules).
MODULES := $(shell find . -name go.mod -not -path './.git/*' -not -path './.claude/*' -exec dirname {} \; | sort)

.PHONY: tidy test lint vet modules work tag bump release release-push release-finish

modules:
	@echo $(MODULES)

# Recreate the local, git-ignored go.work with every module. With it, modules
# use each other's code from disk, so no tag is needed while developing.
# "go mod tidy" ignores go.work.
work:
	@rm -f go.work go.work.sum && go work init $(MODULES)

tidy:
	@for m in $(MODULES); do (cd $$m && go mod tidy) || exit 1; done

vet:
	@for m in $(MODULES); do (cd $$m && go vet ./...) || exit 1; done

test:
	@for m in $(MODULES); do (cd $$m && go test -race -count=1 ./...) || exit 1; done

lint:
	@for m in $(MODULES); do (cd $$m && golangci-lint run ./...) || exit 1; done

# Tag every module at the next version, in D1 order (local only; never pushes).
#   make tag                  next patch      make tag BUMP=minor
#   make tag VERSION=v0.2.0   explicit        make tag DRY_RUN=1
tag:
	@./scripts/tag.sh

# Point every kitchen pin (go.mod files, zen defaults and goldens) at the new
# version, before "make tag". Same VERSION/BUMP/DRY_RUN options as tag.
bump:
	@./scripts/bump.sh

# Release (owner only: it pushes to origin).
#
#   make release BUMP=minor      next minor; plain "make release" is the next patch
#   make release VERSION=v0.4.0  explicit
#   make release DRY_RUN=1       show the version and tags, change nothing
#
# It runs these steps and stops at the first failure:
#   1. check: on main, clean tree, not behind origin, version unused
#   2. make work vet test lint
#   3. make bump, git commit -m "release: vX.Y.Z"
#   4. make tag
#   5. git push --atomic origin main <all tags>   (asks first)
#   6. make tidy (retries while the Go proxy still says "unknown revision")
#   7. git commit -m "release: tidy after vX.Y.Z", git push origin main
#
# Never move or delete a pushed tag, and never turn off checksum verification:
# release a new patch version instead.
release:
	@./scripts/release.sh

release-push: # step 5 failed or was declined
	@./scripts/release.sh push

release-finish: # step 6 or 7 failed
	@./scripts/release.sh finish
