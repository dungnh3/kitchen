# Every directory containing a go.mod is a module (core + adapter submodules).
MODULES := $(shell find . -name go.mod -not -path './.git/*' -not -path './.claude/*' -exec dirname {} \; | sort)

.PHONY: tidy test lint vet modules tag bump

modules:
	@echo $(MODULES)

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
