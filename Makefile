.DEFAULT_GOAL := help

# Concurrency of the gates: go -p and -parallel, GOMAXPROCS, golangci-lint --concurrency.
GATE_JOBS ?= 4
# Build tags of the suites that run outside the gate, in .github/workflows/scheduled.yml.
SCHEDULED_TAGS := integration,browser,deepcheck,ledgerdeep,flowagree
comma := ,
SCHEDULED_TAG_LIST := $(subst $(comma), ,$(SCHEDULED_TAGS))
# The package whose deep checks ci-scheduled PART=train1 and PART=train2 run alone; PART=rest runs
# the others. train1 runs the tests matching SCHEDULED_TRAIN1_RUN, train2 all the others of the
# package; scheduled-parts-check, part of deps-check, fails unless every test is in exactly one.
SCHEDULED_PART_PKG := ./internal/train/core
SCHEDULED_TRAIN1_RUN := ^TestExploreDeep$$
SCHEDULED_TRAIN2_SKIP := ^TestExploreDeep$$

ACTIONLINT ?= actionlint
SHELLCHECK ?= shellcheck
WORKFLOWS := $(sort $(wildcard .github/workflows/*.yml))

GO_ENV := GOMAXPROCS=$(GATE_JOBS)
GO_BUILD_FLAGS := -p=$(GATE_JOBS)
GO_TEST_FLAGS := -p=$(GATE_JOBS) -parallel=$(GATE_JOBS)

.PHONY: help fmt fmt-check lint vet build build-step build-check-result dist dist-check tidy-check deps-check scheduled-parts-check \
        actionlint shellcheck test ci-unit-tests ci-unit-shard ci-scheduled tools-test

help: ## List the entry points
	@awk 'BEGIN{FS=":.*## "} /^[a-z0-9][a-z0-9-]*:.*## /{printf "  %-14s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

# Every recipe line of these targets runs through tools/with-tmpdir.sh, so Go commands write
# temporary files under .workflow/tmp/ of the checkout and not under TMPDIR.
GO_SHELL_TARGETS := fmt fmt-check lint vet build build-step build-check-result dist dist-check tidy-check deps-check scheduled-parts-check \
                    test ci-unit-tests ci-unit-shard ci-scheduled
$(GO_SHELL_TARGETS): SHELL := tools/with-tmpdir.sh

fmt: ## Rewrite Go files in place with the configured formatters
	@$(GO_ENV) golangci-lint fmt ./...

fmt-check: ## Fail when a Go file is not formatted
	@out=$$($(GO_ENV) golangci-lint fmt --diff ./...); code=$$?; \
	if [ -n "$$out" ]; then \
	  printf '%s\n' "$$out"; \
	  echo "fmt-check: the files above are not formatted; run make fmt" >&2; \
	  exit 1; \
	fi; \
	exit "$$code"

lint: ## Run golangci-lint over the module
	@$(GO_ENV) golangci-lint run --concurrency=$(GATE_JOBS) ./...

vet: ## Run go vet without build tags and with every scheduled tag
	@$(GO_ENV) go vet $(GO_BUILD_FLAGS) ./...
	@$(GO_ENV) go vet $(GO_BUILD_FLAGS) -tags=$(SCHEDULED_TAGS) ./...

build: ## Build every package
	@$(GO_ENV) go build $(GO_BUILD_FLAGS) ./...

# build-step builds the step program statically for linux: make build-step [GOARCH=<arch>] [STEP_OUT=<file>]
GOARCH ?= $(shell go env GOARCH)
STEP_OUT ?= dist/$(GOARCH)/bin/deepflow-step

build-step: ## Build the static step program: [GOARCH=<arch>] [STEP_OUT=<file>]
	@CGO_ENABLED=0 GOOS=linux GOARCH='$(GOARCH)' $(GO_ENV) go build $(GO_BUILD_FLAGS) -trimpath -o '$(STEP_OUT)' ./cmd/deepflow-step

# dist writes one program directory $(DIST_DIR)/<arch>/ per architecture and copies deploy/ to
# $(DIST_DIR)/deploy/; dist-check checks them with tools/dist-verify.sh.
DIST_DIR ?= dist
DIST_ARCHS ?= amd64 arm64
SUPERVISOR_PKG ?= github.com/vislake/speed/pkg/sandbox/supervisor
HELPER_PKG ?= github.com/vislake/speed/pkg/credential/helper
# The entries of DIST_PROGRAMS, DIST_BUNDLED and DIST_FILES are paths relative to a program
# directory $(DIST_DIR)/<arch>/. Tests read these three lines as written, so each stays one
# literal line.
# DIST_PROGRAMS: the Go programs dist builds; dist-check requires static builds for <arch>.
DIST_PROGRAMS := deepflow bin/deepflow-step bin/deepflow-check-result bin/deepflow-otel-headers supervisor credential-helper
# DIST_BUNDLED: executables that tools/bundle.sh build writes; dist-check requires them to exist
# and be executable.
DIST_BUNDLED := bin/git bin/ssh bin/gh libexec/gh libexec/sh libexec/git-core/git-remote-https
# DIST_FILES: files that tools/bundle.sh build writes; dist-check requires them to be non-empty,
# readable regular files.
DIST_FILES := etc/ca-certificates.crt
DIST_SAMPLES := deepflow.service config.example.yaml

# dist removes nothing: tools/bundle.sh build writes its entries into $(DIST_DIR)/<arch>/ first.
dist: ## Build the program directories and copy deploy/: [DIST_DIR=dist] [DIST_ARCHS='amd64 arm64']
	@build() { CGO_ENABLED=0 GOOS=linux GOARCH="$$1" $(GO_ENV) go build $(GO_BUILD_FLAGS) -trimpath \
	    -o '$(DIST_DIR)'/"$$1/$$2" "$$3" || { echo "dist: cannot build $$2 for $$1 from $$3" >&2; exit 1; }; }; \
	for arch in $(DIST_ARCHS); do \
	  mkdir -p '$(DIST_DIR)'/"$$arch"/bin || exit 1; \
	  build "$$arch" deepflow ./cmd/deepflow; \
	  build "$$arch" bin/deepflow-check-result ./cmd/deepflow-check-result; \
	  build "$$arch" bin/deepflow-otel-headers ./cmd/deepflow-otel-headers; \
	  build "$$arch" supervisor '$(SUPERVISOR_PKG)'; \
	  build "$$arch" credential-helper '$(HELPER_PKG)'; \
	done
	@for arch in $(DIST_ARCHS); do \
	  $(MAKE) --no-print-directory build-step GOARCH="$$arch" STEP_OUT='$(DIST_DIR)'/"$$arch"/bin/deepflow-step || exit 1; \
	done
	@mkdir -p '$(DIST_DIR)/deploy' && cp -R deploy/. '$(DIST_DIR)/deploy/'

dist-check: ## Check the program directories and samples: [DIST_DIR=dist] [DIST_ARCHS='amd64 arm64']
	@tools/dist-verify.sh --programs '$(DIST_PROGRAMS)' --bundled '$(DIST_BUNDLED)' --files '$(DIST_FILES)' \
	  --samples '$(DIST_SAMPLES)' '$(DIST_DIR)' $(DIST_ARCHS)

# build-check-result builds the result-check program statically for linux (GOARCH as for build-step).
CHECK_OUT ?= dist/$(GOARCH)/bin/deepflow-check-result

build-check-result: ## Build the static result-check program: [GOARCH=<arch>] [CHECK_OUT=<file>]
	@CGO_ENABLED=0 GOOS=linux GOARCH=$(GOARCH) $(GO_ENV) go build $(GO_BUILD_FLAGS) -trimpath -o $(CHECK_OUT) ./cmd/deepflow-check-result

tidy-check: ## Fail when go mod tidy would change go.mod or go.sum
	@go mod tidy -diff

deps-check: scheduled-parts-check ## Check the module dependency order and the transaction rule (reads the import graph and type-checks, runs no behaviour test)
	@$(GO_ENV) go test $(GO_TEST_FLAGS) -count=1 -run '^(TestModuleDependencies|TestModuleDependencyViolations|TestNoDirectTransactions|TestNoDirectTransactionsFixture)$$' ./internal/archtest

scheduled-parts-check:
	@all=$$($(GO_ENV) go test -list . -tags=deepcheck $(SCHEDULED_PART_PKG) | grep -E '^Test[A-Za-z0-9_]*$$'); \
	in1=$$($(GO_ENV) go test -list '$(SCHEDULED_TRAIN1_RUN)' -tags=deepcheck $(SCHEDULED_PART_PKG) | grep -E '^Test[A-Za-z0-9_]*$$'); \
	skip2=$$($(GO_ENV) go test -list '$(SCHEDULED_TRAIN2_SKIP)' -tags=deepcheck $(SCHEDULED_PART_PKG) | grep -E '^Test[A-Za-z0-9_]*$$'); \
	if [ -z "$$all" ]; then echo "scheduled-parts-check: no deepcheck test listed in $(SCHEDULED_PART_PKG)" >&2; exit 1; fi; \
	bad=; \
	for t in $$all; do \
	  n=0; \
	  if printf '%s\n' "$$in1" | grep -Fxq "$$t"; then n=$$((n + 1)); fi; \
	  if ! printf '%s\n' "$$skip2" | grep -Fxq "$$t"; then n=$$((n + 1)); fi; \
	  if [ "$$n" -ne 1 ]; then bad="$$bad $$t=$$n"; fi; \
	done; \
	if [ -n "$$bad" ]; then \
	  echo "scheduled-parts-check: each deepcheck test of $(SCHEDULED_PART_PKG) must be in exactly one of train1 and train2; parts selecting it:$$bad" >&2; \
	  exit 1; \
	fi

actionlint: ## Lint every workflow with actionlint and shellcheck
	@if [ -z "$(strip $(WORKFLOWS))" ]; then \
	  echo "actionlint: no workflow file under .github/workflows; an empty directory would pass without checking anything." >&2; \
	  exit 1; \
	fi
	@if ! command -v '$(SHELLCHECK)' >/dev/null 2>&1; then \
	  echo "actionlint: '$(SHELLCHECK)' is not on PATH; without it actionlint skips every run: script. Install the version .mise.toml pins (mise install)." >&2; \
	  exit 1; \
	fi
	@$(GO_ENV) '$(ACTIONLINT)' -shellcheck='$(SHELLCHECK)' $(WORKFLOWS)

shellcheck: ## Run shellcheck over tools/*.sh
	@$(SHELLCHECK) tools/*.sh

# test runs the named tests of the named packages: make test PKG='./internal/x ./internal/y' RUN='^TestA$' [TAGS=integration]
# RUN is read only through $(value RUN): make expands a variable given on its command line
# before exporting it, which would drop the $ of a pattern such as '^TestA$/^case$'.
test: export TEST_RUN := $(value RUN)
test: ## Run named tests: PKG=<packages, no ...> RUN='<pattern>' [TAGS=<tags>]
ifeq ($(strip $(PKG)),)
	@echo "test: PKG is required: one or more package paths, for example PKG=./internal/archtest" >&2; exit 2
endif
ifneq ($(findstring ...,$(PKG)),)
	@echo "test: PKG must name packages without ...: got '$(PKG)'" >&2; exit 2
endif
ifeq ($(strip $(value RUN)),)
	@echo "test: RUN is required: an anchored test name pattern, for example RUN='^TestA$$'" >&2; exit 2
endif
	@out=$$(mktemp) && st=$$(mktemp) || exit 1; \
	{ $(GO_ENV) go test $(GO_TEST_FLAGS) -race -count=1 -v $(if $(strip $(TAGS)),-tags='$(strip $(TAGS))') -run "$$TEST_RUN" $(PKG); echo $$? >"$$st"; } 2>&1 | tee "$$out"; \
	code=$$(cat "$$st"); \
	if grep -Eq '\[no tests to run\]|\[no test files\]' "$$out"; then \
	  echo "test: a named package ran no test; check PKG and RUN" >&2; \
	  exit 1; \
	fi; \
	exit "$$code"

ci-unit-tests: ## Run every Go test that has no build tag, with the race detector
	@$(GO_ENV) go test $(GO_TEST_FLAGS) -race -count=1 ./...

# ci-unit-shard runs what ci-unit-tests runs for the packages tools/unit-shard.sh assigns to
# shard SHARD of OF, after checking that every package is in exactly one shard.
ci-unit-shard: ## Run one shard of ci-unit-tests: SHARD=<1..OF> OF=<shards> [DRY_RUN=1 only lists its packages]
	@all=$$(go list ./...) || exit 1; \
	printf '%s\n' "$$all" | tools/unit-shard.sh check '$(OF)' || exit 1; \
	pkgs=$$(printf '%s\n' "$$all" | tools/unit-shard.sh list '$(SHARD)' '$(OF)') || exit 1; \
	if [ -n '$(DRY_RUN)' ]; then printf '%s\n' "$$pkgs"; exit 0; fi; \
	$(GO_ENV) go test $(GO_TEST_FLAGS) -race -count=1 $$pkgs

# ci-scheduled runs the tests of the packages that have a _test.go file whose //go:build line names the tag.
ci-scheduled: ## Run the suite of one scheduled build tag: TAG=<integration|browser|deepcheck|ledgerdeep|flowagree> [PART=<train1|train2|rest>]
ifeq ($(and $(filter 1,$(words $(TAG))),$(filter $(SCHEDULED_TAG_LIST),$(TAG))),)
	@echo "ci-scheduled: TAG must be one of $(SCHEDULED_TAG_LIST): got '$(TAG)'" >&2; exit 2
endif
ifneq ($(filter-out train1 train2 rest,$(PART)),)
	@echo "ci-scheduled: PART must be train1, train2 or rest: got '$(PART)'" >&2; exit 2
endif
	@pkgs=$$(find . -mindepth 1 \( -name '.*' -o -name '_*' -o -name testdata \) -prune -o -name '*_test.go' -print \
	  | xargs -r grep -lE '^//go:build (.*[^!A-Za-z0-9_])?$(TAG)([^A-Za-z0-9_]|$$)' \
	  | xargs -r -n1 dirname | sort -u); \
	case '$(PART)' in \
	  train1) pkgs=$$(printf '%s\n' "$$pkgs" | grep -Fx '$(SCHEDULED_PART_PKG)'); sel="-run $(SCHEDULED_TRAIN1_RUN)";; \
	  train2) pkgs=$$(printf '%s\n' "$$pkgs" | grep -Fx '$(SCHEDULED_PART_PKG)'); sel="-skip $(SCHEDULED_TRAIN2_SKIP)";; \
	  rest) pkgs=$$(printf '%s\n' "$$pkgs" | grep -Fxv '$(SCHEDULED_PART_PKG)');; \
	esac; \
	if [ -z "$$pkgs" ]; then \
	  echo "ci-scheduled: no package has tests under the tag $(TAG)$(if $(PART), in part $(PART))"; \
	  exit 0; \
	fi; \
	$(GO_ENV) go test $(GO_TEST_FLAGS) -count=1 -tags=$(TAG) $$sel $$pkgs

tools-test: ## Run every tools/*-test.sh
	@failed=; \
	for script in tools/*-test.sh; do \
	  echo "==> $$script"; \
	  "$$script" || failed="$${failed:+$$failed }$$script"; \
	done; \
	if [ -n "$$failed" ]; then \
	  echo "tools-test: failed: $$failed" >&2; \
	  exit 1; \
	fi
