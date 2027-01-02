# CLAUDE.md

## Project

deepflow is a long-running service that drives software development work from a submitted requirement to landing and acceptance. A flow engine does every step whose outcome is determined by rules and current state; agent sessions (Claude Code in headless mode, inside sandboxes) are dispatched only for steps that need reasoning over code or documents. There is no standing coordinator session.

The service is written in Go on top of speed's modules (configuration, logging, database, audit, HTTP, MCP, sandbox, credential). The implementation status table at the end of `docs/design/architecture.md` is the record of what is implemented and is updated in the same commit as the code.

## Documentation

- design: docs/design
- requirements: docs/prd
- adr: docs/adr
- glossary: docs/glossary.md
- references: docs/references.md
- language: zh-CN
- code text: English

### Where to read

- Start with `docs/design/architecture.md`: core concepts, module dependency graph, cross-cutting design, architecture invariants.
- Before working on a module, read its `docs/design/modules/design-<module>.md` in full. The architecture leaves details to the module documents.
- `docs/prd/overview.md` states the scope; the feature documents under `docs/prd/features` hold the numbered requirements the design cites.
- `docs/adr` records only choices that had real alternatives. A decision with one clearly better option has no record.
- Use the terms in `docs/glossary.md` as written, and their English counterparts in code and identifiers.

### Writing documents

- The documents describe deepflow on its own terms. They do not cite another project as the source of a design, and do not mention phases, drafts or who decided something.
- Requirements documents contain no design; design documents cite requirements and decision records by id.
- The sections "算法保持的性质和验证" state how far each property was checked. Keep them factual: what was explored exhaustively, what was truncated, what was not run, what is only reasoned.
- `drafts/` is ignored by git; working notes and model code live there. Temporary files go under `.workflow/tmp/` (see "Temporary Files").

## Design rules for code

The full list is "架构不变量" in `docs/design/architecture.md`. The ones that most often decide where code goes:

- Module order is `host`, `dashboard`, `intake`, `stats`, `reconcile`, `flow`, `telemetry`, `agent`, `ledger`, `train`, `exec`, `external`. A module may depend only on modules after it. Lower modules never call upper ones; upper modules read changes from lower ones.
- The order of the workflow exists only in `flow`. `agent`, `exec`, `ledger` and `train` contain no "what happens next".
- The engine makes no judgement that needs reading code or documents. Anything that does goes to a session.
- Sessions cannot change the ledger or the merge train directly. Every change comes from the engine validating a returned result, or from a tool.
- Knowledge of Claude Code stays in `agent` (telemetry event format in `telemetry`). Knowledge of the code hosting platform stays in `external`; other modules hold platform objects as opaque references.
- Commands run only through `exec`, inside sandboxes. `exec` does not know what a command means.
- A table has one writing module. Current state, completion and whether a dependency is satisfied are derived by `ledger` from events, not stored.
- Engine state lives in the database; the result of handling an input and the read position commit in one transaction that touches neither the platform nor a sandbox.
- The database stores no repository code.
- The service never refreshes a credential. Credential values appear in no record; one appearing is a defect.
- Types that module interfaces share live in `internal/base`: identifiers in `ids`, query kinds in `querykind`, wait for change in `changeseq`, the caller's transaction in `dbtx`, cost in `money`. `internal/base` and `internal/stepkit` import no business module; the dependency test checks it.
- Script steps are subcommands of `cmd/deepflow-step`, contributed by the module that initiates them; they run git only through `internal/stepkit`'s `Git` and report outcomes only with its exit codes.
- An upper module calls a lower one through an interface declared in its own package, whose signatures use only `internal/base` types and the module's own; the adapter to the lower module's capability lives in the upper module's assembly.
- Query methods take the caller's transaction as `tx *gorm.DB`; nil means the method opens a read-only one with `dbtx.ReadOnly`.
- Each module's root package `internal/<module>` holds its public contract and `ModuleName` (and may hold `Options`); the module provides `Module(Options) core.Module` in `internal/<module>/assembly`, or `Modules(Options) []core.Module` instead when one instance cannot serve all its descriptors (like `exec`); the assembly package may import the module's implementation subpackages; the root package imports none of its own subpackages. Tables are named `<module>_<name>`.

When code and a document disagree, fix whichever is wrong in the same commit; a change to a rule in `flow` or `train` also updates the properties section of that module's document.

## Go Layout

- The Go module is `github.com/wangzw/deepflow`. `cmd/deepflow` is the service program; among this module's packages it imports only `internal/host`.
- Each module in the module table of `docs/design/architecture.md` is the package `internal/<module>`, named after the module, with its sub-packages under that directory. The other top-level packages under `internal/` are the shared packages `internal/base` and `internal/stepkit`, which import no module, and `internal/archtest`.
- `make deps-check` runs `internal/archtest`, which checks the imports of every package, test files and the scheduled-suite build tags included: a module imports only modules after it in the module order; `stats` does not import `reconcile`; `internal/base` and `internal/stepkit` import no module; speed's `sandbox` packages are imported only by `exec` and `host`, its `credential` packages only by `agent`, `exec`, `external` and `host`, and its `audit` packages only by `exec` and `host`; no non-test file imports speed's `tenant/tenanttest`; `cmd/deepflow-otel-headers` imports only the standard library outside its tests; a module's root package, its in-package test files included, imports none of the module's subpackages and declares no `Module` function; only packages under `internal/host` import a module's `assembly` package; every top-level package under `internal/` is a module or on the shared-package list in `internal/archtest`. A new top-level package joins that list in the commit that adds it. It also fails when a package outside `internal/base/dbtx` uses `(*gorm.DB).Transaction` or `(*gorm.DB).Begin`, unless the use is in a `_test.go` file on the line right after a `//archtest:allow-direct-tx <reason>` comment.
- Repository scripts live in `tools/`; the test of `tools/<script>.sh` is `tools/<script>-test.sh`.

## Toolchain and speed

- `.mise.toml` pins Go, golangci-lint, actionlint and shellcheck; `mise install` sets them up, and CI installs the same versions from it. The `go` line of `go.mod` mirrors the Go pin; change both together.
- speed is required as `github.com/vislake/speed/pkg v0.0.0` and replaced by a pseudo-version of `github.com/wangzw/speed/pkg`. `go.mod` also lists speed's sandbox supervisor and credential helper as `tool` directives; the release build uses them.
- The speed version moves forward only in a commit of its own, scope `repo`, whose message says why, for example which speed request landed. Compute the pseudo-version from a clone of `github.com/wangzw/speed` with `TZ=UTC git -C <speed clone> log -1 --abbrev=12 --date=format-local:%Y%m%d%H%M%S --format='v0.0.0-%cd-%h' <commit>`, put it on the `replace` line, run `tools/with-tmpdir.sh go mod tidy`, then the basic checks.
- Base functionality belongs to speed. When speed lacks something deepflow needs or has a defect, raise it with the architect, who requests it from speed; deepflow carries no workaround.

## Basic Checks

These are the basic checks of this repository: mechanical checks that run no test. Run the ones that match what the change touches, before submitting for review and on a merge segment after it is rebuilt and before it is pushed, on the checkout that holds the change, written `<checkout>` below.

- Go code, `go.mod` or the lint configuration changed: `make -C <checkout> fmt-check lint vet build tidy-check deps-check`. `deps-check` runs as a Go test that type-checks the packages with `go list -export`, so it depends on the build cache and the compiler; it runs no behaviour test and is a basic check.
- Lint false positives: gosec G101 (hard-coded credentials) on identifiers, enum values or file names that merely contain words such as token or credential, G204 on the step runner line that runs the caller's git arguments and on the line in the basic check that runs the project's check command, and G703 on paths the deployer configured, which are checked as written, are suppressed only on that line with `//nolint:gosec // G101: <why this is not a credential>` (or G204, G703). Never suppress them by file, directory or configuration exclusions, and never suppress any other rule without the architect's decision. The commit message names each suppressed line.
- Workflows under `.github/` changed: `make -C <checkout> actionlint`.
- Shell scripts under `tools/` changed: `make -C <checkout> shellcheck`.
- Documents under `docs/` changed: `check_documents.py --root <checkout>` from the `document-standards` skill, and render every Mermaid diagram in each changed file.

`make fmt` rewrites formatting in place; it is not a check.

## Targeted Tests

- Run Go tests through `make -C <checkout> test PKG=<packages> RUN='<pattern>'`, for example `make test PKG=./internal/archtest RUN='^TestModuleDependencies$'`. `PKG` is one or more package paths without `...`. `RUN` is required and names the tests, anchored: `'^TestA$'`, `'^(TestA|TestB)$'`, `'^TestA$/^case$'`. The target runs the tests with `-race -count=1 -v` and fails when a named package runs no test, so a misspelt name does not pass. Add `TAGS=<tag>` to run a named test of a scheduled suite.
- A shell test runs by name: `tools/<script>-test.sh`.
- Plans, reviews and local runs name tests this way. Do not run a whole-module test pattern (`./...`), a package without `-run`, `make ci-unit-tests`, `make ci-unit-shard` without `DRY_RUN=1`, `make ci-scheduled` or `make tools-test` locally; the full suites run in CI.

## Gate and Scheduled Suites

- The gate is `.github/workflows/ci.yml` on every pull request. Job `basic-checks` runs the basic checks. The jobs `unit-shard-<n>` together run every Go test without a build tag, each the packages `tools/unit-shard.sh` assigns to its shard (`make ci-unit-shard`, the parts of `make ci-unit-tests`), and `unit-shard-1` also every `tools/*-test.sh` (`make tools-test`); job `unit-tests` succeeds only when all of them succeed. The jobs `basic-checks` and `unit-tests` are the required checks of `main`. A change that splits one of them keeps a job with the same name that succeeds only when all of its parts succeed.
- Suites behind a build tag are outside the gate and run daily in `.github/workflows/scheduled.yml` through `make ci-scheduled TAG=<tag>`: `integration` needs Docker or a real service process, `browser` a real browser (two jobs: `PART=views` runs every package with browser-tagged tests except `./internal/dashboard`, `PART=real` runs the tests named `TestBrowserReal...` of `./internal/dashboard`; `TestBrowserRealTestsNamed` checks that every browser-tagged test of that package has such a name), `deepcheck` runs model checks with wide bounds (three jobs: `PART=train1` runs the subtest `TestExploreDeep/part1`, `PART=train2` every other test of the package `SCHEDULED_PART_PKG` in the `Makefile`, `PART=rest` the other packages; each scenario of `TestExploreDeep` has its part in its table, and `TestDeepScenarioParts` checks that it is exactly one of the parts), `ledgerdeep` runs the ledger's random end-to-end writes with wide bounds, `traindeep` runs the train explorer's full tier in shards, one job per shard (`make ci-scheduled TAG=traindeep SHARD=<n> OF=<shards>`), `flowagree` compares flow's ledger adapter with the abstract ledger after every write of the sequences the gate compares only after selected writes, `flowbench` runs flow's benchmarks over a ledger seeded at size L through flow's ledger adapter. They are neither required checks nor basic checks: do not run them as a suite locally and do not trigger them remotely for a change. A plan may ask for a single named test of one of them with `make test … TAGS=<tag>`.
- The bundled programs are built by `tools/bundle.sh` in `scheduled-bundle-build`, natively per architecture, and `TestBundledToolsInSandbox` runs against that build in `scheduled-bundle-test` (it skips everywhere else, including `scheduled-integration`). Locally, a plan may ask for one build for the host architecture.
- A new tag goes into `SCHEDULED_TAGS` in the `Makefile`, `run.build-tags` in `.golangci.yml`, the tag list in `internal/archtest` and the matrix of `.github/workflows/scheduled.yml`, in one commit.
- Every CI job finishes within 10 minutes. When one does not: remove tests that are not needed, split the job, or move what need not run on every change to the scheduled workflow.

## Release Build

- A program directory `dist/<arch>/` holds `deepflow`, `supervisor` and `credential-helper` at the top; every program a sandbox runs is under `bin/`. `make dist` builds the Go programs (the three at the top, `bin/deepflow-step`, `bin/deepflow-check-result`, `bin/deepflow-otel-headers`) and copies `deploy/` to `dist/deploy/`. The bundled programs (`bin/git`, `bin/ssh`, the platform CLI wrappers in `bin/`, `libexec/`, `share/`, `etc/ca-certificates.crt`) come from `tools/bundle.sh build dist/<arch> <arch>`, which writes only into an empty directory and therefore runs before `make dist`.
- `make dist-check` verifies a complete program directory: `DIST_PROGRAMS` (static Go programs), `DIST_BUNDLED` (executables) and `DIST_FILES` (non-empty files), all relative to the program directory. A new program a sandbox runs goes into the `dist` recipe, `DIST_PROGRAMS` and host's required list in one change; a change to the layout of `tools/bundle.sh` updates `DIST_BUNDLED` and `DIST_FILES` with it. `TestRequiredProgramsInRelease` checks host's list against the `Makefile`.
- The real release build runs in the `scheduled-dist` job of `.github/workflows/scheduled.yml`, per architecture on a native runner, with the bundle that `scheduled-bundle-build` built for that architecture. It is not part of the gate or of the basic checks, and it is not run locally as a suite; a plan may ask for one architecture once.
- The gate covers the targets with stand-in programs in `tools/dist-test.sh`.
- The layout of a program directory is in `docs/design/modules/design-exec.md`, section "自带程序".

## Temporary Files

- The Go targets of the `Makefile` run each recipe line through `tools/with-tmpdir.sh`: it creates a directory under `.workflow/tmp/` of the checkout, points `TMPDIR` and `GOTMPDIR` at it, and removes it when the command ends. To run a `go` command outside `make`, write `tools/with-tmpdir.sh go …`.
- Other temporary files go under `.workflow/tmp/<purpose>/` of the checkout and are removed after use. Nothing is written to `/tmp`.

## Generated and Test Files

`.gitattributes` marks generated files `linguist-generated`, and test code whose file name and directory do not follow common test naming (`_test.go`, `*-test.sh`, a `testdata/` directory) `devflow-test`. The entry lands in the commit that adds the file.

## Commit Convention

Supplements the `commit-convention` skill.

### Scopes

- `<module>`: one module's code and its design document; module names are those in the module table of `docs/design/architecture.md`
- `design`: `docs/design`, for changes not confined to one module
- `prd`: `docs/prd`
- `adr`: `docs/adr`
- `docs`: cross-cutting documentation changes
- `base`: the shared packages under `internal/base`
- `stepkit`: the script-step shared package `internal/stepkit` and `cmd/deepflow-step`
- `repo`: repository-level configuration and tooling: `CLAUDE.md`, `go.mod`, `Makefile`, `.mise.toml`, `.golangci.yml`, `.gitattributes`, `.gitignore`, `.github/`, `tools/`, `internal/archtest`
