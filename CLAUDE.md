# CLAUDE.md

## Project

deepflow is a long-running service that drives software development work from a submitted requirement to landing and acceptance. A flow engine does every step whose outcome is determined by rules and current state; agent sessions (Claude Code in headless mode, inside sandboxes) are dispatched only for steps that need reasoning over code or documents. There is no standing coordinator session.

The service is written in Go on top of speed's modules (configuration, logging, database, audit, HTTP, MCP, sandbox, credential). No module is implemented yet; the implementation status table at the end of `docs/design/architecture.md` is the record and is updated in the same commit as the code.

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
- `drafts/` and `.tmp/` are ignored by git. Working notes and model code live in `drafts/`; temporary files go under `.tmp/`.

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

When code and a document disagree, fix whichever is wrong in the same commit; a change to a rule in `flow` or `train` also updates the properties section of that module's document.

## Commit Convention

Supplements the `commit-convention` skill.

### Scopes

- `<module>`: one module's code and its design document; module names are those in the module table of `docs/design/architecture.md`
- `design`: `docs/design`, for changes not confined to one module
- `prd`: `docs/prd`
- `adr`: `docs/adr`
- `docs`: cross-cutting documentation changes
- `repo`: repository-level configuration
