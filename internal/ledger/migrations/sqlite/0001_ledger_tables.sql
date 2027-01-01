-- The ledger's records: items, the units a fix unit's defect was introduced
-- by, events, dependencies and waits, holds, plan versions, submissions,
-- decisions, pending items with their notes, and corrections. Every primary key
-- and unique index starts with tenant_id. No column holds a current state, a
-- credential value or repository code; credentials, credential and copy_path
-- are names and paths.
--
-- A registrant, a By, an artifact, a change size, a list or a map is one JSON
-- text column holding the Go field names of its type, NULL for nil. A time is a
-- TIMESTAMP, NULL for "not yet". An optional reference is the empty string and
-- has no foreign key; a required one has a foreign key to ledger_items.

CREATE TABLE ledger_items (
    tenant_id          TEXT      NOT NULL,
    id                 TEXT      NOT NULL,
    kind               TEXT      NOT NULL,
    project_id         TEXT      NOT NULL,
    parent_id          TEXT      NOT NULL DEFAULT '',
    title              TEXT      NOT NULL,
    created_at         TIMESTAMP NOT NULL,
    created_by         TEXT      NOT NULL,
    origin_requirement TEXT      NOT NULL DEFAULT '',
    origin_report      TEXT      NOT NULL DEFAULT '',
    scope              TEXT      NOT NULL DEFAULT '',
    done_criteria      TEXT      NOT NULL DEFAULT '',
    target_branch      TEXT      NOT NULL DEFAULT '',
    interfaces         TEXT      NOT NULL DEFAULT '',
    priority           TEXT      NOT NULL DEFAULT '',
    urgent             INTEGER   NOT NULL DEFAULT 0,
    theme              INTEGER   NOT NULL DEFAULT 0,
    fix                INTEGER   NOT NULL DEFAULT 0,
    introduced_unknown TEXT      NOT NULL DEFAULT '',
    number             TEXT      NOT NULL DEFAULT '',
    PRIMARY KEY (tenant_id, id)
);

CREATE INDEX ledger_items_project_kind
    ON ledger_items (tenant_id, project_id, kind, id);
CREATE INDEX ledger_items_parent
    ON ledger_items (tenant_id, parent_id, id);
CREATE INDEX ledger_items_origin_requirement
    ON ledger_items (tenant_id, origin_requirement)
    WHERE origin_requirement <> '';
CREATE INDEX ledger_items_origin_report
    ON ledger_items (tenant_id, origin_report)
    WHERE origin_report <> '';

CREATE TABLE ledger_unit_origins (
    tenant_id           TEXT    NOT NULL,
    unit_id             TEXT    NOT NULL,
    position            INTEGER NOT NULL,
    introducing_unit_id TEXT    NOT NULL,
    PRIMARY KEY (tenant_id, unit_id, position),
    FOREIGN KEY (tenant_id, unit_id) REFERENCES ledger_items (tenant_id, id),
    FOREIGN KEY (tenant_id, introducing_unit_id) REFERENCES ledger_items (tenant_id, id)
);

-- A landed event's size is the size column, never part of payload.
CREATE TABLE ledger_events (
    tenant_id      TEXT      NOT NULL,
    id             TEXT      NOT NULL,
    item_id        TEXT      NOT NULL,
    seq            INTEGER   NOT NULL,
    kind           TEXT      NOT NULL,
    payload        TEXT      NOT NULL,
    size           TEXT      NULL,
    reason         TEXT      NOT NULL DEFAULT '',
    cause_kind     TEXT      NOT NULL DEFAULT '',
    cause_event    TEXT      NOT NULL DEFAULT '',
    cause_decision TEXT      NOT NULL DEFAULT '',
    cause_pending  TEXT      NOT NULL DEFAULT '',
    cause_run      TEXT      NOT NULL DEFAULT '',
    cause_report   INTEGER   NOT NULL DEFAULT 0,
    cause_control  TEXT      NOT NULL DEFAULT '',
    "by"           TEXT      NOT NULL,
    at             TIMESTAMP NOT NULL,
    deleted_at     TIMESTAMP NULL,
    deleted_by     TEXT      NULL,
    deleted_reason TEXT      NOT NULL DEFAULT '',
    PRIMARY KEY (tenant_id, id),
    FOREIGN KEY (tenant_id, item_id) REFERENCES ledger_items (tenant_id, id)
);

CREATE UNIQUE INDEX ledger_events_item_seq
    ON ledger_events (tenant_id, item_id, seq);
CREATE INDEX ledger_events_kind_at
    ON ledger_events (tenant_id, kind, at)
    WHERE deleted_at IS NULL;
-- The state-changing events that are not deleted. SQLite uses this partial
-- index only for a query whose WHERE contains both terms as written here.
CREATE INDEX ledger_events_state
    ON ledger_events (tenant_id, item_id, seq)
    WHERE deleted_at IS NULL
      AND kind IN ('created', 'started', 'landed', 'completed', 'cancelled', 'reopened');

-- seq keys and orders a tenant's dependencies and waits and is not an
-- identifier outside the store. project_id is the waiting item's. A wait has
-- until and blocks empty, so ledger_constraints_live also keeps one live wait
-- per unit and counterpart.
CREATE TABLE ledger_constraints (
    tenant_id      TEXT      NOT NULL,
    seq            INTEGER   NOT NULL,
    kind           TEXT      NOT NULL,
    waiting_id     TEXT      NOT NULL,
    counterpart_id TEXT      NOT NULL,
    until          TEXT      NOT NULL DEFAULT '',
    blocks         TEXT      NOT NULL DEFAULT '',
    project_id     TEXT      NOT NULL,
    reason         TEXT      NOT NULL DEFAULT '',
    registered_at  TIMESTAMP NOT NULL,
    registered_by  TEXT      NOT NULL,
    removed_at     TIMESTAMP NULL,
    removed_by     TEXT      NULL,
    removed_reason TEXT      NOT NULL DEFAULT '',
    PRIMARY KEY (tenant_id, seq),
    FOREIGN KEY (tenant_id, waiting_id) REFERENCES ledger_items (tenant_id, id),
    FOREIGN KEY (tenant_id, counterpart_id) REFERENCES ledger_items (tenant_id, id)
);

CREATE UNIQUE INDEX ledger_constraints_live
    ON ledger_constraints (tenant_id, kind, waiting_id, counterpart_id, until, blocks)
    WHERE removed_at IS NULL;
CREATE INDEX ledger_constraints_waiting
    ON ledger_constraints (tenant_id, waiting_id, seq);
CREATE INDEX ledger_constraints_counterpart
    ON ledger_constraints (tenant_id, counterpart_id, seq);

-- project_id is the held item's.
CREATE TABLE ledger_holds (
    tenant_id        TEXT      NOT NULL,
    id               TEXT      NOT NULL,
    item_id          TEXT      NOT NULL,
    project_id       TEXT      NOT NULL,
    reason           TEXT      NOT NULL,
    detail           TEXT      NOT NULL DEFAULT '',
    counterpart_id   TEXT      NOT NULL DEFAULT '',
    awaiting_pending TEXT      NOT NULL DEFAULT '',
    awaiting_change  TEXT      NOT NULL DEFAULT '',
    placed_at        TIMESTAMP NOT NULL,
    placed_by        TEXT      NOT NULL,
    released_at      TIMESTAMP NULL,
    released_by      TEXT      NULL,
    released_reason  TEXT      NOT NULL DEFAULT '',
    PRIMARY KEY (tenant_id, id),
    FOREIGN KEY (tenant_id, item_id) REFERENCES ledger_items (tenant_id, id)
);

CREATE INDEX ledger_holds_item
    ON ledger_holds (tenant_id, item_id, id);
CREATE INDEX ledger_holds_counterpart
    ON ledger_holds (tenant_id, counterpart_id, id)
    WHERE counterpart_id <> '' AND released_at IS NULL;
CREATE INDEX ledger_holds_project
    ON ledger_holds (tenant_id, project_id, id)
    WHERE released_at IS NULL;

CREATE TABLE ledger_plan_versions (
    tenant_id      TEXT      NOT NULL,
    item_id        TEXT      NOT NULL,
    version        INTEGER   NOT NULL,
    copy_path      TEXT      NOT NULL,
    digest         TEXT      NOT NULL,
    needs_worktree INTEGER   NOT NULL DEFAULT 0,
    changes_code   INTEGER   NOT NULL DEFAULT 0,
    credentials    TEXT      NULL,
    registered_at  TIMESTAMP NOT NULL,
    registered_by  TEXT      NOT NULL,
    PRIMARY KEY (tenant_id, item_id, version),
    FOREIGN KEY (tenant_id, item_id) REFERENCES ledger_items (tenant_id, id)
);

-- commits_base and commits_tip are both empty for a submission without
-- commits.
CREATE TABLE ledger_submissions (
    tenant_id     TEXT      NOT NULL,
    id            TEXT      NOT NULL,
    unit_id       TEXT      NOT NULL,
    plan_version  INTEGER   NOT NULL,
    commits_base  TEXT      NOT NULL DEFAULT '',
    commits_tip   TEXT      NOT NULL DEFAULT '',
    evidence      TEXT      NULL,
    report        TEXT      NULL,
    export        TEXT      NULL,
    size          TEXT      NULL,
    registered_at TIMESTAMP NOT NULL,
    registered_by TEXT      NOT NULL,
    PRIMARY KEY (tenant_id, id),
    FOREIGN KEY (tenant_id, unit_id) REFERENCES ledger_items (tenant_id, id)
);

CREATE INDEX ledger_submissions_unit
    ON ledger_submissions (tenant_id, unit_id, id);

-- item_id is empty for a decision of the project only. registered_run is the
-- run of the registrant in "by", empty when the engine or a user registered it.
CREATE TABLE ledger_decisions (
    tenant_id       TEXT      NOT NULL,
    id              TEXT      NOT NULL,
    project_id      TEXT      NOT NULL,
    item_id         TEXT      NOT NULL DEFAULT '',
    source          TEXT      NOT NULL,
    question        TEXT      NOT NULL DEFAULT '',
    options         TEXT      NULL,
    choice          TEXT      NOT NULL DEFAULT '',
    rationale       TEXT      NOT NULL DEFAULT '',
    undo            TEXT      NOT NULL DEFAULT '',
    basis           TEXT      NULL,
    rejected_issues TEXT      NULL,
    registered_at   TIMESTAMP NOT NULL,
    "by"            TEXT      NOT NULL,
    registered_run  TEXT      NOT NULL DEFAULT '',
    PRIMARY KEY (tenant_id, id)
);

CREATE INDEX ledger_decisions_run
    ON ledger_decisions (tenant_id, registered_run, registered_at)
    WHERE registered_run <> '';
CREATE INDEX ledger_decisions_item
    ON ledger_decisions (tenant_id, item_id, registered_at, id)
    WHERE item_id <> '';
CREATE INDEX ledger_decisions_project
    ON ledger_decisions (tenant_id, project_id, registered_at, id);

-- item_id, target_branch, credential and report_id describe the subject;
-- credential is a credential's name.
CREATE TABLE ledger_pendings (
    tenant_id        TEXT      NOT NULL,
    id               TEXT      NOT NULL,
    project_id       TEXT      NOT NULL,
    item_id          TEXT      NOT NULL DEFAULT '',
    target_branch    TEXT      NOT NULL DEFAULT '',
    credential       TEXT      NOT NULL DEFAULT '',
    report_id        TEXT      NOT NULL DEFAULT '',
    kind             TEXT      NOT NULL,
    raiser           TEXT      NOT NULL DEFAULT '',
    stops            TEXT      NOT NULL,
    question         TEXT      NOT NULL DEFAULT '',
    background       TEXT      NOT NULL DEFAULT '',
    options          TEXT      NULL,
    recommendation   TEXT      NOT NULL DEFAULT '',
    answered_at      TIMESTAMP NULL,
    answer_text      TEXT      NOT NULL DEFAULT '',
    answer_by        TEXT      NULL,
    withdrawn_at     TIMESTAMP NULL,
    withdrawn_by     TEXT      NULL,
    withdrawn_reason TEXT      NOT NULL DEFAULT '',
    raised_at        TIMESTAMP NOT NULL,
    "by"             TEXT      NOT NULL,
    PRIMARY KEY (tenant_id, id)
);

CREATE INDEX ledger_pendings_item
    ON ledger_pendings (tenant_id, item_id, raised_at, id)
    WHERE item_id <> '';
CREATE INDEX ledger_pendings_project
    ON ledger_pendings (tenant_id, project_id, raised_at, id);
CREATE INDEX ledger_pendings_open
    ON ledger_pendings (tenant_id, raised_at, id)
    WHERE answered_at IS NULL AND withdrawn_at IS NULL;

CREATE TABLE ledger_pending_notes (
    tenant_id  TEXT      NOT NULL,
    pending_id TEXT      NOT NULL,
    position   INTEGER   NOT NULL,
    at         TIMESTAMP NOT NULL,
    text       TEXT      NOT NULL,
    PRIMARY KEY (tenant_id, pending_id, position),
    FOREIGN KEY (tenant_id, pending_id) REFERENCES ledger_pendings (tenant_id, id)
);

-- A correction of an event or a decision holds the values it replaced in
-- event_fix or decision_fix; the target row holds the current values. item_id
-- is the event's item, empty for a decision.
CREATE TABLE ledger_corrections (
    tenant_id    TEXT      NOT NULL,
    target_kind  TEXT      NOT NULL,
    target_id    TEXT      NOT NULL,
    position     INTEGER   NOT NULL,
    item_id      TEXT      NOT NULL DEFAULT '',
    at           TIMESTAMP NOT NULL,
    "by"         TEXT      NOT NULL,
    reason       TEXT      NOT NULL DEFAULT '',
    event_fix    TEXT      NULL,
    decision_fix TEXT      NULL,
    PRIMARY KEY (tenant_id, target_kind, target_id, position)
);

CREATE INDEX ledger_corrections_item
    ON ledger_corrections (tenant_id, item_id)
    WHERE item_id <> '';
