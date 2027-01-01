-- train's records: one row per project with its params, conditions and
-- counters; target branches; boarding entries with their dependencies;
-- segments with their check runs; reports; action records; events;
-- unavailable periods; base check results. Every primary key and unique
-- index starts with tenant_id. No column holds a credential value or
-- repository code. A JSON column is NULL for a nil or empty value, a nullable
-- time column for the zero time; a duration is in nanoseconds.

CREATE TABLE train_projects (
    tenant_id           TEXT      NOT NULL,
    project_id          TEXT      NOT NULL,
    params              TEXT      NULL,
    paused_since        TIMESTAMP NULL,
    sandbox_cause       TEXT      NOT NULL DEFAULT '',
    sandbox_directory   TEXT      NOT NULL DEFAULT '',
    sandbox_credentials TEXT      NULL,
    next_entry_seq      INTEGER   NOT NULL DEFAULT 1,
    next_report_number  INTEGER   NOT NULL DEFAULT 1,
    next_segment_number INTEGER   NOT NULL DEFAULT 1,
    next_event_seq      INTEGER   NOT NULL DEFAULT 1,
    PRIMARY KEY (tenant_id, project_id)
);

CREATE TABLE train_targets (
    tenant_id           TEXT    NOT NULL,
    project_id          TEXT    NOT NULL,
    target              TEXT    NOT NULL,
    tip                 TEXT    NOT NULL DEFAULT '',
    target_exists       INTEGER NOT NULL DEFAULT 0,
    broken              INTEGER NOT NULL DEFAULT 0,
    failing_commit      TEXT    NOT NULL DEFAULT '',
    last_passing_commit TEXT    NOT NULL DEFAULT '',
    tip_check_retries   INTEGER NOT NULL DEFAULT 0,
    waive_refused       INTEGER NOT NULL DEFAULT 0,
    tip_read_key        TEXT    NOT NULL DEFAULT '',
    PRIMARY KEY (tenant_id, project_id, target)
);

CREATE TABLE train_entries (
    tenant_id           TEXT      NOT NULL,
    project_id          TEXT      NOT NULL,
    seq                 INTEGER   NOT NULL,
    unit_id             TEXT      NOT NULL,
    approval_id         TEXT      NOT NULL,
    target              TEXT      NOT NULL,
    urgent              INTEGER   NOT NULL DEFAULT 0,
    priority            TEXT      NOT NULL,
    range_from          TEXT      NOT NULL,
    range_to            TEXT      NOT NULL,
    location            TEXT      NOT NULL DEFAULT '',
    state               TEXT      NOT NULL,
    state_since         TIMESTAMP NOT NULL,
    held                INTEGER   NOT NULL DEFAULT 0,
    held_at             TIMESTAMP NULL,
    hold_yield_pending  INTEGER   NOT NULL DEFAULT 0,
    blocking_since      TIMESTAMP NULL,
    fix                 TEXT      NULL,
    report_number       INTEGER   NOT NULL DEFAULT 0,
    land_as_landed_base TEXT      NOT NULL DEFAULT '',
    build               TEXT      NULL,
    local_failures      INTEGER   NOT NULL DEFAULT 0,
    gone_reported       INTEGER   NOT NULL DEFAULT 0,
    submitted_at        TIMESTAMP NOT NULL,
    ended_at            TIMESTAMP NULL,
    PRIMARY KEY (tenant_id, project_id, seq)
);

CREATE UNIQUE INDEX train_entries_unfinished_unit
    ON train_entries (tenant_id, project_id, unit_id)
    WHERE ended_at IS NULL;
CREATE INDEX train_entries_target_state
    ON train_entries (tenant_id, project_id, target, state, seq);
CREATE INDEX train_entries_unit
    ON train_entries (tenant_id, project_id, unit_id, seq);

CREATE TABLE train_entry_dependencies (
    tenant_id  TEXT    NOT NULL,
    project_id TEXT    NOT NULL,
    entry_seq  INTEGER NOT NULL,
    unit_id    TEXT    NOT NULL,
    until      TEXT    NOT NULL,
    PRIMARY KEY (tenant_id, project_id, entry_seq, unit_id),
    FOREIGN KEY (tenant_id, project_id, entry_seq)
        REFERENCES train_entries (tenant_id, project_id, seq) ON DELETE CASCADE
);

CREATE INDEX train_entry_dependencies_unit
    ON train_entry_dependencies (tenant_id, project_id, unit_id);

CREATE TABLE train_segments (
    tenant_id          TEXT      NOT NULL,
    project_id         TEXT      NOT NULL,
    number             INTEGER   NOT NULL,
    entry_seq          INTEGER   NOT NULL,
    target             TEXT      NOT NULL,
    position           INTEGER   NOT NULL DEFAULT 0,
    base               TEXT      NOT NULL,
    tip                TEXT      NOT NULL,
    branch             TEXT      NOT NULL,
    branch_link        TEXT      NOT NULL DEFAULT '',
    state              TEXT      NOT NULL,
    urgent             INTEGER   NOT NULL DEFAULT 0,
    check_request_ref  TEXT      NOT NULL DEFAULT '',
    check_request_link TEXT      NOT NULL DEFAULT '',
    retries            INTEGER   NOT NULL DEFAULT 0,
    waiver_reason      TEXT      NOT NULL DEFAULT '',
    waiver_by          TEXT      NOT NULL DEFAULT '',
    waiver_report      INTEGER   NOT NULL DEFAULT 0,
    waiting_for_ahead  INTEGER   NOT NULL DEFAULT 0,
    landing_key        TEXT      NOT NULL DEFAULT '',
    check_key          TEXT      NOT NULL DEFAULT '',
    void_reason        TEXT      NOT NULL DEFAULT '',
    state_times        TEXT      NULL,
    build_started_at   TIMESTAMP NOT NULL,
    PRIMARY KEY (tenant_id, project_id, number)
);

CREATE INDEX train_segments_entry
    ON train_segments (tenant_id, project_id, entry_seq);
CREATE INDEX train_segments_target_state
    ON train_segments (tenant_id, project_id, target, state, position);

CREATE TABLE train_check_runs (
    tenant_id      TEXT      NOT NULL,
    project_id     TEXT      NOT NULL,
    segment_number INTEGER   NOT NULL,
    ordinal        INTEGER   NOT NULL,
    name           TEXT      NOT NULL,
    link           TEXT      NOT NULL DEFAULT '',
    started_at     TIMESTAMP NOT NULL,
    ended_at       TIMESTAMP NULL,
    PRIMARY KEY (tenant_id, project_id, segment_number, ordinal),
    FOREIGN KEY (tenant_id, project_id, segment_number)
        REFERENCES train_segments (tenant_id, project_id, number) ON DELETE CASCADE
);

CREATE TABLE train_reports (
    tenant_id      TEXT      NOT NULL,
    project_id     TEXT      NOT NULL,
    number         INTEGER   NOT NULL,
    entry_seq      INTEGER   NOT NULL,
    segment_number INTEGER   NOT NULL DEFAULT 0,
    kind           TEXT      NOT NULL,
    reason         TEXT      NOT NULL,
    evidence       TEXT      NOT NULL,
    can_retry      INTEGER   NOT NULL DEFAULT 0,
    can_waive      INTEGER   NOT NULL DEFAULT 0,
    issued_at      TIMESTAMP NOT NULL,
    stopped_ns     INTEGER   NOT NULL DEFAULT 0,
    answer_kind    TEXT      NOT NULL DEFAULT '',
    answer         TEXT      NULL,
    answered_at    TIMESTAMP NULL,
    PRIMARY KEY (tenant_id, project_id, number)
);

CREATE UNIQUE INDEX train_reports_unanswered_entry
    ON train_reports (tenant_id, project_id, entry_seq)
    WHERE answered_at IS NULL;
CREATE INDEX train_reports_entry
    ON train_reports (tenant_id, project_id, entry_seq);

CREATE TABLE train_actions (
    tenant_id           TEXT      NOT NULL,
    project_id          TEXT      NOT NULL,
    "key"               TEXT      NOT NULL,
    seq                 INTEGER   NOT NULL,
    kind                TEXT      NOT NULL,
    target              TEXT      NOT NULL DEFAULT '',
    entry_seq           INTEGER   NOT NULL DEFAULT 0,
    segment_number      INTEGER   NOT NULL DEFAULT 0,
    command_id          TEXT      NOT NULL DEFAULT '',
    step                TEXT      NOT NULL DEFAULT '',
    payload             TEXT      NULL,
    result              TEXT      NULL,
    attempts            INTEGER   NOT NULL DEFAULT 0,
    next_try_at         TIMESTAMP NULL,
    first_failed_at     TIMESTAMP NULL,
    blocked_class       TEXT      NOT NULL DEFAULT '',
    blocked_directory   TEXT      NOT NULL DEFAULT '',
    blocked_credentials TEXT      NULL,
    last_error          TEXT      NOT NULL DEFAULT '',
    created_at          TIMESTAMP NOT NULL,
    finished_at         TIMESTAMP NULL,
    PRIMARY KEY (tenant_id, project_id, "key")
);

CREATE UNIQUE INDEX train_actions_seq
    ON train_actions (tenant_id, project_id, seq);
CREATE INDEX train_actions_due
    ON train_actions (tenant_id, project_id, next_try_at)
    WHERE finished_at IS NULL;
CREATE INDEX train_actions_entry
    ON train_actions (tenant_id, project_id, entry_seq);
CREATE INDEX train_actions_finished
    ON train_actions (tenant_id, project_id, finished_at);

CREATE TABLE train_events (
    tenant_id      TEXT      NOT NULL,
    project_id     TEXT      NOT NULL,
    seq            INTEGER   NOT NULL,
    kind           TEXT      NOT NULL,
    at             TIMESTAMP NOT NULL,
    entry_unit     TEXT      NOT NULL DEFAULT '',
    entry_approval TEXT      NOT NULL DEFAULT '',
    entry_target   TEXT      NOT NULL DEFAULT '',
    segment_id     TEXT      NOT NULL DEFAULT '',
    segment_base   TEXT      NOT NULL DEFAULT '',
    segment_tip    TEXT      NOT NULL DEFAULT '',
    payload        TEXT      NOT NULL,
    PRIMARY KEY (tenant_id, project_id, seq)
);

CREATE TABLE train_unavailable_periods (
    tenant_id  TEXT      NOT NULL,
    project_id TEXT      NOT NULL,
    "no"       INTEGER   NOT NULL,
    target     TEXT      NOT NULL DEFAULT '',
    reason     TEXT      NOT NULL,
    started_at TIMESTAMP NOT NULL,
    ended_at   TIMESTAMP NULL,
    PRIMARY KEY (tenant_id, project_id, "no")
);

CREATE UNIQUE INDEX train_unavailable_periods_open
    ON train_unavailable_periods (tenant_id, project_id, target, reason)
    WHERE ended_at IS NULL;
CREATE INDEX train_unavailable_periods_started
    ON train_unavailable_periods (tenant_id, project_id, started_at);

CREATE TABLE train_base_checks (
    tenant_id       TEXT      NOT NULL,
    project_id      TEXT      NOT NULL,
    base            TEXT      NOT NULL,
    command_digest  TEXT      NOT NULL,
    passed          INTEGER   NOT NULL,
    failure_summary TEXT      NOT NULL DEFAULT '',
    recorded_at     TIMESTAMP NOT NULL,
    PRIMARY KEY (tenant_id, project_id, base, command_digest)
);
