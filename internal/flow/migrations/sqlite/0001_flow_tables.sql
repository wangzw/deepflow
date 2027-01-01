-- flow's own records. Every table has tenant_id and project_id, which is empty
-- for a service-level row, and every primary key and unique index starts with
-- tenant_id. Kinds, steps, states and reasons are the texts of flow's types, so
-- partial unique indexes test only columns the store owns. A JSON column is
-- NULL for a nil or empty value. No column holds a credential value or
-- repository code.

CREATE TABLE flow_requirements (
    tenant_id        TEXT      NOT NULL,
    id               TEXT      NOT NULL,
    project_id       TEXT      NOT NULL DEFAULT '',
    words            TEXT      NOT NULL DEFAULT '',
    statement        TEXT      NOT NULL DEFAULT '',
    design_doc       TEXT      NOT NULL DEFAULT '',
    target_branch    TEXT      NOT NULL DEFAULT '',
    completion       TEXT      NOT NULL DEFAULT '',
    conversation_id  TEXT      NOT NULL DEFAULT '',
    control          TEXT      NOT NULL,
    submitted_at     TIMESTAMP NOT NULL,
    withdrawn_at     TIMESTAMP NULL,
    withdraw_control TEXT      NOT NULL DEFAULT '',
    PRIMARY KEY (tenant_id, id)
);

CREATE UNIQUE INDEX flow_requirements_control ON flow_requirements (tenant_id, control);
CREATE INDEX flow_requirements_project ON flow_requirements (tenant_id, project_id);

CREATE TABLE flow_grants (
    tenant_id      TEXT      NOT NULL,
    project_id     TEXT      NOT NULL DEFAULT '',
    no             INTEGER   NOT NULL,
    words          TEXT      NOT NULL DEFAULT '',
    scope          TEXT      NOT NULL DEFAULT '',
    expires_at     TIMESTAMP NULL,
    credentials    TEXT      NULL,
    source         TEXT      NOT NULL DEFAULT '',
    pending_id     TEXT      NOT NULL DEFAULT '',
    control        TEXT      NOT NULL DEFAULT '',
    granted_at     TIMESTAMP NOT NULL,
    revoked_at     TIMESTAMP NULL,
    revoke_control TEXT      NOT NULL DEFAULT '',
    PRIMARY KEY (tenant_id, project_id, no)
);

CREATE UNIQUE INDEX flow_grants_control ON flow_grants (tenant_id, control) WHERE control <> '';

CREATE TABLE flow_directives (
    tenant_id      TEXT      NOT NULL,
    project_id     TEXT      NOT NULL DEFAULT '',
    no             INTEGER   NOT NULL,
    words          TEXT      NOT NULL DEFAULT '',
    control        TEXT      NOT NULL DEFAULT '',
    added_at       TIMESTAMP NOT NULL,
    deleted_at     TIMESTAMP NULL,
    delete_control TEXT      NOT NULL DEFAULT '',
    PRIMARY KEY (tenant_id, project_id, no)
);

CREATE UNIQUE INDEX flow_directives_control ON flow_directives (tenant_id, control) WHERE control <> '';

CREATE TABLE flow_reports (
    tenant_id       TEXT      NOT NULL,
    id              TEXT      NOT NULL,
    project_id      TEXT      NOT NULL DEFAULT '',
    from_project_id TEXT      NOT NULL DEFAULT '',
    from_task_id    TEXT      NOT NULL DEFAULT '',
    follows_id      TEXT      NOT NULL DEFAULT '',
    content         TEXT      NOT NULL DEFAULT '',
    known_items     TEXT      NULL,
    basis_id        TEXT      NOT NULL DEFAULT '',
    progress        TEXT      NOT NULL DEFAULT '',
    conclusion      TEXT      NULL,
    user_answer     TEXT      NULL,
    completions     INTEGER   NOT NULL DEFAULT 0,
    received_at     TIMESTAMP NOT NULL,
    updated_at      TIMESTAMP NOT NULL,
    withdrawn_at    TIMESTAMP NULL,
    PRIMARY KEY (tenant_id, id)
);

CREATE INDEX flow_reports_project ON flow_reports (tenant_id, project_id);
CREATE INDEX flow_reports_from_project ON flow_reports (tenant_id, from_project_id);

CREATE TABLE flow_policies (
    tenant_id  TEXT      NOT NULL,
    project_id TEXT      NOT NULL DEFAULT '',
    document   TEXT      NULL,
    control    TEXT      NOT NULL DEFAULT '',
    updated_at TIMESTAMP NOT NULL,
    PRIMARY KEY (tenant_id, project_id)
);

CREATE TABLE flow_project_pauses (
    tenant_id      TEXT      NOT NULL,
    project_id     TEXT      NOT NULL DEFAULT '',
    no             INTEGER   NOT NULL,
    started_at     TIMESTAMP NOT NULL,
    ended_at       TIMESTAMP NULL,
    pause_control  TEXT      NOT NULL DEFAULT '',
    resume_control TEXT      NOT NULL DEFAULT '',
    PRIMARY KEY (tenant_id, project_id, no)
);

CREATE UNIQUE INDEX flow_project_pauses_open ON flow_project_pauses (tenant_id, project_id)
    WHERE ended_at IS NULL;

CREATE TABLE flow_dispatch_stops (
    tenant_id   TEXT      NOT NULL,
    project_id  TEXT      NOT NULL DEFAULT '',
    no          INTEGER   NOT NULL,
    reason      TEXT      NOT NULL,
    started_at  TIMESTAMP NOT NULL,
    ended_at    TIMESTAMP NULL,
    next_try_at TIMESTAMP NULL,
    reset_at    TIMESTAMP NULL,
    detail      TEXT      NOT NULL DEFAULT '',
    PRIMARY KEY (tenant_id, project_id, no)
);

CREATE UNIQUE INDEX flow_dispatch_stops_open ON flow_dispatch_stops (tenant_id, project_id, reason)
    WHERE ended_at IS NULL;

CREATE TABLE flow_positions (
    tenant_id  TEXT      NOT NULL,
    project_id TEXT      NOT NULL DEFAULT '',
    source     TEXT      NOT NULL,
    position   INTEGER   NOT NULL DEFAULT 0,
    updated_at TIMESTAMP NOT NULL,
    PRIMARY KEY (tenant_id, project_id, source)
);

CREATE TABLE flow_inputs (
    tenant_id  TEXT      NOT NULL,
    project_id TEXT      NOT NULL DEFAULT '',
    seq        INTEGER   NOT NULL,
    kind       TEXT      NOT NULL,
    identity   TEXT      NOT NULL,
    payload    TEXT      NULL,
    at         TIMESTAMP NOT NULL,
    PRIMARY KEY (tenant_id, project_id, seq)
);

CREATE UNIQUE INDEX flow_inputs_identity ON flow_inputs (tenant_id, project_id, kind, identity);

CREATE TABLE flow_stalls (
    tenant_id       TEXT      NOT NULL,
    project_id      TEXT      NOT NULL DEFAULT '',
    no              INTEGER   NOT NULL,
    key             TEXT      NOT NULL,
    kind            TEXT      NOT NULL,
    object_kind     TEXT      NOT NULL DEFAULT '',
    object_id       TEXT      NOT NULL DEFAULT '',
    run_id          TEXT      NOT NULL DEFAULT '',
    situation       TEXT      NOT NULL DEFAULT '',
    deferred        TEXT      NULL,
    affected        TEXT      NULL,
    stops_dispatch  INTEGER   NOT NULL DEFAULT 0,
    dispatch_reason TEXT      NOT NULL DEFAULT '',
    detail          TEXT      NOT NULL DEFAULT '',
    recorded_at     TIMESTAMP NOT NULL,
    cleared_at      TIMESTAMP NULL,
    PRIMARY KEY (tenant_id, project_id, no)
);

CREATE UNIQUE INDEX flow_stalls_present ON flow_stalls (tenant_id, project_id, key)
    WHERE cleared_at IS NULL;

CREATE TABLE flow_control_results (
    tenant_id       TEXT      NOT NULL,
    id              TEXT      NOT NULL,
    project_id      TEXT      NOT NULL DEFAULT '',
    conversation_id TEXT      NOT NULL DEFAULT '',
    words           TEXT      NOT NULL DEFAULT '',
    kind            TEXT      NOT NULL,
    request         TEXT      NULL,
    step            TEXT      NOT NULL DEFAULT '',
    outcome         TEXT      NOT NULL DEFAULT '',
    reason          TEXT      NOT NULL DEFAULT '',
    result          TEXT      NULL,
    final           INTEGER   NOT NULL DEFAULT 0,
    created_at      TIMESTAMP NOT NULL,
    updated_at      TIMESTAMP NOT NULL,
    position        INTEGER   NOT NULL,
    PRIMARY KEY (tenant_id, id)
);

CREATE UNIQUE INDEX flow_control_results_position ON flow_control_results (tenant_id, position);
CREATE INDEX flow_control_results_updated ON flow_control_results (tenant_id, project_id, updated_at);

CREATE TABLE flow_actions (
    tenant_id        TEXT      NOT NULL,
    key              TEXT      NOT NULL,
    seq              INTEGER   NOT NULL,
    project_id       TEXT      NOT NULL DEFAULT '',
    kind             TEXT      NOT NULL,
    object_kind      TEXT      NOT NULL,
    object_id        TEXT      NOT NULL DEFAULT '',
    advancing        INTEGER   NOT NULL DEFAULT 0,
    purpose          TEXT      NOT NULL DEFAULT '',
    payload          TEXT      NULL,
    status           TEXT      NOT NULL,
    tries            INTEGER   NOT NULL DEFAULT 0,
    counted          INTEGER   NOT NULL DEFAULT 0,
    recorded_at      TIMESTAMP NOT NULL,
    started_at       TIMESTAMP NULL,
    next_try_at      TIMESTAMP NULL,
    first_failure_at TIMESTAMP NULL,
    finished_at      TIMESTAMP NULL,
    last_error       TEXT      NOT NULL DEFAULT '',
    cause            TEXT      NOT NULL DEFAULT '',
    result           TEXT      NULL,
    PRIMARY KEY (tenant_id, key)
);

CREATE UNIQUE INDEX flow_actions_seq ON flow_actions (tenant_id, seq);
CREATE INDEX flow_actions_object ON flow_actions (tenant_id, object_kind, object_id);
-- At most one unfinished advancing action per object (design-flow "核心数据结构").
CREATE UNIQUE INDEX flow_actions_advancing ON flow_actions (tenant_id, project_id, object_kind, object_id)
    WHERE advancing = 1 AND finished_at IS NULL;
CREATE INDEX flow_actions_due ON flow_actions (tenant_id, next_try_at) WHERE finished_at IS NULL;
CREATE INDEX flow_actions_finished ON flow_actions (tenant_id, project_id, finished_at);

CREATE TABLE flow_timers (
    tenant_id   TEXT      NOT NULL,
    project_id  TEXT      NOT NULL DEFAULT '',
    key         TEXT      NOT NULL,
    kind        TEXT      NOT NULL DEFAULT '',
    object_kind TEXT      NOT NULL DEFAULT '',
    object_id   TEXT      NOT NULL DEFAULT '',
    due_at      TIMESTAMP NOT NULL,
    payload     TEXT      NULL,
    created_at  TIMESTAMP NOT NULL,
    PRIMARY KEY (tenant_id, project_id, key)
);

CREATE INDEX flow_timers_due ON flow_timers (tenant_id, due_at);
CREATE INDEX flow_timers_object ON flow_timers (tenant_id, object_kind, object_id);

CREATE TABLE flow_queue_items (
    tenant_id       TEXT      NOT NULL,
    project_id      TEXT      NOT NULL DEFAULT '',
    no              INTEGER   NOT NULL,
    owner_kind      TEXT      NOT NULL,
    owner_id        TEXT      NOT NULL DEFAULT '',
    box             TEXT      NOT NULL,
    category        TEXT      NOT NULL DEFAULT '',
    kind            TEXT      NOT NULL,
    origin          TEXT      NULL,
    units           TEXT      NULL,
    await_questions TEXT      NULL,
    await_pendings  TEXT      NULL,
    held_reason     TEXT      NOT NULL DEFAULT '',
    dependency      TEXT      NULL,
    payload         TEXT      NULL,
    created_at      TIMESTAMP NOT NULL,
    taken_run_id    TEXT      NOT NULL DEFAULT '',
    taken_at        TIMESTAMP NULL,
    settled_at      TIMESTAMP NULL,
    settled         TEXT      NOT NULL DEFAULT '',
    PRIMARY KEY (tenant_id, project_id, no)
);

CREATE INDEX flow_queue_items_owner ON flow_queue_items (tenant_id, owner_kind, owner_id)
    WHERE settled_at IS NULL;

CREATE TABLE flow_deliveries (
    tenant_id        TEXT      NOT NULL,
    project_id       TEXT      NOT NULL DEFAULT '',
    kind             TEXT      NOT NULL,
    ref              TEXT      NOT NULL,
    session_id       TEXT      NOT NULL DEFAULT '',
    item_id          TEXT      NOT NULL DEFAULT '',
    status           TEXT      NOT NULL DEFAULT '',
    held_for         TEXT      NULL,
    released_at      TIMESTAMP NULL,
    delivered_run_id TEXT      NOT NULL DEFAULT '',
    delivered_at     TIMESTAMP NULL,
    reply_text       TEXT      NOT NULL DEFAULT '',
    reply_by         TEXT      NOT NULL DEFAULT '',
    reply_run        TEXT      NOT NULL DEFAULT '',
    reply_at         TIMESTAMP NULL,
    reply_position   INTEGER   NOT NULL DEFAULT 0,
    created_at       TIMESTAMP NOT NULL,
    updated_at       TIMESTAMP NOT NULL,
    PRIMARY KEY (tenant_id, project_id, kind, ref)
);

CREATE UNIQUE INDEX flow_deliveries_reply_position ON flow_deliveries (tenant_id, reply_position)
    WHERE reply_position > 0;
CREATE INDEX flow_deliveries_item ON flow_deliveries (tenant_id, item_id);
CREATE INDEX flow_deliveries_session ON flow_deliveries (tenant_id, session_id);

CREATE TABLE flow_plan_batches (
    tenant_id  TEXT      NOT NULL,
    project_id TEXT      NOT NULL DEFAULT '',
    no         INTEGER   NOT NULL,
    task_id    TEXT      NOT NULL DEFAULT '',
    run_id     TEXT      NOT NULL DEFAULT '',
    step       TEXT      NOT NULL DEFAULT '',
    reasons    TEXT      NULL,
    created_at TIMESTAMP NOT NULL,
    settled_at TIMESTAMP NULL,
    PRIMARY KEY (tenant_id, project_id, no)
);

CREATE TABLE flow_plan_batch_members (
    tenant_id  TEXT    NOT NULL,
    project_id TEXT    NOT NULL DEFAULT '',
    batch_no   INTEGER NOT NULL,
    unit_id    TEXT    NOT NULL,
    version    INTEGER NOT NULL DEFAULT 0,
    conclusion TEXT    NOT NULL DEFAULT '',
    detail     TEXT    NULL,
    PRIMARY KEY (tenant_id, project_id, batch_no, unit_id),
    FOREIGN KEY (tenant_id, project_id, batch_no)
        REFERENCES flow_plan_batches (tenant_id, project_id, no) ON DELETE CASCADE
);

CREATE INDEX flow_plan_batch_members_unit ON flow_plan_batch_members (tenant_id, unit_id);

CREATE TABLE flow_dispatch_queue (
    tenant_id     TEXT      NOT NULL,
    project_id    TEXT      NOT NULL DEFAULT '',
    no            INTEGER   NOT NULL,
    kind          TEXT      NOT NULL DEFAULT '',
    target_branch TEXT      NOT NULL DEFAULT '',
    batches       TEXT      NULL,
    session_id    TEXT      NOT NULL DEFAULT '',
    created_at    TIMESTAMP NOT NULL,
    started_at    TIMESTAMP NULL,
    settled_at    TIMESTAMP NULL,
    outcome       TEXT      NOT NULL DEFAULT '',
    PRIMARY KEY (tenant_id, project_id, no)
);

-- One comparison or cause finding runs at a time per project.
CREATE UNIQUE INDEX flow_dispatch_queue_running ON flow_dispatch_queue (tenant_id, project_id)
    WHERE started_at IS NOT NULL AND settled_at IS NULL;

CREATE TABLE flow_branch_faults (
    tenant_id     TEXT      NOT NULL,
    project_id    TEXT      NOT NULL DEFAULT '',
    target_branch TEXT      NOT NULL,
    step          TEXT      NOT NULL DEFAULT '',
    evidence      TEXT      NULL,
    cause         TEXT      NULL,
    cause_at      TIMESTAMP NULL,
    task_id       TEXT      NOT NULL DEFAULT '',
    repair_units  TEXT      NULL,
    pending_id    TEXT      NOT NULL DEFAULT '',
    opened_at     TIMESTAMP NOT NULL,
    updated_at    TIMESTAMP NOT NULL,
    PRIMARY KEY (tenant_id, project_id, target_branch)
);

CREATE TABLE flow_train_units (
    tenant_id           TEXT      NOT NULL,
    unit_id             TEXT      NOT NULL,
    project_id          TEXT      NOT NULL DEFAULT '',
    approval_id         TEXT      NOT NULL DEFAULT '',
    handed_at           TIMESTAMP NOT NULL,
    handed_priority     TEXT      NOT NULL DEFAULT '',
    handed_urgent       INTEGER   NOT NULL DEFAULT 0,
    handed_dependencies TEXT      NULL,
    hold                TEXT      NOT NULL DEFAULT '',
    unboard             TEXT      NOT NULL DEFAULT '',
    unboard_for         TEXT      NOT NULL DEFAULT '',
    unboard_by          TEXT      NOT NULL DEFAULT '',
    rework              INTEGER   NOT NULL DEFAULT 0,
    rework_report       INTEGER   NOT NULL DEFAULT 0,
    worktree_owner      TEXT      NOT NULL DEFAULT '',
    updated_at          TIMESTAMP NOT NULL,
    PRIMARY KEY (tenant_id, unit_id)
);

CREATE INDEX flow_train_units_project ON flow_train_units (tenant_id, project_id);

CREATE TABLE flow_train_reports (
    tenant_id    TEXT      NOT NULL,
    project_id   TEXT      NOT NULL DEFAULT '',
    no           INTEGER   NOT NULL,
    unit_id      TEXT      NOT NULL,
    kind         TEXT      NOT NULL DEFAULT '',
    segment      TEXT      NOT NULL DEFAULT '',
    step         TEXT      NOT NULL DEFAULT '',
    payload      TEXT      NULL,
    answer       TEXT      NULL,
    answered_at  TIMESTAMP NULL,
    inapplicable TEXT      NULL,
    counted      INTEGER   NOT NULL DEFAULT 0,
    received_at  TIMESTAMP NOT NULL,
    PRIMARY KEY (tenant_id, project_id, no)
);

CREATE INDEX flow_train_reports_unit ON flow_train_reports (tenant_id, unit_id);

CREATE TABLE flow_worktrees (
    tenant_id     TEXT      NOT NULL,
    unit_id       TEXT      NOT NULL,
    project_id    TEXT      NOT NULL DEFAULT '',
    needed        INTEGER   NOT NULL DEFAULT 0,
    changes_code  INTEGER   NOT NULL DEFAULT 0,
    requested_by  TEXT      NOT NULL DEFAULT '',
    ready         INTEGER   NOT NULL DEFAULT 0,
    rebuild       INTEGER   NOT NULL DEFAULT 0,
    path          TEXT      NOT NULL DEFAULT '',
    branch        TEXT      NOT NULL DEFAULT '',
    start_commit  TEXT      NOT NULL DEFAULT '',
    start_source  TEXT      NOT NULL DEFAULT '',
    start_unit_id TEXT      NOT NULL DEFAULT '',
    prepared_at   TIMESTAMP NULL,
    updated_at    TIMESTAMP NOT NULL,
    PRIMARY KEY (tenant_id, unit_id)
);

CREATE INDEX flow_worktrees_project ON flow_worktrees (tenant_id, project_id);

CREATE TABLE flow_unit_records (
    tenant_id           TEXT      NOT NULL,
    unit_id             TEXT      NOT NULL,
    project_id          TEXT      NOT NULL DEFAULT '',
    handed_plan_version INTEGER   NOT NULL DEFAULT 0,
    pending_return      TEXT      NULL,
    engine_check        TEXT      NULL,
    check_failures      TEXT      NULL,
    updated_at          TIMESTAMP NOT NULL,
    PRIMARY KEY (tenant_id, unit_id)
);

CREATE INDEX flow_unit_records_project ON flow_unit_records (tenant_id, project_id);

CREATE TABLE flow_hold_marks (
    tenant_id  TEXT    NOT NULL,
    hold_id    TEXT    NOT NULL,
    project_id TEXT    NOT NULL DEFAULT '',
    unit_id    TEXT    NOT NULL,
    report     INTEGER NOT NULL DEFAULT 0,
    re_review  INTEGER NOT NULL DEFAULT 0,
    loop       TEXT    NOT NULL DEFAULT '',
    PRIMARY KEY (tenant_id, hold_id)
);

CREATE INDEX flow_hold_marks_unit ON flow_hold_marks (tenant_id, unit_id);
CREATE INDEX flow_hold_marks_project ON flow_hold_marks (tenant_id, project_id);
