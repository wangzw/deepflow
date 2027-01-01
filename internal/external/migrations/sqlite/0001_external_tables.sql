-- external's ten kinds of data. Every primary key starts with tenant_id; no
-- column holds a token or the body of a comment.

-- observe_interval is a time.Duration in nanoseconds; 0 means the default.
CREATE TABLE external_projects (
    tenant_id        TEXT      NOT NULL,
    id               TEXT      NOT NULL,
    name             TEXT      NOT NULL,
    root             TEXT      NOT NULL,
    memory_dir       TEXT      NOT NULL,
    remote_url       TEXT      NOT NULL,
    forge_url        TEXT      NOT NULL,
    repo_id          TEXT      NOT NULL,
    repo_path        TEXT      NOT NULL,
    default_branch   TEXT      NOT NULL,
    observe_interval INTEGER   NOT NULL DEFAULT 0,
    registered_at    TIMESTAMP NOT NULL,
    confirmed_at     TIMESTAMP NOT NULL,
    PRIMARY KEY (tenant_id, id)
);

CREATE UNIQUE INDEX external_projects_repo
    ON external_projects (tenant_id, forge_url, repo_id);
CREATE INDEX external_projects_name
    ON external_projects (tenant_id, name);

-- observe_interval is as in external_projects.
CREATE TABLE external_pending_registrations (
    tenant_id        TEXT      NOT NULL,
    project_id       TEXT      NOT NULL,
    name             TEXT      NOT NULL,
    root             TEXT      NOT NULL,
    memory_dir       TEXT      NOT NULL,
    remote_url       TEXT      NOT NULL,
    forge_url        TEXT      NOT NULL,
    repo_id          TEXT      NOT NULL,
    repo_path        TEXT      NOT NULL,
    default_branch   TEXT      NOT NULL,
    observe_interval INTEGER   NOT NULL DEFAULT 0,
    is_new           INTEGER   NOT NULL,
    created_at       TIMESTAMP NOT NULL,
    PRIMARY KEY (tenant_id, project_id)
);

CREATE UNIQUE INDEX external_pending_registrations_repo
    ON external_pending_registrations (tenant_id, forge_url, repo_id);

CREATE TABLE external_target_branches (
    tenant_id     TEXT      NOT NULL,
    project_id    TEXT      NOT NULL,
    branch        TEXT      NOT NULL,
    observed      INTEGER   NOT NULL DEFAULT 0,
    head          TEXT      NOT NULL DEFAULT '',
    branch_exists INTEGER   NOT NULL DEFAULT 0,
    check_state   TEXT      NOT NULL DEFAULT '',
    check_url     TEXT      NOT NULL DEFAULT '',
    recorded_at   TIMESTAMP NULL,
    observed_at   TIMESTAMP NULL,
    PRIMARY KEY (tenant_id, project_id, branch)
);

CREATE TABLE external_issues (
    tenant_id  TEXT    NOT NULL,
    project_id TEXT    NOT NULL,
    item_id    TEXT    NOT NULL,
    issue_ref  TEXT    NOT NULL,
    issue_url  TEXT    NOT NULL,
    open       INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, project_id, item_id)
);

CREATE UNIQUE INDEX external_issues_ref
    ON external_issues (tenant_id, project_id, issue_ref);

CREATE TABLE external_comments (
    tenant_id  TEXT      NOT NULL,
    project_id TEXT      NOT NULL,
    comment_id TEXT      NOT NULL,
    issue_ref  TEXT      NOT NULL,
    url        TEXT      NOT NULL,
    author     TEXT      NOT NULL,
    written_at TIMESTAMP NOT NULL,
    PRIMARY KEY (tenant_id, project_id, comment_id)
);

CREATE INDEX external_comments_issue
    ON external_comments (tenant_id, project_id, issue_ref, written_at);

CREATE TABLE external_observation_progress (
    tenant_id             TEXT      NOT NULL,
    project_id            TEXT      NOT NULL,
    issue_position        TIMESTAMP NULL,
    comment_position      TIMESTAMP NULL,
    last_success_at       TIMESTAMP NULL,
    last_round_started_at TIMESTAMP NULL,
    last_round_succeeded  INTEGER   NOT NULL DEFAULT 0,
    last_round_cause      TEXT      NOT NULL DEFAULT '',
    last_round_text       TEXT      NOT NULL DEFAULT '',
    last_round_resume_at  TIMESTAMP NULL,
    PRIMARY KEY (tenant_id, project_id)
);

-- content holds the fields of the change's kind as JSON text.
CREATE TABLE external_changes (
    tenant_id   TEXT      NOT NULL,
    number      INTEGER   NOT NULL,
    project_id  TEXT      NOT NULL,
    kind        TEXT      NOT NULL,
    appended_at TIMESTAMP NOT NULL,
    content     TEXT      NOT NULL DEFAULT '',
    PRIMARY KEY (tenant_id, number)
);

CREATE INDEX external_changes_project
    ON external_changes (tenant_id, project_id, number);

-- op and outcome are forge.Op and forge.Outcome as JSON text.
CREATE TABLE external_write_records (
    tenant_id       TEXT      NOT NULL,
    idempotency_key TEXT      NOT NULL,
    project_id      TEXT      NOT NULL,
    op_kind         TEXT      NOT NULL,
    item_id         TEXT      NOT NULL DEFAULT '',
    request_ref     TEXT      NOT NULL DEFAULT '',
    digest          TEXT      NOT NULL,
    op              TEXT      NOT NULL,
    state           TEXT      NOT NULL,
    sent_at         TIMESTAMP NOT NULL,
    reruns          INTEGER   NOT NULL DEFAULT 0,
    outcome         TEXT      NOT NULL DEFAULT '',
    failure_cause   TEXT      NOT NULL DEFAULT '',
    failure_text    TEXT      NOT NULL DEFAULT '',
    finished_at     TIMESTAMP NULL,
    updated_at      TIMESTAMP NULL,
    PRIMARY KEY (tenant_id, idempotency_key)
);

CREATE INDEX external_write_records_item
    ON external_write_records (tenant_id, project_id, op_kind, item_id, state);
CREATE INDEX external_write_records_request
    ON external_write_records (tenant_id, project_id, op_kind, request_ref);

CREATE TABLE external_token_states (
    tenant_id TEXT      NOT NULL,
    forge_url TEXT      NOT NULL,
    invalid   INTEGER   NOT NULL,
    failure   TEXT      NOT NULL DEFAULT '',
    since     TIMESTAMP NOT NULL,
    PRIMARY KEY (tenant_id, forge_url)
);

CREATE TABLE external_forge_credentials (
    tenant_id     TEXT NOT NULL,
    forge_url     TEXT NOT NULL,
    credential_id TEXT NOT NULL,
    PRIMARY KEY (tenant_id, forge_url)
);
