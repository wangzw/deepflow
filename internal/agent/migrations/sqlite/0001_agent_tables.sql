-- agent's records: sessions, runs, the per-model token counts of a run,
-- messages written to runs, questions, and change records. Every primary key
-- and unique index starts with tenant_id. No column holds a credential
-- value, command output or a run token in clear. A JSON column is NULL for a
-- nil list or object. An empty text in a column that holds an identifier or a
-- name means "none".

CREATE TABLE agent_sessions (
    tenant_id       TEXT      NOT NULL,
    id              TEXT      NOT NULL,
    start_key       TEXT      NOT NULL DEFAULT '',
    kind            TEXT      NOT NULL,
    project_id      TEXT      NOT NULL DEFAULT '',
    item_id         TEXT      NOT NULL DEFAULT '',
    submission_id   TEXT      NOT NULL DEFAULT '',
    report_id       TEXT      NOT NULL DEFAULT '',
    conversation_id TEXT      NOT NULL DEFAULT '',
    state           TEXT      NOT NULL,
    sandbox_id      TEXT      NOT NULL DEFAULT '',
    launch          TEXT      NULL,
    brief_version   TEXT      NOT NULL DEFAULT '',
    created_at      TIMESTAMP NOT NULL,
    ended_at        TIMESTAMP NULL,
    PRIMARY KEY (tenant_id, id)
);

CREATE UNIQUE INDEX agent_sessions_start_key
    ON agent_sessions (tenant_id, start_key)
    WHERE start_key <> '';
CREATE INDEX agent_sessions_project
    ON agent_sessions (tenant_id, project_id, item_id);

CREATE TABLE agent_runs (
    tenant_id          TEXT      NOT NULL,
    id                 TEXT      NOT NULL,
    session_id         TEXT      NOT NULL,
    idempotency_key    TEXT      NOT NULL DEFAULT '',
    message            TEXT      NOT NULL DEFAULT '',
    command_line       TEXT      NULL,
    allowed_kinds      TEXT      NULL,
    credentials        TEXT      NULL,
    fresh_transcript   INTEGER   NOT NULL DEFAULT 0,
    ended_architect    TEXT      NOT NULL DEFAULT '',
    command_id         TEXT      NOT NULL DEFAULT '',
    unknown_reason     TEXT      NOT NULL DEFAULT '',
    started_at         TIMESTAMP NOT NULL,
    ended_at           TIMESTAMP NULL,
    stop_requested_at  TIMESTAMP NULL,
    interrupted        INTEGER   NOT NULL DEFAULT 0,
    terminated_by_user INTEGER   NOT NULL DEFAULT 0,
    outcome_kind       TEXT      NULL,
    outcome            TEXT      NULL,
    model              TEXT      NOT NULL DEFAULT '',
    end_value_cost     INTEGER   NULL,
    end_value_no_cost  INTEGER   NOT NULL DEFAULT 0,
    end_value_missing  TEXT      NOT NULL DEFAULT '',
    usage_cost         INTEGER   NULL,
    usage_no_cost      INTEGER   NOT NULL DEFAULT 0,
    usage_source       TEXT      NOT NULL DEFAULT '',
    usage_possibly_low INTEGER   NOT NULL DEFAULT 0,
    token_digest       TEXT      NOT NULL DEFAULT '',
    PRIMARY KEY (tenant_id, id),
    FOREIGN KEY (tenant_id, session_id) REFERENCES agent_sessions (tenant_id, id)
);

CREATE UNIQUE INDEX agent_runs_idempotency_key
    ON agent_runs (tenant_id, idempotency_key)
    WHERE idempotency_key <> '';
CREATE INDEX agent_runs_session
    ON agent_runs (tenant_id, session_id, started_at, id);
CREATE INDEX agent_runs_outcome_kind
    ON agent_runs (tenant_id, outcome_kind);
CREATE INDEX agent_runs_id
    ON agent_runs (id);
CREATE INDEX agent_runs_token_digest
    ON agent_runs (token_digest);

CREATE TABLE agent_run_model_usage (
    tenant_id          TEXT    NOT NULL,
    run_id             TEXT    NOT NULL,
    role               TEXT    NOT NULL,
    model              TEXT    NOT NULL,
    input_tokens       INTEGER NOT NULL,
    output_tokens      INTEGER NOT NULL,
    cache_read_tokens  INTEGER NOT NULL,
    cache_write_tokens INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, run_id, role, model),
    FOREIGN KEY (tenant_id, run_id) REFERENCES agent_runs (tenant_id, id)
);

CREATE TABLE agent_input_messages (
    tenant_id    TEXT      NOT NULL,
    run_id       TEXT      NOT NULL,
    id           TEXT      NOT NULL,
    seq          INTEGER   NOT NULL,
    purpose      TEXT      NOT NULL,
    text         TEXT      NOT NULL,
    written_at   TIMESTAMP NULL,
    confirmed_at TIMESTAMP NULL,
    PRIMARY KEY (tenant_id, run_id, id),
    FOREIGN KEY (tenant_id, run_id) REFERENCES agent_runs (tenant_id, id)
);

CREATE UNIQUE INDEX agent_input_messages_seq
    ON agent_input_messages (tenant_id, run_id, seq);

CREATE TABLE agent_questions (
    tenant_id         TEXT      NOT NULL,
    id                TEXT      NOT NULL,
    run_id            TEXT      NOT NULL,
    session_id        TEXT      NOT NULL,
    target_item_id    TEXT      NOT NULL DEFAULT '',
    target_project_id TEXT      NOT NULL DEFAULT '',
    text              TEXT      NOT NULL,
    asked_at          TIMESTAMP NOT NULL,
    answer_text       TEXT      NOT NULL DEFAULT '',
    answer_source     TEXT      NOT NULL DEFAULT '',
    answer_run_id     TEXT      NOT NULL DEFAULT '',
    answered_at       TIMESTAMP NULL,
    PRIMARY KEY (tenant_id, id),
    FOREIGN KEY (tenant_id, run_id) REFERENCES agent_runs (tenant_id, id)
);

CREATE TABLE agent_run_changes (
    tenant_id   TEXT      NOT NULL,
    stream      TEXT      NOT NULL,
    seq         INTEGER   NOT NULL,
    kind        TEXT      NOT NULL,
    at          TIMESTAMP NOT NULL,
    run_id      TEXT      NOT NULL DEFAULT '',
    session_id  TEXT      NOT NULL DEFAULT '',
    question_id TEXT      NOT NULL DEFAULT '',
    message_id  TEXT      NOT NULL DEFAULT '',
    purpose     TEXT      NOT NULL DEFAULT '',
    outcome     TEXT      NULL,
    PRIMARY KEY (tenant_id, stream, seq)
);
