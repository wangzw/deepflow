-- telemetry's records: runs with their completion state, raw events,
-- command records, usage per model and executor, usage per tool, and drop
-- counts per UTC day. Every primary key and index starts with tenant_id.

CREATE TABLE telemetry_runs (
    tenant_id           TEXT      NOT NULL,
    run_id              TEXT      NOT NULL,
    state               TEXT      NOT NULL,
    possibly_incomplete INTEGER   NOT NULL DEFAULT 0,
    events_expired      INTEGER   NOT NULL DEFAULT 0,
    last_event_at       TIMESTAMP NULL,
    PRIMARY KEY (tenant_id, run_id)
);

-- A Bash command's text is kept only in telemetry_commands.
CREATE TABLE telemetry_raw_events (
    tenant_id          TEXT      NOT NULL,
    run_id             TEXT      NOT NULL,
    sequence           INTEGER   NOT NULL,
    kind               TEXT      NOT NULL,
    at                 TIMESTAMP NOT NULL,
    executor           TEXT      NOT NULL DEFAULT '',
    model              TEXT      NOT NULL DEFAULT '',
    input_tokens       INTEGER   NOT NULL DEFAULT 0,
    output_tokens      INTEGER   NOT NULL DEFAULT 0,
    cache_read_tokens  INTEGER   NOT NULL DEFAULT 0,
    cache_write_tokens INTEGER   NOT NULL DEFAULT 0,
    cost_micro_usd     INTEGER   NOT NULL DEFAULT 0,
    duration_ms        INTEGER   NOT NULL DEFAULT 0,
    status_code        INTEGER   NOT NULL DEFAULT 0,
    attempt            INTEGER   NOT NULL DEFAULT 0,
    tool               TEXT      NOT NULL DEFAULT '',
    tool_use_id        TEXT      NOT NULL DEFAULT '',
    result             TEXT      NOT NULL DEFAULT '',
    error_class        TEXT      NOT NULL DEFAULT '',
    PRIMARY KEY (tenant_id, run_id, sequence)
);

CREATE INDEX telemetry_raw_events_at
    ON telemetry_raw_events (tenant_id, at);

CREATE TABLE telemetry_commands (
    tenant_id   TEXT      NOT NULL,
    run_id      TEXT      NOT NULL,
    tool_use_id TEXT      NOT NULL,
    at          TIMESTAMP NOT NULL,
    text        TEXT      NOT NULL,
    full_length INTEGER   NOT NULL,
    result      TEXT      NOT NULL,
    executor    TEXT      NOT NULL DEFAULT '',
    source      TEXT      NOT NULL,
    PRIMARY KEY (tenant_id, run_id, tool_use_id)
);

CREATE INDEX telemetry_commands_run_at
    ON telemetry_commands (tenant_id, run_id, at);

CREATE TABLE telemetry_model_usage (
    tenant_id          TEXT    NOT NULL,
    run_id             TEXT    NOT NULL,
    model              TEXT    NOT NULL,
    executor           TEXT    NOT NULL,
    input_tokens       INTEGER NOT NULL DEFAULT 0,
    output_tokens      INTEGER NOT NULL DEFAULT 0,
    cache_read_tokens  INTEGER NOT NULL DEFAULT 0,
    cache_write_tokens INTEGER NOT NULL DEFAULT 0,
    cost_micro_usd     INTEGER NOT NULL DEFAULT 0,
    requests           INTEGER NOT NULL DEFAULT 0,
    errors             INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant_id, run_id, model, executor)
);

CREATE TABLE telemetry_tool_usage (
    tenant_id         TEXT    NOT NULL,
    run_id            TEXT    NOT NULL,
    tool              TEXT    NOT NULL,
    calls             INTEGER NOT NULL DEFAULT 0,
    failures          INTEGER NOT NULL DEFAULT 0,
    total_duration_ms INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant_id, run_id, tool)
);

CREATE TABLE telemetry_drop_counts (
    tenant_id TEXT      NOT NULL,
    day       TIMESTAMP NOT NULL,
    reason    TEXT      NOT NULL,
    count     INTEGER   NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant_id, day, reason)
);
