-- exec's records: sandboxes, every id the sandbox module gave each sandbox,
-- commands, and the telemetry records of taking named credentials. Every
-- primary key and unique index starts with tenant_id. No column holds a
-- credential value or command output. A JSON column is NULL for a nil map or
-- list.

CREATE TABLE exec_sandboxes (
    tenant_id         TEXT      NOT NULL,
    id                TEXT      NOT NULL,
    idempotency_key   TEXT      NOT NULL,
    project_id        TEXT      NOT NULL DEFAULT '',
    kind              TEXT      NOT NULL,
    labels            TEXT      NULL,
    declaration       TEXT      NOT NULL,
    state             TEXT      NOT NULL,
    created_at        TIMESTAMP NOT NULL,
    running_since     TIMESTAMP NULL,
    suspended_at      TIMESTAMP NULL,
    destroyed_at      TIMESTAMP NULL,
    backend_id        TEXT      NOT NULL DEFAULT '',
    plan              BLOB      NULL,
    signer_command_id TEXT      NOT NULL DEFAULT '',
    PRIMARY KEY (tenant_id, id)
);

CREATE UNIQUE INDEX exec_sandboxes_idempotency_key
    ON exec_sandboxes (tenant_id, idempotency_key);
CREATE UNIQUE INDEX exec_sandboxes_dedicated
    ON exec_sandboxes (tenant_id, project_id)
    WHERE kind = 'dedicated' AND state <> 'destroyed';

CREATE TABLE exec_sandbox_backends (
    tenant_id  TEXT      NOT NULL,
    sandbox_id TEXT      NOT NULL,
    seq        INTEGER   NOT NULL,
    backend_id TEXT      NOT NULL,
    created_at TIMESTAMP NOT NULL,
    retired_at TIMESTAMP NULL,
    PRIMARY KEY (tenant_id, sandbox_id, seq),
    FOREIGN KEY (tenant_id, sandbox_id) REFERENCES exec_sandboxes (tenant_id, id)
);

CREATE INDEX exec_sandbox_backends_backend_id
    ON exec_sandbox_backends (tenant_id, backend_id);

CREATE TABLE exec_commands (
    tenant_id          TEXT      NOT NULL,
    id                 TEXT      NOT NULL,
    seq                INTEGER   NOT NULL,
    idempotency_key    TEXT      NOT NULL,
    sandbox_id         TEXT      NOT NULL,
    project_id         TEXT      NOT NULL DEFAULT '',
    origin_id          TEXT      NOT NULL DEFAULT '',
    argv               TEXT      NULL,
    dir                TEXT      NOT NULL DEFAULT '',
    env                TEXT      NULL,
    credential_names   TEXT      NULL,
    keep_stdin         INTEGER   NOT NULL DEFAULT 0,
    timeout            INTEGER   NOT NULL DEFAULT 0,
    main_clone         TEXT      NOT NULL DEFAULT '',
    queued             INTEGER   NOT NULL DEFAULT 0,
    state              TEXT      NOT NULL,
    created_at         TIMESTAMP NOT NULL,
    started_at         TIMESTAMP NULL,
    finished_at        TIMESTAMP NULL,
    reason             TEXT      NOT NULL DEFAULT '',
    exit_code          INTEGER   NULL,
    confirmed_started  INTEGER   NOT NULL DEFAULT 0,
    last_output_at     TIMESTAMP NULL,
    backend_sandbox_id TEXT      NOT NULL DEFAULT '',
    backend_command_id TEXT      NOT NULL DEFAULT '',
    PRIMARY KEY (tenant_id, id),
    FOREIGN KEY (tenant_id, sandbox_id) REFERENCES exec_sandboxes (tenant_id, id)
);

CREATE UNIQUE INDEX exec_commands_idempotency_key
    ON exec_commands (tenant_id, idempotency_key);
CREATE UNIQUE INDEX exec_commands_seq
    ON exec_commands (tenant_id, seq);
CREATE INDEX exec_commands_sandbox_seq
    ON exec_commands (tenant_id, sandbox_id, seq);
-- SQLite uses this partial index only for a query whose WHERE contains the
-- term state <> 'finished'.
CREATE INDEX exec_commands_unfinished
    ON exec_commands (tenant_id, sandbox_id, seq)
    WHERE state <> 'finished';

-- No foreign key to exec_commands: a record outlives the command record
-- deleted when the command definitely did not start, so it keeps the
-- command's project itself.
CREATE TABLE exec_credential_fetches (
    tenant_id  TEXT      NOT NULL,
    command_id TEXT      NOT NULL,
    seq        INTEGER   NOT NULL,
    project_id TEXT      NOT NULL DEFAULT '',
    origin_id  TEXT      NOT NULL DEFAULT '',
    at         TIMESTAMP NOT NULL,
    names      TEXT      NULL,
    ok         INTEGER   NOT NULL,
    missing    TEXT      NULL,
    PRIMARY KEY (tenant_id, command_id, seq)
);
