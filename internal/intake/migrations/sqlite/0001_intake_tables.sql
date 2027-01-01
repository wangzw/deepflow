-- intake's four kinds of data: conversations, their entries, the runs that
-- hand entries to the assistant session, and the positions up to which each
-- source of changes was read. Every primary key starts with tenant_id.

CREATE TABLE intake_conversations (
    tenant_id            TEXT    NOT NULL,
    id                   TEXT    NOT NULL,
    create_key           TEXT    NOT NULL,
    project_id           TEXT    NOT NULL DEFAULT '',
    session_id           TEXT    NOT NULL DEFAULT '',
    digest_position      TEXT    NOT NULL DEFAULT '',
    failures             INTEGER NOT NULL DEFAULT 0,
    stuck_raised         INTEGER NOT NULL DEFAULT 0,
    discard_key          TEXT    NOT NULL DEFAULT '',
    created_at           TIMESTAMP NOT NULL,
    active_at            TIMESTAMP NOT NULL,
    discard_requested_at TIMESTAMP NULL,
    discarded_at         TIMESTAMP NULL,
    PRIMARY KEY (tenant_id, id)
);

CREATE UNIQUE INDEX intake_conversations_create_key
    ON intake_conversations (tenant_id, create_key);
CREATE INDEX intake_conversations_session_id
    ON intake_conversations (session_id);

CREATE TABLE intake_entries (
    tenant_id            TEXT    NOT NULL,
    conversation_id      TEXT    NOT NULL,
    no                   INTEGER NOT NULL,
    seq                  INTEGER NOT NULL,
    kind                 TEXT    NOT NULL,
    created_at           TIMESTAMP NOT NULL,
    updated_at           TIMESTAMP NOT NULL,
    text                 TEXT    NOT NULL DEFAULT '',
    key                  TEXT    NOT NULL DEFAULT '',
    delivery             TEXT    NOT NULL DEFAULT '',
    from_conversation_id TEXT    NOT NULL DEFAULT '',
    run_id               TEXT    NOT NULL DEFAULT '',
    control              TEXT    NOT NULL DEFAULT '',
    target               TEXT    NOT NULL DEFAULT '',
    words                TEXT    NOT NULL DEFAULT '',
    outcome              TEXT    NOT NULL DEFAULT '',
    reason               TEXT    NOT NULL DEFAULT '',
    session_id           TEXT    NOT NULL DEFAULT '',
    item_id              TEXT    NOT NULL DEFAULT '',
    answers_no           INTEGER NOT NULL DEFAULT 0,
    settled              INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant_id, conversation_id, no)
);

CREATE UNIQUE INDEX intake_entries_seq
    ON intake_entries (tenant_id, seq);
CREATE UNIQUE INDEX intake_entries_key
    ON intake_entries (tenant_id, conversation_id, kind, key)
    WHERE key <> '';
CREATE INDEX intake_entries_run_id
    ON intake_entries (run_id);

CREATE TABLE intake_runs (
    tenant_id       TEXT    NOT NULL,
    key             TEXT    NOT NULL,
    conversation_id TEXT    NOT NULL,
    session_id      TEXT    NOT NULL DEFAULT '',
    run_id          TEXT    NOT NULL DEFAULT '',
    entries         TEXT    NOT NULL DEFAULT '[]',
    digest_to       TEXT    NOT NULL DEFAULT '',
    note            TEXT    NOT NULL DEFAULT '',
    planned_at      TIMESTAMP NOT NULL,
    dispatched_at   TIMESTAMP NULL,
    outcome         TEXT    NOT NULL DEFAULT '',
    outcome_reason  TEXT    NOT NULL DEFAULT '',
    ended_at        TIMESTAMP NULL,
    PRIMARY KEY (tenant_id, key)
);

CREATE INDEX intake_runs_conversation_id
    ON intake_runs (conversation_id);
CREATE INDEX intake_runs_run_id
    ON intake_runs (run_id);

CREATE TABLE intake_positions (
    tenant_id  TEXT NOT NULL,
    source     TEXT NOT NULL,
    position   TEXT NOT NULL DEFAULT '',
    updated_at TIMESTAMP NOT NULL,
    PRIMARY KEY (tenant_id, source)
);
