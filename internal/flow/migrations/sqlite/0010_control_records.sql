-- The control-record log: one row for each change of a control's result that
-- the stream of control records shows, at a position allocated in the
-- writing transaction. Like every flow table it carries the tenant; its
-- retention is the control results' (pruning a control's result prunes its
-- records, the tenant's newest record excepted). It is not back-filled: flow
-- is not wired into the service yet, so no database holds control results.

CREATE TABLE flow_control_records (
    tenant_id       TEXT      NOT NULL,
    position        INTEGER   NOT NULL,
    control_id      TEXT      NOT NULL,
    project_id      TEXT      NOT NULL DEFAULT '',
    conversation_id TEXT      NOT NULL DEFAULT '',
    control_kind    TEXT      NOT NULL,
    record_kind     TEXT      NOT NULL,
    target          TEXT      NOT NULL,
    outcome         TEXT      NOT NULL,
    reason          TEXT      NOT NULL DEFAULT '',
    result          TEXT      NULL,
    recorded_at     TIMESTAMP NOT NULL,
    PRIMARY KEY (tenant_id, position)
);

CREATE INDEX flow_control_records_control ON flow_control_records (tenant_id, control_id, position);
