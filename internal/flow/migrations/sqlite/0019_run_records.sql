-- The engine's record of the runs of each role's sessions on each unit, task
-- and cross-project report of a project (design-flow "核心数据结构", row
-- 条目上的运行): run_id is the run whose start's result the engine has
-- processed and whose outcome it has not, empty when there is none;
-- processed_run_id is the last run whose outcome the engine has processed,
-- and a start's result processed after that outcome does not record the run
-- again. Like every flow table it carries tenant_id, which leads its primary
-- key; no column holds a credential value or repository code.

CREATE TABLE flow_run_records (
    tenant_id        TEXT      NOT NULL,
    project_id       TEXT      NOT NULL DEFAULT '',
    object_kind      TEXT      NOT NULL,
    object_id        TEXT      NOT NULL DEFAULT '',
    session_kind     TEXT      NOT NULL,
    run_id           TEXT      NOT NULL DEFAULT '',
    processed_run_id TEXT      NOT NULL DEFAULT '',
    recorded_at      TIMESTAMP NOT NULL,
    PRIMARY KEY (tenant_id, project_id, object_kind, object_id, session_kind)
);
