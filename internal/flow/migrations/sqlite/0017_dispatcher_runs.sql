-- The dispatcher runs of each project (design-flow "核心数据结构", row
-- 调度的队列): run_id is the run of its dispatcher session whose start's
-- result the engine has processed and whose outcome it has not, empty when
-- there is none; the dispatcher queue starts or resumes no session while it
-- is set. processed_run_id is the last run whose outcome the engine has
-- processed; a start's result processed after it does not record that run.
-- Like every flow table it carries tenant_id, which leads its primary key;
-- no column holds a credential value or repository code.

CREATE TABLE flow_dispatcher_runs (
    tenant_id        TEXT      NOT NULL,
    project_id       TEXT      NOT NULL DEFAULT '',
    run_id           TEXT      NOT NULL DEFAULT '',
    processed_run_id TEXT      NOT NULL DEFAULT '',
    recorded_at      TIMESTAMP NOT NULL,
    PRIMARY KEY (tenant_id, project_id)
);
