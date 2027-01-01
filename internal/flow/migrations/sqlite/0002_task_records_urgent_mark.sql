-- The engine record of an unfinished task, and the urgent mark on a unit's
-- engine record. The rules of 0001 carry over: every primary key and unique
-- index starts with tenant_id, no column holds a credential value or repository
-- code.

CREATE TABLE flow_task_records (
    tenant_id          TEXT      NOT NULL,
    task_id            TEXT      NOT NULL,
    project_id         TEXT      NOT NULL DEFAULT '',
    architect_returned INTEGER   NOT NULL DEFAULT 0,
    updated_at         TIMESTAMP NOT NULL,
    PRIMARY KEY (tenant_id, task_id)
);

CREATE INDEX flow_task_records_project ON flow_task_records (tenant_id, project_id);

ALTER TABLE flow_unit_records ADD COLUMN urgent_branch TEXT NOT NULL DEFAULT '';

CREATE INDEX flow_unit_records_urgent ON flow_unit_records (tenant_id, project_id, urgent_branch)
    WHERE urgent_branch <> '';
