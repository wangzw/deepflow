-- The number of advancing actions ever recorded about each object of a
-- project (design-flow "核心数据结构", row 动作记录). The table is never
-- pruned; pruning the actions leaves it. Like every flow table it carries
-- tenant_id, which leads its primary key; no column holds a credential value
-- or repository code.

CREATE TABLE flow_action_sequences (
    tenant_id   TEXT    NOT NULL,
    project_id  TEXT    NOT NULL DEFAULT '',
    object_kind TEXT    NOT NULL,
    object_id   TEXT    NOT NULL DEFAULT '',
    count       INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant_id, project_id, object_kind, object_id)
);
