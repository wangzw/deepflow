-- A cross-project report rests on a list of decisions, the unboarding of a
-- unit from the merge train is asked by a list of parties, and a train report
-- keeps train's reason and whether it was found related to the unit. A value
-- of the earlier shape becomes a list of that one value, an empty one none.
-- The rules of 0001 carry over: a JSON column is NULL for a nil or empty
-- value, no column holds a credential value or repository code.
--
-- The two tables whose column changes its type are rebuilt: the table is
-- copied aside, dropped, created in the new shape and filled from the copy.

CREATE TABLE flow_reports_before AS SELECT * FROM flow_reports;
DROP TABLE flow_reports;

CREATE TABLE flow_reports (
    tenant_id       TEXT      NOT NULL,
    id              TEXT      NOT NULL,
    project_id      TEXT      NOT NULL DEFAULT '',
    from_project_id TEXT      NOT NULL DEFAULT '',
    from_task_id    TEXT      NOT NULL DEFAULT '',
    follows_id      TEXT      NOT NULL DEFAULT '',
    content         TEXT      NOT NULL DEFAULT '',
    known_items     TEXT      NULL,
    progress        TEXT      NOT NULL DEFAULT '',
    conclusion      TEXT      NULL,
    user_answer     TEXT      NULL,
    completions     INTEGER   NOT NULL DEFAULT 0,
    received_at     TIMESTAMP NOT NULL,
    updated_at      TIMESTAMP NOT NULL,
    withdrawn_at    TIMESTAMP NULL,
    basis           TEXT      NULL,
    PRIMARY KEY (tenant_id, id)
);

INSERT INTO flow_reports (
    tenant_id, id, project_id, from_project_id, from_task_id, follows_id,
    content, known_items, progress, conclusion, user_answer, completions,
    received_at, updated_at, withdrawn_at, basis)
SELECT tenant_id, id, project_id, from_project_id, from_task_id, follows_id,
       content, known_items, progress, conclusion, user_answer, completions,
       received_at, updated_at, withdrawn_at,
       CASE WHEN basis_id <> '' THEN json_array(basis_id) END
FROM flow_reports_before;

DROP TABLE flow_reports_before;

CREATE INDEX flow_reports_project ON flow_reports (tenant_id, project_id);
CREATE INDEX flow_reports_from_project ON flow_reports (tenant_id, from_project_id);

CREATE TABLE flow_train_units_before AS SELECT * FROM flow_train_units;
DROP TABLE flow_train_units;

CREATE TABLE flow_train_units (
    tenant_id           TEXT      NOT NULL,
    unit_id             TEXT      NOT NULL,
    project_id          TEXT      NOT NULL DEFAULT '',
    approval_id         TEXT      NOT NULL DEFAULT '',
    handed_at           TIMESTAMP NOT NULL,
    handed_priority     TEXT      NOT NULL DEFAULT '',
    handed_urgent       INTEGER   NOT NULL DEFAULT 0,
    handed_dependencies TEXT      NULL,
    hold                TEXT      NOT NULL DEFAULT '',
    unboard             TEXT      NOT NULL DEFAULT '',
    unboard_for         TEXT      NOT NULL DEFAULT '',
    rework              INTEGER   NOT NULL DEFAULT 0,
    rework_report       INTEGER   NOT NULL DEFAULT 0,
    worktree_owner      TEXT      NOT NULL DEFAULT '',
    updated_at          TIMESTAMP NOT NULL,
    unboard_by          TEXT      NULL,
    PRIMARY KEY (tenant_id, unit_id)
);

INSERT INTO flow_train_units (
    tenant_id, unit_id, project_id, approval_id, handed_at, handed_priority,
    handed_urgent, handed_dependencies, hold, unboard, unboard_for, rework,
    rework_report, worktree_owner, updated_at, unboard_by)
SELECT tenant_id, unit_id, project_id, approval_id, handed_at, handed_priority,
       handed_urgent, handed_dependencies, hold, unboard, unboard_for, rework,
       rework_report, worktree_owner, updated_at,
       CASE WHEN unboard_by <> '' THEN json_array(unboard_by) END
FROM flow_train_units_before;

DROP TABLE flow_train_units_before;

CREATE INDEX flow_train_units_project ON flow_train_units (tenant_id, project_id);

ALTER TABLE flow_train_reports ADD COLUMN reason TEXT NOT NULL DEFAULT '';
ALTER TABLE flow_train_reports ADD COLUMN related INTEGER NOT NULL DEFAULT 0;
