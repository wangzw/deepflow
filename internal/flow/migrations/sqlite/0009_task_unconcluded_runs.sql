-- The runs of a task's architect that returned a valid result without
-- concluding the matter they were given, and what the conclusion of the last
-- of them lacked (design-flow "核心数据结构", row 任务的引擎记录). The first
-- column holds a JSON list of run identifiers, the second the engine's text;
-- neither holds a credential value or repository code.

ALTER TABLE flow_task_records ADD COLUMN unconcluded_runs TEXT NULL;
ALTER TABLE flow_task_records ADD COLUMN unconcluded_missing TEXT NOT NULL DEFAULT '';
