-- The runs of a task's architect that returned a valid result without
-- concluding the matter they were given (design-flow "核心数据结构", row
-- 任务的引擎记录). The column holds a JSON list of run identifiers and no
-- credential value or repository code.

ALTER TABLE flow_task_records ADD COLUMN unconcluded_runs TEXT NULL;
