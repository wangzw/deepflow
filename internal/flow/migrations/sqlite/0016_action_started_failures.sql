-- The number of failed outcomes of an action after which something had
-- started under its execution key, which the key is derived from; a failure
-- that started nothing leaves the key as it was. It is not back-filled: flow
-- is not wired into the service yet, so no database holds actions.

ALTER TABLE flow_actions ADD COLUMN started_failures INTEGER NOT NULL DEFAULT 0;
