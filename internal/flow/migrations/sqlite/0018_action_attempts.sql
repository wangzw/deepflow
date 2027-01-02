-- The number of executions of an action begun, resends included, which
-- numbers each execution so that a step it must take afresh every time,
-- such as a session start's checkout, gets a key of its own. It is not
-- back-filled: flow is not wired into the service yet, so no database holds
-- actions.

ALTER TABLE flow_actions ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0;
