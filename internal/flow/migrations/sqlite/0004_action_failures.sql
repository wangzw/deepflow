-- The number of recorded outcomes of an action that failed, which the
-- execution key is derived from.

ALTER TABLE flow_actions ADD COLUMN failures INTEGER NOT NULL DEFAULT 0;
