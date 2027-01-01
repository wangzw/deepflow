-- A dispatch stop keeps the object its latest retry dispatched and when; a
-- unit's engine record keeps which credentials of which plan version, named
-- but not handed to the engineer, its architect's mailbox already holds; a
-- hold mark keeps the credentials its hold waits for. The rules of 0001
-- carry over: a JSON column is NULL for a nil or empty value, and the
-- columns hold credential names only, never a credential value or
-- repository code.

ALTER TABLE flow_dispatch_stops ADD COLUMN trial_kind TEXT NOT NULL DEFAULT '';
ALTER TABLE flow_dispatch_stops ADD COLUMN trial_id TEXT NOT NULL DEFAULT '';
ALTER TABLE flow_dispatch_stops ADD COLUMN trial_at TIMESTAMP NULL;

ALTER TABLE flow_unit_records ADD COLUMN withheld_credentials TEXT NULL;

ALTER TABLE flow_hold_marks ADD COLUMN credentials TEXT NULL;
