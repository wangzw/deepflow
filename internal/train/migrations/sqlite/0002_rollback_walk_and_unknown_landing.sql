-- Rollback walks and unknown landings: how many times a target branch's
-- recorded tip was updated and the rollback walk in progress (JSON, NULL
-- when none); the update of the recorded tip at which a boarding entry was
-- recorded landed (0 unless landed); whether a segment's fast-forward came
-- back without a known outcome.

ALTER TABLE train_targets ADD COLUMN tip_updates INTEGER NOT NULL DEFAULT 0;
ALTER TABLE train_targets ADD COLUMN rollback_walk TEXT NULL;
ALTER TABLE train_entries ADD COLUMN landed_tip_update INTEGER NOT NULL DEFAULT 0;
ALTER TABLE train_segments ADD COLUMN landing_unknown INTEGER NOT NULL DEFAULT 0;
