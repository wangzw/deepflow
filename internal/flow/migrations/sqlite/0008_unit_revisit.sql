-- The look the engineer last wrote and the count of scheduled resumes, kept
-- in a unit's engine record because a revisit timer entry is deleted when it
-- falls due; and the review session whose conclusion the engine processed
-- last, which a review does not resume while its end is still to be done.
-- The rules of 0001 carry over: no column holds a credential value or
-- repository code.

ALTER TABLE flow_unit_records ADD COLUMN revisit TEXT NULL;
ALTER TABLE flow_unit_records ADD COLUMN concluded TEXT NOT NULL DEFAULT '';
