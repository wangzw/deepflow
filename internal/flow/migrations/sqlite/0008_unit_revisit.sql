-- The look the engineer last wrote and the count of scheduled resumes, kept
-- in a unit's engine record because a revisit timer entry is deleted when it
-- falls due. The rules of 0001 carry over: no column holds a credential value
-- or repository code.

ALTER TABLE flow_unit_records ADD COLUMN revisit TEXT NULL;
