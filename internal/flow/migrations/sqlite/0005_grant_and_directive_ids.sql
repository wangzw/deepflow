-- A grant and a directive get an identifier of their own, which the controls
-- that revoke a grant or delete a directive name; the number stays their
-- place in the project's display order. Rows stored before have an empty
-- identifier, which the unique indexes leave out and no identifier selects.

ALTER TABLE flow_grants ADD COLUMN id TEXT NOT NULL DEFAULT '';
ALTER TABLE flow_directives ADD COLUMN id TEXT NOT NULL DEFAULT '';

CREATE UNIQUE INDEX flow_grants_id ON flow_grants (tenant_id, id) WHERE id <> '';
CREATE UNIQUE INDEX flow_directives_id ON flow_directives (tenant_id, id) WHERE id <> '';
