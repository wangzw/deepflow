-- One row per tenant of the roster for every service start and every normal
-- stop. A start with no stop after it marks a run that did not end normally.
CREATE TABLE host_lifecycle_records (
    tenant_id   TEXT      NOT NULL,
    id          TEXT      NOT NULL,
    kind        TEXT      NOT NULL CHECK (kind IN ('start', 'stop')),
    recorded_at TIMESTAMP NOT NULL,
    version     TEXT      NOT NULL,
    PRIMARY KEY (tenant_id, id)
);

CREATE INDEX host_lifecycle_records_recorded_at ON host_lifecycle_records (tenant_id, recorded_at);
