-- reconcile's tables. Every row belongs to one tenant, and tenant_id leads every
-- key and unique index. Instants are DATETIME text, which db.sqlite writes in
-- UTC. Enumerations are stored as their stable text, the empty text being the
-- zero value; JSON columns hold the encoding of the store package.

-- One row per appearance of an anomaly, identified by its appearance position.
-- affected is the complete JSON list of affected objects; projects is the JSON
-- array of their distinct projects, for the project filter. cleared_at and
-- cleared_pos are NULL while the anomaly is present, known_reason and known_at
-- while it is not known. At most one row per cause key is present.
CREATE TABLE IF NOT EXISTS reconcile_anomaly_records (
    tenant_id      TEXT     NOT NULL,
    appeared_pos   INTEGER  NOT NULL CHECK (appeared_pos > 0),
    cause_key      TEXT     NOT NULL,
    source         TEXT     NOT NULL,
    stops_dispatch INTEGER  NOT NULL CHECK (stops_dispatch IN (0, 1)),
    affected       TEXT     NOT NULL,
    projects       TEXT     NOT NULL,
    since          DATETIME NOT NULL,
    appeared_at    DATETIME NOT NULL,
    last_seen_at   DATETIME NOT NULL,
    cleared_at     DATETIME,
    cleared_pos    INTEGER,
    known_reason   TEXT,
    known_at       DATETIME,
    PRIMARY KEY (tenant_id, appeared_pos),
    CHECK ((cleared_at IS NULL) = (cleared_pos IS NULL)),
    CHECK ((known_reason IS NULL) = (known_at IS NULL))
);

CREATE UNIQUE INDEX IF NOT EXISTS reconcile_anomaly_records_present
    ON reconcile_anomaly_records (tenant_id, cause_key) WHERE cleared_pos IS NULL;

CREATE INDEX IF NOT EXISTS reconcile_anomaly_records_cleared
    ON reconcile_anomaly_records (tenant_id, cleared_pos) WHERE cleared_pos IS NOT NULL;

-- What the last successful check found: one row per anomaly reconcile itself
-- found (ref is the cause key) and one per waiting unit (ref is the unit's item
-- id). project is the unit's project, or the one project all affected objects
-- of an anomaly belong to and empty otherwise; since is the anomaly's, or the
-- earliest of the unit's direct waits and NULL when it has none. payload is
-- the JSON of the rest of the value. Each saved check replaces every row.
CREATE TABLE IF NOT EXISTS reconcile_check_results (
    tenant_id TEXT     NOT NULL,
    kind      TEXT     NOT NULL CHECK (kind IN ('anomaly', 'waiting-unit')),
    ref       TEXT     NOT NULL,
    project   TEXT     NOT NULL,
    since     DATETIME,
    payload   TEXT     NOT NULL,
    PRIMARY KEY (tenant_id, kind, ref)
);

-- One row per tenant: the last successful check, the last recorded instant the
-- service was alive (NULL until there is one) and the last position given out.
CREATE TABLE IF NOT EXISTS reconcile_check_state (
    tenant_id  TEXT     NOT NULL,
    checked_at DATETIME,
    alive_at   DATETIME,
    last_pos   INTEGER  NOT NULL CHECK (last_pos >= 0),
    PRIMARY KEY (tenant_id)
);

-- One row per excluded period. The scope of the whole service is three empty
-- scope columns. end_at is NULL while the period is open, and at most one
-- period of a kind and scope is open.
CREATE TABLE IF NOT EXISTS reconcile_excluded_periods (
    tenant_id     TEXT     NOT NULL,
    kind          TEXT     NOT NULL,
    scope_project TEXT     NOT NULL,
    scope_kind    TEXT     NOT NULL,
    scope_id      TEXT     NOT NULL,
    start_at      DATETIME NOT NULL,
    end_at        DATETIME,
    PRIMARY KEY (tenant_id, kind, scope_project, scope_kind, scope_id, start_at)
);

CREATE UNIQUE INDEX IF NOT EXISTS reconcile_excluded_periods_open
    ON reconcile_excluded_periods (tenant_id, kind, scope_project, scope_kind, scope_id)
    WHERE end_at IS NULL;

CREATE INDEX IF NOT EXISTS reconcile_excluded_periods_end
    ON reconcile_excluded_periods (tenant_id, end_at);
