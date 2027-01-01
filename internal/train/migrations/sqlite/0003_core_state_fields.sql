-- The rest of the core's state: for a target branch, the checks of the
-- latest check request taken over, the checks failing on the recorded tip,
-- the units landed since the last passing commit and how many of them
-- during the breakage, a fetched tip that differed from the recorded tip and
-- the recorded tip it differed from, and the yield preparation (JSON, NULL
-- when none); whether a boarding entry's build location waits for a
-- restore; a segment's changed files, last poll of a pending conclusion,
-- failing checks and due retry; when a report's failure deadline stopped
-- counting; and the sequence number of an event's boarding entry, 0 when
-- none. The rules of 0001 carry over.
--
-- The two tables that gain several columns are rebuilt, one ALTER TABLE per
-- column being slow: the table is copied aside, dropped, created in the new
-- shape and filled from the copy. train_check_runs is rebuilt with
-- train_segments, whose drop would otherwise delete its rows.

CREATE TABLE train_targets_before AS SELECT * FROM train_targets;
DROP TABLE train_targets;

CREATE TABLE train_targets (
    tenant_id           TEXT    NOT NULL,
    project_id          TEXT    NOT NULL,
    target              TEXT    NOT NULL,
    tip                 TEXT    NOT NULL DEFAULT '',
    target_exists       INTEGER NOT NULL DEFAULT 0,
    broken              INTEGER NOT NULL DEFAULT 0,
    failing_commit      TEXT    NOT NULL DEFAULT '',
    last_passing_commit TEXT    NOT NULL DEFAULT '',
    tip_check_retries   INTEGER NOT NULL DEFAULT 0,
    waive_refused       INTEGER NOT NULL DEFAULT 0,
    tip_read_key        TEXT    NOT NULL DEFAULT '',
    tip_updates         INTEGER NOT NULL DEFAULT 0,
    rollback_walk       TEXT    NULL,
    check_usage         INTEGER NOT NULL DEFAULT 0,
    tip_failed_checks   TEXT    NULL,
    landed_since_pass   TEXT    NULL,
    landed_while_broken INTEGER NOT NULL DEFAULT 0,
    fetched_tip         TEXT    NOT NULL DEFAULT '',
    fetched_against     TEXT    NOT NULL DEFAULT '',
    yield_preparation   TEXT    NULL,
    PRIMARY KEY (tenant_id, project_id, target)
);

INSERT INTO train_targets (
    tenant_id, project_id, target, tip, target_exists, broken, failing_commit,
    last_passing_commit, tip_check_retries, waive_refused, tip_read_key,
    tip_updates, rollback_walk)
SELECT tenant_id, project_id, target, tip, target_exists, broken, failing_commit,
       last_passing_commit, tip_check_retries, waive_refused, tip_read_key,
       tip_updates, rollback_walk
FROM train_targets_before;

DROP TABLE train_targets_before;

CREATE TABLE train_check_runs_before AS SELECT * FROM train_check_runs;
CREATE TABLE train_segments_before AS SELECT * FROM train_segments;
DROP TABLE train_check_runs;
DROP TABLE train_segments;

CREATE TABLE train_segments (
    tenant_id          TEXT      NOT NULL,
    project_id         TEXT      NOT NULL,
    number             INTEGER   NOT NULL,
    entry_seq          INTEGER   NOT NULL,
    target             TEXT      NOT NULL,
    position           INTEGER   NOT NULL DEFAULT 0,
    base               TEXT      NOT NULL,
    tip                TEXT      NOT NULL,
    branch             TEXT      NOT NULL,
    branch_link        TEXT      NOT NULL DEFAULT '',
    state              TEXT      NOT NULL,
    urgent             INTEGER   NOT NULL DEFAULT 0,
    check_request_ref  TEXT      NOT NULL DEFAULT '',
    check_request_link TEXT      NOT NULL DEFAULT '',
    retries            INTEGER   NOT NULL DEFAULT 0,
    waiver_reason      TEXT      NOT NULL DEFAULT '',
    waiver_by          TEXT      NOT NULL DEFAULT '',
    waiver_report      INTEGER   NOT NULL DEFAULT 0,
    waiting_for_ahead  INTEGER   NOT NULL DEFAULT 0,
    landing_key        TEXT      NOT NULL DEFAULT '',
    check_key          TEXT      NOT NULL DEFAULT '',
    void_reason        TEXT      NOT NULL DEFAULT '',
    state_times        TEXT      NULL,
    build_started_at   TIMESTAMP NOT NULL,
    landing_unknown    INTEGER   NOT NULL DEFAULT 0,
    changed_files      TEXT      NULL,
    polled_at          TIMESTAMP NULL,
    failed_checks      TEXT      NULL,
    retry_due          INTEGER   NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant_id, project_id, number)
);

INSERT INTO train_segments (
    tenant_id, project_id, number, entry_seq, target, position, base, tip,
    branch, branch_link, state, urgent, check_request_ref, check_request_link,
    retries, waiver_reason, waiver_by, waiver_report, waiting_for_ahead,
    landing_key, check_key, void_reason, state_times, build_started_at,
    landing_unknown)
SELECT tenant_id, project_id, number, entry_seq, target, position, base, tip,
       branch, branch_link, state, urgent, check_request_ref, check_request_link,
       retries, waiver_reason, waiver_by, waiver_report, waiting_for_ahead,
       landing_key, check_key, void_reason, state_times, build_started_at,
       landing_unknown
FROM train_segments_before;

CREATE INDEX train_segments_entry
    ON train_segments (tenant_id, project_id, entry_seq);
CREATE INDEX train_segments_target_state
    ON train_segments (tenant_id, project_id, target, state, position);

CREATE TABLE train_check_runs (
    tenant_id      TEXT      NOT NULL,
    project_id     TEXT      NOT NULL,
    segment_number INTEGER   NOT NULL,
    ordinal        INTEGER   NOT NULL,
    name           TEXT      NOT NULL,
    link           TEXT      NOT NULL DEFAULT '',
    started_at     TIMESTAMP NOT NULL,
    ended_at       TIMESTAMP NULL,
    PRIMARY KEY (tenant_id, project_id, segment_number, ordinal),
    FOREIGN KEY (tenant_id, project_id, segment_number)
        REFERENCES train_segments (tenant_id, project_id, number) ON DELETE CASCADE
);

INSERT INTO train_check_runs (
    tenant_id, project_id, segment_number, ordinal, name, link, started_at, ended_at)
SELECT tenant_id, project_id, segment_number, ordinal, name, link, started_at, ended_at
FROM train_check_runs_before;

DROP TABLE train_check_runs_before;
DROP TABLE train_segments_before;

ALTER TABLE train_entries ADD COLUMN restore_pending INTEGER NOT NULL DEFAULT 0;
ALTER TABLE train_reports ADD COLUMN stopped_since TIMESTAMP NULL;
ALTER TABLE train_events ADD COLUMN entry_seq INTEGER NOT NULL DEFAULT 0;
