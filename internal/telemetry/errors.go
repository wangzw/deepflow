package telemetry

import "errors"

// ErrUnknownRun reports that a single-run read found no such run.
var ErrUnknownRun = errors.New("telemetry: unknown run")

// ErrNotBackfillable reports that a run's usage cannot be written back because
// the run has a total or no outcome.
var ErrNotBackfillable = errors.New("telemetry: run is not backfillable")
