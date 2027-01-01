package telemetry

import "errors"

// ErrUnknownRun reports that a single-run read found no such run.
var ErrUnknownRun = errors.New("telemetry: unknown run")
