package porttest

import (
	"context"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Telemetry is a programmable port.Telemetry.
type Telemetry struct {
	CommandRecordsFunc func(ctx context.Context, runs []ids.RunID) (map[ids.RunID]port.RunCommands, error)

	rec recorder
}

var _ port.Telemetry = (*Telemetry)(nil)

// Calls returns every call so far in order, failed ones included.
func (t *Telemetry) Calls() []Call { return t.rec.snapshot() }

// CommandRecords implements port.Telemetry.
func (t *Telemetry) CommandRecords(ctx context.Context, runs []ids.RunID) (map[ids.RunID]port.RunCommands, error) {
	f := t.CommandRecordsFunc
	if err := t.rec.enter(ctx, "CommandRecords", nil, f != nil, runs); err != nil {
		return nil, err
	}
	return f(ctx, runs)
}
