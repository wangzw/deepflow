package steprun

import (
	"context"

	"github.com/vislake/speed/pkg/clock"

	"github.com/wangzw/deepflow/internal/flow/port"
)

// ExecRunner is the Runner over flow's port to exec. It holds no state between calls, is
// safe for concurrent use and starts no goroutine.
type ExecRunner struct {
	exec  port.Exec
	clock clock.Clock
}

var _ Runner = (*ExecRunner)(nil)

// New returns a Runner that runs steps through e and waits between queries on c.
func New(e port.Exec, c clock.Clock) *ExecRunner {
	return &ExecRunner{exec: e, clock: c}
}

// Run validates req, resumes the project sandbox, starts the step and waits for it to end
// (design-flow "执行和结局"); a step that did not start or whose start is unknown ends at
// once.
func (r *ExecRunner) Run(ctx context.Context, req Request) (Result, error) {
	if err := req.Validate(); err != nil {
		return Result{}, err
	}
	cmd, ended, err := start(ctx, r.exec, req)
	switch {
	case err != nil:
		return Result{}, err
	case ended != nil:
		return *ended, nil
	}
	return wait(ctx, r.exec, r.clock, req, cmd)
}
