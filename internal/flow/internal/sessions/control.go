package sessions

import (
	"context"
	"errors"
	"fmt"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// CauseSessionRunning is the cause of an end-session that agent refused
// because the session has a run in progress.
const CauseSessionRunning = "session-running"

// NewStopRun returns the handler of stop-run, or an error wrapping ErrInvalid
// for a nil agent.
func NewStopRun(a port.Agent) (core.Handler, error) {
	if a == nil {
		return nil, fmt.Errorf("%w config: Agent is nil", ErrInvalid)
	}
	return stopRun{agent: a}, nil
}

// NewEndSession returns the handler of end-session, or an error wrapping
// ErrInvalid for a nil agent.
func NewEndSession(a port.Agent) (core.Handler, error) {
	if a == nil {
		return nil, fmt.Errorf("%w config: Agent is nil", ErrInvalid)
	}
	return endSession{agent: a}, nil
}

// Handlers returns the seven handlers of the session actions, one per kind:
// the five start kinds, stop-run and end-session. It returns the error of New
// for an invalid cfg.
func Handlers(cfg Config) ([]core.Handler, error) {
	s, err := New(cfg)
	if err != nil {
		return nil, err
	}
	out := make([]core.Handler, 0, len(startKinds)+2)
	for _, k := range startKinds {
		h, err := s.Handler(k)
		if err != nil {
			return nil, err
		}
		out = append(out, h)
	}
	return append(out, stopRun{agent: cfg.Agent}, endSession{agent: cfg.Agent}), nil
}

type stopRun struct{ agent port.Agent }

func (stopRun) Kind() core.ActionKind { return core.ActionStopRun }

func (stopRun) Recheck(*core.Snapshot, core.Action) (bool, error) { return true, nil }

// Execute asks the run of the payload to stop. agent answers nil for a run
// that has already ended.
func (h stopRun) Execute(ctx context.Context, a core.Action, _ core.Execution) (core.ActionOutcome, error) {
	p, err := core.DecodeStopRun(a)
	if err != nil {
		return core.ActionOutcome{}, fmt.Errorf("sessions: %w", err)
	}
	if err := h.agent.RequestStop(ctx, p.Run); err != nil {
		return *classified(core.StatusFailed, "stopping the run failed", err), nil
	}
	return core.ActionOutcome{Status: core.StatusDone}, nil
}

type endSession struct{ agent port.Agent }

func (endSession) Kind() core.ActionKind { return core.ActionEndSession }

func (endSession) Recheck(*core.Snapshot, core.Action) (bool, error) { return true, nil }

// Execute ends the session of the action's object. A session that has already
// ended is done; one with a run in progress fails with CauseSessionRunning.
func (h endSession) Execute(ctx context.Context, a core.Action, _ core.Execution) (core.ActionOutcome, error) {
	err := h.agent.End(ctx, ids.SessionID(a.Object.ID))
	switch {
	case err == nil, errors.Is(err, port.ErrSessionEnded):
		return core.ActionOutcome{Status: core.StatusDone}, nil
	case errors.Is(err, port.ErrSessionRunning):
		o := classified(core.StatusFailed, "the session has a run in progress", err)
		o.Cause = CauseSessionRunning
		return *o, nil
	}
	return *classified(core.StatusFailed, "ending the session failed", err), nil
}
