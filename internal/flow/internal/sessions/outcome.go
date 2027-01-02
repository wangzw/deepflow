package sessions

import (
	"errors"
	"fmt"
	"slices"

	"github.com/wangzw/deepflow/internal/base/errclass"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// The causes of start outcomes, design-reconcile's shared markers;
// causeMissingPrefix is followed by the first name agent reported missing.
const (
	causeSandboxCapacity  = "sandbox-capacity"
	causeSandboxBackend   = "sandbox-backend"
	causeModelServerError = "model-server-error"
	causeMissingPrefix    = "credential:"
)

// agentDefects are agent's answers to a request it should never have been
// given.
var agentDefects = []errclass.Named{
	{Err: port.ErrKeyConflict, Name: "key-conflict"},
	{Err: port.ErrInvalidRequest, Name: "invalid-request"},
	{Err: port.ErrUnknownSession, Name: "unknown-session"},
}

func isDefect(err error) bool {
	return slices.ContainsFunc(agentDefects, func(n errclass.Named) bool { return errors.Is(err, n.Err) })
}

// defect is a handler defect caused by an answer of agent. Its text names
// what failed and the cause's class, never the cause's text.
type defect struct {
	what  string
	cause error
}

func (e *defect) Error() string {
	return "sessions: " + e.what + ": " + errclass.Of(e.cause, agentDefects...)
}

func (e *defect) Unwrap() error { return e.cause }

// classified returns an outcome of status whose Detail is what followed by
// err's class.
func classified(status core.ActionStatus, what string, err error) *core.ActionOutcome {
	return &core.ActionOutcome{Status: status, Detail: what + ": " + errclass.Of(err)}
}

// startedNothing marks the failure o as one that started nothing under the
// execution's key and returns it.
func startedNothing(o *core.ActionOutcome) *core.ActionOutcome {
	o.NothingStarted = true
	return o
}

// answer turns what agent's Start or Resume returned for b into the start's
// data, data with the session, the run and the brief's echo added; the
// outcome of a start that did not happen or whose result is unknown; or a
// defect.
func answer(b core.SessionBrief, data core.SessionStarted, got port.SessionStarted, err error) (core.SessionStarted, *core.ActionOutcome, error) {
	var notStarted *port.NotStartedError
	switch {
	case err == nil && got.Unknown:
		return core.SessionStarted{}, &core.ActionOutcome{
			Status: core.StatusStartUnknown, Detail: "start result unknown", Cause: causeSandboxBackend,
		}, nil
	case err == nil:
		data.Session, data.Run, data.Purpose, data.PlanVersion, data.Carried = got.Session, got.Run, b.Purpose, b.PlanVersion, b.Carried
		return data, nil, nil
	case isDefect(err):
		return core.SessionStarted{}, nil, &defect{what: "agent refused the request", cause: err}
	case errors.As(err, &notStarted):
		o, defectErr := notStartedOutcome(notStarted)
		return core.SessionStarted{}, o, defectErr
	default:
		// The start may have happened: the executor resends it under the same key.
		return core.SessionStarted{}, classified(core.StatusStartUnknown, "start result unknown", err), nil
	}
}

// notStartedOutcome returns the outcome of a start agent did not make, a
// failure of one saying nothing started, or a defect for a reason agent does
// not give or credentials missing without names.
func notStartedOutcome(e *port.NotStartedError) (*core.ActionOutcome, error) {
	o := &core.ActionOutcome{Detail: "not started: " + string(e.Reason)}
	switch e.Reason {
	case port.NotStartedNoCapacity:
		o.Status, o.Cause = core.StatusNoSandboxPlace, causeSandboxCapacity
	case port.NotStartedBackendUnreachable:
		o.Status, o.Cause = core.StatusSandboxBackendUnreachable, causeSandboxBackend
	case port.NotStartedCredentialsMissing:
		names := slices.Compact(slices.Sorted(slices.Values(e.MissingCredentials)))
		data, err := core.EncodeCredentialsMissing(names)
		if err != nil {
			return nil, fmt.Errorf("sessions: agent's missing credentials: %w", err)
		}
		o.Status, o.Data, o.Cause = core.StatusCredentialsMissing, data, causeMissingPrefix+names[0]
	case port.NotStartedImageUnusable, port.NotStartedSandboxUnavailable:
		o.Status, o.NothingStarted = core.StatusFailed, true
	default:
		return nil, &defect{what: "agent gave a reason it does not define", cause: e}
	}
	return o, nil
}
