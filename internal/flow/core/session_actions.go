package core

import (
	"encoding/json"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
)

// StopRunPayload is the payload of a stop-run action.
type StopRunPayload struct {
	Run ids.RunID `json:"run"`
}

// StopRunAction returns the action that asks the run of a session to stop.
// Its key comes from the run, so a repeated request for one run keeps one
// record. project is empty for a session of the service-level line.
func StopRunAction(project ids.ProjectID, session ids.SessionID, run ids.RunID) Action {
	payload, _ := json.Marshal(StopRunPayload{Run: run})
	return Action{
		Kind:    ActionStopRun,
		Project: project,
		Object:  ObjectRef{Kind: ObjectSession, ID: string(session)},
		Key:     ids.IdempotencyKey("stop-run/" + string(run)),
		Payload: payload,
	}
}

// DecodeStopRun returns the payload of a stop-run action, or ErrInvalid for
// another kind, a payload that does not decode or one that names no run.
func DecodeStopRun(a Action) (StopRunPayload, error) {
	var p StopRunPayload
	if a.Kind != ActionStopRun {
		return p, invalid("action %s is not %s", a.Kind, ActionStopRun)
	}
	if err := json.Unmarshal(a.Payload, &p); err != nil {
		return StopRunPayload{}, invalid("payload of action %s: %v", a.Kind, err)
	}
	if p.Run == "" {
		return StopRunPayload{}, invalid("payload of action %s names no run", a.Kind)
	}
	return p, nil
}

// EndSessionAction returns the action that ends a session. Its key comes
// from the session. project is empty for a session of the service-level line.
func EndSessionAction(project ids.ProjectID, session ids.SessionID) Action {
	return Action{
		Kind:    ActionEndSession,
		Project: project,
		Object:  ObjectRef{Kind: ObjectSession, ID: string(session)},
		Key:     ids.IdempotencyKey("end-session/" + string(session)),
	}
}

// RetryLimitStall returns the writes every rule of an action name adds when
// the action's execution reached its retry limit: the retry-limit stall about
// the action's object, naming the action's kind. It is nil for any other
// input.
func RetryLimitStall(in Input) []FlowWrite {
	p, ok := in.Payload.(ActionResultInput)
	if !ok || in.Kind != InputActionResult || p.Outcome.Status != StatusRetryLimit {
		return nil
	}
	return []FlowWrite{StallWrite{
		Kind:   flow.StallRetryLimit,
		Object: p.Action.Object,
		Detail: string(p.Action.Kind),
	}}
}
