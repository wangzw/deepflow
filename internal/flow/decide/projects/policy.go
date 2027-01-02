package projects

import (
	"encoding/json"
	"reflect"

	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/decide/credentials"
)

func setPolicy(s *core.Snapshot, in core.Input, _ core.ObjectRef) core.Plan {
	req, c, ok := request[flow.SetPolicy](in)
	if !ok {
		return unexpected(nameSetPolicy, in)
	}
	change, err := flow.DecodePolicyParameters(c.Parameters)
	if err != nil {
		return decided(nameSetPolicy, notApplied(req, err.Error()))
	}
	base := s.ProjectView.Policy
	if reflect.DeepEqual(base, flow.Policy{}) {
		base = flow.DefaultPolicy()
	}
	next, err := base.With(change)
	if err != nil {
		return decided(nameSetPolicy, notApplied(req, err.Error()))
	}
	p := decided(nameSetPolicy)
	if !reflect.DeepEqual(next, base) {
		p.Flow = append(p.Flow, core.PolicyWrite{Policy: next, Control: req.ID})
		p.Ledger = credentials.PolicyChanged(s, next)
	}
	if next.ObserveInterval != base.ObserveInterval {
		p.Actions = append(p.Actions, projectAction(s, in, core.ActionSetObservation, SetObservationPayload{Interval: next.ObserveInterval}))
	}
	if next.FetchInterval != base.FetchInterval {
		p.Flow = append(p.Flow, core.FetchTimer(s.Now.Add(next.FetchInterval)))
	}
	if change.Train != nil && len(change.Train.Keys()) > 0 {
		params, _ := json.Marshal(flow.PolicyChange{Train: change.Train})
		p.Actions = append(p.Actions, projectAction(s, in, core.ActionSetTrainParams, SetTrainParamsPayload{Parameters: params}))
	}
	p.Flow = append(p.Flow, applied(req, flow.SetPolicyDetail{}))
	return p
}

// projectAction returns the action of kind about the project that in records,
// carrying payload, none when payload is nil.
func projectAction(s *core.Snapshot, in core.Input, kind core.ActionKind, payload any) core.Action {
	var raw json.RawMessage
	if payload != nil {
		raw, _ = json.Marshal(payload)
	}
	return core.Action{Kind: kind, Project: s.Project, Object: core.ObjectRef{Kind: core.ObjectProject}, Key: ActionKey(kind, in), Payload: raw}
}
