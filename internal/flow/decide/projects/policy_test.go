package projects_test

import (
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/credentials"
	"github.com/wangzw/deepflow/internal/flow/decide/projects"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// setPolicy returns the input of a set-policy control with the parameters
// object params.
func setPolicy(params string) core.Input {
	return control(call, "改一下策略参数", flow.SetPolicy{Project: project, Parameters: json.RawMessage(params)})
}

// storing returns a snapshot of the project whose stored policy is the
// default changed by edit.
func storing(edit func(*flow.Policy)) *core.Snapshot {
	p := flow.DefaultPolicy()
	if edit != nil {
		edit(&p)
	}
	return coretest.NewSnapshot(project, now, coretest.WithProjectView(func(v *core.ProjectView) { v.Policy = p }))
}

// withBuildPendings adds to s a standing pending item of the project about
// each build credential of names, numbered from 1.
func withBuildPendings(s *core.Snapshot, names ...string) *core.Snapshot {
	for i, n := range names {
		s.ProjectView.Pendings = append(s.ProjectView.Pendings, port.PendingValue{
			ID:      ids.PendingID(fmt.Sprintf("0190a0b2-0000-7000-8000-0000000000d%d", i+1)),
			Subject: port.PendingSubject{Project: project, Credential: n},
		})
	}
	return s
}

// projectAction returns the only action of kind in p, checking that it is a
// valid action about the project keyed by ActionKey from in.
func projectAction(t *testing.T, p core.Plan, in core.Input, kind core.ActionKind) core.Action {
	t.Helper()
	i := slices.IndexFunc(p.Actions, func(a core.Action) bool { return a.Kind == kind })
	if i < 0 {
		t.Fatalf("no %s action in %+v", kind, p.Actions)
	}
	a := p.Actions[i]
	if a.Project != project || a.Object != onProject || a.Key != projects.ActionKey(kind, in) || a.For != "" {
		t.Errorf("action %+v, want one about the project keyed %s", a, projects.ActionKey(kind, in))
	}
	return a
}

// TestSetPolicy checks the set-policy rule: only the parameters given change
// and the stored default stands for a project with none; an invalid result or
// parameters object is refused with no write; a change that leaves the policy
// equal writes no policy; a new observe interval records set-observation and
// a new fetch interval puts the fetch timer; a train member records
// set-train-params with only that member; and a written policy adds the
// ledger writes the credential rules give for it.
func TestSetPolicy(t *testing.T) {
	applied := result(call, flow.OutcomeApplied, "", flow.SetPolicyDetail{})

	t.Run("partial change kept", func(t *testing.T) {
		s := storing(func(p *flow.Policy) { p.BuildCredentials = []string{"NPM_TOKEN"} })
		next := s.ProjectView.Policy
		next.BuildCredentials = []string{"NPM_TOKEN"}
		next.Engineers, next.Loops.ReviewReturns = 5, 4
		checkFlow(t, decide(t, s, nameSetPolicy, setPolicy(`{"engineers": 5, "loops": {"review-returns": 4}}`)),
			core.PolicyWrite{Policy: next, Control: call}, applied)
	})
	t.Run("zero base uses the defaults", func(t *testing.T) {
		next := flow.DefaultPolicy()
		next.Engineers = 4
		checkFlow(t, decide(t, coretest.NewSnapshot(project, now), nameSetPolicy, setPolicy(`{"engineers": 4}`)),
			core.PolicyWrite{Policy: next, Control: call}, applied)
	})
	t.Run("invalid result refused", func(t *testing.T) {
		s := withBuildPendings(storing(nil), "NPM_TOKEN")
		reason := refusal(t, decide(t, s, nameSetPolicy, setPolicy(`{"engineers": 0, "train": {"max-segments": 4}}`)), call)
		if !strings.Contains(reason, "engineers must be positive") {
			t.Errorf("reason %q does not give the validation text", reason)
		}
	})
	t.Run("parameters not decoded refused", func(t *testing.T) {
		if reason := refusal(t, decide(t, storing(nil), nameSetPolicy, setPolicy(`{"no-such-parameter": 1}`)), call); reason == "" {
			t.Error("no reason")
		}
	})
	t.Run("unchanged gives no policy write", func(t *testing.T) {
		s := withBuildPendings(storing(nil), "NPM_TOKEN")
		checkFlow(t, decide(t, s, nameSetPolicy, setPolicy(`{"engineers": 3, "observe-interval": "1m"}`)), applied)
	})
	t.Run("observe interval", func(t *testing.T) {
		s := storing(nil)
		in := setPolicy(`{"observe-interval": "2m"}`)
		next := s.ProjectView.Policy
		next.ObserveInterval = 2 * time.Minute
		p := decide(t, s, nameSetPolicy, in)
		if want := []core.FlowWrite{core.PolicyWrite{Policy: next, Control: call}, applied}; !reflect.DeepEqual(p.Flow, want) {
			t.Errorf("flow writes\n got %#v\nwant %#v", p.Flow, want)
		}
		if len(p.Actions) != 1 {
			t.Fatalf("actions %+v, want set-observation only", p.Actions)
		}
		var payload projects.SetObservationPayload
		if err := json.Unmarshal(projectAction(t, p, in, core.ActionSetObservation).Payload, &payload); err != nil || payload.Interval != 2*time.Minute {
			t.Errorf("payload %+v (%v), want the interval 2m", payload, err)
		}
	})
	t.Run("fetch interval", func(t *testing.T) {
		s := storing(nil)
		next := s.ProjectView.Policy
		next.FetchInterval = 20 * time.Minute
		checkFlow(t, decide(t, s, nameSetPolicy, setPolicy(`{"fetch-interval": "20m"}`)),
			core.PolicyWrite{Policy: next, Control: call}, core.FetchTimer(now.Add(20*time.Minute)), applied)
	})
	t.Run("train member", func(t *testing.T) {
		in := setPolicy(`{"train": {"max-segments": 4, "basic-check-command": "make check"}}`)
		p := decide(t, storing(nil), nameSetPolicy, in)
		if want := []core.FlowWrite{applied}; !reflect.DeepEqual(p.Flow, want) {
			t.Errorf("flow writes %#v, want the control result only", p.Flow)
		}
		if len(p.Actions) != 1 {
			t.Fatalf("actions %+v, want set-train-params only", p.Actions)
		}
		var payload projects.SetTrainParamsPayload
		if err := json.Unmarshal(projectAction(t, p, in, core.ActionSetTrainParams).Payload, &payload); err != nil {
			t.Fatalf("payload: %v", err)
		}
		c, err := flow.DecodePolicyParameters(payload.Parameters)
		if err != nil || len(c.Keys()) > 0 || c.Train == nil {
			t.Fatalf("parameters %s decode to %+v (%v), want a train member only", payload.Parameters, c, err)
		}
		got := flow.TrainParams{}.With(*c.Train)
		if !reflect.DeepEqual(c.Train.Keys(), []string{"basic-check-command", "max-segments"}) ||
			got.MaxSegments != 4 || got.BasicCheckCommand != "make check" {
			t.Errorf("train change %v gives %+v", c.Train.Keys(), got)
		}
	})
	t.Run("empty train member", func(t *testing.T) {
		checkFlow(t, decide(t, storing(nil), nameSetPolicy, setPolicy(`{"train": {}}`)), applied)
	})
	t.Run("everything at once", func(t *testing.T) {
		in := setPolicy(`{"observe-interval": "2m", "fetch-interval": "20m", "train": {"max-segments": 4}}`)
		p := decide(t, storing(nil), nameSetPolicy, in)
		if len(p.Flow) != 3 {
			t.Fatalf("flow writes %#v, want the policy, the timer and the control result", p.Flow)
		}
		if _, ok := p.Flow[0].(core.PolicyWrite); !ok ||
			!reflect.DeepEqual(p.Flow[1:], []core.FlowWrite{core.FetchTimer(now.Add(20 * time.Minute)), applied}) {
			t.Errorf("flow writes %#v, want the policy, the timer and the control result in order", p.Flow)
		}
		kinds := []core.ActionKind{}
		for _, a := range p.Actions {
			kinds = append(kinds, a.Kind)
		}
		if want := []core.ActionKind{core.ActionSetObservation, core.ActionSetTrainParams}; !reflect.DeepEqual(kinds, want) {
			t.Errorf("actions %v, want %v", kinds, want)
		}
		projectAction(t, p, in, core.ActionSetObservation)
		projectAction(t, p, in, core.ActionSetTrainParams)
	})
	t.Run("build names removed give the credential writes", func(t *testing.T) {
		s := withBuildPendings(storing(func(p *flow.Policy) { p.BuildCredentials = []string{"NPM_TOKEN", "PIP_TOKEN"} }),
			"NPM_TOKEN", "PIP_TOKEN")
		p := decide(t, s, nameSetPolicy, setPolicy(`{"build-credentials": ["NPM_TOKEN"]}`))
		next := s.ProjectView.Policy
		next.BuildCredentials = []string{"NPM_TOKEN"}
		want := credentials.PolicyChanged(s, next)
		if len(want) != 1 {
			t.Fatalf("credential rules give %#v, want the withdrawal of PIP_TOKEN's pending item", want)
		}
		if w, ok := want[0].(port.WithdrawPending); !ok || w.Pending != s.ProjectView.Pendings[1].ID {
			t.Fatalf("credential rules give %#v, want the withdrawal of PIP_TOKEN's pending item", want)
		}
		if !reflect.DeepEqual(p.Ledger, want) {
			t.Errorf("ledger writes %#v, want %#v", p.Ledger, want)
		}
		if want := []core.FlowWrite{core.PolicyWrite{Policy: next, Control: call}, applied}; !reflect.DeepEqual(p.Flow, want) {
			t.Errorf("flow writes\n got %#v\nwant %#v", p.Flow, want)
		}
	})
}
