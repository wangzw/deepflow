package projects

import (
	"encoding/json"

	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/decide/credentials"
	"github.com/wangzw/deepflow/internal/flow/decide/stop"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	nameSandboxIdle     core.TableInput = "专用沙箱空闲"
	nameSandboxUnusable core.TableInput = "专用沙箱不能用"
	nameSandboxResult   core.TableInput = "建立、恢复、挂起和另建专用沙箱，其中建立和恢复同样有没有名额和沙箱后端连不上两种"
)

var sandboxKinds = []core.ActionKind{
	core.ActionCreateProjectSandbox, core.ActionResumeProjectSandbox,
	core.ActionSuspendProjectSandbox, core.ActionRebuildProjectSandbox,
}

// idleAgain returns the entry that brings the idle time of the sandbox once
// more, a whole idle time from now; none when the policy has no idle time.
func idleAgain(s *core.Snapshot) []core.FlowWrite {
	idle := s.ProjectView.Policy.ProjectSandboxIdle
	if idle <= 0 {
		return nil
	}
	return []core.FlowWrite{core.TimerWrite{
		Key: core.SandboxIdleTimerKey, Kind: core.InputTimerSandboxIdle, Object: core.ObjectRef{Kind: core.ObjectProject}, At: s.Now.Add(idle),
	}}
}

func sandboxIdle(s *core.Snapshot, in core.Input, _ core.ObjectRef) core.Plan {
	if in.Kind != core.InputTimerSandboxIdle {
		return unexpected(nameSandboxIdle, in)
	}
	if hasUnfinished(s, sandboxKinds...) {
		return decided(nameSandboxIdle, idleAgain(s)...)
	}
	p := decided(nameSandboxIdle)
	p.Actions = append(p.Actions, projectAction(s, in, core.ActionSuspendProjectSandbox, nil))
	return p
}

func sandboxUnusable(s *core.Snapshot, in core.Input, _ core.ObjectRef) core.Plan {
	p := decided(nameSandboxUnusable)
	switch t := in.Payload.(type) {
	case core.TrainInput:
		u, ok := t.Event.Payload.(port.SandboxUnusablePayload)
		if !ok {
			return unexpected(nameSandboxUnusable, in)
		}
		if u.Cause == port.SandboxCauseCredentialsMissing {
			p.Ledger = credentials.BuildMissing(s, u.Credentials)
			return p
		}
	case core.ActionResultInput:
	default:
		return unexpected(nameSandboxUnusable, in)
	}
	if hasUnfinished(s, core.ActionResumeProjectSandbox, core.ActionRebuildProjectSandbox) {
		return p
	}
	if a := projectAction(s, in, core.ActionRebuildProjectSandbox, nil); stop.Gate(s, a, stop.PurposeDefault) == stop.VerdictIssue {
		p.Actions = append(p.Actions, a)
	}
	return p
}

func sandboxResult(s *core.Snapshot, in core.Input, _ core.ObjectRef) core.Plan {
	r, ok := actionResult(in, sandboxKinds...)
	if !ok {
		return unexpected(nameSandboxResult, in)
	}
	p := decided(nameSandboxResult, retryLimit(in, r)...)
	if r.Action.Kind == core.ActionSuspendProjectSandbox && r.Outcome.Status == core.StatusDone && len(r.Outcome.Data) > 0 {
		var d SuspendData
		if json.Unmarshal(r.Outcome.Data, &d) != nil {
			return stalled(nameSandboxResult, "the data of a suspend is not a SuspendData")
		}
		if d.NotIdle {
			p.Flow = append(p.Flow, idleAgain(s)...)
		}
	}
	return p
}
