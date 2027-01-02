package dispatch

import (
	"encoding/json"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// The names of the inputs this package registers, as design-flow "输入的清单"
// writes them and the router routes them.
const (
	nameTokenInvalid  core.TableInput = "平台的令牌失效" //nolint:gosec // G101: the name of a design input about the platform token, not a credential
	nameTokenRestored core.TableInput = "平台的令牌恢复" //nolint:gosec // G101: the name of a design input about the platform token, not a credential
	nameRetry         core.TableInput = "停止派发之后再试"
	nameLoginLimit    core.TableInput = "因登录过期、限流或额度用完而失败"
	nameBackend       core.TableInput = "因沙箱后端连不上而没有执行的动作"
)

func rowOf(name core.TableInput) string { return "design-flow#输入的清单|" + string(name) }

// Register adds the rules of the inputs that change a stop of dispatch to r:
// the platform token failing and recovering, a run that failed for its
// login, rate limit or quota, an action that did not execute because the
// sandbox backend was unreachable, and the retry timer of one reason. The
// retry rule reads r's next-step rows and precondition when it runs, so r
// must hold them by then. It returns what the registry returns.
func Register(r *core.Rules) error {
	rules := []struct {
		name core.TableInput
		rule core.RegisterRule
	}{
		{nameTokenInvalid, tokenInvalid},
		{nameTokenRestored, tokenRestored},
		{nameLoginLimit, loginOrLimit},
		{nameBackend, backendUnreachable},
		{nameRetry, retryDue(r)},
	}
	for _, e := range rules {
		if err := r.Other.Add(e.name, rowOf(e.name), e.rule); err != nil {
			return err
		}
	}
	return nil
}

func apply(name core.TableInput, w []core.FlowWrite) core.Plan {
	return core.Plan{Row: rowOf(name), Verdict: core.VerdictApply, Flow: w}
}

func discard(name core.TableInput) core.Plan {
	return core.Plan{Row: rowOf(name), Verdict: core.VerdictDiscard}
}

func defect(name core.TableInput, why string) core.Plan {
	return core.Plan{Row: rowOf(name), Verdict: core.VerdictStall, Stall: &core.StallNote{Detail: why}}
}

func tokenInvalid(s *core.Snapshot, in core.Input, _ core.ObjectRef) core.Plan {
	if _, open := stopOf(s, flow.DispatchStopPlatformToken); open {
		return discard(nameTokenInvalid)
	}
	detail := ""
	if p, ok := in.Payload.(core.ExternalInput); ok {
		detail = string(p.Change.TokenFailure)
	}
	stop := core.DispatchStop{Reason: flow.DispatchStopPlatformToken, Since: s.Now, Detail: detail}
	return apply(nameTokenInvalid, []core.FlowWrite{
		core.DispatchStopWrite{Stop: stop},
		stallWrite(stop.Reason, detail, false),
	})
}

func tokenRestored(s *core.Snapshot, _ core.Input, _ core.ObjectRef) core.Plan {
	stop, open := stopOf(s, flow.DispatchStopPlatformToken)
	if !open {
		return discard(nameTokenRestored)
	}
	return apply(nameTokenRestored, lift(s, stop))
}

// loginOrLimit stops dispatch for a run that failed for its login, a rate
// limit or a used-up quota, and leaves an engineer's unfinished work to hand
// it when it is resumed.
func loginOrLimit(s *core.Snapshot, in core.Input, object core.ObjectRef) core.Plan {
	p, ok := in.Payload.(core.RunInput)
	if !ok {
		return defect(nameLoginLimit, "input is not a run outcome")
	}
	var reason flow.DispatchStopReason
	switch p.Outcome.Kind {
	case port.OutcomeLoginExpired:
		reason = flow.DispatchStopLoginExpired
	case port.OutcomeRateLimited:
		reason = flow.DispatchStopUsageLimit
	default:
		return defect(nameLoginLimit, "outcome is neither login expired nor rate limited")
	}
	w := Fail(s, object, reason, p.Outcome.ResetAt, string(p.Outcome.Kind))
	if v := s.Sessions[p.Session]; v != nil && v.Role == port.SessionKindEngineer && object.Kind == core.ObjectUnit {
		w = append(w, unfinishedWork(s, ids.ItemID(object.ID))...)
	}
	return apply(nameLoginLimit, w)
}

// unfinishedWork returns the write that records the thing 工作还没做完 for
// the unit's engineer, none when one is already recorded.
func unfinishedWork(s *core.Snapshot, unit ids.ItemID) []core.FlowWrite {
	u := s.Units[unit]
	if u == nil {
		return nil
	}
	for _, i := range u.Flow.ForEngineer {
		if i.Kind == flow.EngineerItemWorkUnfinished {
			return nil
		}
	}
	return []core.FlowWrite{core.EngineerItemWrite{Unit: unit, Item: core.EngineerItem{Kind: flow.EngineerItemWorkUnfinished, Since: s.Now}}}
}

// backendUnreachable stops dispatch for an action that did not execute, or
// whose start is unknown, because the sandbox backend was unreachable, and
// for a run that did not start for that reason, such as the later end of a
// start that was unknown. The trial whose start is unknown stays out: its
// run's end is awaited. The action stays in every case.
func backendUnreachable(s *core.Snapshot, in core.Input, object core.ObjectRef) core.Plan {
	if r, ok := in.Payload.(core.RunInput); ok {
		if r.Outcome.Kind != port.OutcomeNotStarted || r.Outcome.NotStartedReason != port.NotStartedBackendUnreachable {
			return defect(nameBackend, "run outcome is not a start the backend refused")
		}
		return apply(nameBackend, Fail(s, object, flow.DispatchStopSandboxBackend, time.Time{}, string(r.Outcome.NotStartedReason)))
	}
	p, ok := in.Payload.(core.ActionResultInput)
	if !ok {
		return defect(nameBackend, "input is neither an action result nor a run outcome")
	}
	o := p.Outcome
	if stop, open := stopOf(s, flow.DispatchStopSandboxBackend); open && o.Status == core.StatusStartUnknown &&
		stop.Trial != nil && *stop.Trial == object {
		return apply(nameBackend, nil)
	}
	return apply(nameBackend, Fail(s, object, flow.DispatchStopSandboxBackend, o.RetryAt, o.Detail))
}

// retryDue handles the retry timer of one reason, which r's rows and
// precondition answer.
func retryDue(r *core.Rules) core.RegisterRule {
	return func(s *core.Snapshot, in core.Input, _ core.ObjectRef) core.Plan {
		t, ok := in.Payload.(core.TimerInput)
		if !ok {
			return defect(nameRetry, "input is not a timer")
		}
		var text string
		if json.Unmarshal(t.Payload, &text) != nil {
			return defect(nameRetry, "timer payload is not a reason")
		}
		reason := flow.DispatchStopReason(text)
		stop, open := stopOf(s, reason)
		if !open || reason == flow.DispatchStopPlatformToken {
			return discard(nameRetry)
		}
		if _, token := stopOf(s, flow.DispatchStopPlatformToken); token || s.ProjectView.PausedSince != nil {
			next := s.Now.Add(s.ProjectView.Policy.DispatchRetry)
			stop.RetryAt = &next
			return apply(nameRetry, []core.FlowWrite{core.DispatchStopWrite{Stop: stop}, timerWrite(reason, next, false)})
		}
		w, _, err := retryStep(r, s, stop, trials(s, reason))
		if err != nil {
			return defect(nameRetry, "next step of an object failed")
		}
		return apply(nameRetry, w)
	}
}
