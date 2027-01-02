package core

import (
	"time"

	"github.com/wangzw/deepflow/internal/flow"
)

// The keys of the project's two timer entries (design-flow "核心数据结构",
// row 定时表): the timed fetch of the target branches and the idle time of
// the project sandbox.
const (
	FetchTimerKey       = "fetch-target-branches"
	SandboxIdleTimerKey = "project-sandbox-idle"
)

// FetchTimer returns the entry that brings the timed fetch of the project's
// target branches at at (design-flow "启动、恢复和结束会话").
func FetchTimer(at time.Time) TimerWrite {
	return TimerWrite{Key: FetchTimerKey, Kind: InputTimerFetchTargetBranch, Object: ObjectRef{Kind: ObjectProject}, At: at}
}

// SandboxIdleTimer returns the entry that falls due once the project sandbox
// has been idle for p.ProjectSandboxIdle after now, and true, exactly when in
// is the result of an action that needs the sandbox (ActionProps.NeedsSandbox)
// other than suspending it, ended done, failed or at its retry limit, and the
// duration is positive (design-flow "启动、恢复和结束会话").
func SandboxIdleTimer(in Input, p flow.Policy, now time.Time) (TimerWrite, bool) {
	r, ok := in.Payload.(ActionResultInput)
	if !ok || in.Kind != InputActionResult || !r.Action.Kind.Props().NeedsSandbox ||
		r.Action.Kind == ActionSuspendProjectSandbox || p.ProjectSandboxIdle <= 0 {
		return TimerWrite{}, false
	}
	switch r.Outcome.Status {
	case StatusDone, StatusFailed, StatusRetryLimit:
		return TimerWrite{
			Key: SandboxIdleTimerKey, Kind: InputTimerSandboxIdle, Object: ObjectRef{Kind: ObjectProject}, At: now.Add(p.ProjectSandboxIdle),
		}, true
	}
	return TimerWrite{}, false
}
