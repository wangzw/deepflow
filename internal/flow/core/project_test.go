package core_test

import (
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
)

var projectTimersAt = time.Date(2027, 1, 1, 9, 0, 0, 0, time.UTC)

// actionResultOf returns the result of an action of kind with status.
func actionResultOf(kind core.ActionKind, status core.ActionStatus) core.Input {
	object := core.ObjectRef{Kind: kind.Props().Object}
	if object.Kind != core.ObjectProject && object.Kind != core.ObjectService {
		object.ID = testUnit
	}
	ref := core.ActionRef{Kind: kind, Key: ids.IdempotencyKey(string(kind) + "/1"), Object: object}
	return coretest.ActionResult(testProject, projectTimersAt, ref, core.ActionOutcome{Status: status})
}

// TestProjectTimers checks the key, kind, object and due time of the two
// timer entries of the project, that their keys differ and that a plan may
// write both.
func TestProjectTimers(t *testing.T) {
	project := core.ObjectRef{Kind: core.ObjectProject}
	fetch := core.FetchTimer(projectTimersAt)
	if want := (core.TimerWrite{Key: core.FetchTimerKey, Kind: core.InputTimerFetchTargetBranch, Object: project, At: projectTimersAt}); !reflect.DeepEqual(fetch, want) {
		t.Errorf("FetchTimer = %+v, want %+v", fetch, want)
	}
	policy := flow.Policy{ProjectSandboxIdle: 10 * time.Minute}
	idle, ok := core.SandboxIdleTimer(actionResultOf(core.ActionCheckSubmission, core.StatusDone), policy, projectTimersAt)
	want := core.TimerWrite{Key: core.SandboxIdleTimerKey, Kind: core.InputTimerSandboxIdle, Object: project, At: projectTimersAt.Add(10 * time.Minute)}
	if !ok || !reflect.DeepEqual(idle, want) {
		t.Errorf("SandboxIdleTimer = %+v, %v; want %+v, true", idle, ok, want)
	}
	if core.FetchTimerKey == core.SandboxIdleTimerKey {
		t.Errorf("both timers have the key %q", core.FetchTimerKey)
	}
	for _, w := range []core.TimerWrite{fetch, idle} {
		if w.Kind.Source() != core.SourceTimer {
			t.Errorf("timer %s has the input kind %s of source %s", w.Key, w.Kind, w.Kind.Source())
		}
	}
	plan := core.Plan{Row: "design-flow#输入的清单|定时抓取目标分支", Verdict: core.VerdictApply, Flow: []core.FlowWrite{fetch, idle}}
	if err := plan.Validate(); err != nil {
		t.Errorf("a plan writing both timers: %v", err)
	}
}

// TestSandboxIdleTimer checks that the idle entry follows exactly the results
// of the actions that need the sandbox and ended done, failed or at the retry
// limit, and only while the policy gives a positive idle duration.
func TestSandboxIdleTimer(t *testing.T) {
	policy := flow.Policy{ProjectSandboxIdle: 10 * time.Minute}
	armed := []core.ActionStatus{core.StatusDone, core.StatusFailed, core.StatusRetryLimit}
	for _, kind := range []core.ActionKind{core.ActionCheckSubmission, core.ActionFetchTargetBranch} {
		for _, status := range core.ActionStatus("").Values() {
			if _, ok := core.SandboxIdleTimer(actionResultOf(kind, status), policy, projectTimersAt); ok != slices.Contains(armed, status) {
				t.Errorf("%s %s: armed %v", kind, status, ok)
			}
		}
	}
	for _, kind := range core.ActionKind("").Values() {
		want := kind.Props().NeedsSandbox && kind != core.ActionSuspendProjectSandbox
		if _, ok := core.SandboxIdleTimer(actionResultOf(kind, core.StatusDone), policy, projectTimersAt); ok != want {
			t.Errorf("%s done: armed %v, want %v", kind, ok, want)
		}
	}
	for _, status := range core.ActionStatus("").Values() {
		if _, ok := core.SandboxIdleTimer(actionResultOf(core.ActionSuspendProjectSandbox, status), policy, projectTimersAt); ok {
			t.Errorf("%s %s: armed", core.ActionSuspendProjectSandbox, status)
		}
	}
	for name, p := range map[string]flow.Policy{"zero": {}, "negative": {ProjectSandboxIdle: -time.Minute}} {
		if _, ok := core.SandboxIdleTimer(actionResultOf(core.ActionCheckSubmission, core.StatusDone), p, projectTimersAt); ok {
			t.Errorf("%s idle duration: armed", name)
		}
	}
	timer := coretest.Timer(core.InputTimerSandboxIdle, testProject, projectTimersAt, core.SandboxIdleTimerKey, core.ObjectRef{Kind: core.ObjectProject})
	if _, ok := core.SandboxIdleTimer(timer, policy, projectTimersAt); ok {
		t.Error("a timer input armed the idle entry")
	}
}
