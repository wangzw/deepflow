package projects_test

import (
	"encoding/json"
	"reflect"
	"slices"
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

var sandboxKinds = []core.ActionKind{
	core.ActionCreateProjectSandbox, core.ActionResumeProjectSandbox,
	core.ActionSuspendProjectSandbox, core.ActionRebuildProjectSandbox,
}

// unfinished returns a snapshot of the project with a default stored policy
// and the unfinished actions of kinds.
func unfinished(kinds ...core.ActionKind) *core.Snapshot {
	opts := []coretest.Option{coretest.WithProjectView(func(v *core.ProjectView) { v.Policy = flow.DefaultPolicy() })}
	for i, k := range kinds {
		opts = append(opts, coretest.WithProjectAction(ref(k, ids.IdempotencyKey("unfinished/"+string(rune('a'+i))))))
	}
	return coretest.NewSnapshot(project, now, opts...)
}

// idleTimer returns the entry that brings the idle time of the sandbox at at.
func idleTimer(at time.Time) core.TimerWrite {
	return core.TimerWrite{Key: core.SandboxIdleTimerKey, Kind: core.InputTimerSandboxIdle, Object: onProject, At: at}
}

// idleInput returns the input of the idle timer falling due at at.
func idleInput(at time.Time) core.Input {
	return coretest.Timer(core.InputTimerSandboxIdle, project, at, core.SandboxIdleTimerKey, onProject)
}

// onlyAction returns the only action of p, after checking that it is of kind,
// about the project, keyed from in and carries payload ("" for none).
func onlyAction(t *testing.T, p core.Plan, in core.Input, kind core.ActionKind, payload string) core.Action {
	t.Helper()
	if len(p.Actions) != 1 {
		t.Fatalf("actions %+v, want one %s", p.Actions, kind)
	}
	a := p.Actions[0]
	if a.Kind != kind || a.Project != project || a.Object != onProject || a.Key != projects.ActionKey(kind, in) || a.For != "" || string(a.Payload) != payload {
		t.Errorf("action %+v, want a %s about the project keyed %s with payload %q", a, kind, projects.ActionKey(kind, in), payload)
	}
	return a
}

// TestSandboxIdle checks the rule of 专用沙箱空闲: the sandbox is suspended
// unless a sandbox action is unfinished, in which case the timer is put again
// for a whole idle time, and each firing records an action of its own.
func TestSandboxIdle(t *testing.T) {
	t.Run("suspend recorded", func(t *testing.T) {
		in := idleInput(now)
		p := run(t, unfinished(), nameSandboxIdle, in)
		onlyAction(t, p, in, core.ActionSuspendProjectSandbox, "")
		if len(p.Flow)+len(p.Ledger)+len(p.Bound) > 0 {
			t.Errorf("writes %+v %+v, want the action only", p.Flow, p.Ledger)
		}
	})
	t.Run("timer put again while a sandbox action is unfinished", func(t *testing.T) {
		for _, k := range sandboxKinds {
			p := run(t, unfinished(k), nameSandboxIdle, idleInput(now))
			if !reflect.DeepEqual(p.Flow, []core.FlowWrite{idleTimer(now.Add(10 * time.Minute))}) || len(p.Actions) > 0 {
				t.Errorf("%s unfinished: flow %#v, actions %+v, want the timer put again and no action", k, p.Flow, p.Actions)
			}
		}
	})
	t.Run("another unfinished action does not hold it", func(t *testing.T) {
		in := idleInput(now)
		onlyAction(t, run(t, unfinished(core.ActionFetchTargetBranch, core.ActionSetObservation), nameSandboxIdle, in), in, core.ActionSuspendProjectSandbox, "")
	})
	t.Run("idle time of the policy", func(t *testing.T) {
		s := storing(func(p *flow.Policy) { p.ProjectSandboxIdle = 3 * time.Minute })
		s.ProjectView.Unfinished = []core.ActionRef{ref(core.ActionRebuildProjectSandbox, "unfinished/a")}
		p := run(t, s, nameSandboxIdle, idleInput(now))
		if !reflect.DeepEqual(p.Flow, []core.FlowWrite{idleTimer(now.Add(3 * time.Minute))}) {
			t.Errorf("flow %#v, want the timer put for 3 minutes", p.Flow)
		}
	})
	t.Run("keys differ per firing", func(t *testing.T) {
		a := run(t, unfinished(), nameSandboxIdle, idleInput(now)).Actions[0].Key
		b := run(t, unfinished(), nameSandboxIdle, idleInput(now.Add(time.Minute))).Actions[0].Key
		if a == b {
			t.Errorf("two firings record the key %s", a)
		}
	})
	t.Run("another input", func(t *testing.T) {
		checkStalled(t, nameSandboxIdle, resultOf(core.ActionSuspendProjectSandbox, core.StatusDone, ""))
	})
}

// unusable returns the input of a train event that says the sandbox cannot be
// used for cause, with sequence number seq.
func unusable(seq int64, cause port.SandboxCause, names ...string) core.Input {
	return coretest.Train(project, now, port.TrainEvent{
		Project: project, Seq: seq, Kind: port.TrainEventSandboxUnusable, At: now,
		Payload: port.SandboxUnusablePayload{Cause: cause, Credentials: names},
	})
}

// firstWrite returns the first of ws, nil when there is none.
func firstWrite(ws []port.LedgerWrite) port.LedgerWrite {
	if len(ws) == 0 {
		return nil
	}
	return ws[0]
}

// ownFailure returns the input of a failed step of the engine's own whose
// cause marks the project sandbox as unusable.
func ownFailure(kind core.ActionKind, key ids.IdempotencyKey) core.Input {
	return coretest.ActionResult(project, now, ref(kind, key), core.ActionOutcome{
		Status: core.StatusFailed, Detail: "the mounts were refused", Cause: "project-sandbox:" + string(project),
	})
}

// TestSandboxUnusable checks the rule of 专用沙箱不能用: the missing build
// credentials go to the credential rules; a mount refused by train or by the
// engine's own step records one rebuild unless a resume or a rebuild is
// unfinished or the user has paused the project; every input records an
// action of its own key.
func TestSandboxUnusable(t *testing.T) {
	t.Run("credentials cause gives the credential writes", func(t *testing.T) {
		s := unfinished()
		p := run(t, s, nameSandboxUnusable, unusable(1, port.SandboxCauseCredentialsMissing, "NPM_TOKEN", "PIP_TOKEN"))
		want := credentials.BuildMissing(s, []string{"NPM_TOKEN", "PIP_TOKEN"})
		if r, ok := firstWrite(want).(port.RaisePending); len(want) != 1 || !ok || r.Subject.Credential != "NPM_TOKEN" {
			t.Fatalf("credential rules give %#v, want one pending item about NPM_TOKEN", want)
		}
		if !reflect.DeepEqual(p.Ledger, want) || len(p.Actions)+len(p.Flow) > 0 {
			t.Errorf("plan %+v, want the credential writes only", p)
		}
	})
	t.Run("credentials cause raises nothing while a build item stands", func(t *testing.T) {
		s := withBuildPendings(unfinished(), "NPM_TOKEN")
		p := run(t, s, nameSandboxUnusable, unusable(1, port.SandboxCauseCredentialsMissing, "PIP_TOKEN"))
		if len(p.Ledger)+len(p.Actions)+len(p.Flow) > 0 {
			t.Errorf("plan %+v, want nothing while a build credential item stands", p)
		}
	})
	t.Run("mount cause records one rebuild", func(t *testing.T) {
		in := unusable(2, port.SandboxCauseMountRejected)
		p := run(t, unfinished(), nameSandboxUnusable, in)
		onlyAction(t, p, in, core.ActionRebuildProjectSandbox, "")
		if len(p.Flow)+len(p.Ledger) > 0 {
			t.Errorf("writes %+v %+v, want the action only", p.Flow, p.Ledger)
		}
	})
	t.Run("own failure records one rebuild", func(t *testing.T) {
		in := ownFailure(core.ActionFetchTargetBranch, "fetch/1")
		onlyAction(t, run(t, unfinished(), nameSandboxUnusable, in), in, core.ActionRebuildProjectSandbox, "")
	})
	t.Run("none while a resume or rebuild is unfinished", func(t *testing.T) {
		for _, k := range []core.ActionKind{core.ActionResumeProjectSandbox, core.ActionRebuildProjectSandbox} {
			for _, in := range []core.Input{unusable(3, port.SandboxCauseMountRejected), ownFailure(core.ActionFetchTargetBranch, "fetch/1")} {
				if p := run(t, unfinished(k), nameSandboxUnusable, in); len(p.Actions)+len(p.Flow)+len(p.Ledger) > 0 {
					t.Errorf("%s unfinished, %s: plan %+v, want nothing", k, in.Kind, p)
				}
			}
		}
	})
	t.Run("no rebuild while the user has paused the project", func(t *testing.T) {
		for _, in := range []core.Input{unusable(8, port.SandboxCauseMountRejected), ownFailure(core.ActionFetchTargetBranch, "fetch/1")} {
			s := unfinished()
			coretest.PausedProject(now.Add(-time.Hour))(s)
			if p := run(t, s, nameSandboxUnusable, in); len(p.Actions)+len(p.Flow)+len(p.Ledger) > 0 {
				t.Errorf("paused, %s: plan %+v, want nothing", in.Kind, p)
			}
		}
		s := unfinished()
		coretest.PausedProject(now.Add(-time.Hour))(s)
		if p := run(t, s, nameSandboxUnusable, unusable(9, port.SandboxCauseCredentialsMissing, "NPM_TOKEN")); len(p.Ledger) != 1 {
			t.Errorf("paused, credentials cause: ledger %+v, want the pending item raised", p.Ledger)
		}
	})
	t.Run("a create or suspend unfinished does not hold it", func(t *testing.T) {
		in := unusable(4, port.SandboxCauseMountRejected)
		onlyAction(t, run(t, unfinished(core.ActionCreateProjectSandbox, core.ActionSuspendProjectSandbox), nameSandboxUnusable, in), in, core.ActionRebuildProjectSandbox, "")
	})
	t.Run("keys differ per input", func(t *testing.T) {
		keys := []ids.IdempotencyKey{}
		for _, in := range []core.Input{
			unusable(5, port.SandboxCauseMountRejected), unusable(6, port.SandboxCauseMountRejected),
			ownFailure(core.ActionFetchTargetBranch, "fetch/1"), ownFailure(core.ActionFetchTargetBranch, "fetch/2"),
		} {
			keys = append(keys, run(t, unfinished(), nameSandboxUnusable, in).Actions[0].Key)
		}
		slices.Sort(keys)
		if len(slices.Compact(keys)) != 4 {
			t.Errorf("keys %v, want four different", keys)
		}
	})
	t.Run("another input", func(t *testing.T) {
		checkStalled(t, nameSandboxUnusable, idleInput(now))
		checkStalled(t, nameSandboxUnusable, coretest.Train(project, now, port.TrainEvent{
			Project: project, Seq: 7, Kind: port.TrainEventTargetRecovered, At: now, Payload: port.TargetRecoveredPayload{Target: "main"},
		}))
	})
}

// TestSandboxResults checks the rule of the results of the four sandbox
// kinds: nothing is written when one ended, failed or was not executed; a
// suspend that found scripts running puts the idle timer again; the retry
// limit gives a stall record, of its own kind for the rebuild.
func TestSandboxResults(t *testing.T) {
	for _, k := range sandboxKinds {
		t.Run(string(k), func(t *testing.T) {
			for _, st := range []core.ActionStatus{core.StatusDone, core.StatusFailed, core.StatusNotExecuted, core.StatusNoSandboxPlace} {
				checkFlow(t, run(t, unfinished(), nameSandboxResult, resultOf(k, st, "")))
			}
			kind := flow.StallRetryLimit
			if k == core.ActionRebuildProjectSandbox {
				kind = flow.StallSandboxRebuildFailed
			}
			checkFlow(t, run(t, unfinished(), nameSandboxResult, resultOf(k, core.StatusRetryLimit, "")), retryLimitStall(k, kind))
		})
	}
	t.Run("not idle puts the timer again", func(t *testing.T) {
		in := resultOf(core.ActionSuspendProjectSandbox, core.StatusDone, `{"not_idle":true}`)
		checkFlow(t, run(t, unfinished(), nameSandboxResult, in), idleTimer(now.Add(10*time.Minute)))
		checkFlow(t, run(t, unfinished(), nameSandboxResult, resultOf(core.ActionSuspendProjectSandbox, core.StatusDone, `{"not_idle":false}`)))
		checkFlow(t, run(t, unfinished(), nameSandboxResult, resultOf(core.ActionCreateProjectSandbox, core.StatusDone, `{"not_idle":true}`)))
	})
	t.Run("not idle without an idle time", func(t *testing.T) {
		s := storing(func(p *flow.Policy) { p.ProjectSandboxIdle = 0 })
		checkFlow(t, run(t, s, nameSandboxResult, resultOf(core.ActionSuspendProjectSandbox, core.StatusDone, `{"not_idle":true}`)))
	})
	t.Run("data that cannot be read", func(t *testing.T) {
		checkStalled(t, nameSandboxResult, resultOf(core.ActionSuspendProjectSandbox, core.StatusDone, `"idle"`))
	})
	t.Run("rebuilt is data only", func(t *testing.T) {
		raw, _ := json.Marshal(projects.RebuildData{Rebuilt: true})
		checkFlow(t, run(t, unfinished(), nameSandboxResult, resultOf(core.ActionRebuildProjectSandbox, core.StatusDone, string(raw))))
	})
	t.Run("another input", func(t *testing.T) {
		checkStalled(t, nameSandboxResult, idleInput(now))
		checkStalled(t, nameSandboxResult, resultOf(core.ActionFetchTargetBranch, core.StatusDone, ""))
	})
}
