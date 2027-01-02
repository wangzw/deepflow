package stop_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/port"
)

func pauseControl() core.Input {
	return coretest.Control(project, now, controlKey, flow.PauseProject{Project: project})
}

func resumeControl() core.Input {
	return coretest.Control(project, now, controlKey, flow.ResumeProject{Project: project})
}

func stopped(run string) func(*core.RunView) {
	return func(r *core.RunView) { r.StopAsked = true }
}

// pauseWrites returns the pause writes of p.
func pauseWrites(p core.Plan) []core.PauseWrite {
	var out []core.PauseWrite
	for _, w := range p.Flow {
		if pw, ok := w.(core.PauseWrite); ok {
			out = append(out, pw)
		}
	}
	return out
}

// onlyResult checks that the control's result is the only write of p.
func onlyResult(t *testing.T, p core.Plan) {
	t.Helper()
	if len(p.Ledger) != 0 || len(p.Bound) != 0 || len(p.Flow) != 1 {
		t.Errorf("plan = %+v, want the control's result alone", p)
	}
	wantApplied(t, p)
}

func TestPauseProjectOther(t *testing.T) {
	dispatcher := running("s-disp", port.SessionKindDispatcher, projectRef)
	t.Run("a pause is written, train is asked and the dispatcher stopped", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now, dispatcher...)
		p := otherPlan(t, s, pauseControl(), "暂停项目", projectRef)
		want := []core.PauseWrite{{At: now, Control: controlKey}}
		if got := pauseWrites(p); !slices.Equal(got, want) {
			t.Errorf("pause writes = %+v, want %+v", got, want)
		}
		if got := kindsOf(p.Actions); !slices.Equal(got, []core.ActionKind{core.ActionPauseProjectOnTrain, core.ActionStopRun}) {
			t.Errorf("actions = %v, want pause on train and one stop-run", got)
		}
		for _, a := range p.Actions {
			if a.Project != project {
				t.Errorf("action %s project = %q, want %q", a.Kind, a.Project, project)
			}
		}
		if p.Actions[0].Object != projectRef || p.Actions[1].Object.Kind != core.ObjectSession {
			t.Errorf("objects = %+v and %+v", p.Actions[0].Object, p.Actions[1].Object)
		}
		wantApplied(t, p)
		if c, _ := controlResult(p); c.Reply.Validate(flow.ControlPauseProject) != nil {
			t.Errorf("reply is not valid: %+v", c.Reply)
		}
	})
	t.Run("a repeated pause changes nothing", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now, opts(dispatcher, []coretest.Option{pausedProject})...)
		// the dispatcher's run is still to be asked: it is asked once
		p := otherPlan(t, s, pauseControl(), "暂停项目", projectRef)
		if got := pauseWrites(p); len(got) != 0 {
			t.Errorf("pause writes = %+v, want none", got)
		}
		if got := kindsOf(p.Actions); slices.Contains(got, core.ActionPauseProjectOnTrain) {
			t.Errorf("actions = %v, asks train again", got)
		}
		wantApplied(t, p)
	})
	t.Run("a repeated pause with nothing running is only applied", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now, pausedProject)
		p := otherPlan(t, s, pauseControl(), "暂停项目", projectRef)
		onlyResult(t, p)
		if len(p.Actions) != 0 {
			t.Errorf("actions = %v, want none", kindsOf(p.Actions))
		}
	})
	t.Run("a run already asked to stop is not asked again", func(t *testing.T) {
		asked := running("s-disp", port.SessionKindDispatcher, projectRef, stopped("s-disp"))
		s := coretest.NewSnapshot(project, now, asked...)
		p := otherPlan(t, s, pauseControl(), "暂停项目", projectRef)
		if got := kindsOf(p.Actions); !slices.Equal(got, []core.ActionKind{core.ActionPauseProjectOnTrain}) {
			t.Errorf("actions = %v, want only the pause on train", got)
		}
	})
	t.Run("a dispatch stop does not change it", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now, opts(dispatcher, []coretest.Option{dispatchStop})...)
		p := otherPlan(t, s, pauseControl(), "暂停项目", projectRef)
		if got := pauseWrites(p); len(got) != 1 {
			t.Errorf("pause writes = %+v, want one", got)
		}
		if len(p.Actions) != 2 {
			t.Errorf("actions = %v", kindsOf(p.Actions))
		}
	})
}

func TestResumeProjectOther(t *testing.T) {
	t.Run("the pause ends and train is asked to resume", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now, pausedProject)
		p := otherPlan(t, s, resumeControl(), "恢复项目", projectRef)
		want := []core.PauseWrite{{At: now, Resumed: true, Control: controlKey}}
		if got := pauseWrites(p); !slices.Equal(got, want) {
			t.Errorf("pause writes = %+v, want %+v", got, want)
		}
		if got := kindsOf(p.Actions); !slices.Equal(got, []core.ActionKind{core.ActionResumeProjectOnTrain}) {
			t.Errorf("actions = %v, want resume on train", got)
		}
		if p.Actions[0].Object != projectRef || p.Actions[0].Project != project {
			t.Errorf("action = %+v", p.Actions[0])
		}
		wantApplied(t, p)
		if c, _ := controlResult(p); c.Reply.Validate(flow.ControlResumeProject) != nil {
			t.Errorf("reply is not valid: %+v", c.Reply)
		}
	})
	t.Run("a dispatch stop is left as it is", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now, pausedProject, dispatchStop)
		p := otherPlan(t, s, resumeControl(), "恢复项目", projectRef)
		if len(p.Flow) != 2 || len(pauseWrites(p)) != 1 {
			t.Errorf("flow writes = %+v, want the pause's end and the result", p.Flow)
		}
		if got := kindsOf(p.Actions); !slices.Equal(got, []core.ActionKind{core.ActionResumeProjectOnTrain}) {
			t.Errorf("actions = %v", got)
		}
	})
	t.Run("a repeated resume changes nothing", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now)
		p := otherPlan(t, s, resumeControl(), "恢复项目", projectRef)
		onlyResult(t, p)
		if len(p.Actions) != 0 {
			t.Errorf("actions = %v, want none", kindsOf(p.Actions))
		}
	})
}

// TestPauseUnit checks the row 暂停和恢复项目 of the general table in every
// state: a pause stops the runs of a unit that has not ended, a resume and
// an ended unit change nothing, and the row writes no control result.
func TestPauseUnit(t *testing.T) {
	engineer := running("s-eng", port.SessionKindEngineer, unitRef)
	states := []flow.UnitState{
		flow.UnitAwaitingPlan, flow.UnitPlanPending, flow.UnitAwaitingStart, flow.UnitImplementing,
		flow.UnitInReview, flow.UnitApproved, flow.UnitOnTrain, flow.UnitHandlingTrainReport, flow.UnitEnded,
	}
	for _, state := range states {
		t.Run(string(state), func(t *testing.T) {
			s := coretest.NewSnapshot(project, now, opts(unitIn(state), engineer)...)
			want := []core.ActionKind{core.ActionStopRun}
			if state == flow.UnitEnded {
				want = nil
			}
			p := unitPlan(t, s, pauseControl(), "暂停和恢复项目")
			if got := kindsOf(p.Actions); !slices.Equal(got, want) {
				t.Errorf("pause: actions = %v, want %v", got, want)
			}
			if len(p.Ledger)+len(p.Flow)+len(p.Bound) != 0 {
				t.Errorf("pause: writes = %+v", p)
			}
			r := unitPlan(t, s, resumeControl(), "暂停和恢复项目")
			if len(r.Actions)+len(r.Ledger)+len(r.Flow)+len(r.Bound) != 0 {
				t.Errorf("resume: plan = %+v, want nothing", r)
			}
		})
	}
	t.Run("a run already asked to stop is not asked again", func(t *testing.T) {
		asked := running("s-eng", port.SessionKindEngineer, unitRef, stopped("s-eng"))
		s := coretest.NewSnapshot(project, now, opts(unitIn(flow.UnitImplementing), asked)...)
		if p := unitPlan(t, s, pauseControl(), "暂停和恢复项目"); len(p.Actions) != 0 {
			t.Errorf("actions = %v, want none", kindsOf(p.Actions))
		}
	})
}

// TestPauseTask checks the row 暂停和恢复项目 of the task table: a pause
// stops the architect's runs in every state, reply-only runs of an ended
// task included, and a resume changes nothing.
func TestPauseTask(t *testing.T) {
	architect := running("s-arch", port.SessionKindArchitect, taskRef)
	states := []flow.TaskState{
		flow.TaskDecomposing, flow.TaskAwaitingUnits, flow.TaskVerifying, flow.TaskWithdrawing, flow.TaskEnded,
	}
	for _, state := range states {
		t.Run(string(state), func(t *testing.T) {
			s := taskWith(state, nil, architect)
			p := taskPlan(t, s, pauseControl(), "暂停和恢复项目")
			if got := kindsOf(p.Actions); !slices.Equal(got, []core.ActionKind{core.ActionStopRun}) {
				t.Errorf("pause: actions = %v, want one stop-run", got)
			}
			if len(p.Ledger)+len(p.Flow)+len(p.Bound) != 0 {
				t.Errorf("pause: writes = %+v", p)
			}
			r := taskPlan(t, s, resumeControl(), "暂停和恢复项目")
			if len(r.Actions)+len(r.Ledger)+len(r.Flow)+len(r.Bound) != 0 {
				t.Errorf("resume: plan = %+v, want nothing", r)
			}
		})
	}
	t.Run("a run already asked to stop is not asked again", func(t *testing.T) {
		asked := running("s-arch", port.SessionKindArchitect, taskRef, stopped("s-arch"))
		s := taskWith(flow.TaskAwaitingUnits, nil, asked)
		if p := taskPlan(t, s, pauseControl(), "暂停和恢复项目"); len(p.Actions) != 0 {
			t.Errorf("actions = %v, want none", kindsOf(p.Actions))
		}
	})
}

func trainResult(status core.ActionStatus, kind core.ActionKind) core.Input {
	return coretest.ActionResult(project, now, core.ActionRef{Kind: kind, Key: "k-1", Object: projectRef},
		core.ActionOutcome{Status: status})
}

// TestTrainPauseResult checks the input 暂停和恢复: a done action changes
// nothing, one that reached its retry limit records a stall, and a failure
// that is retried records nothing.
func TestTrainPauseResult(t *testing.T) {
	s := coretest.NewSnapshot(project, now, pausedProject)
	for _, kind := range []core.ActionKind{core.ActionPauseProjectOnTrain, core.ActionResumeProjectOnTrain} {
		t.Run(string(kind), func(t *testing.T) {
			for _, status := range []core.ActionStatus{core.StatusDone, core.StatusFailed} {
				p := otherPlan(t, s, trainResult(status, kind), "暂停和恢复", projectRef)
				if p.Verdict != core.VerdictApply || len(p.Flow)+len(p.Ledger)+len(p.Actions) != 0 {
					t.Errorf("%s: plan = %+v, want nothing", status, p)
				}
			}
			p := otherPlan(t, s, trainResult(core.StatusRetryLimit, kind), "暂停和恢复", projectRef)
			want := core.StallWrite{Kind: flow.StallRetryLimit, Object: projectRef, Detail: string(kind)}
			if len(p.Flow) != 1 || !stallEqual(p.Flow[0], want) {
				t.Errorf("flow = %+v, want the retry-limit stall %+v", p.Flow, want)
			}
		})
	}
}

func stallEqual(w core.FlowWrite, want core.StallWrite) bool {
	got, ok := w.(core.StallWrite)
	return ok && got.Kind == want.Kind && got.Object == want.Object && got.Detail == want.Detail && !got.Cleared
}

// TestProjectTrainActionKeys checks that the pause and the resume of a
// project on train carry a key core accepts, that a replayed control gives
// the same key and that another control gives another one. The keys are not
// advancing keys: the kinds do not advance their object.
func TestProjectTrainActionKeys(t *testing.T) {
	cases := []struct {
		name    string
		control func(ids.IdempotencyKey) core.Input
		row     core.TableInput
		kind    core.ActionKind
		opts    []coretest.Option
	}{
		{"pause", func(id ids.IdempotencyKey) core.Input {
			return coretest.Control(project, now, id, flow.PauseProject{Project: project})
		}, "暂停项目", core.ActionPauseProjectOnTrain, nil},
		{"resume", func(id ids.IdempotencyKey) core.Input {
			return coretest.Control(project, now, id, flow.ResumeProject{Project: project})
		}, "恢复项目", core.ActionResumeProjectOnTrain, []coretest.Option{pausedProject}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			plan := func(id ids.IdempotencyKey) core.Action {
				s := coretest.NewSnapshot(project, now, c.opts...)
				e, ok := newRules(t).Other.Lookup(c.row)
				if !ok {
					t.Fatalf("no rule for %s", c.row)
				}
				p := e.Rule(s, c.control(id), projectRef)
				if err := p.Validate(); err != nil {
					t.Fatalf("plan of %s is invalid: %v", p.Row, err)
				}
				i := slices.IndexFunc(p.Actions, func(a core.Action) bool { return a.Kind == c.kind })
				if i < 0 {
					t.Fatalf("actions = %v, want %s", kindsOf(p.Actions), c.kind)
				}
				return p.Actions[i]
			}
			first, again, other := plan("ctl-1"), plan("ctl-1"), plan("ctl-2")
			if first.Key != again.Key {
				t.Errorf("key of a replayed control = %q, then %q", first.Key, again.Key)
			}
			if first.Key == other.Key {
				t.Errorf("keys of two controls are both %q", first.Key)
			}
			long := func(c byte) ids.IdempotencyKey { return ids.IdempotencyKey(strings.Repeat(string(c), 255)) }
			longFirst, longAgain, longOther := plan(long('a')), plan(long('a')), plan(long('b'))
			if longFirst.Key != longAgain.Key || longFirst.Key == longOther.Key {
				t.Errorf("keys of 255-byte controls = %q, %q and %q, want the first two equal and the third another", longFirst.Key, longAgain.Key, longOther.Key)
			}
		})
	}
}
