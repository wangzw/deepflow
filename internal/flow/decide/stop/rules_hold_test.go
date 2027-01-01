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

func holdControl() core.Input {
	return coretest.Control(project, now, controlKey, flow.HoldItem{Item: unit})
}

func releaseControl(item ids.ItemID) core.Input {
	return coretest.Control(project, now, controlKey, flow.ReleaseHold{Item: item})
}

func releasedChange(item ids.ItemID) core.Input {
	return coretest.Ledger(project, now, port.LedgerChange{
		Number: 1, Item: item, Kind: port.LedgerChangeHoldReleased,
		Detail: port.ChangeDetail{HoldReason: string(flow.HoldUserPause)},
	})
}

// yielded is the unit's train record after train read the hold and gave the
// unit's worktree up.
func yielded(u *core.UnitView) { u.Flow.Train.Hold = core.TrainHoldYielded }

func placedReason(p core.Plan) string {
	if len(p.Ledger) != 1 {
		return ""
	}
	h, ok := p.Ledger[0].(port.PlaceHold)
	if !ok {
		return ""
	}
	return h.Reason
}

// TestHoldItemUnit checks the row 搁置条目 of the general table: the user
// pause hold, the stop of the runs and the train hold in each state, and
// that an open pause is not placed again.
func TestHoldItemUnit(t *testing.T) {
	engineer := running("s-eng", port.SessionKindEngineer, unitRef)
	reviewer := running("s-rev", port.SessionKindReviewer, unitRef)
	cases := []struct {
		name    string
		state   flow.UnitState
		options []coretest.Option
		want    []core.ActionKind
	}{
		{"待计划", flow.UnitAwaitingPlan, nil, nil},
		{"计划待生效", flow.UnitPlanPending, nil, nil},
		{"待开工", flow.UnitAwaitingStart, nil, nil},
		{"实施中", flow.UnitImplementing, engineer, []core.ActionKind{core.ActionStopRun}},
		{"评审中", flow.UnitInReview, reviewer, []core.ActionKind{core.ActionStopRun}},
		{"已批准", flow.UnitApproved, nil, nil},
		{"在合并列车上", flow.UnitOnTrain, nil, []core.ActionKind{core.ActionHoldOnTrain}},
		{"处理上车问题", flow.UnitHandlingTrainReport, engineer, []core.ActionKind{core.ActionStopRun, core.ActionHoldOnTrain}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := coretest.NewSnapshot(project, now, opts(unitIn(c.state), c.options)...)
			p := unitPlan(t, s, holdControl(), "搁置条目")
			if got := placedReason(p); got != string(flow.HoldUserPause) {
				t.Fatalf("Ledger = %+v, want one user-pause hold", p.Ledger)
			}
			if got := kindsOf(p.Actions); !slices.Equal(got, c.want) {
				t.Errorf("actions = %v, want %v", got, c.want)
			}
			if len(queueWrites(p)) != 0 {
				t.Errorf("queue writes = %+v, want none", queueWrites(p))
			}
			wantApplied(t, p)
		})
	}
	t.Run("an open pause is not placed again", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now, opts(unitIn(flow.UnitImplementing, hold(flow.HoldUserPause)),
			running("s-eng", port.SessionKindEngineer, unitRef))...)
		p := unitPlan(t, s, holdControl(), "搁置条目")
		if len(p.Ledger)+len(p.Actions) != 0 {
			t.Errorf("plan = %+v, want no write", p)
		}
		wantApplied(t, p)
	})
	t.Run("another hold does not stand for the pause", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now, unitIn(flow.UnitApproved, hold(flow.HoldHalted))...)
		if got := placedReason(unitPlan(t, s, holdControl(), "搁置条目")); got != string(flow.HoldUserPause) {
			t.Errorf("placed reason = %q, want user-pause", got)
		}
	})
}

// TestHoldReleased checks the row 一条搁置解除 of the general table: train is
// asked to release only when no hold that holds it remains.
func TestHoldReleased(t *testing.T) {
	onTrain := func(state flow.UnitState, edits ...coretest.UnitEdit) *core.Snapshot {
		return coretest.NewSnapshot(project, now, unitIn(state, append(edits, yielded)...)...)
	}
	cases := []struct {
		name string
		s    *core.Snapshot
		want []core.ActionKind
	}{
		{"在合并列车上", onTrain(flow.UnitOnTrain), []core.ActionKind{core.ActionReleaseOnTrain}},
		{"处理上车问题", onTrain(flow.UnitHandlingTrainReport), []core.ActionKind{core.ActionReleaseOnTrain}},
		{"another hold remains", onTrain(flow.UnitOnTrain, hold(flow.HoldHalted)), nil},
		{"the task is paused", coretest.NewSnapshot(project, now, coretest.WithTask(task, flow.TaskAwaitingUnits, coretest.TaskHoldOf(flow.HoldUserPause)),
			coretest.WithUnit(unit, flow.UnitOnTrain, coretest.OfTask(task), yielded)), nil},
		{"only a hold for a train report remains", onTrain(flow.UnitHandlingTrainReport,
			coretest.HoldOf(flow.HoldAwaitingArchitect, core.HoldMark{Report: 1})), []core.ActionKind{core.ActionReleaseOnTrain}},
		{"not yielded yet", coretest.NewSnapshot(project, now, unitIn(flow.UnitOnTrain)...), nil},
		{"实施中", coretest.NewSnapshot(project, now, unitIn(flow.UnitImplementing)...), nil},
		{"待开工", coretest.NewSnapshot(project, now, unitIn(flow.UnitAwaitingStart)...), nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p := unitPlan(t, c.s, releasedChange(unit), "一条搁置解除")
			if p.Verdict != core.VerdictApply || len(p.Ledger) != 0 {
				t.Errorf("plan = %+v, want no ledger write", p)
			}
			if got := kindsOf(p.Actions); !slices.Equal(got, c.want) {
				t.Errorf("actions = %v, want %v", got, c.want)
			}
		})
	}
}

// TestLateStopRow checks the late row: a control about an ended unit is not
// applied and says why, any other input changes nothing.
func TestLateStopRow(t *testing.T) {
	s := coretest.NewSnapshot(project, now, unitIn(flow.UnitEnded)...)
	controls := map[core.TableInput]core.Input{
		"叫停单元":  haltControl(),
		"让单元下车": coretest.Control(project, now, controlKey, flow.AlightUnit{Unit: unit}),
		"搁置条目":  holdControl(),
	}
	for input, in := range controls {
		t.Run(string(input), func(t *testing.T) {
			p := unitPlan(t, s, in, input)
			c, ok := controlResult(p)
			if p.Verdict != core.VerdictApply || !ok || c.Reply.Outcome != flow.OutcomeNotApplied || c.Reply.Reason != "the unit has ended" {
				t.Errorf("plan = %+v, want a not-applied result for an ended unit", p)
			}
			if len(p.Ledger)+len(p.Actions) != 0 {
				t.Errorf("plan = %+v, want no write", p)
			}
		})
	}
	others := map[core.TableInput]core.Input{
		"叫停单元":   architectHalt(),
		"一条搁置解除": releasedChange(unit),
	}
	for input, in := range others {
		t.Run(string(input), func(t *testing.T) {
			if p := unitPlan(t, s, in, input); p.Verdict != core.VerdictDiscard {
				t.Errorf("plan = %+v, want discarded", p)
			}
		})
	}
}

func taskWith(state flow.TaskState, edits []coretest.TaskEdit, options ...[]coretest.Option) *core.Snapshot {
	return coretest.NewSnapshot(project, now, opts(append([][]coretest.Option{{coretest.WithTask(task, state, edits...)}}, options...)...)...)
}

func taskPlan(t *testing.T, s *core.Snapshot, in core.Input, input core.TableInput) core.Plan {
	t.Helper()
	state, err := s.TaskState(task)
	if err != nil {
		t.Fatalf("TaskState: %v", err)
	}
	e, ok := newRules(t).Tasks.Lookup(input, state)
	if !ok {
		t.Fatalf("no rule for %s in %s", input, state)
	}
	p := e.Rule(s, in, taskRef)
	checkPlan(t, p)
	return p
}

func taskHold(item ids.ItemID) core.Input {
	return coretest.Control(project, now, controlKey, flow.HoldItem{Item: item})
}

// TestHoldItemTask checks the row 搁置条目 of the task table: the task's
// pause hold, the stop of its architect's and its units' runs, the train
// hold of its units on train, and the refusals.
func TestHoldItemTask(t *testing.T) {
	other := ids.ItemID("0190a0b2-0000-7000-8000-000000000e05")
	ended := ids.ItemID("0190a0b2-0000-7000-8000-000000000e06")
	units := opts(
		running("s-arch", port.SessionKindArchitect, taskRef),
		[]coretest.Option{
			coretest.WithUnit(unit, flow.UnitImplementing, coretest.OfTask(task)),
			coretest.WithUnit(other, flow.UnitOnTrain, coretest.OfTask(task)),
			coretest.WithUnit(ended, flow.UnitEnded, coretest.OfTask(task)),
		},
		running("s-eng", port.SessionKindEngineer, unitRef),
		running("s-end", port.SessionKindEngineer, core.ObjectRef{Kind: core.ObjectUnit, ID: string(ended)}),
	)
	for name, state := range map[string]flow.TaskState{"拆解中": flow.TaskDecomposing, "等单元": flow.TaskAwaitingUnits, "验收中": flow.TaskVerifying} {
		t.Run(name, func(t *testing.T) {
			s := taskWith(state, nil, units)
			p := taskPlan(t, s, taskHold(task), "搁置条目")
			if len(p.Ledger) != 1 {
				t.Fatalf("Ledger = %+v, want the task's hold", p.Ledger)
			}
			h, ok := p.Ledger[0].(port.PlaceHold)
			if !ok || h.Item != task || h.Reason != string(flow.HoldUserPause) {
				t.Errorf("write = %+v, want a user-pause hold on the task", p.Ledger[0])
			}
			stops := map[ids.RunID]bool{}
			var holds []string
			for _, a := range p.Actions {
				switch a.Kind {
				case core.ActionStopRun:
					stops[ids.RunID(strings.TrimPrefix(string(a.Key), "stop-run/"))] = true
				case core.ActionHoldOnTrain:
					holds = append(holds, a.Object.ID)
				}
			}
			if !stops["run-s-arch"] || !stops["run-s-eng"] || stops["run-s-end"] || len(stops) != 2 {
				t.Errorf("stopped runs = %v, want the architect's and the open unit's", stops)
			}
			if !slices.Equal(holds, []string{string(other)}) {
				t.Errorf("train holds = %v, want the unit on train", holds)
			}
			wantApplied(t, p)
		})
	}
	t.Run("an open pause is not placed again", func(t *testing.T) {
		s := taskWith(flow.TaskAwaitingUnits, []coretest.TaskEdit{coretest.TaskHoldOf(flow.HoldUserPause)}, units)
		if p := taskPlan(t, s, taskHold(task), "搁置条目"); len(p.Ledger)+len(p.Actions) != 0 {
			t.Errorf("plan = %+v, want no write", p)
		}
	})
	refused := map[string]struct {
		state  flow.TaskState
		reason string
	}{"撤回中": {flow.TaskWithdrawing, "the requirement was withdrawn"}, "已结束": {flow.TaskEnded, "the task has ended"}}
	for name, c := range refused {
		t.Run(name, func(t *testing.T) {
			p := taskPlan(t, taskWith(c.state, nil, units), taskHold(task), "搁置条目")
			res, ok := controlResult(p)
			if !ok || res.Reply.Outcome != flow.OutcomeNotApplied || res.Reply.Reason != c.reason {
				t.Errorf("result = %+v, %v, want not-applied: %s", res, ok, c.reason)
			}
			if len(p.Ledger)+len(p.Actions) != 0 {
				t.Errorf("plan = %+v, want no write", p)
			}
		})
	}
}

// TestReleaseItemTask checks the row 解除条目 of the task table: the task's
// pause is released in the states that have a pause, and nothing changes in
// the last two.
func TestReleaseItemTask(t *testing.T) {
	paused := []coretest.TaskEdit{coretest.TaskHoldOf(flow.HoldUserPause), coretest.TaskHoldOf(flow.HoldIterationLimit)}
	for name, state := range map[string]flow.TaskState{"拆解中": flow.TaskDecomposing, "等单元": flow.TaskAwaitingUnits, "验收中": flow.TaskVerifying} {
		t.Run(name, func(t *testing.T) {
			p := taskPlan(t, taskWith(state, paused), releaseControl(task), "解除条目")
			want := []port.LedgerWrite{port.ReleaseHold{Hold: "hold-user-pause-0", By: p.Ledger[0].(port.ReleaseHold).By}}
			if len(p.Ledger) != 1 || p.Ledger[0] != want[0] {
				t.Errorf("Ledger = %+v, want only the user pause released", p.Ledger)
			}
			wantApplied(t, p)
			none := taskPlan(t, taskWith(state, nil), releaseControl(task), "解除条目")
			if len(none.Ledger) != 0 {
				t.Errorf("without a pause: Ledger = %+v, want none", none.Ledger)
			}
			wantApplied(t, none)
		})
	}
	for name, state := range map[string]flow.TaskState{"撤回中": flow.TaskWithdrawing, "已结束": flow.TaskEnded} {
		t.Run(name, func(t *testing.T) {
			p := taskPlan(t, taskWith(state, paused), releaseControl(task), "解除条目")
			if len(p.Ledger)+len(p.Actions) != 0 {
				t.Errorf("plan = %+v, want no write", p)
			}
			wantApplied(t, p)
		})
	}
}

func otherPlan(t *testing.T, s *core.Snapshot, in core.Input, input core.TableInput, object core.ObjectRef) core.Plan {
	t.Helper()
	e, ok := newRules(t).Other.Lookup(input)
	if !ok {
		t.Fatalf("no rule for %s", input)
	}
	p := e.Rule(s, in, object)
	checkPlan(t, p)
	return p
}

// TestReleaseItemOther checks the input 解除条目 about a unit: its own pause
// is released, an ended unit is refused.
func TestReleaseItemOther(t *testing.T) {
	t.Run("releases the pause only", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now, unitIn(flow.UnitImplementing, hold(flow.HoldUserPause), hold(flow.HoldHalted))...)
		p := otherPlan(t, s, releaseControl(unit), "解除条目", unitRef)
		if len(p.Ledger) != 1 || p.Ledger[0].(port.ReleaseHold).Hold != "hold-user-pause-0" {
			t.Errorf("Ledger = %+v, want the user pause released", p.Ledger)
		}
		if len(p.Actions) != 0 {
			t.Errorf("actions = %v, want none: train is asked when the release is read", kindsOf(p.Actions))
		}
		wantApplied(t, p)
	})
	t.Run("nothing to release", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now, unitIn(flow.UnitImplementing)...)
		p := otherPlan(t, s, releaseControl(unit), "解除条目", unitRef)
		if len(p.Ledger) != 0 {
			t.Errorf("Ledger = %+v, want none", p.Ledger)
		}
		wantApplied(t, p)
	})
	t.Run("ended", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now, unitIn(flow.UnitEnded, hold(flow.HoldUserPause))...)
		p := otherPlan(t, s, releaseControl(unit), "解除条目", unitRef)
		res, ok := controlResult(p)
		if !ok || res.Reply.Outcome != flow.OutcomeNotApplied || res.Reply.Reason != "the unit has ended" || len(p.Ledger) != 0 {
			t.Errorf("plan = %+v, want not-applied for an ended unit", p)
		}
	})
}

// TestTaskHoldReleasedOther checks the input 一条搁置解除 about a task: train
// is asked to release the units on train that no hold holds any more.
func TestTaskHoldReleasedOther(t *testing.T) {
	other := ids.ItemID("0190a0b2-0000-7000-8000-000000000e05")
	third := ids.ItemID("0190a0b2-0000-7000-8000-000000000e07")
	s := coretest.NewSnapshot(project, now,
		coretest.WithTask(task, flow.TaskAwaitingUnits),
		coretest.WithUnit(unit, flow.UnitOnTrain, coretest.OfTask(task), yielded),
		coretest.WithUnit(other, flow.UnitOnTrain, coretest.OfTask(task), yielded, hold(flow.HoldHalted)),
		coretest.WithUnit(third, flow.UnitImplementing, coretest.OfTask(task)),
	)
	change := coretest.Ledger(project, now, port.LedgerChange{Number: 2, Item: task, Kind: port.LedgerChangeHoldReleased})
	p := otherPlan(t, s, change, "一条搁置解除", taskRef)
	if len(p.Actions) != 1 || p.Actions[0].Kind != core.ActionReleaseOnTrain || p.Actions[0].Object.ID != string(unit) {
		t.Errorf("actions = %+v, want release-on-train for the unit without a hold", p.Actions)
	}
	if len(p.Ledger) != 0 {
		t.Errorf("Ledger = %+v, want none", p.Ledger)
	}
}

// TestControlReplies checks the results the rules write for a control, that
// none is written for another input, and who the ledger writes are by.
func TestControlReplies(t *testing.T) {
	s := coretest.NewSnapshot(project, now, unitIn(flow.UnitImplementing)...)
	t.Run("a control gets its result", func(t *testing.T) {
		p := unitPlan(t, s, haltControl(), "叫停单元")
		c, ok := controlResult(p)
		if !ok || c.Control != controlKey || c.Reply != (flow.ControlReply{Outcome: flow.OutcomeApplied}) {
			t.Errorf("result = %+v, want applied for the call", c)
		}
		if err := c.Reply.Validate(flow.ControlHaltUnit); err != nil {
			t.Errorf("reply is not valid: %v", err)
		}
		by := p.Ledger[0].(port.PlaceHold).By
		if by.Cause.Kind != port.CauseKindControl || by.Cause.Control != string(controlKey) || by.Reason == "" {
			t.Errorf("by = %+v, want caused by the control with a reason", by)
		}
	})
	t.Run("the refusal carries its reason", func(t *testing.T) {
		ended := coretest.NewSnapshot(project, now, unitIn(flow.UnitEnded)...)
		c, _ := controlResult(unitPlan(t, ended, haltControl(), "叫停单元"))
		if err := c.Reply.Validate(flow.ControlHaltUnit); err != nil {
			t.Errorf("reply is not valid: %v", err)
		}
	})
	t.Run("another input gets none", func(t *testing.T) {
		if _, ok := controlResult(unitPlan(t, s, architectHalt(), "叫停单元")); ok {
			t.Error("a result is written for an architect's result")
		}
		by := unitPlan(t, s, architectHalt(), "叫停单元").Ledger[0].(port.PlaceHold).By
		if by.Cause.Kind != port.CauseKindRun || by.Cause.Run != "run-a" {
			t.Errorf("by = %+v, want caused by the run", by)
		}
	})
}
