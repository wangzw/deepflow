package stop_test

import (
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/stop"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const controlKey ids.IdempotencyKey = "ctl-1"

func newRules(t *testing.T) *core.Rules {
	t.Helper()
	r := &core.Rules{}
	if err := stop.Register(r); err != nil {
		t.Fatalf("Register: %v", err)
	}
	return r
}

// checkPlan validates p as the line does. A plan with a train operation is
// not validated: its key is empty until the sequence of advancing actions
// counts train operations, which Action.Validate refuses.
func checkPlan(t *testing.T, p core.Plan) {
	t.Helper()
	if slices.ContainsFunc(p.Actions, func(a core.Action) bool { return a.Key == "" }) {
		return
	}
	if err := p.Validate(); err != nil {
		t.Errorf("plan of %s is invalid: %v", p.Row, err)
	}
}

// unitPlan runs the rule registered for input on the unit's state.
func unitPlan(t *testing.T, s *core.Snapshot, in core.Input, input core.TableInput) core.Plan {
	t.Helper()
	state, err := s.UnitState(unit)
	if err != nil {
		t.Fatalf("UnitState: %v", err)
	}
	e, ok := newRules(t).Units.Lookup(input, state)
	if !ok {
		t.Fatalf("no rule for %s in %s", input, state)
	}
	p := e.Rule(s, in, unitRef)
	checkPlan(t, p)
	return p
}

func haltControl() core.Input {
	return coretest.Control(project, now, controlKey, flow.HaltUnit{Unit: unit})
}

func architectHalt(plans ...kinds.PlanFile) core.Input {
	return coretest.Run(project, now, "run-a", "s-arch", "", &kinds.ArchitectResult{
		Halt: []kinds.UnitRequest{{Unit: unit}}, Plans: plans,
	})
}

func versions(vs ...port.PlanVersion) coretest.UnitEdit {
	return func(u *core.UnitView) { u.Ledger.Versions = vs }
}

func at(d time.Duration, v int) port.PlanVersion {
	return port.PlanVersion{Version: v, RegisteredAt: now.Add(d)}
}

func kindsOf(as []core.Action) []core.ActionKind {
	var ks []core.ActionKind
	for _, a := range as {
		ks = append(ks, a.Kind)
	}
	return ks
}

func queueWrites(p core.Plan) []core.QueueWrite {
	var qs []core.QueueWrite
	for _, w := range p.Flow {
		if q, ok := w.(core.QueueWrite); ok {
			qs = append(qs, q)
		}
	}
	return qs
}

func controlResult(p core.Plan) (core.ControlResultWrite, bool) {
	for _, w := range p.Flow {
		if c, ok := w.(core.ControlResultWrite); ok {
			return c, true
		}
	}
	return core.ControlResultWrite{}, false
}

func wantApplied(t *testing.T, p core.Plan) {
	t.Helper()
	c, ok := controlResult(p)
	if !ok || c.Control != controlKey || c.Reply.Outcome != flow.OutcomeApplied {
		t.Errorf("control result = %+v, %v, want applied for %s", c, ok, controlKey)
	}
}

func halted0(p core.Plan) bool {
	return len(p.Ledger) == 1 && reflect.TypeOf(p.Ledger[0]) == reflect.TypeOf(port.PlaceHold{})
}

// TestHaltUnit checks the row 叫停单元 of the general table in each state
// that has not ended: the halted hold, the stop of the runs and the train
// hold that design-flow "停下来的办法" asks for the unit's state, the entry
// that asks the architect for a new plan once the unit has a registered
// plan, and the control's result.
func TestHaltUnit(t *testing.T) {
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
			p := unitPlan(t, s, haltControl(), "叫停单元")
			after := 1 // the version the snapshot's unit has, none before its plan is written
			if c.state == flow.UnitAwaitingPlan {
				after = 0
			}
			if p.Verdict != core.VerdictApply || !halted0(p) {
				t.Fatalf("plan = %+v, want one placed hold", p)
			}
			h := p.Ledger[0].(port.PlaceHold)
			if h.Item != unit || h.Reason != string(flow.HoldHalted) || h.Awaiting.Change != (core.HaltAwaiting{AfterPlan: after}).Change() {
				t.Errorf("hold = %+v, want halted, awaiting the plan after version %d", h, after)
			}
			if h.By.Registrant.Kind != port.RegistrantKindControl || h.By.Registrant.Control != string(controlKey) {
				t.Errorf("registrant = %+v, want the control", h.By.Registrant)
			}
			if got := kindsOf(p.Actions); !slices.Equal(got, c.want) {
				t.Errorf("actions = %v, want %v", got, c.want)
			}
			qs := queueWrites(p)
			if c.state == flow.UnitAwaitingPlan {
				if len(qs) != 0 {
					t.Errorf("queue writes = %+v, want none for a unit with no registered plan", qs)
				}
			} else if len(qs) != 1 || qs[0].Task != task || qs[0].Entry.Origin != flow.OriginNewPlanAfterHalt ||
				!slices.Equal(qs[0].Entry.Units, []ids.ItemID{unit}) {
				t.Errorf("queue writes = %+v, want the new-plan-after-halt entry of the unit in the task's queue", qs)
			}
			wantApplied(t, p)
		})
	}
}

// TestHaltUnitAfterPlan checks which plan version the hold waits after, when
// the entry asking for a plan is not queued, and the halt by the architect.
func TestHaltUnitAfterPlan(t *testing.T) {
	newPlan := func(t *testing.T, u []coretest.UnitEdit, taskEdits []coretest.TaskEdit, in core.Input) core.Plan {
		t.Helper()
		s := coretest.NewSnapshot(project, now, coretest.WithTask(task, flow.TaskAwaitingUnits, taskEdits...),
			coretest.WithUnit(unit, flow.UnitImplementing, append([]coretest.UnitEdit{coretest.OfTask(task)}, u...)...))
		return unitPlan(t, s, in, "叫停单元")
	}
	t.Run("a version registered after the result is not the one halted", func(t *testing.T) {
		p := newPlan(t, []coretest.UnitEdit{versions(at(-time.Hour, 1), at(-time.Minute, 2), at(time.Second, 3))}, nil, haltControl())
		if got := p.Ledger[0].(port.PlaceHold).Awaiting.Change; got != (core.HaltAwaiting{AfterPlan: 2}).Change() {
			t.Errorf("Awaiting = %q, want after version 2", got)
		}
	})
	t.Run("a second halt re-targets the open hold", func(t *testing.T) {
		p := newPlan(t, []coretest.UnitEdit{hold(flow.HoldHalted), versions(at(-time.Hour, 1))}, nil, haltControl())
		want := port.UpdateHold{Hold: "hold-halted-0", Awaiting: port.HoldAwaiting{Change: core.HaltAwaiting{AfterPlan: 1}.Change()}}
		if len(p.Ledger) != 1 {
			t.Fatalf("Ledger = %+v", p.Ledger)
		}
		got := p.Ledger[0].(port.UpdateHold)
		got.By = port.By{}
		if got != want {
			t.Errorf("write = %+v, want %+v", got, want)
		}
	})
	t.Run("a plan returned in the same result queues nothing", func(t *testing.T) {
		p := newPlan(t, nil, nil, architectHalt(kinds.PlanFile{Unit: unit}))
		if qs := queueWrites(p); len(qs) != 0 {
			t.Errorf("queue writes = %+v, want none", qs)
		}
		if !halted0(p) {
			t.Errorf("Ledger = %+v, want the hold", p.Ledger)
		}
		if _, ok := controlResult(p); ok {
			t.Error("a control result is written for an architect's result")
		}
		if by := p.Ledger[0].(port.PlaceHold).By; by.Registrant.Kind != port.RegistrantKindRun || by.Registrant.Run != "run-a" {
			t.Errorf("registrant = %+v, want the run", by.Registrant)
		}
	})
	t.Run("a unit awaiting its plan after its registered plan was invalidated queues the entry", func(t *testing.T) {
		invalidated := versions(port.PlanVersion{Version: 1, State: port.PlanVersionStateInvalidated, RegisteredAt: now.Add(-time.Hour)})
		s := coretest.NewSnapshot(project, now, unitIn(flow.UnitAwaitingPlan, invalidated)...)
		if state, err := s.UnitState(unit); err != nil || state != flow.UnitAwaitingPlan {
			t.Fatalf("UnitState = %s, %v, want %s", state, err, flow.UnitAwaitingPlan)
		}
		if p := unitPlan(t, s, haltControl(), "叫停单元"); len(queueWrites(p)) != 1 {
			t.Errorf("queue writes = %+v, want one", queueWrites(p))
		}
	})
	t.Run("a plan returned for another unit does not count", func(t *testing.T) {
		p := newPlan(t, nil, nil, architectHalt(kinds.PlanFile{Unit: "0190a0b2-0000-7000-8000-000000000e99"}))
		if len(queueWrites(p)) != 1 {
			t.Errorf("queue writes = %+v, want one", queueWrites(p))
		}
	})
	dep := func(v port.ConstraintValue, b port.Blocks) coretest.UnitEdit {
		return func(u *core.UnitView) {
			u.Ledger.Dependencies = append(u.Ledger.Dependencies, port.DependencyValue{
				Dependency: port.Dependency{Kind: port.ConstraintKindDependency, Waiting: unit, Counterpart: coretest.OtherUnit, Blocks: b},
				Value:      v,
			})
		}
	}
	t.Run("an unmet dependency that limits the plan queues nothing", func(t *testing.T) {
		if p := newPlan(t, []coretest.UnitEdit{dep(port.ConstraintValueNotMet, port.BlocksPlan)}, nil, haltControl()); len(queueWrites(p)) != 0 {
			t.Errorf("queue writes = %+v, want none", queueWrites(p))
		}
	})
	t.Run("a met one, or one that limits another step, does not stop the queueing", func(t *testing.T) {
		for _, d := range []coretest.UnitEdit{dep(port.ConstraintValueMet, port.BlocksPlan), dep(port.ConstraintValueNotMet, port.BlocksStart)} {
			if p := newPlan(t, []coretest.UnitEdit{d}, nil, haltControl()); len(queueWrites(p)) != 1 {
				t.Errorf("queue writes = %+v, want one", queueWrites(p))
			}
		}
	})
	t.Run("an entry already queued or taken is not queued again", func(t *testing.T) {
		for _, taken := range []ids.RunID{"", "run-x"} {
			entry := core.QueueEntry{No: 1, Origin: flow.OriginNewPlanAfterHalt, Units: []ids.ItemID{unit}, Taken: taken}
			p := newPlan(t, nil, []coretest.TaskEdit{func(tv *core.TaskView) { tv.Queue = []core.QueueEntry{entry} }}, haltControl())
			if len(queueWrites(p)) != 0 {
				t.Errorf("taken %q: queue writes = %+v, want none", taken, queueWrites(p))
			}
		}
	})
}
