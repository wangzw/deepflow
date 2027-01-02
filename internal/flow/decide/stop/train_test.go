package stop_test

import (
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/stop"
	"github.com/wangzw/deepflow/internal/flow/port"
)

func trainRecord(edit func(*core.TrainRecord)) coretest.UnitEdit {
	return func(u *core.UnitView) { edit(u.Flow.Train) }
}

func holdOf(reason flow.HoldReason, mark core.HoldMark) coretest.UnitEdit {
	return coretest.HoldOf(reason, mark)
}

// TestTrainHoldWanted checks which units train is to hold: a unit on train or
// handling a train report, with no unboarding, and a hold that holds train
// or a paused task; not a hold placed for a train report, not a unit in
// another state.
func TestTrainHoldWanted(t *testing.T) {
	report := core.HoldMark{Report: 1}
	unboarding := trainRecord(func(r *core.TrainRecord) { r.Unboard = core.UnboardWanted })
	cases := []struct {
		name  string
		state flow.UnitState
		edits []coretest.UnitEdit
		task  bool
		want  bool
	}{
		{"no hold", flow.UnitOnTrain, nil, false, false},
		{"halted on train", flow.UnitOnTrain, []coretest.UnitEdit{hold(flow.HoldHalted)}, false, true},
		{"re-review holds train", flow.UnitOnTrain, []coretest.UnitEdit{hold(flow.HoldAwaitingReReview)}, false, true},
		{"halted handling a report", flow.UnitHandlingTrainReport, []coretest.UnitEdit{hold(flow.HoldHalted)}, false, true},
		{"task paused", flow.UnitOnTrain, nil, true, true},
		{"report hold does not", flow.UnitHandlingTrainReport, []coretest.UnitEdit{holdOf(flow.HoldAwaitingArchitect, report)}, false, false},
		{"report hold next to a halt", flow.UnitHandlingTrainReport, []coretest.UnitEdit{holdOf(flow.HoldAwaitingArchitect, report), hold(flow.HoldHalted)}, false, true},
		{"unboarding asked", flow.UnitOnTrain, []coretest.UnitEdit{hold(flow.HoldHalted), unboarding}, false, false},
		{"approved", flow.UnitApproved, []coretest.UnitEdit{hold(flow.HoldHalted)}, false, false},
		{"implementing", flow.UnitImplementing, []coretest.UnitEdit{hold(flow.HoldHalted)}, false, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			edits := append([]coretest.UnitEdit{coretest.OfTask(task)}, c.edits...)
			taskOpts := []coretest.TaskEdit{}
			if c.task {
				taskOpts = append(taskOpts, coretest.TaskHoldOf(flow.HoldUserPause))
			}
			s := coretest.NewSnapshot(project, now,
				coretest.WithTask(task, flow.TaskAwaitingUnits, taskOpts...),
				coretest.WithUnit(unit, c.state, edits...))
			if got := stop.TrainHoldWanted(s, unit); got != c.want {
				t.Errorf("TrainHoldWanted = %v, want %v", got, c.want)
			}
		})
	}
	if stop.TrainHoldWanted(coretest.NewSnapshot(project, now), unit) {
		t.Error("TrainHoldWanted of a unit the snapshot lacks is true")
	}
}

// TestTrainHoldEffects checks what asking train to hold or release writes in
// each step of the hold, and that nothing is asked for an unboarding, a
// decided rework, a wait or a state where the unit is not on train.
func TestTrainHoldEffects(t *testing.T) {
	step := func(h core.TrainHold) coretest.UnitEdit {
		return trainRecord(func(r *core.TrainRecord) { r.Hold = h })
	}
	cases := []struct {
		name   string
		state  flow.UnitState
		edits  []coretest.UnitEdit
		wanted bool
		want   core.ActionKind // empty: nothing
		after  core.TrainHold
	}{
		{"hold when none", flow.UnitOnTrain, nil, true, core.ActionHoldOnTrain, core.TrainHoldAsked},
		{"hold handling a report", flow.UnitHandlingTrainReport, nil, true, core.ActionHoldOnTrain, core.TrainHoldAsked},
		{"hold when asked", flow.UnitOnTrain, []coretest.UnitEdit{step(core.TrainHoldAsked)}, true, "", ""},
		{"hold when yielded", flow.UnitOnTrain, []coretest.UnitEdit{step(core.TrainHoldYielded)}, true, "", ""},
		{"hold while release asked", flow.UnitOnTrain, []coretest.UnitEdit{step(core.TrainHoldReleaseAsked)}, true, "", ""},
		{"hold with unboarding asked", flow.UnitOnTrain, []coretest.UnitEdit{trainRecord(func(r *core.TrainRecord) { r.Unboard = core.UnboardAsked })}, true, "", ""},
		{"hold of an approved unit", flow.UnitApproved, nil, true, "", ""},
		{"release when yielded", flow.UnitOnTrain, []coretest.UnitEdit{step(core.TrainHoldYielded)}, false, core.ActionReleaseOnTrain, core.TrainHoldReleaseAsked},
		{"release when none", flow.UnitOnTrain, nil, false, "", ""},
		{"release before the yield was read", flow.UnitOnTrain, []coretest.UnitEdit{step(core.TrainHoldAsked)}, false, "", ""},
		{"release while release asked", flow.UnitOnTrain, []coretest.UnitEdit{step(core.TrainHoldReleaseAsked)}, false, "", ""},
		{"release with unboarding wanted", flow.UnitOnTrain, []coretest.UnitEdit{step(core.TrainHoldYielded), trainRecord(func(r *core.TrainRecord) { r.Unboard = core.UnboardWanted })}, false, "", ""},
		{"release of a unit decided for rework", flow.UnitOnTrain, []coretest.UnitEdit{step(core.TrainHoldYielded), trainRecord(func(r *core.TrainRecord) { r.Rework = true })}, false, "", ""},
		{"release of a unit that waits", flow.UnitOnTrain, []coretest.UnitEdit{step(core.TrainHoldYielded), coretest.WaitsOn(coretest.OtherUnit)}, false, "", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := coretest.NewSnapshot(project, now,
				coretest.WithTask(task, flow.TaskAwaitingUnits),
				coretest.WithUnit(unit, c.state, append([]coretest.UnitEdit{coretest.OfTask(task)}, c.edits...)...))
			f := stop.TrainHoldEffects(s, unit, c.wanted, inputIdentity)
			if c.want == "" {
				if len(f.Actions)+len(f.Flow)+len(f.Ledger)+len(f.Bound) != 0 {
					t.Fatalf("TrainHoldEffects = %+v, want nothing", f)
				}
				return
			}
			if len(f.Actions) != 1 || len(f.Flow) != 1 || len(f.Ledger) != 0 {
				t.Fatalf("TrainHoldEffects = %+v, want one action and one flow write", f)
			}
			a := f.Actions[0]
			if a.Kind != c.want || a.Project != project || a.Object != unitRef {
				t.Errorf("action = %+v, want %s about the unit", a, c.want)
			}
			if err := a.Validate(); err != nil {
				t.Errorf("action = %+v is invalid: %v", a, err)
			}
			w, ok := f.Flow[0].(core.TrainRecordWrite)
			if !ok || w.Unit != unit {
				t.Fatalf("flow write = %+v, want a train record write of the unit", f.Flow[0])
			}
			if w.Record.Hold != c.after {
				t.Errorf("record Hold = %s, want %s", w.Record.Hold, c.after)
			}
			wantRec := *s.Units[unit].Flow.Train
			wantRec.Hold = c.after
			if !reflect.DeepEqual(w.Record, wantRec) {
				t.Errorf("record = %+v, want the train record whole with Hold %s", w.Record, c.after)
			}
		})
	}
	if f := stop.TrainHoldEffects(coretest.NewSnapshot(project, now), unit, true, inputIdentity); len(f.Actions) != 0 {
		t.Errorf("TrainHoldEffects of a unit the snapshot lacks = %+v", f)
	}
}

// TestTrainHoldKeys checks the keys of the holds and releases on train that
// each rule asks for: the helpers validate the plan, a replayed input asks
// with the same keys, another input with others, and each unit one input
// holds or releases gets a key of its own.
func TestTrainHoldKeys(t *testing.T) {
	other := ids.ItemID("0190a0b2-0000-7000-8000-000000000e05")
	onTrain := func(edits ...coretest.UnitEdit) *core.Snapshot {
		return coretest.NewSnapshot(project, now, unitIn(flow.UnitOnTrain, edits...)...)
	}
	taskOnTrain := func(edits ...coretest.UnitEdit) *core.Snapshot {
		of := append([]coretest.UnitEdit{coretest.OfTask(task)}, edits...)
		return coretest.NewSnapshot(project, now, coretest.WithTask(task, flow.TaskAwaitingUnits),
			coretest.WithUnit(unit, flow.UnitOnTrain, of...), coretest.WithUnit(other, flow.UnitOnTrain, of...))
	}
	control := func(c flow.Control) func(int) core.Input {
		return func(n int) core.Input {
			return coretest.Control(project, now, ids.IdempotencyKey("ctl-"+strconv.Itoa(n)), c)
		}
	}
	architect := func(n int) core.Input {
		return coretest.Run(project, now, ids.RunID("run-"+strconv.Itoa(n)), "s-arch", "",
			&kinds.ArchitectResult{Halt: []kinds.UnitRequest{{Unit: unit}}})
	}
	released := func(item ids.ItemID) func(int) core.Input {
		return func(n int) core.Input {
			return coretest.Ledger(project, now, port.LedgerChange{Number: int64(n), Item: item, Kind: port.LedgerChangeHoldReleased})
		}
	}
	cases := []struct {
		name  string
		kind  core.ActionKind
		input func(int) core.Input
		plan  func(*testing.T, core.Input) core.Plan
	}{
		{"halt by a control", core.ActionHoldOnTrain, control(flow.HaltUnit{Unit: unit}), func(t *testing.T, in core.Input) core.Plan {
			return unitPlan(t, onTrain(), in, "叫停单元")
		}},
		{"halt by the architect", core.ActionHoldOnTrain, architect, func(t *testing.T, in core.Input) core.Plan {
			return unitPlan(t, onTrain(), in, "叫停单元")
		}},
		{"halt of a halted unit", core.ActionHoldOnTrain, control(flow.HaltUnit{Unit: unit}), func(t *testing.T, in core.Input) core.Plan {
			return unitPlan(t, onTrain(hold(flow.HoldHalted)), in, "叫停单元")
		}},
		{"pause of a unit", core.ActionHoldOnTrain, control(flow.HoldItem{Item: unit}), func(t *testing.T, in core.Input) core.Plan {
			return unitPlan(t, onTrain(), in, "搁置条目")
		}},
		{"pause of a task", core.ActionHoldOnTrain, control(flow.HoldItem{Item: task}), func(t *testing.T, in core.Input) core.Plan {
			return taskPlan(t, taskOnTrain(), in, "搁置条目")
		}},
		{"release of a unit", core.ActionReleaseOnTrain, released(unit), func(t *testing.T, in core.Input) core.Plan {
			return unitPlan(t, onTrain(yielded), in, "一条搁置解除")
		}},
		{"release of a task", core.ActionReleaseOnTrain, released(task), func(t *testing.T, in core.Input) core.Plan {
			return otherPlan(t, taskOnTrain(yielded), in, "一条搁置解除", taskRef)
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			keys := func(n int) []ids.IdempotencyKey {
				p := c.plan(t, c.input(n))
				var ks []ids.IdempotencyKey
				for _, a := range p.Actions {
					if a.Kind == c.kind {
						ks = append(ks, a.Key)
					}
				}
				if len(ks) == 0 {
					t.Fatalf("actions = %v, want %s", kindsOf(p.Actions), c.kind)
				}
				return ks
			}
			first, again, second := keys(1), keys(1), keys(2)
			if slices.Contains(first, "") || !slices.Equal(first, again) {
				t.Errorf("keys of one input replayed = %q, then %q, want the same keys", first, again)
			}
			if slices.ContainsFunc(second, func(k ids.IdempotencyKey) bool { return slices.Contains(first, k) }) {
				t.Errorf("keys of two inputs = %q and %q, want none shared", first, second)
			}
			if len(slices.Compact(slices.Sorted(slices.Values(first)))) != len(first) {
				t.Errorf("keys of one input = %q, want one for each unit", first)
			}
		})
	}
}

// TestTrainHoldKeysOfKinds checks that two inputs of different kinds with the
// same identity ask train with different keys, and that an identity that would
// make the key pass the identifier limit still gives a valid key that is the
// same for the same identity and another for another identity.
func TestTrainHoldKeysOfKinds(t *testing.T) {
	onTrain := coretest.NewSnapshot(project, now, unitIn(flow.UnitOnTrain)...)
	key := func(t *testing.T, in core.Input) ids.IdempotencyKey {
		t.Helper()
		p := unitPlan(t, onTrain, in, "叫停单元")
		i := slices.IndexFunc(p.Actions, func(a core.Action) bool { return a.Kind == core.ActionHoldOnTrain })
		if i < 0 {
			t.Fatalf("actions = %v, want %s", kindsOf(p.Actions), core.ActionHoldOnTrain)
		}
		return p.Actions[i].Key
	}
	halt := func(id string) core.Input {
		return coretest.Control(project, now, ids.IdempotencyKey(id), flow.HaltUnit{Unit: unit})
	}
	architect := func(id string) core.Input {
		return coretest.Run(project, now, ids.RunID(id), "s-arch", "",
			&kinds.ArchitectResult{Halt: []kinds.UnitRequest{{Unit: unit}}})
	}
	t.Run("kinds", func(t *testing.T) {
		if a, b := key(t, halt("same")), key(t, architect("same")); a == b {
			t.Errorf("keys of a control and a run with one identity are both %q", a)
		}
	})
	t.Run("long identity", func(t *testing.T) {
		long := func(c string) string { return strings.Repeat(c, 255) }
		first, again, other := key(t, halt(long("a"))), key(t, halt(long("a"))), key(t, halt(long("b")))
		if first != again || first == other {
			t.Errorf("keys of 255-byte identities = %q, %q and %q, want the first two equal and the third another", first, again, other)
		}
	})
}
