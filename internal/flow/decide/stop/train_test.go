package stop_test

import (
	"reflect"
	"testing"

	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/stop"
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
			f := stop.TrainHoldEffects(s, unit, c.wanted)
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
			if a.Kind != c.want || a.Project != project || a.Object != unitRef || a.Key != s.NextAdvanceKey(c.want, unitRef) {
				t.Errorf("action = %+v, want %s about the unit with key %q", a, c.want, s.NextAdvanceKey(c.want, unitRef))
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
	if f := stop.TrainHoldEffects(coretest.NewSnapshot(project, now), unit, true); len(f.Actions) != 0 {
		t.Errorf("TrainHoldEffects of a unit the snapshot lacks = %+v", f)
	}
}
