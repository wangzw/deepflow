package stop_test

import (
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/stop"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// TestWaitsOnOthers checks each part of the row 在等别的条目 for a unit handed
// to train, and that a unit without a train record waits for nothing here.
func TestWaitsOnOthers(t *testing.T) {
	planAt := now.Add(-time.Hour)
	dep := func(blocks port.Blocks, value port.ConstraintValue, registered time.Time) port.DependencyValue {
		return port.DependencyValue{
			Dependency: port.Dependency{
				Kind: port.ConstraintKindDependency, Waiting: unit, Counterpart: coretest.OtherUnit,
				Until: port.UntilBoarded, Blocks: blocks,
			},
			Value: value, RegisteredAt: registered,
		}
	}
	wait := func(value port.ConstraintValue) port.DependencyValue {
		return port.DependencyValue{
			Dependency: port.Dependency{Kind: port.ConstraintKindWait, Waiting: unit, Counterpart: coretest.OtherUnit},
			Value:      value,
		}
	}
	deps := func(ds ...port.DependencyValue) coretest.UnitEdit {
		return func(u *core.UnitView) { u.Ledger.Dependencies = ds }
	}
	waits := func(ws ...port.DependencyValue) coretest.UnitEdit {
		return func(u *core.UnitView) { u.Ledger.Waits = ws }
	}
	handed := func(d port.DependencyValue) coretest.UnitEdit {
		return func(u *core.UnitView) { u.Flow.Train.Dependencies = []port.Dependency{d.Dependency} }
	}
	planned := func(u *core.UnitView) { u.Ledger.Versions[0].RegisteredAt = planAt }
	notMetBoard := dep(port.BlocksBoard, port.ConstraintValueNotMet, planAt)

	for _, tc := range []struct {
		name  string
		state flow.UnitState
		edits []coretest.UnitEdit
		want  bool
	}{
		{"nothing to wait for", flow.UnitOnTrain, nil, false},
		{"board dependency not met, not handed", flow.UnitOnTrain, []coretest.UnitEdit{deps(notMetBoard)}, true},
		{
			"board dependency never met, not handed", flow.UnitOnTrain,
			[]coretest.UnitEdit{deps(dep(port.BlocksBoard, port.ConstraintValueNeverMet, planAt))},
			true,
		},
		{"board dependency not met, handed", flow.UnitOnTrain, []coretest.UnitEdit{deps(notMetBoard), handed(notMetBoard)}, false},
		{
			"board dependency met", flow.UnitOnTrain,
			[]coretest.UnitEdit{deps(dep(port.BlocksBoard, port.ConstraintValueMet, planAt))},
			false,
		},
		{
			"start dependency not met", flow.UnitOnTrain,
			[]coretest.UnitEdit{deps(dep(port.BlocksStart, port.ConstraintValueNotMet, planAt))},
			false,
		},
		{"wait not passed", flow.UnitHandlingTrainReport, []coretest.UnitEdit{waits(wait(port.ConstraintValueNotMet))}, true},
		{"wait passed", flow.UnitOnTrain, []coretest.UnitEdit{waits(wait(port.ConstraintValueMet))}, false},
		{
			"plan dependency after the latest version", flow.UnitOnTrain,
			[]coretest.UnitEdit{planned, deps(dep(port.BlocksPlan, port.ConstraintValueNotMet, now))},
			true,
		},
		{
			"plan dependency with the latest version", flow.UnitOnTrain,
			[]coretest.UnitEdit{planned, deps(dep(port.BlocksPlan, port.ConstraintValueNotMet, planAt))},
			false,
		},
		{
			"plan dependency met", flow.UnitOnTrain,
			[]coretest.UnitEdit{planned, deps(dep(port.BlocksPlan, port.ConstraintValueMet, now))},
			false,
		},
		{"no train record", flow.UnitApproved, []coretest.UnitEdit{deps(notMetBoard), waits(wait(port.ConstraintValueNotMet))}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := coretest.NewSnapshot(project, now, coretest.WithUnit(unit, tc.state, tc.edits...))
			if got := stop.WaitsOnOthers(s, unit); got != tc.want {
				t.Errorf("WaitsOnOthers = %v, want %v", got, tc.want)
			}
		})
	}
	if stop.WaitsOnOthers(coretest.NewSnapshot(project, now), unit) {
		t.Error("WaitsOnOthers of a unit the snapshot lacks = true")
	}
}
