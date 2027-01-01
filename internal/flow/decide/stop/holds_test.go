package stop_test

import (
	"reflect"
	"testing"

	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/stop"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// TestHolds checks that Holds lists an item's unreleased holds in the
// ledger's order with the unit's marks, that Has and Except read the set, and
// that an item the snapshot lacks has none.
func TestHolds(t *testing.T) {
	released := func(u *core.UnitView) {
		u.Ledger.Holds = append(u.Ledger.Holds, port.Hold{ID: "gone", Item: unit, Reason: string(flow.HoldHalted), ReleasedAt: &now})
	}
	rereview := core.HoldMark{ReReview: true}
	s := coretest.NewSnapshot(project, now,
		coretest.WithTask(task, flow.TaskAwaitingUnits, coretest.TaskHoldOf(flow.HoldUserPause)),
		coretest.WithUnit(unit, flow.UnitImplementing, coretest.OfTask(task),
			coretest.HoldOf(flow.HoldAwaitingArchitect, rereview), released,
			coretest.HoldOf(flow.HoldAwaitingReReview, core.HoldMark{})),
	)

	got := stop.Holds(s, unit)
	want := stop.HoldSet{
		{ID: "hold-awaiting-architect-0", Reason: flow.HoldAwaitingArchitect, Mark: rereview},
		{ID: "hold-awaiting-re-review-2", Reason: flow.HoldAwaitingReReview},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Holds(unit) = %+v, want %+v", got, want)
	}
	if !got.Has(flow.HoldAwaitingReReview) || got.Has(flow.HoldHalted) {
		t.Errorf("Has: awaiting-re-review %v, halted %v; want true, false",
			got.Has(flow.HoldAwaitingReReview), got.Has(flow.HoldHalted))
	}
	if rest := got.Except(flow.HoldAwaitingReReview); !reflect.DeepEqual(rest, want[:1]) {
		t.Errorf("Except(awaiting-re-review) = %+v, want %+v", rest, want[:1])
	}
	if !reflect.DeepEqual(stop.Holds(s, unit), want) {
		t.Error("Except changed the set it was called on")
	}
	if eff := got[0].Effect(); eff.HoldsReworkUnboard || !eff.HoldsTrain {
		t.Errorf("Effect of a re-review-marked awaiting-architect hold = %+v", eff)
	}

	if got := stop.Holds(s, task); !reflect.DeepEqual(got, stop.HoldSet{{ID: "hold-user-pause-0", Reason: flow.HoldUserPause}}) {
		t.Errorf("Holds(task) = %+v", got)
	}
	if got := stop.Holds(s, coretest.OtherUnit); len(got) != 0 {
		t.Errorf("Holds of an item the snapshot lacks = %+v, want none", got)
	}
}
