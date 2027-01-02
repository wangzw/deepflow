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

// TestHalt checks that halting places the halted hold waiting for the plan
// after the given version, stops the runs and holds the unit on train, and
// that halting again re-targets the open hold instead of placing another.
func TestHalt(t *testing.T) {
	t.Run("place", func(t *testing.T) {
		s := implementingWithRun()
		f := stop.Halt(s, unit, 2, inputIdentity, by)
		want := []port.LedgerWrite{port.PlaceHold{
			Item: unit, Reason: string(flow.HoldHalted),
			Awaiting: port.HoldAwaiting{Change: core.HaltAwaiting{AfterPlan: 2}.Change()}, By: by,
		}}
		if !reflect.DeepEqual(f.Ledger, want) {
			t.Errorf("Ledger = %+v, want %+v", f.Ledger, want)
		}
		if len(f.Actions) != 1 || f.Actions[0].Kind != core.ActionStopRun {
			t.Errorf("Actions = %+v, want the stop of the engineer's run", f.Actions)
		}
	})
	t.Run("on train", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now, unitIn(flow.UnitOnTrain)...)
		f := stop.Halt(s, unit, 1, inputIdentity, by)
		if len(f.Actions) != 1 || f.Actions[0].Kind != core.ActionHoldOnTrain || len(f.Flow) != 1 {
			t.Errorf("fragment = %+v, want hold-on-train with the train record", f)
		}
	})
	t.Run("handling a train report records no answer", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now, opts(unitIn(flow.UnitHandlingTrainReport),
			running("s-eng", port.SessionKindEngineer, unitRef))...)
		f := stop.Halt(s, unit, 1, inputIdentity, by)
		kinds := []core.ActionKind{}
		for _, a := range f.Actions {
			kinds = append(kinds, a.Kind)
		}
		if !reflect.DeepEqual(kinds, []core.ActionKind{core.ActionStopRun, core.ActionHoldOnTrain}) {
			t.Errorf("actions = %v, want stop-run and hold-on-train", kinds)
		}
	})
	t.Run("again re-targets", func(t *testing.T) {
		s := implementingWithRun(hold(flow.HoldHalted))
		f := stop.Halt(s, unit, 5, inputIdentity, by)
		want := []port.LedgerWrite{port.UpdateHold{
			Hold:     "hold-halted-0",
			Awaiting: port.HoldAwaiting{Change: core.HaltAwaiting{AfterPlan: 5}.Change()}, By: by,
		}}
		if !reflect.DeepEqual(f.Ledger, want) {
			t.Errorf("Ledger = %+v, want %+v", f.Ledger, want)
		}
	})
	t.Run("a released halt is not re-targeted", func(t *testing.T) {
		s := implementingWithRun(func(u *core.UnitView) {
			u.Ledger.Holds = append(u.Ledger.Holds, port.Hold{ID: "old", Item: unit, Reason: string(flow.HoldHalted), ReleasedAt: &now})
		})
		f := stop.Halt(s, unit, 1, inputIdentity, by)
		if len(f.Ledger) != 1 {
			t.Fatalf("Ledger = %+v", f.Ledger)
		}
		if _, ok := f.Ledger[0].(port.PlaceHold); !ok {
			t.Errorf("Ledger = %+v, want a new hold", f.Ledger)
		}
	})
	t.Run("ended and unknown units", func(t *testing.T) {
		ended := coretest.NewSnapshot(project, now, unitIn(flow.UnitEnded)...)
		if f := stop.Halt(ended, unit, 1, inputIdentity, by); len(f.Ledger)+len(f.Actions) != 0 {
			t.Errorf("Halt of an ended unit = %+v, want nothing", f)
		}
		if f := stop.Halt(coretest.NewSnapshot(project, now), unit, 1, inputIdentity, by); len(f.Ledger)+len(f.Actions) != 0 {
			t.Errorf("Halt of an unknown unit = %+v, want nothing", f)
		}
	})
}

// TestHaltAwaiting checks that the text a halt writes into the hold is the
// one core reads back, for the version it was given.
func TestHaltAwaiting(t *testing.T) {
	for _, after := range []int{0, 1, 17} {
		f := stop.Halt(implementingWithRun(), unit, after, inputIdentity, by)
		h := f.Ledger[0].(port.PlaceHold)
		got, ok := core.ParseHaltAwaiting(h.Awaiting.Change)
		if !ok || got != (core.HaltAwaiting{AfterPlan: after}) {
			t.Errorf("after %d: parsed %+v, %v from %q", after, got, ok, h.Awaiting.Change)
		}
	}
}
