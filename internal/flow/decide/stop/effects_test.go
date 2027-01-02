package stop_test

import (
	"reflect"
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/stop"
	"github.com/wangzw/deepflow/internal/flow/port"
)

var by = port.By{Registrant: port.Registrant{Kind: port.RegistrantKindEngine}, Reason: "test"}

// inputIdentity is the key of the input that the tests of the helpers place
// holds and halts for.
var inputIdentity = stop.InputKey(core.Input{Identity: "input-1"})

// holdResults returns the results of n ledger writes that each placed a hold.
func holdResults(n int) []port.WriteResult {
	r := make([]port.WriteResult, n)
	for i := range r {
		r[i] = port.WriteResult{Applied: true, Hold: port.HoldID("new-" + string(rune('a'+i)))}
	}
	return r
}

// boundFlow applies the bound flow writes of f to results, in order, as the
// line does, and returns what they wrote.
func boundFlow(t *testing.T, f core.Fragment, results []port.WriteResult) []core.FlowWrite {
	t.Helper()
	var out []core.FlowWrite
	for _, b := range f.Bound {
		if b.Flow == nil {
			t.Fatalf("bound write %+v is not a flow write", b)
		}
		w, err := b.Flow(results[:b.After+1])
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, w)
	}
	return out
}

func implementingWithRun(edits ...coretest.UnitEdit) *core.Snapshot {
	return coretest.NewSnapshot(project, now, opts(
		unitIn(flow.UnitImplementing, edits...),
		running("s-eng", port.SessionKindEngineer, unitRef),
	)...)
}

// TestPlaceHold checks what placing a hold writes: the ledger write, the mark
// as a write bound to the hold's result, the stop-run actions and the train
// hold the reason asks for.
func TestPlaceHold(t *testing.T) {
	t.Run("user pause on an implementing unit", func(t *testing.T) {
		f := stop.PlaceHold(implementingWithRun(), unit, flow.HoldUserPause, core.HoldMark{}, inputIdentity, by, "why")
		want := []port.LedgerWrite{port.PlaceHold{Item: unit, Reason: string(flow.HoldUserPause), Detail: "why", By: by}}
		if !reflect.DeepEqual(f.Ledger, want) {
			t.Errorf("Ledger = %+v, want %+v", f.Ledger, want)
		}
		if len(f.Bound) != 0 {
			t.Errorf("a hold without marks has bound writes %+v", f.Bound)
		}
		if !reflect.DeepEqual(f.Actions, []core.Action{core.StopRunAction(project, "s-eng", "run-s-eng")}) {
			t.Errorf("Actions = %+v, want the stop of the engineer's run", f.Actions)
		}
		if len(f.Flow) != 0 {
			t.Errorf("Flow = %+v, want none", f.Flow)
		}
	})
	t.Run("a reason that does not stop the run", func(t *testing.T) {
		f := stop.PlaceHold(implementingWithRun(), unit, flow.HoldAwaitingReReview, core.HoldMark{}, inputIdentity, by, "")
		if len(f.Ledger) != 1 || len(f.Actions) != 0 {
			t.Errorf("fragment = %+v, want the ledger write alone", f)
		}
	})
	t.Run("mark bound to the result", func(t *testing.T) {
		mark := core.HoldMark{ReReview: true}
		s := implementingWithRun(coretest.HoldOf(flow.HoldAwaitingArchitect, core.HoldMark{Report: 3}))
		f := stop.PlaceHold(s, unit, flow.HoldAwaitingReReview, mark, inputIdentity, by, "")
		ws := boundFlow(t, f, holdResults(1))
		if len(ws) != 1 {
			t.Fatalf("bound writes = %d, want 1", len(ws))
		}
		w, ok := ws[0].(core.EngineRecordWrite)
		if !ok || w.Unit != unit {
			t.Fatalf("bound write = %+v, want an engine record write of the unit", ws[0])
		}
		want := map[port.HoldID]core.HoldMark{"hold-awaiting-architect-0": {Report: 3}, "new-a": mark}
		if !reflect.DeepEqual(w.Record.Holds, want) {
			t.Errorf("Holds = %+v, want %+v", w.Record.Holds, want)
		}
		if _, ok := s.Units[unit].Flow.Engine.Holds["new-a"]; ok {
			t.Error("the snapshot's record was changed")
		}
	})
	t.Run("on train the unit is held on train", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now, unitIn(flow.UnitOnTrain)...)
		f := stop.PlaceHold(s, unit, flow.HoldUserPause, core.HoldMark{}, inputIdentity, by, "")
		if len(f.Actions) != 1 || f.Actions[0].Kind != core.ActionHoldOnTrain {
			t.Fatalf("Actions = %+v, want hold-on-train", f.Actions)
		}
		if w, ok := f.Flow[0].(core.TrainRecordWrite); !ok || w.Record.Hold != core.TrainHoldAsked {
			t.Errorf("Flow = %+v, want a train record with the hold asked", f.Flow)
		}
	})
	t.Run("a hold for a train report does not hold train", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now, unitIn(flow.UnitHandlingTrainReport)...)
		f := stop.PlaceHold(s, unit, flow.HoldAwaitingArchitect, core.HoldMark{Report: 1}, inputIdentity, by, "")
		if len(f.Actions) != 0 || len(f.Flow) != 0 || len(f.Bound) != 1 {
			t.Errorf("fragment = %+v, want the ledger write and the mark only", f)
		}
	})
	t.Run("a task's hold is the ledger write alone", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now, opts(unitIn(flow.UnitImplementing),
			running("s-arch", port.SessionKindArchitect, taskRef))...)
		f := stop.PlaceHold(s, task, flow.HoldUserPause, core.HoldMark{}, inputIdentity, by, "")
		if len(f.Ledger) != 1 || len(f.Actions)+len(f.Bound)+len(f.Flow) != 0 {
			t.Errorf("fragment = %+v, want the ledger write alone", f)
		}
	})
	t.Run("an item the snapshot lacks", func(t *testing.T) {
		f := stop.PlaceHold(coretest.NewSnapshot(project, now), unit, flow.HoldUserPause, core.HoldMark{}, inputIdentity, by, "")
		if len(f.Ledger) != 0 {
			t.Errorf("fragment = %+v, want empty", f)
		}
	})
}

// TestPlaceHolds checks that two holds placed on one unit in one fragment
// keep both marks: the second record write carries the first hold's mark.
func TestPlaceHolds(t *testing.T) {
	m1, m2 := core.HoldMark{ReReview: true}, core.HoldMark{Report: 2}
	s := implementingWithRun()
	f := stop.PlaceHolds(s, unit, inputIdentity, by,
		stop.HoldSpec{Reason: flow.HoldAwaitingReReview, Mark: m1},
		stop.HoldSpec{Reason: flow.HoldAwaitingArchitect, Mark: m2},
		stop.HoldSpec{Reason: flow.HoldUserPause})
	if len(f.Ledger) != 3 || len(f.Bound) != 2 {
		t.Fatalf("fragment has %d ledger writes and %d bound writes, want 3 and 2", len(f.Ledger), len(f.Bound))
	}
	ws := boundFlow(t, f, holdResults(3))
	last := ws[1].(core.EngineRecordWrite)
	want := map[port.HoldID]core.HoldMark{"new-a": m1, "new-b": m2}
	if !reflect.DeepEqual(last.Record.Holds, want) {
		t.Errorf("Holds of the last write = %+v, want %+v", last.Record.Holds, want)
	}
	if len(f.Actions) != 1 {
		t.Errorf("Actions = %+v, want one stop of the run, asked once for the three holds", f.Actions)
	}
}

// TestPlaceHoldsCredentialsMark checks that a mark whose credentials are an
// empty slice that is not nil, as the records load a stored mark, counts as
// no mark, and that a mark naming one credential is recorded.
func TestPlaceHoldsCredentialsMark(t *testing.T) {
	empty := core.HoldMark{Credentials: []string{}}
	named := core.HoldMark{Credentials: []string{"gh-token"}}
	t.Run("empty credentials", func(t *testing.T) {
		f := stop.PlaceHold(implementingWithRun(), unit, flow.HoldAwaitingPending, empty, inputIdentity, by, "")
		if len(f.Bound) != 0 {
			t.Errorf("a hold whose mark has empty credentials has bound writes %+v", f.Bound)
		}
	})
	t.Run("one credential", func(t *testing.T) {
		f := stop.PlaceHold(implementingWithRun(), unit, flow.HoldAwaitingPending, named, inputIdentity, by, "")
		ws := boundFlow(t, f, holdResults(1))
		if len(ws) != 1 {
			t.Fatalf("bound writes = %d, want the mark", len(ws))
		}
		holds := ws[0].(core.EngineRecordWrite).Record.Holds
		if len(holds) != 1 || !slices.Equal(holds["new-a"].Credentials, named.Credentials) {
			t.Errorf("Holds = %+v, want the credential mark on new-a only", holds)
		}
	})
	t.Run("empty credentials before a mark", func(t *testing.T) {
		f := stop.PlaceHolds(implementingWithRun(), unit, inputIdentity, by,
			stop.HoldSpec{Reason: flow.HoldAwaitingArchitect, Mark: empty},
			stop.HoldSpec{Reason: flow.HoldAwaitingPending, Mark: named})
		if len(f.Bound) != 1 || f.Bound[0].After != 1 {
			t.Fatalf("bound writes = %+v, want one after the second hold", f.Bound)
		}
		holds := boundFlow(t, f, holdResults(2))[0].(core.EngineRecordWrite).Record.Holds
		if _, ok := holds["new-a"]; ok {
			t.Errorf("Holds = %+v, the first hold's empty mark was recorded", holds)
		}
		if !slices.Equal(holds["new-b"].Credentials, named.Credentials) {
			t.Errorf("Holds = %+v, want the credential mark on new-b", holds)
		}
	})
}

// TestEffectsAppend checks that a fragment of PlaceHold appended to a plan
// that has ledger writes rebases each bound write onto them, and that the
// bound write then reads its own hold's result.
func TestEffectsAppend(t *testing.T) {
	mark := core.HoldMark{ReReview: true}
	s := implementingWithRun()
	f := stop.PlaceHold(s, unit, flow.HoldAwaitingReReview, mark, inputIdentity, by, "")
	p := core.Plan{Ledger: []port.LedgerWrite{port.RecordEvent{}, port.RecordEvent{}}}
	f.AppendTo(&p)
	if len(p.Ledger) != 3 || len(p.Bound) != 1 || p.Bound[0].After != 2 {
		t.Fatalf("plan = %d ledger writes, bound %+v, want 3 and After 2", len(p.Ledger), p.Bound)
	}
	results := []port.WriteResult{{}, {}, {Applied: true, Hold: "h-3"}}
	w, err := p.Bound[0].Flow(results)
	if err != nil {
		t.Fatal(err)
	}
	if got := w.(core.EngineRecordWrite).Record.Holds["h-3"]; !reflect.DeepEqual(got, mark) {
		t.Errorf("mark of hold h-3 = %+v, want %+v", got, mark)
	}

	var n core.Next
	f.AppendToNext(&n)
	if len(n.Ledger) != 1 || len(n.Bound) != 1 || n.Bound[0].After != 0 {
		t.Errorf("next = %+v, want one ledger write and one bound write after 0", n)
	}
}
