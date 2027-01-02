package stop

import (
	"errors"
	"maps"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// HoldSpec is one hold PlaceHolds places: its reason, the engine's mark of
// it, the ledger's detail text and what it waits for.
type HoldSpec struct {
	Reason   flow.HoldReason
	Mark     core.HoldMark
	Detail   string
	Awaiting port.HoldAwaiting
}

// PlaceHold returns the writes that place a hold of reason on item, a unit or
// a task. For a unit they are the ledger write, the mark as a write bound to
// the hold's result when mark is not empty, a stop-run action for each run
// that must stop, and the write asking train to hold the unit; a task's hold
// is the ledger write alone, its runs stop and its units are held by the rule
// that holds the task. It is empty for an item the snapshot lacks. Input is
// InputKey of the input that places the hold, for TrainHoldEffects.
func PlaceHold(s *core.Snapshot, item ids.ItemID, reason flow.HoldReason, mark core.HoldMark, input Key, by port.By, detail string) core.Fragment {
	return PlaceHolds(s, item, input, by, HoldSpec{Reason: reason, Mark: mark, Detail: detail})
}

// PlaceHolds returns PlaceHold's writes for several holds placed on item at
// once. Each mark is written whole with the marks of the holds placed before
// it in the call, so a second hold does not drop the first's.
func PlaceHolds(s *core.Snapshot, item ids.ItemID, input Key, by port.By, specs ...HoldSpec) core.Fragment {
	u, t := s.Units[item], s.Tasks[item]
	if u == nil && t == nil {
		return core.Fragment{}
	}
	var f core.Fragment
	var effect core.HoldEffect
	for i, sp := range specs {
		f.Ledger = append(f.Ledger, port.PlaceHold{
			Item: item, Reason: string(sp.Reason), Detail: sp.Detail, Awaiting: sp.Awaiting, By: by,
		})
		e := core.HoldEffectOf(sp.Reason, sp.Mark)
		effect.StopsRun = effect.StopsRun || e.StopsRun
		effect.HoldsTrain = effect.HoldsTrain || e.HoldsTrain
		if u != nil && !markEmpty(sp.Mark) {
			f.Bound = append(f.Bound, core.BoundWrite{After: i, Flow: markWrite(item, u.Flow.Engine, specs[:i+1])})
		}
	}
	if u == nil {
		return f
	}
	object := core.ObjectRef{Kind: core.ObjectUnit, ID: string(item)}
	if effect.StopsRun {
		f.Actions = append(f.Actions, StopRuns(s, object)...)
	}
	if effect.HoldsTrain {
		g := TrainHoldEffects(s, item, true, input)
		f.Flow = append(f.Flow, g.Flow...)
		f.Actions = append(f.Actions, g.Actions...)
	}
	return f
}

// markWrite returns the bound write that records the marks of specs, the
// holds a call placed, in rec, the unit's engine record.
func markWrite(unit ids.ItemID, rec core.EngineRecord, specs []HoldSpec) func([]port.WriteResult) (core.FlowWrite, error) {
	return func(r []port.WriteResult) (core.FlowWrite, error) {
		if len(r) < len(specs) {
			return nil, errNoResult
		}
		out := rec
		out.Holds = maps.Clone(rec.Holds)
		if out.Holds == nil {
			out.Holds = map[port.HoldID]core.HoldMark{}
		}
		for i, sp := range specs {
			if !markEmpty(sp.Mark) {
				out.Holds[r[i].Hold] = sp.Mark
			}
		}
		return core.EngineRecordWrite{Unit: unit, Record: out}, nil
	}
}

// markEmpty reports whether every field of m is zero, a Credentials slice that
// is empty but not nil counting as zero.
func markEmpty(m core.HoldMark) bool {
	return m.Report == 0 && !m.ReReview && m.Loop == "" && len(m.Credentials) == 0
}

var errNoResult = errors.New("stop: bound write handed too few results")
