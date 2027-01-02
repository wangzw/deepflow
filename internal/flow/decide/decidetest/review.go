package decidetest

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// NoReviewUnhanded is the half of property 16 of design-flow "算法保持的性质和
// 验证" about reviews: a move that begins a run of a unit's review session,
// a review or a re-review, fails when the unit's engineer has not received
// the unit's current plan version.
func NoReviewUnhanded() modelcheck.Property {
	return modelcheck.Property{Name: "property 16", Step: func(from *modelcheck.World, mv modelcheck.Move) error {
		for _, s := range sessionsOf(mv.To) {
			run := mv.To.Runs[s]
			if s.Role != modelcheck.RoleReview || from.Runs[s] == run {
				continue
			}
			u := from.Snapshot.Units[ids.ItemID(s.Object.ID)]
			if u != nil && u.Flow.Engine.HandedPlanVersion != u.Ledger.Current {
				return fmt.Errorf("%s began the review run %s of unit %s while its engineer had plan version %d of the current %d",
					mv.Label, run, s.Object.ID, u.Flow.Engine.HandedPlanVersion, u.Ledger.Current)
			}
		}
		return nil
	}}
}

// OneLook is property 24: a unit has at most one valid look-at time, and a
// void one never resumes its engineer. A look, the revisit the unit's engine
// record holds, is valid while the unit is implementing, the look is still
// to be taken and no run of the unit's engineer began after the run that
// wrote it, a run that never confirmed its start aside (design-flow "到点恢复").
// A world fails when the timer table holds more than one revisit entry of a
// unit, or the unit's valid look is neither in the timer table nor a timer
// input waiting to be processed, at its time. A move fails when processing a
// revisit timer hands the engineer a scheduled look that was not the unit's
// valid look at the timer's time.
func OneLook() modelcheck.Property {
	return modelcheck.Property{Name: "property 24", State: lookScheduled, Step: voidLookTaken}
}

func lookScheduled(w *modelcheck.World) error {
	for _, id := range slices.Sorted(maps.Keys(w.Snapshot.Units)) {
		o := core.ObjectRef{Kind: core.ObjectUnit, ID: string(id)}
		var keys []string
		for _, key := range slices.Sorted(maps.Keys(w.Timers)) {
			if e := w.Timers[key]; e.Kind == core.InputTimerRevisit && e.Object == o {
				keys = append(keys, key)
			}
		}
		if len(keys) > 1 {
			return fmt.Errorf("unit %s has the revisit timers %v", id, keys)
		}
		rv, valid := validLook(w, id)
		if !valid {
			continue
		}
		if e, ok := w.Timers[rv.Key]; ok && e.At.Equal(rv.At) {
			continue
		}
		if slices.ContainsFunc(w.Pending, func(in core.Input) bool {
			t, ok := in.Payload.(core.TimerInput)
			return ok && in.Kind == core.InputTimerRevisit && t.Key == rv.Key && t.Due.Equal(rv.At)
		}) {
			continue
		}
		return fmt.Errorf("unit %s has the valid look %s at %s, which no timer holds", id, rv.Key, rv.At.Format(time.RFC3339Nano))
	}
	return nil
}

func voidLookTaken(from *modelcheck.World, mv modelcheck.Move) error {
	if mv.Step == nil || mv.Step.Input.Kind != core.InputTimerRevisit {
		return nil
	}
	t, ok := mv.Step.Input.Payload.(core.TimerInput)
	if !ok || t.Object.Kind != core.ObjectUnit {
		return nil
	}
	unit := ids.ItemID(t.Object.ID)
	if !slices.ContainsFunc(mv.Step.Registered.Flow, func(fw core.FlowWrite) bool {
		x, ok := fw.(core.EngineerItemWrite)
		return ok && x.Unit == unit && !x.Removed && x.Item.Kind == flow.EngineerItemScheduledLook
	}) {
		return nil
	}
	if rv, valid := validLook(from, unit); valid && rv.Key == t.Key && rv.At.Equal(t.Due) {
		return nil
	}
	return fmt.Errorf("%s handed unit %s's engineer the look %s at %s, which was void", mv.Label, unit, t.Key, t.Due.Format(time.RFC3339Nano))
}

// validLook returns the unit's look and whether it is valid in w.
func validLook(w *modelcheck.World, unit ids.ItemID) (core.Revisit, bool) {
	u := w.Snapshot.Units[unit]
	if u == nil || u.Flow.Engine.Revisit == nil || u.Flow.Engine.Revisit.Key == "" {
		return core.Revisit{}, false
	}
	if state, err := w.Snapshot.UnitState(unit); err != nil || state != flow.UnitImplementing {
		return core.Revisit{}, false
	}
	rv := *u.Flow.Engine.Revisit
	return rv, !resumedSince(w, unit, rv.Run)
}

// resumedSince reports whether a run of the unit's engineer that confirmed
// its start, or has not ended, began after the run wrote: a later run of its
// session, or a run of another engineer session of the unit started later.
// A writing run agent no longer keeps was followed by a later one.
func resumedSince(w *modelcheck.World, unit ids.ItemID, wrote ids.RunID) bool {
	o := core.ObjectRef{Kind: core.ObjectUnit, ID: string(unit)}
	written, known := w.Agent.Runs[wrote]
	for _, id := range slices.Sorted(maps.Keys(w.Agent.Sessions)) {
		rec := w.Agent.Sessions[id]
		if rec.Of.Role != modelcheck.RoleEngineer || rec.Of.Object != o {
			continue
		}
		after := !known
		for _, run := range rec.Runs {
			r := w.Agent.Runs[run]
			switch {
			case run == wrote:
				after = true
			case !confirmed(r):
			case after, known && id != written.Session && r.StartedAt.After(written.StartedAt):
				return true
			}
		}
	}
	return false
}

func confirmed(r modelcheck.AgentRun) bool {
	o := r.Outcome
	return o == nil || o.Kind != port.OutcomeNotStarted && (o.Kind != port.OutcomeLost || !o.NeverConfirmedStarted)
}

// sessionsOf returns the sessions with a run in progress in w, in a fixed
// order.
func sessionsOf(w *modelcheck.World) []modelcheck.Session {
	return slices.SortedFunc(maps.Keys(w.Runs), func(a, b modelcheck.Session) int {
		return cmp.Or(cmp.Compare(a.Role, b.Role), cmp.Compare(a.Object.Kind, b.Object.Kind), cmp.Compare(a.Object.ID, b.Object.ID))
	})
}
