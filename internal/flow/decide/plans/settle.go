package plans

import (
	"maps"
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// settled reports whether unit's plan change is settled on s; a unit s does
// not hold is not.
func settled(s *core.Snapshot, unit ids.ItemID) bool {
	u := s.Units[unit]
	if u == nil {
		return false
	}
	if u.Ledger.Status.Ended() {
		return true
	}
	l, ok := latest(u.Ledger.Versions)
	return ok && (l.State == port.PlanVersionStateCurrent || l.State == port.PlanVersionStateInvalidated)
}

// settle adds to w the releases of settled plan changes. With unit empty it
// checks every text on s; otherwise only the texts listing unit, which counts
// as settled, so the catch-all on the same snapshot does not release them
// again. A unit's released answers make one answers item unless one waits.
func settle(s *core.Snapshot, unit ids.ItemID, w *writes) {
	due := func(text string) bool {
		units, ok := core.ParsePlanChanges(text)
		if !ok || (unit != "" && !slices.Contains(units, unit)) {
			return false
		}
		for _, u := range units {
			if u != unit && !settled(s, u) {
				return false
			}
		}
		return true
	}
	var holds []port.Hold
	for _, id := range slices.Sorted(maps.Keys(s.Units)) {
		if u := s.Units[id]; u.Ledger.Project == s.Project {
			holds = append(holds, u.Ledger.Holds...)
		}
	}
	for _, id := range slices.Sorted(maps.Keys(s.Tasks)) {
		if t := s.Tasks[id]; t.Ledger.Project == s.Project {
			holds = append(holds, t.Ledger.Holds...)
		}
	}
	for _, h := range holds {
		if h.ReleasedAt == nil && due(h.Awaiting.Change) {
			w.release(h.ID, reasonSettled)
		}
	}
	handed := make(map[ids.ItemID]bool)
	for _, hd := range s.ProjectView.Held {
		d := hd.Delivery
		if !d.Held || !due(d.HeldFor) {
			continue
		}
		item := ids.ItemID(hd.Owner.ID)
		if hd.Owner.Kind != core.ObjectUnit && hd.Owner.Kind != core.ObjectTask {
			item = ""
		}
		d.Held, d.HeldFor = false, ""
		w.flow = append(w.flow, core.DeliveryWrite{State: d, Item: item})
		if d.Kind != core.DeliveryAnswer {
			continue
		}
		switch hd.Owner.Kind {
		case core.ObjectUnit:
			if !handed[item] && !answersWaiting(s, item) {
				handed[item] = true
				w.flow = append(w.flow, core.EngineerItemWrite{Unit: item, Item: core.EngineerItem{Kind: flow.EngineerItemAnswers, Since: s.Now}})
			}
		case core.ObjectTask:
			if t := s.Tasks[item]; t != nil {
				for _, e := range t.Queue {
					if e.HeldBack != nil && e.HeldBack.Kind == flow.HeldBackQuestion && e.HeldBack.Ref == d.Ref {
						e.HeldBack = nil
						w.flow = append(w.flow, core.QueueWrite{Task: item, Entry: e})
					}
				}
			}
		}
	}
}

func answersWaiting(s *core.Snapshot, unit ids.ItemID) bool {
	u := s.Units[unit]
	return u != nil && slices.ContainsFunc(u.Flow.ForEngineer, func(e core.EngineerItem) bool {
		return e.Kind == flow.EngineerItemAnswers
	})
}
