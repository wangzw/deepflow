package dashboard

import (
	"cmp"
	"slices"
	"strings"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// stepsToStart returns, for every queued unit of units, how many units ahead
// of it must still move before it can start (design-dashboard "工作"). A unit
// with no unmet dependency or wait limiting plan or start has 0; otherwise the
// count is 1 plus the largest count among the units it waits for. A
// counterpart that is not queued, is not in units or is a task counts 0, so a
// dependency on one of them still adds a step, and a unit reached again while
// it is being computed counts 0, so a cycle ends.
// Units that are not queued are absent from the result.
func stepsToStart(units []Unit) map[ids.ItemID]int {
	byID := make(map[ids.ItemID]*Unit, len(units))
	for i := range units {
		byID[units[i].ID] = &units[i]
	}
	steps := make(map[ids.ItemID]int)
	active := make(map[ids.ItemID]bool)
	var visit func(id ids.ItemID) int
	visit = func(id ids.ItemID) int {
		u := byID[id]
		if u == nil || u.Stage != StageQueued {
			return 0
		}
		if n, ok := steps[id]; ok {
			return n
		}
		if active[id] {
			return 0
		}
		active[id] = true
		n := 0
		for _, d := range u.Dependencies {
			if d.Met || (d.Limits != LimitPlan && d.Limits != LimitStart) {
				continue
			}
			n = max(n, 1+visit(d.On.ID))
		}
		active[id] = false
		steps[id] = n
		return n
	}
	for i := range units {
		if units[i].Stage == StageQueued {
			visit(units[i].ID)
		}
	}
	return steps
}

// attentionOf returns the warning marks of an unfinished unit in the fixed
// order held, rework, boarding-problem, iteration-limit, never nil. A hold
// marks the unit in any stage; an ended unit has none.
func attentionOf(status UnitStatus, holds []Hold, rework bool) []Attention {
	marks := []Attention{}
	if status == StatusEnded {
		return marks
	}
	if len(holds) > 0 {
		marks = append(marks, AttentionHeld)
	}
	if rework {
		marks = append(marks, AttentionRework)
	}
	if status == StatusBoardingProblem {
		marks = append(marks, AttentionBoardingProblem)
	}
	if slices.ContainsFunc(holds, func(h Hold) bool { return h.Kind == HoldIterationLimit }) {
		marks = append(marks, AttentionIterationLimit)
	}
	return marks
}

// waitingEnd picks the one end UnitWaiting.End carries: the end with the
// earliest since, an end without since after every end with one, ties broken
// by kind and then object id. It returns nil for no end.
func waitingEnd(ends []Wait) *Wait {
	if len(ends) == 0 {
		return nil
	}
	best := &ends[0]
	for i := 1; i < len(ends); i++ {
		if waitEndCompare(&ends[i], best) < 0 {
			best = &ends[i]
		}
	}
	w := *best
	return &w
}

func waitEndCompare(a, b *Wait) int {
	switch {
	case a.Since != nil && b.Since == nil:
		return -1
	case a.Since == nil && b.Since != nil:
		return 1
	case a.Since != nil && !a.Since.Equal(*b.Since):
		return a.Since.Compare(*b.Since)
	}
	return cmp.Or(strings.Compare(string(a.Kind), string(b.Kind)), strings.Compare(waitObjectID(a), waitObjectID(b)))
}

func waitObjectID(w *Wait) string {
	if w.Object == nil {
		return ""
	}
	return w.Object.ID
}

// unitCompare orders the units block: unfinished before ended; among
// unfinished, units with a warning mark first, then status_since ascending;
// among ended, ended_at descending; the item id decides last.
func unitCompare(a, b Unit) int {
	ended := func(u Unit) int {
		if u.Ended != nil {
			return 1
		}
		return 0
	}
	if c := cmp.Compare(ended(a), ended(b)); c != 0 {
		return c
	}
	if a.Ended != nil {
		if c := endedAtCompare(b, a); c != 0 {
			return c
		}
		return workItemCompare(a.ID, b.ID)
	}
	marked := func(u Unit) int {
		if len(u.Attention) > 0 {
			return 0
		}
		return 1
	}
	return cmp.Or(cmp.Compare(marked(a), marked(b)), a.StatusSince.Compare(b.StatusSince), workItemCompare(a.ID, b.ID))
}

func endedAtCompare(a, b Unit) int {
	switch {
	case a.EndedAt == nil && b.EndedAt == nil:
		return 0
	case a.EndedAt == nil:
		return -1
	case b.EndedAt == nil:
		return 1
	}
	return a.EndedAt.Compare(*b.EndedAt)
}

// unitLess reports whether a comes before b in unitCompare's order.
func unitLess(a, b Unit) bool { return unitCompare(a, b) < 0 }
