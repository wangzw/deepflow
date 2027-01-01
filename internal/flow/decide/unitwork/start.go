package unitwork

import (
	"cmp"
	"slices"
	"strings"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// StartOrder returns the units of s.Project in 待开工 whose start conditions
// hold and that may start now, in start order: priority units first and never
// held back by the limit of engineers, then by the later of the time the unit
// became startable and the times its cross-project start-limiting
// dependencies were arranged, then by identifier. Regular units go only
// while a place is free, so with one place left only the first is returned.
func StartOrder(s *core.Snapshot) []ids.ItemID {
	type candidate struct {
		id       ids.ItemID
		priority bool
		ready    time.Time
		holds    bool
	}
	var cands []candidate
	free := s.ProjectView.Policy.Engineers - runningEngineers(s)
	for id, u := range s.Units {
		if !mayStart(s, id) {
			continue
		}
		c := candidate{id: id, priority: u.Ledger.Priority == port.PriorityHigh, ready: readyAt(u)}
		switch {
		case counted(s, id):
			c.holds = true
		case preparedNow(s, u):
			c.holds = true
			free--
		}
		cands = append(cands, c)
	}
	slices.SortFunc(cands, func(a, b candidate) int {
		switch {
		case a.priority != b.priority && a.priority:
			return -1
		case a.priority != b.priority:
			return 1
		}
		return cmp.Or(a.ready.Compare(b.ready), strings.Compare(string(a.id), string(b.id)))
	})
	var order []ids.ItemID
	for _, c := range cands {
		if !c.holds {
			if !c.priority && free <= 0 {
				continue
			}
			free--
		}
		order = append(order, c.id)
	}
	return order
}

// mayStart reports whether the start conditions of design-flow "单元从开工到批准"
// hold for id, the free place aside.
func mayStart(s *core.Snapshot, id ids.ItemID) bool {
	u := s.Units[id]
	if u == nil || u.Ledger.Project != s.Project || u.Ledger.StartableAt == nil {
		return false
	}
	if state, err := s.UnitState(id); err != nil || state != flow.UnitAwaitingStart {
		return false
	}
	for _, d := range crossProjectStartDependencies(u) {
		if d.ArrangedAt == nil {
			return false
		}
	}
	o := core.ObjectRef{Kind: core.ObjectUnit, ID: string(id)}
	return s.ProjectView.PausedSince == nil && !core.UserPaused(s, o) && core.DispatchAllows(s, o, core.ActionStartEngineer)
}

func crossProjectStartDependencies(u *core.UnitView) []port.DependencyValue {
	var out []port.DependencyValue
	for _, d := range u.Ledger.Dependencies {
		if d.Dependency.Kind == port.ConstraintKindDependency && d.Dependency.Blocks == port.BlocksStart && d.CounterpartProject != u.Ledger.Project {
			out = append(out, d)
		}
	}
	return out
}

// readyAt is the later of when u became startable and when its
// cross-project start-limiting dependencies were arranged.
func readyAt(u *core.UnitView) time.Time {
	ready := *u.Ledger.StartableAt
	for _, d := range crossProjectStartDependencies(u) {
		if d.ArrangedAt != nil && d.ArrangedAt.After(ready) {
			ready = *d.ArrangedAt
		}
	}
	return ready
}

// runningEngineers counts the units of the project whose engineer takes a
// place.
func runningEngineers(s *core.Snapshot) int {
	n := 0
	for id := range s.Units {
		if counted(s, id) {
			n++
		}
	}
	return n
}

// counted reports whether id's engineer takes a place: an unfinished start of
// it, an unfinished preparation of a worktree before the unit started while
// its other start conditions still hold, or a running engineer run. Review
// runs and reviews being started do not count.
func counted(s *core.Snapshot, id ids.ItemID) bool {
	u := s.Units[id]
	if u == nil || u.Ledger.Project != s.Project {
		return false
	}
	if a := u.Flow.Advancing; a != nil {
		switch a.Kind {
		case core.ActionStartEngineer:
			return true
		case core.ActionPrepareWorktree:
			if mayStart(s, id) {
				return true
			}
		}
	}
	for _, r := range s.RunsOf(core.ObjectRef{Kind: core.ObjectUnit, ID: string(id)}) {
		if v := s.Sessions[r.Session]; v != nil && v.Role == port.SessionKindEngineer {
			return true
		}
	}
	return false
}

// preparedNow reports whether u's worktree became ready in this step, so the
// unit keeps the place it took while the worktree was prepared.
func preparedNow(s *core.Snapshot, u *core.UnitView) bool {
	w := u.Flow.Worktree
	return w != nil && w.Ready && w.PreparedAt != nil && w.PreparedAt.Equal(s.Now)
}

// AwaitingAnswers reports whether unit has an engineer question or a pending
// item its engineer raised that has no answer delivered to the engineer
// (design-flow "现状的构成", row 没有得到答复的提问): a question without a
// delivered answer, an answer not delivered, a pending item not answered or
// whose answer is still to hand over.
func AwaitingAnswers(s *core.Snapshot, unit ids.ItemID) bool {
	u := s.Units[unit]
	if u == nil {
		return false
	}
	answered := map[string]bool{}
	for _, d := range u.Flow.Deliveries {
		if d.Kind == core.DeliveryAnswer && d.Delivered {
			answered[d.Ref] = true
		}
	}
	for _, d := range u.Flow.Deliveries {
		if !engineerSession(s, d.Session) {
			continue
		}
		switch {
		case d.Kind == core.DeliveryQuestion && !answered[d.Ref]:
			return true
		case d.Kind == core.DeliveryAnswer && !d.Delivered:
			return true
		}
	}
	for _, p := range u.Ledger.Pendings {
		if p.Raiser != "" && !p.Withdrawn && !p.Answered && engineerRun(s, p.Raiser) {
			return true
		}
	}
	return slices.ContainsFunc(u.Flow.ForEngineer, func(i core.EngineerItem) bool {
		return i.Kind == flow.EngineerItemAnswers
	})
}

// engineerSession reports whether id is not known to be another session than
// an engineer's.
func engineerSession(s *core.Snapshot, id ids.SessionID) bool {
	v := s.Sessions[id]
	return v == nil || v.Role == port.SessionKindEngineer
}

func engineerRun(s *core.Snapshot, id ids.RunID) bool {
	r := s.Runs[id]
	return r == nil || engineerSession(s, r.Session)
}
