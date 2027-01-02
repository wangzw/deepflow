package unitwork

import (
	"slices"
	"strings"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// BranchStart returns the start of unit's work branch (design-flow
// "工作分支的起点"): the tip of the valid submission of a same-project,
// same-branch counterpart of its start-limiting dependencies that has commits
// and has not landed, the one that contains the others, else the latest
// approved, else the latest submitted; otherwise the target branch. It
// returns false for a unit the snapshot lacks, and while such a
// counterpart's dependency is not met, then with the start on the target
// branch, which includes the changes of landed counterparts only.
func BranchStart(s *core.Snapshot, unit ids.ItemID) (core.BranchStart, bool) {
	u := s.Units[unit]
	if u == nil {
		return core.BranchStart{}, false
	}
	branch, known := targetBranch(s, u)
	var all, landed, cands []ids.ItemID
	unmet := false
	for _, d := range u.Ledger.Dependencies {
		dep := d.Dependency
		if dep.Kind != port.ConstraintKindDependency || dep.Blocks != port.BlocksStart {
			continue
		}
		all = append(all, dep.Counterpart)
		c := s.Units[dep.Counterpart]
		if c == nil || !known || d.CounterpartProject != u.Ledger.Project || c.Ledger.Project != u.Ledger.Project {
			continue
		}
		if b, ok := targetBranch(s, c); !ok || b != branch {
			continue
		}
		switch c.Ledger.Status {
		case port.StatusLanded:
			landed = append(landed, dep.Counterpart)
			continue
		case port.StatusRegistered, port.StatusStarted:
		default:
			continue
		}
		if dep.Until != port.UntilSubmitted && dep.Until != port.UntilApproved && dep.Until != port.UntilBoarded {
			continue
		}
		if d.Value != port.ConstraintValueMet {
			unmet = true
			continue
		}
		if _, ok := validTip(c); ok {
			cands = append(cands, dep.Counterpart)
		}
	}
	all = sortedUnique(all)
	if unmet || len(cands) == 0 {
		return core.BranchStart{Included: sortedUnique(landed), NotIncluded: minus(all, landed)}, !unmet
	}
	source := pickSource(s, sortedUnique(cands))
	tip, _ := validTip(s.Units[source])
	included := intersect(all, append(contained(s, source), source))
	return core.BranchStart{Commit: tip, Source: source, Included: included, NotIncluded: minus(all, included)}, true
}

// RetakeStart returns the item that asks an implementing unit without a valid
// submission to move its work branch to a new start, false for any other unit,
// when the start cannot be taken while a dependency is not met, or when the
// item is already waiting for the engineer.
func RetakeStart(s *core.Snapshot, unit ids.ItemID) (core.EngineerItemWrite, bool) {
	u := s.Units[unit]
	if u == nil {
		return core.EngineerItemWrite{}, false
	}
	if state, err := s.UnitState(unit); err != nil || state != flow.UnitImplementing {
		return core.EngineerItemWrite{}, false
	}
	if slices.ContainsFunc(u.Flow.ForEngineer, func(i core.EngineerItem) bool { return i.Kind == flow.EngineerItemMoveToNewStart }) {
		return core.EngineerItemWrite{}, false
	}
	if _, ok := BranchStart(s, unit); !ok {
		return core.EngineerItemWrite{}, false
	}
	return core.EngineerItemWrite{Unit: unit, Item: core.EngineerItem{Kind: flow.EngineerItemMoveToNewStart, Since: s.Now}}, true
}

// pickSource returns the candidate that contains every other, else the one
// approved last, else the one submitted last; ties go to the smaller
// identifier. cands is sorted and not empty.
func pickSource(s *core.Snapshot, cands []ids.ItemID) ids.ItemID {
	for _, c := range cands {
		reach := contained(s, c)
		if !slices.ContainsFunc(cands, func(o ids.ItemID) bool { return o != c && !slices.Contains(reach, o) }) {
			return c
		}
	}
	latest := func(when func(*core.UnitView) (time.Time, bool)) (ids.ItemID, bool) {
		var (
			best   ids.ItemID
			bestAt time.Time
		)
		for _, c := range cands {
			if at, ok := when(s.Units[c]); ok && (best == "" || at.After(bestAt)) {
				best, bestAt = c, at
			}
		}
		return best, best != ""
	}
	if id, ok := latest(func(u *core.UnitView) (time.Time, bool) {
		if a := u.Ledger.ValidApproval; a != nil {
			return a.At, true
		}
		return time.Time{}, false
	}); ok {
		return id
	}
	id, _ := latest(func(u *core.UnitView) (time.Time, bool) { return validSubmission(u).RegisteredAt, true })
	return id
}

// contained returns the units id contains, sorted: those whose valid
// submission tip is the start commit of id's worktree, and those they contain
// in turn, among the units the snapshot holds.
func contained(s *core.Snapshot, id ids.ItemID) []ids.ItemID {
	var out, queue []ids.ItemID
	queue = append(queue, id)
	for len(queue) > 0 {
		u := s.Units[queue[0]]
		queue = queue[1:]
		if u == nil || u.Flow.Worktree == nil || u.Flow.Worktree.StartCommit == "" {
			continue
		}
		for other, v := range s.Units {
			if tip, ok := validTip(v); ok && tip == u.Flow.Worktree.StartCommit && other != id && !slices.Contains(out, other) {
				out = append(out, other)
				queue = append(queue, other)
			}
		}
	}
	slices.Sort(out)
	return out
}

func targetBranch(s *core.Snapshot, u *core.UnitView) (string, bool) {
	t := s.Tasks[u.Ledger.Task]
	if t == nil {
		return "", false
	}
	return t.Ledger.TargetBranch, true
}

// validSubmission returns u's valid submission, the zero value when it has
// none or it was deleted.
func validSubmission(u *core.UnitView) port.Submission {
	for _, sub := range u.Ledger.Submissions {
		if sub.ID == u.Ledger.ValidSubmission && !sub.Deleted {
			return sub
		}
	}
	return port.Submission{}
}

// validTip returns the tip of u's valid submission, false when it has none or
// it has no commits.
func validTip(u *core.UnitView) (port.Commit, bool) {
	sub := validSubmission(u)
	if sub.Commits == nil || sub.Commits.Tip == "" {
		return "", false
	}
	return sub.Commits.Tip, true
}

func sortedUnique(in []ids.ItemID) []ids.ItemID {
	out := slices.Clone(in)
	slices.SortFunc(out, func(a, b ids.ItemID) int { return strings.Compare(string(a), string(b)) })
	return slices.Compact(out)
}

// intersect returns the members of a that are in b; minus those that are not
// in b. Both keep a's order and return nil for an empty result.
func intersect(a, b []ids.ItemID) []ids.ItemID {
	var out []ids.ItemID
	for _, x := range a {
		if slices.Contains(b, x) {
			out = append(out, x)
		}
	}
	return out
}

func minus(a, b []ids.ItemID) []ids.ItemID {
	var out []ids.ItemID
	for _, x := range a {
		if !slices.Contains(b, x) {
			out = append(out, x)
		}
	}
	return out
}
