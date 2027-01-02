package unitwork

import (
	"encoding/json"
	"slices"
	"strconv"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	waitStartConditions core.WaitReason = "start-conditions"

	textConditions    = "开工的条件不齐"
	textPrepareBefore = "条件齐备，需要 worktree，没有备好或要重新建立"
	textStartEngineer = "条件齐备，worktree 已备好或不需要"
	textPrepareInRun  = "需要 worktree 而没有"
)

// worktreePath is the worktree of a unit, relative to the project root.
func worktreePath(unit ids.ItemID) string { return ".workflow/units/" + string(unit) + "/worktree" }

// workBranch is the work branch of a unit.
func workBranch(unit ids.ItemID) string { return "unit/" + string(unit) }

func currentPlan(u *core.UnitView) port.PlanVersion {
	for _, v := range u.Ledger.Versions {
		if v.Version == u.Ledger.Current {
			return v
		}
	}
	return port.PlanVersion{}
}

// worktreeNeed says whether the unit needs a worktree and whether it changes
// code: what the current plan says, and a request of the engineer on top of
// it.
func worktreeNeed(u *core.UnitView) (needed, changes bool) {
	plan := currentPlan(u)
	needed, changes = plan.NeedsWorktree, plan.ChangesCode
	if w := u.Flow.Worktree; w != nil && w.Needed && w.RequestedBy == core.WorktreeByEngineer {
		needed, changes = true, changes || w.ChangesCode
	}
	return needed, changes
}

// hasWorktree reports whether the unit has a worktree that can be used as it
// is.
func hasWorktree(u *core.UnitView) bool {
	w := u.Flow.Worktree
	return w != nil && w.Ready && !w.Rebuild
}

// startNow returns the work branch start of a unit in 待开工 that may start
// now, false when it may not.
func startNow(s *core.Snapshot, unit ids.ItemID) (core.BranchStart, bool) {
	if !slices.Contains(StartOrder(s), unit) {
		return core.BranchStart{}, false
	}
	return BranchStart(s, unit)
}

// waitsOnItems reports whether the unit has a start-limiting dependency or a
// wait that is not met.
func waitsOnItems(u *core.UnitView) bool {
	unmet := func(d port.DependencyValue) bool { return d.Value != port.ConstraintValueMet }
	return slices.ContainsFunc(u.Ledger.Waits, unmet) ||
		slices.ContainsFunc(u.Ledger.Dependencies, func(d port.DependencyValue) bool {
			return d.Dependency.Blocks == port.BlocksStart && unmet(d)
		})
}

func awaitingConditions(s *core.Snapshot, object core.ObjectRef) (core.Next, bool) {
	unit := ids.ItemID(object.ID)
	u := s.Units[unit]
	if u == nil {
		return core.Next{}, false
	}
	if _, ok := startNow(s, unit); ok {
		return core.Next{}, false
	}
	n := core.Next{Object: object, Wait: waitStartConditions, Row: row(headingNext, textConditions)}
	if w := u.Flow.Worktree; w != nil && w.Ready && !w.Rebuild && waitsOnItems(u) {
		rec := *w
		rec.Rebuild = true
		n.Flow = []core.FlowWrite{core.WorktreeWrite{Unit: unit, Record: rec}}
	}
	return n, true
}

func prepareAwaitingStart(s *core.Snapshot, object core.ObjectRef) (core.Next, bool) {
	unit := ids.ItemID(object.ID)
	u := s.Units[unit]
	if u == nil {
		return core.Next{}, false
	}
	start, ok := startNow(s, unit)
	if needed, _ := worktreeNeed(u); !ok || !needed || hasWorktree(u) {
		return core.Next{}, false
	}
	return prepareNext(s, u, object, start, textPrepareBefore)
}

func prepareImplementing(s *core.Snapshot, object core.ObjectRef) (core.Next, bool) {
	unit := ids.ItemID(object.ID)
	u := s.Units[unit]
	if u == nil {
		return core.Next{}, false
	}
	if w := u.Flow.Worktree; w != nil && w.Ready {
		return core.Next{}, false
	}
	if needed, _ := worktreeNeed(u); !needed {
		return core.Next{}, false
	}
	// While a same-branch counterpart's dependency is not met, the start is
	// the target branch and names the counterparts whose changes it lacks.
	start, _ := BranchStart(s, unit)
	return prepareNext(s, u, object, start, textPrepareInRun)
}

// prepareNext records the preparation of u's worktree from start: its issue
// first when the unit changes code and has none.
func prepareNext(s *core.Snapshot, u *core.UnitView, object core.ObjectRef, start core.BranchStart, at string) (core.Next, bool) {
	unit := ids.ItemID(object.ID)
	target, _ := targetBranch(s, u)
	_, changes := worktreeNeed(u)
	args := core.PrepareWorktreeArgs{
		Target: target, Path: worktreePath(unit), Branch: workBranch(unit), Start: start,
		Timeout: s.ProjectView.Policy.StepTimeout,
	}
	if w := u.Flow.Worktree; w != nil && w.Ready && w.Rebuild {
		args.Replace = w.StartCommit
	}
	if changes && u.Ledger.Issue == nil {
		args.OpenIssue, args.IssueTitle = true, u.Ledger.Title
	}
	raw, _ := json.Marshal(args)
	action := core.Action{
		Kind: core.ActionPrepareWorktree, Project: s.Project, Object: object,
		Key: s.NextAdvanceKey(core.ActionPrepareWorktree, object), For: strconv.Itoa(u.Ledger.Current), Payload: raw,
	}
	return core.Next{Object: object, Action: &action, Start: &start, Row: row(headingNext, at)}, true
}
