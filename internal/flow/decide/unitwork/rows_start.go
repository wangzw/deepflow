package unitwork

import (
	"encoding/json"
	"strconv"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/decide/dispatch"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	headingAwaitingStart = "待开工"
	headingImplementing  = "实施中"
	headingEnded         = "已结束"
	headingGeneral       = "各状态通用的规定"
	headingImpossible    = "不会出现的输入"
	headingNext          = "单元的下一步"

	textWorktreeReady = "worktree 备好"
	textEndedReady    = "worktree 备好、补开 issue 的结果"

	waitBriefInvalid core.WaitReason = "session-brief-invalid"
)

func registerStart(r *core.Rules) error {
	rows := []struct {
		state    flow.UnitState
		position int
		text     string
		rule     core.NextRule
	}{
		{flow.UnitAwaitingStart, 5, textConditions, awaitingConditions},
		{flow.UnitAwaitingStart, 6, textPrepareBefore, prepareAwaitingStart},
		{flow.UnitAwaitingStart, 7, textStartEngineer, startRow},
		{flow.UnitImplementing, 9, textPrepareInRun, prepareImplementing},
	}
	for _, e := range rows {
		if err := r.UnitNext.Add(e.state, e.position, row(headingNext, e.text), e.rule); err != nil {
			return err
		}
	}
	at := row(headingAwaitingStart, string(inQuotaChanged))
	if err := r.Units.Add(inQuotaChanged, flow.UnitAwaitingStart, core.WhereOwn, at, noWrites(at)); err != nil {
		return err
	}
	general := row(headingGeneral, string(inQuotaChanged))
	states := append(append([]flow.UnitState{flow.UnitImplementing}, statesBeforeStart...), statesAfterStart...)
	return addCells(r, inQuotaChanged, core.WhereGeneral, general, noWrites(general), states...)
}

// startRow registers the start of a unit whose conditions hold and whose
// worktree is ready or not needed, and records the start of its engineer.
func startRow(s *core.Snapshot, object core.ObjectRef) (core.Next, bool) {
	unit := ids.ItemID(object.ID)
	u := s.Units[unit]
	if u == nil {
		return core.Next{}, false
	}
	bs, ok := startNow(s, unit)
	if needed, _ := worktreeNeed(u); !ok || needed && !hasWorktree(u) {
		return core.Next{}, false
	}
	version := u.Ledger.Current
	brief := core.SessionBrief{
		Purpose: core.PurposeEngineerImplement, PlanVersion: version,
		Reason: "The unit's plan is current and its start conditions hold.",
		Task:   "Implement plan version " + strconv.Itoa(version) + " of the unit.",
	}
	var start *core.BranchStart
	if hasWorktree(u) {
		w := u.Flow.Worktree
		start = &core.BranchStart{Commit: w.StartCommit, Source: w.StartUnit, Included: bs.Included, NotIncluded: bs.NotIncluded}
		brief.Worktree, brief.Start = true, start
	} else {
		brief.Checkout = true
	}
	at := row(headingNext, textStartEngineer)
	raw, err := core.EncodeSessionBrief(brief)
	if err != nil {
		return core.Next{Object: object, Wait: waitBriefInvalid, Row: at}, true
	}
	action := core.Action{
		Kind: core.ActionStartEngineer, Project: s.Project, Object: object,
		Key: s.NextAdvanceKey(core.ActionStartEngineer, object), For: "engineer-implement/" + strconv.Itoa(version), Payload: raw,
	}
	return core.Next{
		Object: object, Action: &action, Start: start, Row: at,
		Ledger: []port.LedgerWrite{port.RecordEvent{Item: unit, Payload: port.Started{}, By: engineBy("start conditions hold")}},
	}, true
}

func registerWorktree(r *core.Rules) error {
	at := row(headingAwaitingStart, textWorktreeReady)
	if err := r.Units.Add(inWorktreeReady, flow.UnitAwaitingStart, core.WhereOwn, at, readyRule(at, true, false)); err != nil {
		return err
	}
	at = row(headingImplementing, textWorktreeReady)
	if err := r.Units.Add(inWorktreeReady, flow.UnitImplementing, core.WhereOwn, at, readyRule(at, true, true)); err != nil {
		return err
	}
	at = row(headingGeneral, textWorktreeReady)
	if err := addCells(r, inWorktreeReady, core.WhereGeneral, at, readyRule(at, true, false), statesBeforeStart...); err != nil {
		return err
	}
	at = row(headingEnded, textEndedReady)
	if err := addCells(r, inWorktreeReady, core.WhereOwn, at, endedRule(at), flow.UnitEnded); err != nil {
		return err
	}
	if err := addCells(r, inIssueOpened, core.WhereOwn, at, endedRule(at), flow.UnitEnded); err != nil {
		return err
	}
	for _, state := range statesAfterStart {
		if err := r.Units.Add(inWorktreeReady, state, core.WhereImpossible, row(headingImpossible, textWorktreeReady), nil); err != nil {
			return err
		}
	}
	at = row(headingImplementing, string(inNeedWorktree))
	return r.Units.Add(inNeedWorktree, flow.UnitImplementing, core.WhereOwn, at, needWorktreeRule(at))
}

// prepared reads the result of a finished prepare-worktree: ok is false for
// any other input or a result that did not finish, bad for a finished one
// without its data.
func prepared(in core.Input) (p core.WorktreePrepared, ok, bad bool) {
	res, isResult := in.Payload.(core.ActionResultInput)
	if !isResult || res.Action.Kind != core.ActionPrepareWorktree || res.Outcome.Status != core.StatusDone {
		return p, false, false
	}
	if json.Unmarshal(res.Outcome.Data, &p) != nil {
		return p, false, true
	}
	return p, true, false
}

func stalled(at, detail string) core.Plan {
	return core.Plan{Row: at, Verdict: core.VerdictStall, Stall: &core.StallNote{Detail: detail}}
}

// readyRecord is u's worktree record once p's worktree is prepared.
func readyRecord(s *core.Snapshot, u *core.UnitView, p core.WorktreePrepared) core.WorktreeRecord {
	rec := core.WorktreeRecord{Needed: true, ChangesCode: currentPlan(u).ChangesCode, RequestedBy: core.WorktreeByPlan}
	if old := u.Flow.Worktree; old != nil {
		rec = *old
	}
	now := s.Now
	rec.Needed, rec.Ready, rec.Rebuild = true, true, false
	rec.Path, rec.Branch, rec.StartCommit, rec.StartUnit, rec.PreparedAt = p.Path, p.Branch, p.StartCommit, p.StartUnit, &now
	return rec
}

// issueLinked records the issue a result opened, and with link links it to
// the task's issue when the unit belongs to a theme.
func issueLinked(plan *core.Plan, s *core.Snapshot, unit ids.ItemID, issue *port.IssueRef, link bool) {
	if issue == nil {
		return
	}
	plan.Ledger = append(plan.Ledger, port.RecordEvent{Item: unit, Payload: port.IssueLinked{Issue: *issue}, By: engineBy("issue opened for the unit")})
	if !link {
		return
	}
	if a, ok := LinkToTaskIssue(s, unit, *issue); ok {
		plan.Actions = append(plan.Actions, a)
	}
}

// readyRule registers a prepared worktree of a unit that has not ended; with
// unfinished the engineer is also handed the work it has not done.
func readyRule(at string, link, unfinished bool) core.RegisterRule {
	return func(s *core.Snapshot, in core.Input, object core.ObjectRef) core.Plan {
		p, ok, bad := prepared(in)
		unit := ids.ItemID(object.ID)
		u := s.Units[unit]
		switch {
		case bad:
			return stalled(at, "a finished prepare-worktree carries no worktree data")
		case !ok || u == nil:
			plan := applied(at)
			plan.Flow = append(plan.Flow, core.RetryLimitStall(in)...)
			return plan
		}
		plan := applied(at)
		plan.Flow = append(plan.Flow, core.WorktreeWrite{Unit: unit, Record: readyRecord(s, u, p)})
		if unfinished {
			plan.Flow = append(plan.Flow, core.EngineerItemWrite{Unit: unit, Item: core.EngineerItem{Kind: flow.EngineerItemWorkUnfinished, Since: s.Now}})
		}
		issueLinked(&plan, s, unit, p.Issue, link)
		return plan
	}
}

// endedRule records what the result of a prepared worktree or of an issue
// opened late leaves for the close-out of an ended unit.
func endedRule(at string) core.RegisterRule {
	return func(s *core.Snapshot, in core.Input, object core.ObjectRef) core.Plan {
		unit := ids.ItemID(object.ID)
		if res, isResult := in.Payload.(core.ActionResultInput); isResult && res.Action.Kind == core.ActionOpenUnitIssue {
			plan := applied(at)
			var data struct {
				Issue *port.IssueRef `json:"issue"`
			}
			if res.Outcome.Status == core.StatusDone && json.Unmarshal(res.Outcome.Data, &data) == nil {
				issueLinked(&plan, s, unit, data.Issue, false)
			}
			return plan
		}
		return readyRule(at, false, false)(s, in, object)
	}
}

// needWorktreeRule registers an engineer's request for a worktree.
func needWorktreeRule(at string) core.RegisterRule {
	return func(s *core.Snapshot, in core.Input, object core.ObjectRef) core.Plan {
		plan := applied(at)
		run, isRun := in.Payload.(core.RunInput)
		ask, isAsk := run.Result.(*kinds.EngineerNeedWorktree)
		unit := ids.ItemID(object.ID)
		if u := s.Units[unit]; !isRun || !isAsk || u == nil {
			return plan
		}
		rec := core.WorktreeRecord{}
		if old := s.Units[unit].Flow.Worktree; old != nil {
			rec = *old
		}
		rec.Needed, rec.ChangesCode, rec.RequestedBy = true, ask.Mode == kinds.WorktreeModeCode, core.WorktreeByEngineer
		plan.Flow = append(plan.Flow, core.RunStallsCleared(object, run.Run)...)
		plan.Flow = append(plan.Flow, dispatch.Returned(s, in)...)
		plan.Flow = append(plan.Flow, core.WorktreeWrite{Unit: unit, Record: rec})
		return plan
	}
}
