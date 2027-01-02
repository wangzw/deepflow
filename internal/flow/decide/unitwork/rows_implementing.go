package unitwork

import (
	"slices"
	"strconv"
	"strings"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/decide/dispatch"
	"github.com/wangzw/deepflow/internal/flow/decide/loops"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	inSubmitOrReport core.TableInput = "可以送审或报告"
	inCheckResult    core.TableInput = "送审核对的结果"
	inStuck          core.TableInput = "做不下去"
	inBranchGone     core.TableInput = "工作分支不在了"
	inNeverMet       core.TableInput = "依赖或等待不会满足"
	inConflictEnd    core.TableInput = "定义冲突的对方结束"

	headingLate = "迟到或重复的输入"
	textLate    = "依赖或等待变为满足、依赖或等待不再满足、依赖或等待不会满足、定义冲突的对方结束、名额或策略参数变化"

	textYield    = "下车的“已让出”还没有读到"
	textNewPlan  = "新计划还没有交给 engineer"
	textHandOver = "有要交给 engineer 的事"
	textAnswers  = "只在等提问或待定事项的答复"
	textLook     = "有下次查看的时刻，还没有到"

	waitYield   core.WaitReason = "unboard-yield"
	waitNoStart core.WaitReason = "no-start-to-take"
	waitAnswers core.WaitReason = "awaiting-answers"
	waitLook    core.WaitReason = "awaiting-look"
)

func registerImplementing(r *core.Rules) error {
	rows := []struct {
		position int
		text     string
		rule     core.NextRule
	}{
		{8, textYield, awaitingYield},
		{10, textNewPlan, resumeNewPlan},
		{12, textHandOver, resumeWithItems},
		{13, textAnswers, awaitingAnswers},
		{14, textLook, awaitingLook},
	}
	for _, e := range rows {
		if err := r.UnitNext.Add(flow.UnitImplementing, e.position, row(headingNext, e.text), e.rule); err != nil {
			return err
		}
	}
	return registerBranchRows(r)
}

func registerBranchRows(r *core.Rules) error {
	at := row(headingImplementing, string(inStuck))
	if err := r.Units.Add(inStuck, flow.UnitImplementing, core.WhereOwn, at, stuckRule(at)); err != nil {
		return err
	}
	impossible := []flow.UnitState{flow.UnitInReview, flow.UnitApproved, flow.UnitOnTrain}
	if err := addCells(r, inStuck, core.WhereImpossible, row(headingImpossible, string(inStuck)), nil, impossible...); err != nil {
		return err
	}
	at = row(headingGeneral, string(inBranchGone))
	gone := append([]flow.UnitState{flow.UnitImplementing}, statesAfterStart...)
	if err := addCells(r, inBranchGone, core.WhereGeneral, at, goneRule(at), gone...); err != nil {
		return err
	}
	before := append([]flow.UnitState{flow.UnitAwaitingStart}, statesBeforeStart...)
	if err := addCells(r, inBranchGone, core.WhereImpossible, row(headingImpossible, string(inBranchGone)), nil, before...); err != nil {
		return err
	}
	at = row(headingGeneral, string(inNeverMet))
	if err := addCells(r, inNeverMet, core.WhereGeneral, at, neverMetRule(at), statesUnended...); err != nil {
		return err
	}
	at = row(headingLate, textLate)
	discard := func(*core.Snapshot, core.Input, core.ObjectRef) core.Plan {
		return core.Plan{Row: at, Verdict: core.VerdictDiscard}
	}
	for _, in := range []core.TableInput{inMetInput, inUnmetInput, inNeverMet, inConflictEnd, inQuotaChanged} {
		if err := r.Units.Add(in, flow.UnitEnded, core.WhereLate, at, discard); err != nil {
			return err
		}
	}
	return nil
}

func running(u *core.UnitView) bool {
	return u.Flow.Run == flow.RunRunning || u.Flow.Run == flow.RunStopRequested
}

// awaitingYield waits for the merge train to give the worktree back.
func awaitingYield(s *core.Snapshot, object core.ObjectRef) (core.Next, bool) {
	u := s.Units[ids.ItemID(object.ID)]
	if u == nil || u.Flow.Train == nil {
		return core.Next{}, false
	}
	if t := u.Flow.Train; t.Unboard != core.UnboardEffective && t.Worktree != core.WorktreeWithTrain {
		return core.Next{}, false
	}
	return core.Next{Object: object, Wait: waitYield, Row: row(headingNext, textYield)}, true
}

func resumeNewPlan(s *core.Snapshot, object core.ObjectRef) (core.Next, bool) {
	u := s.Units[ids.ItemID(object.ID)]
	if u == nil || u.Ledger.Current == 0 || u.Flow.Engine.HandedPlanVersion == u.Ledger.Current || running(u) {
		return core.Next{}, false
	}
	return resume(s, u, object, textNewPlan, "engineer-implement/"+strconv.Itoa(u.Ledger.Current), u.Ledger.Current)
}

func resumeWithItems(s *core.Snapshot, object core.ObjectRef) (core.Next, bool) {
	u := s.Units[ids.ItemID(object.ID)]
	if u == nil || len(u.Flow.ForEngineer) == 0 || running(u) {
		return core.Next{}, false
	}
	var ks []string
	for _, it := range u.Flow.ForEngineer {
		ks = append(ks, it.Kind.String())
	}
	return resume(s, u, object, textHandOver, "engineer-resume/"+strings.Join(ks, ","), u.Flow.Engine.HandedPlanVersion)
}

// resume records the resumption of u's engineer with everything waiting for
// it, naming the plan version it works on: the session's version is what a
// return of its run is judged by. The move to a new start goes along when a
// start can be taken, and is taken out otherwise; without anything left to
// hand over the unit waits instead of resuming. A look-at time keeps its
// timer: only a run that begins voids it, and 到点恢复 discards a void one.
func resume(s *core.Snapshot, u *core.UnitView, object core.ObjectRef, text, forText string, version int) (core.Next, bool) {
	unit := u.Ledger.ID
	at := row(headingNext, text)
	n := core.Next{Object: object, Row: at}
	w := u.Flow.Worktree
	bs, haveStart := BranchStart(s, unit)
	takeStart := haveStart && w != nil && w.Ready
	var (
		carried   []core.CarriedItem
		materials []core.Material
	)
	for _, it := range u.Flow.ForEngineer {
		if it.Kind == flow.EngineerItemMoveToNewStart && !takeStart {
			n.Flow = append(n.Flow, core.EngineerItemWrite{Unit: unit, Item: it, Removed: true})
			continue
		}
		carried = append(carried, core.CarriedItem{Kind: core.CarriedEngineerItem, Engineer: it.Kind, Since: it.Since})
		if it.Text != "" {
			materials = append(materials, core.Material{Name: it.Kind.String() + "-" + strconv.Itoa(len(materials)+1) + ".txt", Text: it.Text})
		}
	}
	if text == textHandOver && len(carried) == 0 {
		n.Wait = waitNoStart
		return n, true
	}
	brief := core.SessionBrief{
		Purpose: core.PurposeEngineerImplement, PlanVersion: version, Carried: carried, Materials: materials,
		Reason: "The engineer has work to resume.", Task: "Continue the unit.",
	}
	brief.Session, _, _ = s.SessionOf(object, port.SessionKindEngineer)
	if w != nil && w.Ready {
		brief.Worktree = true
	} else {
		brief.Checkout = true
	}
	if takeStart && slices.ContainsFunc(carried, func(c core.CarriedItem) bool { return c.Engineer == flow.EngineerItemMoveToNewStart }) {
		brief.Start, n.Start = &bs, &bs
	}
	raw, err := core.EncodeSessionBrief(brief)
	if err != nil {
		return core.Next{Object: object, Wait: waitBriefInvalid, Row: at}, true
	}
	n.Action = &core.Action{
		Kind: core.ActionStartEngineer, Project: s.Project, Object: object,
		Key: s.NextAdvanceKey(core.ActionStartEngineer, object), For: forText, Payload: raw,
	}
	if rec := u.Flow.Engine; rec.PendingReturn != nil && text == textNewPlan {
		rec.PendingReturn = nil
		n.Flow = append(n.Flow, core.EngineRecordWrite{Unit: unit, Record: rec})
	}
	return n, true
}

// awaitingAnswers waits for the answers to the engineer's questions, or to a
// pending item about the unit that holds it.
func awaitingAnswers(s *core.Snapshot, object core.ObjectRef) (core.Next, bool) {
	unit := ids.ItemID(object.ID)
	if !AwaitingAnswers(s, unit) && !heldForAnswer(s.Units[unit]) {
		return core.Next{}, false
	}
	return core.Next{Object: object, Wait: waitAnswers, Row: row(headingNext, textAnswers)}, true
}

// heldForAnswer reports whether a hold of u waits for a pending item about u
// that has neither an answer nor been withdrawn.
func heldForAnswer(u *core.UnitView) bool {
	if u == nil {
		return false
	}
	for _, h := range u.Ledger.Holds {
		if h.ReleasedAt != nil || h.Awaiting.Pending == "" {
			continue
		}
		if slices.ContainsFunc(u.Ledger.Pendings, func(p port.PendingValue) bool {
			return p.ID == h.Awaiting.Pending && !p.Answered && !p.Withdrawn
		}) {
			return true
		}
	}
	return false
}

func awaitingLook(s *core.Snapshot, object core.ObjectRef) (core.Next, bool) {
	u := s.Units[ids.ItemID(object.ID)]
	if u == nil || u.Flow.NextLook == nil || !s.Now.Before(*u.Flow.NextLook) {
		return core.Next{}, false
	}
	return core.Next{Object: object, Wait: waitLook, Row: row(headingNext, textLook)}, true
}

// stuckRule registers an engineer that cannot go on: a hold waiting for the
// architect and an entry in its queue, or the limit reaction when this round
// reaches the limit of the loop.
func stuckRule(at string) core.RegisterRule {
	return func(s *core.Snapshot, in core.Input, object core.ObjectRef) core.Plan {
		plan := applied(at)
		run, isRun := in.Payload.(core.RunInput)
		unit := ids.ItemID(object.ID)
		u := s.Units[unit]
		if !isRun || u == nil {
			return plan
		}
		if _, blocked := run.Result.(*kinds.EngineerBlocked); !blocked {
			return plan
		}
		plan.Flow = append(plan.Flow, core.RunStallsCleared(object, run.Run)...)
		plan.Flow = append(plan.Flow, dispatch.Returned(s, in)...)
		if openHold(u, detailEngineerStuck) {
			return plan
		}
		if limit := s.ProjectView.Policy.Loops.EngineerStuck; limit > 0 && stuckRounds(s, u)+1 >= limit {
			loops.OnLimit(s, unit, core.LoopEngineerStuck, core.HoldMark{}, s.Now, engineBy("the engineer is stuck too often")).AppendTo(&plan)
			return plan
		}
		awaitingArchitect(s, u, u.Flow.Engine, detailEngineerStuck, flow.OriginEngineerStuck).AppendTo(&plan)
		return plan
	}
}

// goneRule registers a work branch that is gone, as the result of an action
// says; another ending of the action changes nothing but the retry limit's
// stall.
func goneRule(at string) core.RegisterRule {
	return func(s *core.Snapshot, in core.Input, object core.ObjectRef) core.Plan {
		plan := applied(at)
		res, isResult := in.Payload.(core.ActionResultInput)
		u := s.Units[ids.ItemID(object.ID)]
		if !isResult || u == nil {
			return plan
		}
		if !core.WorkBranchGone(res.Outcome) {
			plan.Flow = append(plan.Flow, core.RetryLimitStall(in)...)
			return plan
		}
		awaitingArchitect(s, u, u.Flow.Engine, detailBranchGone, flow.OriginWorkBranchGone).AppendTo(&plan)
		return plan
	}
}

// neverMetRule registers a dependency or wait that will never be met: the
// architect's queue while the step it limits has not passed or the work
// branch was cut from the counterpart, its mailbox otherwise.
func neverMetRule(at string) core.RegisterRule {
	return func(s *core.Snapshot, in core.Input, object core.ObjectRef) core.Plan {
		plan := applied(at)
		unit := ids.ItemID(object.ID)
		u := s.Units[unit]
		li, isLedger := in.Payload.(core.LedgerInput)
		state, err := s.UnitState(unit)
		if !isLedger || li.Change.Detail.Constraint == nil || u == nil || err != nil {
			return plan
		}
		c := *li.Change.Detail.Constraint
		blocks := c.Blocks
		if c.Kind == port.ConstraintKindWait {
			blocks = port.BlocksStart
		}
		cut := u.Flow.Worktree != nil && u.Flow.Worktree.StartUnit == c.Counterpart
		switch {
		case !stepPassed(u, state, blocks) || cut:
			if !queuedFor(s, u, flow.OriginNeverMet, &c) {
				plan.Flow = append(plan.Flow, queueEntry(s, u, flow.OriginNeverMet, &c))
			}
		default:
			plan.Flow = append(plan.Flow, core.MailboxWrite{Task: u.Ledger.Task, Entry: core.MailboxEntry{
				Kind: flow.MailboxNeverMet, Units: []ids.ItemID{unit}, Since: s.Now,
			}})
		}
		return plan
	}
}
