package task

import (
	"fmt"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const inConclusion core.TableInput = "对交办的事的结论"

const (
	rowConclusionUnit  = "design-flow#各状态通用的规定|对交办的事的结论"
	rowConclusionLate  = "design-flow#迟到或重复的输入|对交办的事的结论"
	rowConclusionOther = "design-flow#输入的清单|对交办的事的结论"
)

// MatterID returns the identifier under which the architect is given e and
// names it in its conclusion: the number of the entry. The matters the task's
// state hands, 拆解 and 验收, are named by their origin.
func MatterID(e core.QueueEntry) string {
	if e.No == 0 {
		return string(e.Origin)
	}
	return fmt.Sprint(e.No)
}

// Rehand returns the writes that give e back to the architect of task after
// run returned a valid result that did not conclude it (design-flow "交给
// architect 的事和它的结论"): the entry stays in the queue, handed to the run
// so that the next resume says what was missing, the run is marked as one
// without a conclusion, which counts as a run without a valid result, and
// the architect counts as having returned. An entry that is not in the queue,
// such as the matter of 拆解 or 验收, is queued by this write. The caller
// passes the run that returned the result; a run marked twice is marked once.
// The mark that brings the runs marked to the limit of runs without a valid
// result records the stall that stops resuming the session, as returned
// says.
//
// The count differs from the design's, which counts the session's runs in a
// row and starts again after a retry (design-flow "上限和策略参数",
// "错误与失败语义"): the marks belong to the task and only a conclusion
// clears them. After a retry the count does not start again, and the limit
// here counts only the marks, not the runs without a valid result between
// them, so a row that mixes both kinds is undercounted.
func Rehand(s *core.Snapshot, task ids.ItemID, e core.QueueEntry, run ids.RunID) core.Fragment {
	e.Taken, e.HeldBack = run, nil
	return core.Fragment{Flow: append([]core.FlowWrite{core.QueueWrite{Task: task, Entry: e}}, returned(s, task, run)...)}
}

// returned returns the writes of a result that returned from the architect:
// the task record with run, when it is not zero, marked as not concluding,
// and without any mark when it is zero, the marks of the runs before it
// cleared. The runs marked, which are those since the last run that
// concluded, count as runs without a valid result (design-flow "核心数据结构",
// row 任务的引擎记录); when they reach the limit of such runs and the
// session is not at it yet, the no-valid-result stall about the run is
// recorded too (design-flow "启动、恢复和结束会话"). The runs without a
// result between them are not counted here: the rows of those runs count
// them with the session's count, which takes the marks.
func returned(s *core.Snapshot, task ids.ItemID, run ids.RunID) []core.FlowWrite {
	w := core.TaskRecordWrite{Task: task, ArchitectReturned: true}
	if run == "" {
		return []core.FlowWrite{w}
	}
	if t := s.Tasks[task]; t != nil {
		w.Unconcluded = slices.Clone(t.Unconcluded)
	}
	if !slices.Contains(w.Unconcluded, run) {
		w.Unconcluded = append(w.Unconcluded, run)
	}
	o := taskObject(task)
	if limit := s.ProjectView.Policy.Loops.InvalidResults; limit > 0 && len(w.Unconcluded) >= limit && !core.SessionAtLimit(s, o, port.SessionKindArchitect) {
		return []core.FlowWrite{w, core.StallWrite{Kind: flow.StallNoValidResult, Object: o, Run: run}}
	}
	return []core.FlowWrite{w}
}

type dispatcher struct{ matters *core.MatterRules }

var unitStates = []flow.UnitState{
	flow.UnitAwaitingPlan, flow.UnitPlanPending, flow.UnitAwaitingStart, flow.UnitImplementing,
	flow.UnitInReview, flow.UnitApproved, flow.UnitOnTrain, flow.UnitHandlingTrainReport, flow.UnitEnded,
}

// registerConclusions adds the one dispatcher of the conclusion on a matter
// to the unit table, 通 in eight states and 迟 in 已结束, and to the inputs
// outside the tables (design-flow "各状态通用的规定", "迟到或重复的输入",
// "交给 architect 的事和它的结论").
func registerConclusions(r *core.Rules) error {
	d := dispatcher{matters: &r.Matters}
	for _, st := range unitStates {
		where, row := core.WhereGeneral, rowConclusionUnit
		if st == flow.UnitEnded {
			where, row = core.WhereLate, rowConclusionLate
		}
		if err := r.Units.Add(inConclusion, st, where, row, d.rule(row, true, st == flow.UnitEnded)); err != nil {
			return err
		}
	}
	return r.Other.Add(inConclusion, rowConclusionOther, d.rule(rowConclusionOther, false, false))
}

func (d dispatcher) rule(row string, viaUnit, late bool) core.RegisterRule {
	return func(s *core.Snapshot, in core.Input, object core.ObjectRef) core.Plan {
		p := core.Plan{Row: row, Verdict: core.VerdictApply}
		r, a, ok := architectResult(in)
		if !ok {
			p.Verdict, p.Stall = core.VerdictStall, &core.StallNote{Detail: "the conclusion carries no architect result"}
			return p
		}
		task, unit := taskOf(object), ids.ItemID("")
		if viaUnit {
			unit = ids.ItemID(object.ID)
			u := s.Units[unit]
			if u == nil {
				p.Verdict = core.VerdictDiscard
				return p
			}
			task = u.Ledger.Task
		}
		t := s.Tasks[task]
		if t == nil || t.Ledger.Status.Ended() {
			return p
		}
		return d.conclude(s, in, p, task, unit, t, r.Run, a, late)
	}
}

// conclude is the dispatch: it finds the matter the conclusion is about,
// and either takes the entry out and gives the matter's rule its turn, holds
// the entry back, or gives it back to the architect. A run whose taking of
// an entry is recorded concludes that entry only; a conclusion naming
// another matter is none.
func (d dispatcher) conclude(s *core.Snapshot, in core.Input, p core.Plan, task, unit ids.ItemID, t *core.TaskView, run ids.RunID, a *kinds.ArchitectResult, late bool) core.Plan {
	c := a.Conclusion
	handed := takenBy(t, run)
	if unit != "" && handed != nil && len(handed.Units) > 0 && handed.Units[0] != unit {
		return p
	}
	var e core.QueueEntry
	var found bool
	if handed != nil {
		e, found = *handed, names(c.Matter, *handed)
	} else {
		e, found = matterOf(s, t, task, c.Matter, in.At)
	}
	if !found {
		if handed != nil {
			Rehand(s, task, *handed, run).AppendTo(&p)
		} else {
			p.Flow = append(p.Flow, returned(s, task, run)...)
		}
		return p
	}
	if late {
		if e.No != 0 {
			e.Taken = run
			p.Flow = append(p.Flow, Withdraw(task, e))
		}
		p.Flow = append(p.Flow, returned(s, task, "")...)
		return p
	}
	m, ok := d.matters.Lookup(e.Origin)
	if !ok {
		p.Verdict, p.Stall = core.VerdictStall, &core.StallNote{Detail: fmt.Sprintf("matter origin %s has no rule", e.Origin)}
		return p
	}
	p.Row = m.Row
	if pending, ok := raisedBy(s, task, run); ok || c.Outcome == kinds.OutcomeWaiting {
		e.Taken = ""
		e.HeldBack = &flow.HeldBack{Kind: flow.HeldBackQuestion, Ref: string(run)}
		if ok {
			e.HeldBack = &flow.HeldBack{Kind: flow.HeldBackPending, Ref: string(pending)}
		}
		p.Flow = append(append(p.Flow, core.QueueWrite{Task: task, Entry: e}), returned(s, task, "")...)
		return p
	}
	if !slices.Contains(m.Outcomes, c.Outcome) || lacks(e.Origin, c.Outcome, a) {
		Rehand(s, task, e, run).AppendTo(&p)
		return p
	}
	if e.No != 0 {
		e.Taken = run
		p.Flow = append(p.Flow, Withdraw(task, e))
	}
	releaseHolds(s, t, e, a, run).AppendTo(&p)
	rp := m.Rule(s, in, task, e, c)
	if rp.Verdict != "" && rp.Verdict != core.VerdictApply {
		rp.Row = m.Row
		return rp
	}
	core.Fragment{Ledger: rp.Ledger, Bound: rp.Bound, Flow: rp.Flow, Actions: rp.Actions}.AppendTo(&p)
	p.Flow = append(p.Flow, returned(s, task, "")...)
	return p
}

// takenBy returns the entry of t's queue the run took, nil when it took none.
func takenBy(t *core.TaskView, run ids.RunID) *core.QueueEntry {
	if i := slices.IndexFunc(t.Queue, func(e core.QueueEntry) bool { return e.Taken == run }); i >= 0 {
		return &t.Queue[i]
	}
	return nil
}

// matterOf finds the matter matter names, for a run whose taking of an
// entry is not recorded: an entry of the queue of the number, or the matter
// 拆解 or 验收 the task's state hands, which is an entry of its origin when
// one is queued and otherwise is made here. The entry may still be taken by
// an earlier run that did not conclude it, when the result of the start that
// handed it again is read after the conclusion.
func matterOf(s *core.Snapshot, t *core.TaskView, task ids.ItemID, matter string, at time.Time) (core.QueueEntry, bool) {
	for _, e := range t.Queue {
		if names(matter, e) {
			return e, true
		}
	}
	state, err := s.TaskState(task)
	for _, o := range []struct {
		origin flow.QueueOrigin
		state  flow.TaskState
	}{{flow.OriginDecompose, flow.TaskDecomposing}, {flow.OriginVerify, flow.TaskVerifying}} {
		if err == nil && matter == string(o.origin) && state == o.state {
			return core.QueueEntry{Origin: o.origin, Since: at}, true
		}
	}
	return core.QueueEntry{}, false
}

// names reports whether matter, as a conclusion names it, is e: its number,
// or the origin of an entry of 拆解 or 验收.
func names(matter string, e core.QueueEntry) bool {
	return matter == MatterID(e) || stateOrigin(e.Origin) && matter == string(e.Origin)
}

func stateOrigin(o flow.QueueOrigin) bool { return o == flow.OriginDecompose || o == flow.OriginVerify }

// lacks reports whether the outcome of the conclusion needs something the
// result does not carry: new units, or the verification conclusion. The
// conclusion is then missing (design-flow "交给 architect 的事和它的结论").
func lacks(origin flow.QueueOrigin, o kinds.Outcome, a *kinds.ArchitectResult) bool {
	switch {
	case origin != flow.OriginVerify && origin != flow.OriginReopenReason:
		return false
	case o == kinds.OutcomeAddUnits:
		return len(a.AddUnits) == 0
	case o == kinds.OutcomeVerify:
		v := a.Verification
		return v == nil || (v.Result != kinds.VerificationResultPassed && len(a.AddUnits) == 0)
	}
	return false
}

// raisedBy returns the first pending item run raised that is not answered or
// withdrawn, in the order they were raised, among those of the task and its
// units.
func raisedBy(s *core.Snapshot, task ids.ItemID, run ids.RunID) (ids.PendingID, bool) {
	var best *port.PendingValue
	consider := func(ps []port.PendingValue) {
		for i := range ps {
			p := &ps[i]
			if p.Raiser != run || p.Answered || p.Withdrawn {
				continue
			}
			if best == nil || p.RaisedAt.Before(best.RaisedAt) || (p.RaisedAt.Equal(best.RaisedAt) && p.ID < best.ID) {
				best = p
			}
		}
	}
	consider(s.Tasks[task].Ledger.Pendings)
	for _, u := range s.Units {
		if u.Ledger.Task == task {
			consider(u.Ledger.Pendings)
		}
	}
	if best == nil {
		return "", false
	}
	return best.ID, true
}

// The origins whose entries put a unit under a hold of reason
// awaiting-architect (design-flow "停下来的办法").
var holdingOrigins = []flow.QueueOrigin{flow.OriginEngineerStuck, flow.OriginWorkBranchGone, flow.OriginReviewPlanIssues}

// releaseHolds returns the writes that end the awaiting-architect holds on
// the units of e: released now, or, when the result carries plan changes, made
// to wait until those changes settle. A unit that another entry still awaits
// the architect for keeps its holds.
func releaseHolds(s *core.Snapshot, t *core.TaskView, e core.QueueEntry, a *kinds.ArchitectResult, run ids.RunID) core.Fragment {
	var changed []ids.ItemID
	for _, p := range a.Plans {
		if p.Unit != "" {
			changed = append(changed, p.Unit)
		}
	}
	if a.InterfaceList != nil {
		changed = append(changed, a.InterfaceList.Affected...)
	}
	by := byRun(run, "architect concluded the matter")
	var f core.Fragment
	for _, id := range e.Units {
		u := s.Units[id]
		if u == nil || slices.ContainsFunc(t.Queue, func(q core.QueueEntry) bool {
			return q.No != e.No && slices.Contains(holdingOrigins, q.Origin) && slices.Contains(q.Units, id)
		}) {
			continue
		}
		for _, h := range u.Ledger.Holds {
			switch {
			case h.ReleasedAt != nil || h.Reason != flow.HoldAwaitingArchitect.String():
			case len(changed) > 0:
				f.Ledger = append(f.Ledger, port.UpdateHold{Hold: h.ID, Awaiting: port.HoldAwaiting{Change: core.PlanChanges(changed)}, By: by})
			default:
				f.Ledger = append(f.Ledger, port.ReleaseHold{Hold: h.ID, By: by})
			}
		}
	}
	return f
}
