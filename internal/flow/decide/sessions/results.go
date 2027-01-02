package sessions

import (
	"slices"
	"strconv"
	"strings"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/decide/credentials"
	"github.com/wangzw/deepflow/internal/flow/decide/dispatch"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const nameStart core.TableInput = "启动、恢复和结束会话，其中启动和恢复另有没有名额、沙箱后端连不上和凭证取不到这几种没有启动，以及启动的结果未知"

const (
	rowStart              = "design-flow#输入的清单|启动、恢复和结束会话"
	causePlanCopyMismatch = string(flow.StallPlanCopyMismatch)
)

func registerResults(r *core.Rules) error {
	return r.Other.Add(nameStart, rowStart, startResults)
}

func startResults(s *core.Snapshot, in core.Input, o core.ObjectRef) core.Plan {
	switch p := in.Payload.(type) {
	case core.RunInput:
		if p.Outcome.Kind != port.OutcomeNotStarted {
			return stall(rowStart, "run outcome "+string(p.Outcome.Kind)+" is not a run that did not start")
		}
		plan := core.Plan{Row: rowStart, Verdict: core.VerdictApply}
		if o.Kind == core.ObjectProject {
			plan.Flow = []core.FlowWrite{core.DispatcherRunWrite{Run: p.Run, Processed: true}}
		}
		return plan
	case core.ActionResultInput:
		return actionResult(s, in, p, o)
	}
	return stall(rowStart, "input "+string(in.Kind)+" is neither a run outcome nor an action result")
}

func actionResult(s *core.Snapshot, in core.Input, p core.ActionResultInput, o core.ObjectRef) core.Plan {
	kind := p.Action.Kind
	if !kind.Props().StartsSession && kind != core.ActionEndSession {
		return stall(rowStart, "action "+string(kind)+" is not a session action")
	}
	plan := core.Plan{Row: rowStart, Verdict: core.VerdictApply}
	switch p.Outcome.Status {
	case core.StatusDone:
		if kind.Props().StartsSession {
			return started(s, p, o, plan)
		}
	case core.StatusFailed:
		if p.Outcome.Cause == causePlanCopyMismatch && !openStall(s, flow.StallPlanCopyMismatch, o) {
			plan.Flow = []core.FlowWrite{core.StallWrite{
				Kind: flow.StallPlanCopyMismatch, Object: o, Detail: "plan copy differs from the ledger's digest",
			}}
		}
	case core.StatusRetryLimit:
		plan.Flow = core.RetryLimitStall(in)
	case core.StatusCredentialsMissing:
		return stall(rowStart, "credentials missing for action "+string(kind))
	}
	return plan
}

func started(s *core.Snapshot, p core.ActionResultInput, o core.ObjectRef, plan core.Plan) core.Plan {
	st, err := core.DecodeSessionStarted(p.Outcome)
	if err != nil {
		return stall(rowStart, "data of the done start does not decode")
	}
	w, current := core.RunStarted(s, o, st.Purpose.Role(), st.Run)
	if current {
		plan.Flow = append(plan.Flow, w)
	}
	if o.Kind == core.ObjectProject && st.Run != s.ProjectView.ProcessedDispatcherRun {
		plan.Flow = append(plan.Flow, core.DispatcherRunWrite{Run: st.Run})
	}
	left := endedWithoutResult(s, st.Run)
	for _, c := range st.Carried {
		if left && (c.Kind == core.CarriedEngineerItem || !current && (c.Kind == core.CarriedQueueEntry ||
			c.Kind == core.CarriedMailboxEntry || c.Kind == core.CarriedDelivery)) {
			continue
		}
		plan.Flow = append(plan.Flow, carriedGone(s, o, st, c)...)
	}
	plan.Flow = append(plan.Flow, engineRecord(s, o, st)...)
	plan.Flow = append(plan.Flow, retakenStart(s, o, st)...)
	if openStall(s, flow.StallPlanCopyMismatch, o) {
		plan.Flow = append(plan.Flow, core.StallWrite{Kind: flow.StallPlanCopyMismatch, Object: o, Cleared: true})
	}
	plan.Flow = append(plan.Flow, dispatch.Succeeded(s, o, true)...)
	if core.RunShouldStop(s, o) && stillRunning(s, o, st) {
		plan.Actions = []core.Action{core.StopRunAction(s.Project, st.Session, st.Run)}
	}
	return plan
}

// stillRunning reports whether the run st began still runs: its outcome was
// not processed before the start's result, by the engine's run record of its
// role on o or the project's dispatcher run, and it has not ended.
func stillRunning(s *core.Snapshot, o core.ObjectRef, st core.SessionStarted) bool {
	if s.RunRecordOf(o, st.Purpose.Role()).Processed == st.Run ||
		o.Kind == core.ObjectProject && s.ProjectView.ProcessedDispatcherRun == st.Run {
		return false
	}
	r := s.Runs[st.Run]
	return r == nil || !r.Ended
}

// endedWithoutResult reports whether run has already ended without a valid
// result, so the work it was handed remains for the next resume.
func endedWithoutResult(s *core.Snapshot, run ids.RunID) bool {
	r := s.Runs[run]
	return r != nil && r.Ended && r.Outcome != nil && r.Outcome.Result == nil
}

func carriedGone(s *core.Snapshot, o core.ObjectRef, st core.SessionStarted, c core.CarriedItem) []core.FlowWrite {
	switch c.Kind {
	case core.CarriedEngineerItem:
		u := unitView(s, o)
		item := core.EngineerItem{Kind: c.Engineer, Since: c.Since}
		if u != nil && slices.ContainsFunc(u.Flow.ForEngineer, func(e core.EngineerItem) bool {
			return e.Kind == item.Kind && e.Since.Equal(item.Since)
		}) {
			return []core.FlowWrite{core.EngineerItemWrite{Unit: idOf(o), Item: item, Removed: true}}
		}
	case core.CarriedQueueEntry:
		if t := s.Tasks[idOf(o)]; o.Kind == core.ObjectTask && t != nil {
			if i := slices.IndexFunc(t.Queue, func(e core.QueueEntry) bool { return e.No == c.No && e.Taken == "" }); i >= 0 {
				e := t.Queue[i]
				e.Taken = st.Run
				return []core.FlowWrite{core.QueueWrite{Task: idOf(o), Entry: e}}
			}
		}
	case core.CarriedMailboxEntry:
		if t := s.Tasks[idOf(o)]; o.Kind == core.ObjectTask && t != nil {
			if i := slices.IndexFunc(t.Mailbox, func(e core.MailboxEntry) bool {
				return e.Kind == c.Mailbox && e.Since.Equal(c.Since)
			}); i >= 0 {
				return []core.FlowWrite{core.MailboxWrite{Task: idOf(o), Entry: t.Mailbox[i], Removed: true}}
			}
		}
	case core.CarriedDispatcherEntry:
		if i := slices.IndexFunc(s.ProjectView.DispatcherQueue, func(e core.DispatcherEntry) bool {
			return e.Running && e.Session == "" && carriesEntry(c, e)
		}); i >= 0 {
			e := s.ProjectView.DispatcherQueue[i]
			e.Session = st.Session
			return []core.FlowWrite{core.DispatcherWrite{Entry: e}}
		}
	case core.CarriedDelivery:
		for _, d := range deliveries(s, o) {
			if d.Kind == c.Delivery && d.Ref == c.Ref && !d.Delivered {
				d.Delivered, d.DeliveredRun = true, st.Run
				return []core.FlowWrite{core.DeliveryWrite{State: d, Item: idOf(o)}}
			}
		}
	}
	return nil
}

// engineRecord writes the unit's engine record once with the plan version a
// start of implementation handed and the credentials the run was not given,
// marked for the current plan version, and puts an entry into the
// architect's mailbox when a name was not marked for that version yet.
func engineRecord(s *core.Snapshot, o core.ObjectRef, st core.SessionStarted) []core.FlowWrite {
	u := unitView(s, o)
	if u == nil {
		return nil
	}
	rec := u.Flow.Engine
	handed := st.Purpose == core.PurposeEngineerImplement && st.PlanVersion != 0 && rec.HandedPlanVersion != st.PlanVersion
	if handed {
		rec.HandedPlanVersion = st.PlanVersion
	}
	rec, fresh := credentials.Withhold(rec, u.Ledger.Current, st.Withheld)
	var out []core.FlowWrite
	if handed || len(fresh) > 0 {
		out = append(out, core.EngineRecordWrite{Unit: idOf(o), Record: rec})
	}
	if len(fresh) > 0 {
		out = append(out, core.MailboxWrite{Task: u.Ledger.Task, Entry: core.MailboxEntry{
			Kind: flow.MailboxWithheldCredential, Units: []ids.ItemID{idOf(o)}, Since: s.Now,
		}})
	}
	return out
}

func retakenStart(s *core.Snapshot, o core.ObjectRef, st core.SessionStarted) []core.FlowWrite {
	u := unitView(s, o)
	if u == nil || st.Start == nil {
		return nil
	}
	var rec core.WorktreeRecord
	if u.Flow.Worktree != nil {
		rec = *u.Flow.Worktree
	}
	rec.StartCommit, rec.StartUnit = st.Start.Commit, st.Start.Source
	if rec.StartCommit == "" {
		rec.StartCommit = st.StartCommit
	}
	return []core.FlowWrite{core.WorktreeWrite{Unit: idOf(o), Record: rec}}
}

// carriesEntry reports whether c names dispatcher entry e: by e's number,
// or, for an entry the plan of the start formed, by "batches/" and e's batch
// numbers joined by commas.
func carriesEntry(c core.CarriedItem, e core.DispatcherEntry) bool {
	if c.No != 0 {
		return e.No == c.No
	}
	nos := make([]string, len(e.Batches))
	for i, no := range e.Batches {
		nos[i] = strconv.FormatInt(no, 10)
	}
	return c.Ref == "batches/"+strings.Join(nos, ",")
}

func idOf(o core.ObjectRef) ids.ItemID { return ids.ItemID(o.ID) }

func unitView(s *core.Snapshot, o core.ObjectRef) *core.UnitView {
	if o.Kind != core.ObjectUnit {
		return nil
	}
	return s.Units[idOf(o)]
}

func deliveries(s *core.Snapshot, o core.ObjectRef) []core.Delivery {
	switch o.Kind {
	case core.ObjectUnit:
		if u := s.Units[idOf(o)]; u != nil {
			return u.Flow.Deliveries
		}
	case core.ObjectTask:
		if t := s.Tasks[idOf(o)]; t != nil {
			return t.Deliveries
		}
	}
	return nil
}

func openStall(s *core.Snapshot, kind flow.StallKind, o core.ObjectRef) bool {
	return slices.ContainsFunc(s.ProjectView.Stalls, func(v core.StallView) bool {
		return v.Kind == kind && v.Object == o
	})
}
