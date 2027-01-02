package decidetest

import (
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// The inputs the task's stand-ins are registered for: the name in "输入的清单"
// of the results of starting, resuming and ending sessions, and the row of
// the task table the replies of an architect's result reach.
const (
	nameSessions core.TableInput = "启动、恢复和结束会话，其中启动和恢复另有没有名额、沙箱后端连不上和凭证取不到这几种没有启动，以及启动的结果未知"
	rowTold      core.TableInput = "用户对 architect 说的话"
)

// TaskStandInRow returns the row a stand-in's plans and next steps name,
// under a heading design-flow does not have, so no scenario counts it among
// the engine's rows.
func TaskStandInRow(name string) string { return "design-flow#decidetest|" + name }

// TaskStandIns adds to r, for the scenarios of a task (design-flow
// "任务的判定表"), a stand-in of each rule they reach that r does not have,
// each naming the row TaskStandInRow gives:
//
//   - in each state of a unit other than 已结束 with no next-step row, a
//     next step that waits, as the unit's own progression is not in the
//     scenarios;
//   - the rule of the results of starting, resuming and ending sessions: a
//     start of an architect that ended done hands the queue entry it carried
//     to the run it began, takes out the mailbox entries it carried and
//     records the answers, questions and user's words it carried as
//     delivered, the questions and words to that run, those still there;
//     any other result registers nothing;
//   - in each state of a task, the cell of 用户对 architect 说的话, which the
//     replies of every result of an architect reach: it registers nothing;
//   - the matter rules of 用户的话 and of engineer 的提问，别的 architect 的提问,
//     whose conclusion is a reply, after which nothing is done;
//   - TaskPrecondition as the precondition, when r has none.
//
// It returns the error of a registry that refuses a stand-in.
func TaskStandIns(r *core.Rules) error {
	wait := func(s *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
		return core.Next{Object: o, Row: TaskStandInRow("单元自己的推进"), Wait: "unit's own progression"}, true
	}
	var errs []error
	for _, st := range []flow.UnitState{
		flow.UnitAwaitingPlan, flow.UnitPlanPending, flow.UnitAwaitingStart, flow.UnitImplementing,
		flow.UnitInReview, flow.UnitApproved, flow.UnitOnTrain, flow.UnitHandlingTrainReport,
	} {
		if len(r.UnitNext.Rows(st)) == 0 {
			errs = append(errs, r.UnitNext.Add(st, 1, TaskStandInRow("单元自己的推进"), wait))
		}
	}
	if _, ok := r.Other.Lookup(nameSessions); !ok {
		errs = append(errs, r.Other.Add(nameSessions, TaskStandInRow("会话动作的结果"), sessionResults))
	}
	told := func(*core.Snapshot, core.Input, core.ObjectRef) core.Plan {
		return core.Plan{Row: TaskStandInRow(string(rowTold)), Verdict: core.VerdictApply}
	}
	for _, st := range []flow.TaskState{flow.TaskDecomposing, flow.TaskAwaitingUnits, flow.TaskVerifying, flow.TaskWithdrawing, flow.TaskEnded} {
		if _, ok := r.Tasks.Lookup(rowTold, st); !ok {
			errs = append(errs, r.Tasks.Add(rowTold, st, core.WhereOwn, TaskStandInRow(string(rowTold)), told))
		}
	}
	for origin, name := range map[flow.QueueOrigin]string{
		flow.OriginUserMessage: "用户的话",
		flow.OriginQuestion:    "engineer 的提问，别的 architect 的提问",
	} {
		if _, ok := r.Matters.Lookup(origin); ok {
			continue
		}
		row := TaskStandInRow(name)
		errs = append(errs, r.Matters.Add(origin, row, []kinds.Outcome{kinds.OutcomeReply},
			func(*core.Snapshot, core.Input, ids.ItemID, core.QueueEntry, kinds.Conclusion) core.Plan {
				return core.Plan{Row: row, Verdict: core.VerdictApply}
			}))
	}
	if _, ok := r.Precondition(); !ok {
		errs = append(errs, r.SetPrecondition(TaskPrecondition))
	}
	return errors.Join(errs...)
}

// sessionResults is the stand-in rule of the results of the session
// actions.
func sessionResults(s *core.Snapshot, in core.Input, _ core.ObjectRef) core.Plan {
	p := core.Plan{Row: TaskStandInRow("会话动作的结果"), Verdict: core.VerdictApply}
	r, ok := in.Payload.(core.ActionResultInput)
	if !ok || r.Action.Kind != core.ActionStartArchitect || r.Outcome.Status != core.StatusDone {
		return p
	}
	task := ids.ItemID(r.Action.Object.ID)
	t := s.Tasks[task]
	started, err := core.DecodeSessionStarted(r.Outcome)
	if err != nil || t == nil {
		p.Verdict, p.Stall = core.VerdictStall, &core.StallNote{Detail: "the start of an architect names no task or run"}
		return p
	}
	for _, c := range started.Carried {
		switch c.Kind {
		case core.CarriedQueueEntry:
			if i := slices.IndexFunc(t.Queue, func(e core.QueueEntry) bool { return e.No == c.No }); i >= 0 {
				e := t.Queue[i]
				e.Taken = started.Run
				p.Flow = append(p.Flow, core.QueueWrite{Task: task, Entry: e})
			}
		case core.CarriedMailboxEntry:
			if i := slices.IndexFunc(t.Mailbox, func(m core.MailboxEntry) bool { return m.Kind == c.Mailbox && m.Since.Equal(c.Since) }); i >= 0 {
				p.Flow = append(p.Flow, core.MailboxWrite{Task: task, Entry: t.Mailbox[i], Removed: true})
			}
		case core.CarriedDelivery:
			if i := slices.IndexFunc(t.Deliveries, func(d core.Delivery) bool { return d.Kind == c.Delivery && d.Ref == c.Ref && !d.Delivered }); i >= 0 {
				d := t.Deliveries[i]
				d.Delivered = true
				if d.Kind != core.DeliveryAnswer {
					d.DeliveredRun = started.Run
				}
				p.Flow = append(p.Flow, core.DeliveryWrite{State: d, Item: task})
			}
		}
	}
	return p
}

// TaskPrecondition is the precondition the scenarios of a task use while the
// rules register none: StandInPrecondition, and for a task also no
// unfinished advancing action of it and no run of its architect
// (design-flow "处理一条输入", "任务的判定表").
func TaskPrecondition(s *core.Snapshot, object core.ObjectRef, k core.ActionKind) bool {
	if !StandInPrecondition(s, object, k) {
		return false
	}
	t := s.Tasks[ids.ItemID(object.ID)]
	return object.Kind != core.ObjectTask || t == nil ||
		t.Advancing == nil && t.Run != flow.RunRunning && t.Run != flow.RunStopRequested
}

// TaskRecheck returns the re-check of a start of a task's architect the
// scenarios use in place of the start handler's: the start is due while the
// task's next step on r, read with the task's own unfinished advancing
// action left out, records an action of the start's kind for the same
// purpose (core.Action.For). A start about another object is an error.
func TaskRecheck(r *core.Rules) func(*core.Snapshot, core.Action) (bool, error) {
	return func(s *core.Snapshot, a core.Action) (bool, error) {
		id := ids.ItemID(a.Object.ID)
		t := s.Tasks[id]
		if a.Object.Kind != core.ObjectTask || t == nil {
			return false, fmt.Errorf("decidetest: no re-check of %s about %s %s", a.Kind, a.Object.Kind, a.Object.ID)
		}
		v := *t
		v.Advancing = nil
		c := *s
		c.Tasks = maps.Clone(s.Tasks)
		c.Tasks[id] = &v
		n, ok, err := r.NextStep(&c, a.Object)
		return ok && n.Action != nil && n.Action.Kind == a.Kind && n.Action.For == a.For, err
	}
}

// UnitEnds returns the source of the ends of the project's units that have
// not ended, as their own progression would bring them: for each such unit,
// in identifier order, an event that records on the world's ledger that the
// unit completed. The changes of the ledger the write appends are read as
// the ledger's stream.
func UnitEnds() modelcheck.Source {
	by := port.By{Registrant: port.Registrant{Kind: port.RegistrantKindEngine}, Reason: "the unit's own progression ended it"}
	return modelcheck.Source{Name: "unit ends", Events: func(w *modelcheck.World) []modelcheck.Event {
		var out []modelcheck.Event
		for _, id := range slices.Sorted(maps.Keys(w.Snapshot.Units)) {
			if u := w.Snapshot.Units[id]; u.Ledger.Project != w.Snapshot.Project || u.Ledger.Status.Ended() {
				continue
			}
			out = append(out, modelcheck.Event{Label: "unit " + string(id) + " ends", Apply: func(w *modelcheck.World) ([]core.Input, error) {
				_, err := w.WriteLedger(port.RecordEvent{Item: id, Payload: port.Completed{}, By: by})
				return nil, err
			}})
		}
		return out
	}}
}
