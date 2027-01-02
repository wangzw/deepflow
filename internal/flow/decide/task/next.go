package task

import (
	"fmt"
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// The reasons a task or unit waits, as the rows of design-flow "任务的判定表"
// and "单元的下一步" name them.
const (
	WaitUnitsEnd       core.WaitReason = "units-end"
	WaitUnitChanges    core.WaitReason = "unit-changes"
	WaitHoldReleased   core.WaitReason = "hold-released"
	WaitAnswer         core.WaitReason = "answer-or-hold-released"
	WaitEndNotAllowed  core.WaitReason = "end-not-allowed"
	WaitPlanDependency core.WaitReason = "plan-dependency"
	WaitPlanQueued     core.WaitReason = "write-plan-queued"
	// WaitArchitectAtLimit: the architect's session reached the limit of
	// runs without a valid result (design-flow "启动、恢复和结束会话").
	WaitArchitectAtLimit core.WaitReason = "architect-at-limit"
)

// The ledger's reasons for closing a task's issue, in the action's For.
const (
	ForCompleted  = "completed"
	ForNotPlanned = "not-planned"
)

type queueView struct {
	takeable []Ordered
	held     bool
	stale    []core.QueueEntry
}

// viewOf splits the queue of task, in the order it is taken, into the entries
// that may be taken, whether any is held back, and the entries that are taken
// out instead because what they ask for is done (design-flow "任务的推进",
// "轮到取写计划这件事时").
func viewOf(s *core.Snapshot, task ids.ItemID) queueView {
	var v queueView
	for _, o := range Order(s, task) {
		switch {
		case o.HeldBack != nil:
			v.held = true
		case stale(s, o.Entry):
			v.stale = append(v.stale, o.Entry)
		default:
			v.takeable = append(v.takeable, o)
		}
	}
	return v
}

func stale(s *core.Snapshot, e core.QueueEntry) bool {
	if e.Taken != "" {
		return false
	}
	switch e.Origin {
	case flow.OriginWritePlan:
		for _, id := range e.Units {
			if u := s.Units[id]; u != nil {
				state, err := s.UnitState(id)
				return err == nil && (state != flow.UnitAwaitingPlan || planDependencyUnmet(u))
			}
		}
	case flow.OriginNewPlanAfterHalt:
		known := false
		for _, id := range e.Units {
			if u := s.Units[id]; u != nil {
				known = true
				if slices.ContainsFunc(u.Ledger.Holds, func(h port.Hold) bool {
					return h.ReleasedAt == nil && h.Reason == flow.HoldHalted.String()
				}) {
					return false
				}
			}
		}
		return known
	}
	return false
}

func planDependencyUnmet(u *core.UnitView) bool {
	return slices.ContainsFunc(u.Ledger.Dependencies, func(d port.DependencyValue) bool {
		return d.Dependency.Blocks == port.BlocksPlan && d.Value != port.ConstraintValueMet
	})
}

// withStale adds the withdrawal of v's stale entries to n. They go with the
// action when n has one, and otherwise only when the row may act at all.
func (v queueView) withStale(s *core.Snapshot, task ids.ItemID, n core.Next) core.Next {
	if len(v.stale) == 0 || (n.Action == nil && !open(s, task)) {
		return n
	}
	for _, e := range v.stale {
		n.Flow = append(n.Flow, Withdraw(task, e))
	}
	return n
}

// open reports whether the premise before the table of design-flow "任务的判定表"
// holds for a row that waits: the architect is idle, nothing pauses the task
// or the project, and dispatch is not stopped.
func open(s *core.Snapshot, task ids.ItemID) bool {
	t := s.Tasks[task]
	return t != nil && idle(t) && s.ProjectView.PausedSince == nil &&
		!core.UserPaused(s, taskObject(task)) && core.DispatchAllows(s, taskObject(task), core.ActionStartArchitect)
}

func next(task ids.ItemID, row string) core.Next {
	return core.Next{Object: taskObject(task), Row: rowTask + row}
}

func taskOf(object core.ObjectRef) ids.ItemID { return ids.ItemID(object.ID) }

func unitsEnded(t *core.TaskView) bool {
	return !slices.ContainsFunc(t.Ledger.Units, func(u port.ItemInfo) bool { return !u.Status.Ended() })
}

// withdrawnEnds is row 1 of the table of states: a withdrawn task with no
// unit left and an architect that is not running ends as cancelled.
func withdrawnEnds(s *core.Snapshot, object core.ObjectRef) (core.Next, bool) {
	task := taskOf(object)
	t := s.Tasks[task]
	if t == nil || !idle(t) || !unitsEnded(t) {
		return core.Next{}, false
	}
	return endStep(s, task, true), true
}

// withdrawnWaits is row 2: a withdrawn task waits for its units to end.
func withdrawnWaits(s *core.Snapshot, object core.ObjectRef) (core.Next, bool) {
	n := next(taskOf(object), "撤回中")
	n.Wait = WaitUnitsEnd
	return n, true
}

// endStep returns the step that ends task in the ledger, as cancelled by row
// 1 or as completed by row 8, and closes out after it: the issue, the architect's session, the
// queue, the mailbox and the task's record. A cancellation while the project
// is paused keeps the record and leaves the close-out to the resume (design-flow
// "任务的判定表", row 暂停和恢复项目).
func endStep(s *core.Snapshot, task ids.ItemID, cancelled bool) core.Next {
	row, reason, payload, forText := "验收中", "task completed", port.EventPayload(port.Completed{}), ForCompleted
	if cancelled {
		row, reason, payload, forText = "撤回中", "task cancelled", port.Cancelled{}, ForNotPlanned
	}
	n := next(task, row)
	n.Ledger = []port.LedgerWrite{port.RecordEvent{
		Item: task, Payload: payload,
		By: port.By{Registrant: port.Registrant{Kind: port.RegistrantKindEngine}, Reason: reason},
	}}
	if cancelled && s.ProjectView.PausedSince != nil {
		return n
	}
	t := s.Tasks[task]
	for _, e := range t.Queue {
		n.Flow = append(n.Flow, Withdraw(task, e))
	}
	for _, m := range t.Mailbox {
		n.Flow = append(n.Flow, core.MailboxWrite{Task: task, Entry: m, Removed: true})
	}
	n.Flow = append(n.Flow, core.TaskRecordWrite{Task: task, Ended: true})
	if t.Ledger.Issue != nil {
		n.Actions = append(n.Actions, core.Action{
			Kind: core.ActionCloseTaskIssue, Project: s.Project, Object: taskObject(task),
			Key: ids.IdempotencyKey("close-task-issue/" + string(task) + "/" + fmt.Sprint(t.Ledger.StatusSince.UnixNano())),
			For: forText,
		})
	}
	if id, ok := architectSession(s, task); ok {
		n.Actions = append(n.Actions, core.EndSessionAction(s.Project, id))
	}
	return n
}

// takeFirst is row 3: the first entry of the queue that is not held back is
// handed to the architect, which is resumed for it.
func takeFirst(s *core.Snapshot, object core.ObjectRef) (core.Next, bool) {
	task := taskOf(object)
	v := viewOf(s, task)
	if len(v.takeable) == 0 {
		return core.Next{}, false
	}
	e := v.takeable[0].Entry
	b := brief(s, task, e.Origin, &e)
	a, ok := startAction(s, task, b, entryFor(e))
	if !ok {
		return core.Next{}, false
	}
	return v.withStale(s, task, resume(s, task, "拆解中、等单元、验收中", a, b.Session)), true
}

// resume returns the step of row that records a, the start of task's
// architect for session. When the session's runs without a valid result in
// a row have reached the limit and no no-valid-result stall about the task
// is open, the step records that stall about the session's latest run and
// waits instead (design-flow "启动、恢复和结束会话"). The line reads the
// snapshot of a next step after the input's writes, so the count takes in
// the run a conclusion has just marked as not concluding (design-flow "交给
// architect 的事和它的结论").
func resume(s *core.Snapshot, task ids.ItemID, row string, a core.Action, session ids.SessionID) core.Next {
	n, o := next(task, row), taskObject(task)
	if v := s.Sessions[session]; v != nil {
		if limit := s.ProjectView.Policy.Loops.InvalidResults; limit > 0 && v.InvalidRuns >= limit && !core.SessionAtLimit(s, o, port.SessionKindArchitect) {
			n.Wait = WaitArchitectAtLimit
			n.Flow = []core.FlowWrite{core.StallWrite{Kind: flow.StallNoValidResult, Object: o, Run: v.Latest}}
			return n
		}
	}
	n.Action = &a
	return n
}

// startDecompose is row 4: a task still to be decomposed has its architect
// started, or resumed when it has a session.
func startDecompose(s *core.Snapshot, object core.ObjectRef) (core.Next, bool) {
	return startFor(s, object, flow.OriginDecompose, "拆解中")
}

// resumeVerify is row 9: the architect is resumed to verify the task.
func resumeVerify(s *core.Snapshot, object core.ObjectRef) (core.Next, bool) {
	return startFor(s, object, flow.OriginVerify, "验收中")
}

func startFor(s *core.Snapshot, object core.ObjectRef, origin flow.QueueOrigin, row string) (core.Next, bool) {
	task := taskOf(object)
	b := brief(s, task, origin, nil)
	a, ok := startAction(s, task, b, string(origin))
	if !ok {
		return core.Next{}, false
	}
	return viewOf(s, task).withStale(s, task, resume(s, task, row, a, b.Session)), true
}

// awaitUnits is row 5: a task awaiting its units waits for them to change.
func awaitUnits(s *core.Snapshot, object core.ObjectRef) (core.Next, bool) {
	task := taskOf(object)
	n := next(task, "等单元")
	n.Wait = WaitUnitChanges
	return viewOf(s, task).withStale(s, task, n), true
}

// awaitHold is row 6: a verifying task with a hold for the iteration limit or
// a pending item waits for the hold's release.
func awaitHold(s *core.Snapshot, object core.ObjectRef) (core.Next, bool) {
	task := taskOf(object)
	t := s.Tasks[task]
	if t == nil || !slices.ContainsFunc(t.Ledger.Holds, func(h port.Hold) bool {
		return h.ReleasedAt == nil && (h.Reason == flow.HoldIterationLimit.String() || h.Reason == flow.HoldAwaitingPending.String())
	}) {
		return core.Next{}, false
	}
	n := next(task, "验收中")
	n.Wait = WaitHoldReleased
	return viewOf(s, task).withStale(s, task, n), true
}

// awaitAnswer is row 7: a verifying task waits while a question of its
// architect has no answer yet, a pending item its architect raised has none,
// or its queue has an entry held back. A question the architect waits on
// holds back the entry it was handling; one whose answer came is still
// without it while the answer is held for the answering side's plan change.
func awaitAnswer(s *core.Snapshot, object core.ObjectRef) (core.Next, bool) {
	task := taskOf(object)
	v := viewOf(s, task)
	if !v.held && !architectPending(s, task) && !answerHeld(s.Tasks[task]) {
		return core.Next{}, false
	}
	n := next(task, "验收中")
	n.Wait = WaitAnswer
	return v.withStale(s, task, n), true
}

// answerHeld reports whether an answer to a question of t's architect is
// held for the plan change the answering side returned with it.
func answerHeld(t *core.TaskView) bool {
	return t != nil && slices.ContainsFunc(t.Deliveries, func(d core.Delivery) bool {
		return d.Kind == core.DeliveryAnswer && d.Held && !d.Delivered
	})
}

// architectPending reports whether a pending item the architect of task
// raised has no answer yet, on the task or one of its units.
func architectPending(s *core.Snapshot, task ids.ItemID) bool {
	t := s.Tasks[task]
	if t == nil {
		return false
	}
	pendings := slices.Clone(t.Ledger.Pendings)
	for _, info := range t.Ledger.Units {
		if u := s.Units[info.ID]; u != nil {
			pendings = append(pendings, u.Ledger.Pendings...)
		}
	}
	return slices.ContainsFunc(pendings, func(p port.PendingValue) bool {
		if p.Answered || p.Withdrawn {
			return false
		}
		r := s.Runs[p.Raiser]
		if r == nil {
			return false
		}
		sv := s.Sessions[r.Session]
		return sv != nil && sv.Role == port.SessionKindArchitect && sv.Object == taskObject(task)
	})
}

// endVerified is row 8: the task ends as completed when it needs no
// verification, or is verified and declared to have no more units.
func endVerified(s *core.Snapshot, object core.ObjectRef) (core.Next, bool) {
	task := taskOf(object)
	t := s.Tasks[task]
	if t == nil || (!needsNoVerification(s, t) && !verifiedDone(t)) {
		return core.Next{}, false
	}
	if !EndAllowed(s, task) {
		n := next(task, "验收中")
		n.Wait = WaitEndNotAllowed
		return n, true
	}
	return endStep(s, task, false), true
}

func verifiedDone(t *core.TaskView) bool {
	return t.Ledger.NoMoreUnits && t.Ledger.Verification != nil && *t.Ledger.Verification
}

// needsNoVerification reports the condition that ends a task without
// verification: one theme unit that was not cancelled, the statement that no
// units follow, and no pending item the architect raised. The premise that
// the architect is idle and the queue empty is the row's own.
func needsNoVerification(s *core.Snapshot, t *core.TaskView) bool {
	if !t.Ledger.NoMoreUnits || architectPending(s, t.Ledger.ID) {
		return false
	}
	themes := 0
	for _, info := range t.Ledger.Units {
		u := s.Units[info.ID]
		if u == nil {
			return false
		}
		if u.Ledger.Theme && info.Status != port.StatusCancelled {
			themes++
		}
	}
	return themes == 1
}

// replyOnly is row 10: the architect of an ended task is resumed only to
// answer the questions and the user's words it has not got. Its session must
// have ended first: a run begun while the end of the session is not done
// makes agent refuse to end it.
func replyOnly(s *core.Snapshot, object core.ObjectRef) (core.Next, bool) {
	task := taskOf(object)
	t := s.Tasks[task]
	if t == nil {
		return core.Next{}, false
	}
	if _, live := architectSession(s, task); live {
		return core.Next{}, false
	}
	var pending []core.Delivery
	for _, d := range t.Deliveries {
		if (d.Kind == core.DeliveryQuestion || d.Kind == core.DeliveryWords) && !d.Delivered && !d.Answered {
			pending = append(pending, d)
		}
	}
	session, ok := lastArchitectSession(s, task)
	if len(pending) == 0 || !ok {
		return core.Next{}, false
	}
	a, ok := startAction(s, task, replyOnlyBrief(s, task, session, pending), "reply-only")
	if !ok {
		return core.Next{}, false
	}
	return resume(s, task, "已结束", a, session), true
}

// awaitPlanDependency is row 1 of a unit awaiting its plan: a dependency that
// limits writing the plan is not met.
func awaitPlanDependency(s *core.Snapshot, object core.ObjectRef) (core.Next, bool) {
	u := s.Units[ids.ItemID(object.ID)]
	if u == nil || !planDependencyUnmet(u) {
		return core.Next{}, false
	}
	return core.Next{Object: object, Row: rowUnit, Wait: WaitPlanDependency}, true
}

// queueWritePlan is row 2: writing the plan goes into the queue of the unit's
// architect, once (design-flow "单元的下一步").
func queueWritePlan(s *core.Snapshot, object core.ObjectRef) (core.Next, bool) {
	u := s.Units[ids.ItemID(object.ID)]
	if u == nil || s.Tasks[u.Ledger.Task] == nil {
		return core.Next{}, false
	}
	n := core.Next{Object: object, Row: rowUnit, Wait: WaitPlanQueued}
	e := core.QueueEntry{Origin: flow.OriginWritePlan, Units: []ids.ItemID{u.Ledger.ID}, Since: s.Now}
	if w, ok := Enqueue(s, u.Ledger.Task, e); ok {
		n.Queue = []core.QueueWrite{w}
	}
	return n, true
}
