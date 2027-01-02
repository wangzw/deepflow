package task

import (
	"fmt"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// The reasons a resume of the architect states in its brief
// (design-flow "任务的判定表", row architect 已经停下, and "交给 architect
// 的事和它的结论").
const (
	// ReasonStopped says the run that was handling the matter stopped.
	ReasonStopped = "previous-run-stopped"
	// ReasonUnconcluded says the run that was handling the matter returned
	// without concluding it.
	ReasonUnconcluded = "conclusion-missing"
)

// missingMaterial names the material that tells the architect what the
// conclusion of the run that was handling the matter lacked.
const missingMaterial = "conclusion-missing.md"

func taskObject(task ids.ItemID) core.ObjectRef {
	return core.ObjectRef{Kind: core.ObjectTask, ID: string(task)}
}

// architectSession returns the architect's session of task that has not
// ended, and false when there is none.
func architectSession(s *core.Snapshot, task ids.ItemID) (ids.SessionID, bool) {
	id, _, ok := s.SessionOf(taskObject(task), port.SessionKindArchitect)
	return id, ok
}

// lastArchitectSession returns the newest architect session of task, ended
// or not, for the reply-only resume of an ended task.
func lastArchitectSession(s *core.Snapshot, task ids.ItemID) (ids.SessionID, bool) {
	if id, ok := architectSession(s, task); ok {
		return id, true
	}
	var (
		best   ids.SessionID
		bestAt int64
		found  bool
	)
	for id, v := range s.Sessions {
		if v == nil || v.Role != port.SessionKindArchitect || v.Object != taskObject(task) {
			continue
		}
		var at int64
		if r := s.Runs[v.Latest]; r != nil {
			at = r.StartedAt.UnixNano()
		}
		if !found || at > bestAt || (at == bestAt && id > best) {
			best, bestAt, found = id, at, true
		}
	}
	return best, found
}

// brief returns the brief of a start of the architect of task for matter and
// origin: the session to resume, when the task has one, and what the start
// carries, the mailbox and the undelivered answers of the task among it
// (design-flow "提问、答复、队列和信箱", "启动、恢复和结束会话"). Matter is
// the origin's text; the entry, when there is one, goes into Carried, and
// what the conclusion of the run that took it lacked, when that run is the
// last one marked as not concluding, into Materials (design-flow "交给
// architect 的事和它的结论").
func brief(s *core.Snapshot, task ids.ItemID, origin flow.QueueOrigin, e *core.QueueEntry) core.SessionBrief {
	b := core.SessionBrief{
		Purpose:  core.PurposeArchitectWork,
		Checkout: true,
		Matter:   string(origin),
		Origin:   origin,
	}
	if id, ok := architectSession(s, task); ok {
		b.Session = id
	} else {
		b.First = true
	}
	if e != nil {
		b.Units, b.Ref, b.Reason = e.Units, e.Ref, reasonOf(s, *e)
		b.Carried = append(b.Carried, core.CarriedItem{Kind: core.CarriedQueueEntry, No: e.No})
	}
	if t := s.Tasks[task]; t != nil {
		if n := len(t.Unconcluded); e != nil && n > 0 && t.Unconcluded[n-1] == e.Taken && t.Missing != "" {
			b.Materials = append(b.Materials, core.Material{Name: missingMaterial, Text: t.Missing})
		}
		for _, m := range t.Mailbox {
			b.Carried = append(b.Carried, core.CarriedItem{Kind: core.CarriedMailboxEntry, Mailbox: m.Kind, Since: m.Since})
		}
		for _, d := range t.Deliveries {
			if d.Kind == core.DeliveryAnswer && !d.Delivered && !d.Held {
				b.Carried = append(b.Carried, core.CarriedItem{Kind: core.CarriedDelivery, Delivery: d.Kind, Ref: d.Ref})
			}
		}
	}
	return b
}

// reasonOf returns why the run that took e did not finish it, empty for an
// entry no run took.
func reasonOf(s *core.Snapshot, e core.QueueEntry) string {
	if e.Taken == "" {
		return ""
	}
	if r := s.Runs[e.Taken]; r != nil && r.Outcome != nil && r.Outcome.Kind == port.OutcomeStopped {
		return ReasonStopped
	}
	return ReasonUnconcluded
}

// replyOnlyBrief returns the brief of the resume that only answers the
// questions and the user's words an ended task's architect has not got yet
// (design-flow "任务的判定表", row 已结束).
func replyOnlyBrief(s *core.Snapshot, task ids.ItemID, session ids.SessionID, pending []core.Delivery) core.SessionBrief {
	b := core.SessionBrief{
		Purpose:        core.PurposeArchitectReplyOnly,
		Session:        session,
		Checkout:       true,
		EndedArchitect: port.EndedArchitectReplyOnly,
	}
	for _, d := range pending {
		b.Carried = append(b.Carried, core.CarriedItem{Kind: core.CarriedDelivery, Delivery: d.Kind, Ref: d.Ref})
	}
	return b
}

// startAction returns the advancing action that starts or resumes the
// architect of task with b, for what; its key is the task's next in the
// sequence of its advancing actions. It returns false when b does not
// encode.
func startAction(s *core.Snapshot, task ids.ItemID, b core.SessionBrief, what string) (core.Action, bool) {
	payload, err := core.EncodeSessionBrief(b)
	if err != nil {
		return core.Action{}, false
	}
	obj := taskObject(task)
	return core.Action{
		Kind:    core.ActionStartArchitect,
		Project: s.Project,
		Object:  obj,
		Key:     s.NextAdvanceKey(core.ActionStartArchitect, obj),
		For:     what,
		Payload: payload,
	}, true
}

// entryFor names what a start for e is for: the origin and the number of the
// entry, so a start for another entry is not the same step.
func entryFor(e core.QueueEntry) string {
	return string(e.Origin) + "/" + fmt.Sprint(e.No)
}
