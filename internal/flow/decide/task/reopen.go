package task

import (
	"fmt"
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Reopen returns the writes that reopen an ended task on behalf of by: the
// ledger's reopened event, the task's record written as not returned, so the
// task starts again from 拆解中, and the action that reopens its issue when it
// has one (design-flow "任务的判定表", rows 重开任务 and the inputs that
// reopen an ended task). The caller queues the reason and checks whether the
// requirement is withdrawn. Matter rules run after the earlier routes of the
// input, on the snapshot they left, so a caller in a matter rule sees the
// task as that input's earlier routes made it.
func Reopen(s *core.Snapshot, task ids.ItemID, by port.By) core.Fragment {
	f := core.Fragment{
		Ledger: []port.LedgerWrite{port.RecordEvent{Item: task, Payload: port.Reopened{}, By: by}},
		Flow:   []core.FlowWrite{core.TaskRecordWrite{Task: task, ArchitectReturned: false}},
	}
	if t := s.Tasks[task]; t != nil && t.Ledger.Issue != nil {
		f.Actions = append(f.Actions, core.Action{
			Kind: core.ActionReopenTaskIssue, Project: s.Project, Object: taskObject(task),
			Key: ids.IdempotencyKey("reopen-task-issue/" + string(task) + "/" + fmt.Sprint(t.Ledger.StatusSince.UnixNano())),
		})
	}
	return f
}

var reopening = []flow.QueueOrigin{
	flow.OriginFaultFix, flow.OriginLandedContentGone, flow.OriginReportConclusion,
	flow.OriginReportCompletion, flow.OriginExternalActionConsent, flow.OriginReopenReason,
}

// ReopenedFor reports whether task was reopened for the entry e, the reading
// of design-flow "交给 architect 的事和它的结论" 任务是为此重开的: the task was
// reopened, e is of an origin that reopens an ended task, and e is the oldest
// entry of such an origin in the queue. Matter rules run after the earlier
// routes of the input, so the answer reads the snapshot those routes left.
//
// The match is an approximation by time: the snapshot cannot tell which
// reopening an entry belongs to. Once the first such entry is settled, a later
// entry of the same kind may be judged wrongly.
func ReopenedFor(s *core.Snapshot, task ids.ItemID, e core.QueueEntry) bool {
	t := s.Tasks[task]
	if t == nil || !t.Ledger.Reopened || t.Ledger.Status.Ended() || !slices.Contains(reopening, e.Origin) {
		return false
	}
	for _, q := range t.Queue {
		if slices.Contains(reopening, q.Origin) && (q.Since.Before(e.Since) || (q.Since.Equal(e.Since) && q.No < e.No)) {
			return false
		}
	}
	return true
}
