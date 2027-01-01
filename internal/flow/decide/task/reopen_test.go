package task_test

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/task"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// TestTaskReopen checks the fragment that reopens a task, with and without
// an issue, and that it is valid in a plan.
func TestTaskReopen(t *testing.T) {
	by := port.By{Registrant: port.Registrant{Kind: port.RegistrantKindEngine}, Reason: "reopen"}
	for _, issue := range []bool{false, true} {
		s := taskSnap(flow.TaskEnded, []coretest.TaskEdit{func(tv *core.TaskView) {
			if issue {
				tv.Ledger.Issue = &port.IssueRef{}
			}
		}})
		f := task.Reopen(s, theTask, by)
		if ev, ok := f.Ledger[0].(port.RecordEvent); !ok || ev.Payload != (port.Reopened{}) || ev.By != by {
			t.Errorf("ledger %+v", f.Ledger)
		}
		if len(f.Flow) != 1 || !reflect.DeepEqual(f.Flow[0], core.FlowWrite(core.TaskRecordWrite{Task: theTask})) {
			t.Errorf("flow %+v", f.Flow)
		}
		if got := len(f.Actions) == 1 && f.Actions[0].Kind == core.ActionReopenTaskIssue; got != issue {
			t.Errorf("issue %v: actions %+v", issue, f.Actions)
		}
		p := core.Plan{Row: "design-flow#任务的判定表|重开任务", Verdict: core.VerdictApply}
		f.AppendTo(&p)
		if err := p.Validate(); err != nil {
			t.Errorf("Validate: %v", err)
		}
	}
}

// TestTaskReopenedFor checks when a task counts as reopened for an entry.
func TestTaskReopenedFor(t *testing.T) {
	first := entry(1, flow.OriginReportConclusion, 1, unitA)
	later := entry(2, flow.OriginReportCompletion, 2, unitA)
	other := entry(3, flow.OriginQuestion, 0, unitA)
	reopened := func(tv *core.TaskView) { tv.Ledger.Reopened = true; tv.Queue = []core.QueueEntry{other, later, first} }
	s := taskSnap(flow.TaskDecomposing, []coretest.TaskEdit{reopened})
	for _, tc := range []struct {
		name string
		e    core.QueueEntry
		want bool
	}{{"oldest reopening entry", first, true}, {"a later one", later, false}, {"an origin that does not reopen", other, false}} {
		if got := task.ReopenedFor(s, theTask, tc.e); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
	}
	never := taskSnap(flow.TaskDecomposing, []coretest.TaskEdit{func(tv *core.TaskView) { tv.Queue = []core.QueueEntry{first} }})
	if task.ReopenedFor(never, theTask, first) {
		t.Error("a task never reopened")
	}
}

// TestTaskReopenActionKey checks that the key of the action that reopens the
// issue names the task and the time its status began, so that two reopenings
// of one task, and reopenings of two tasks, do not share a key.
func TestTaskReopenActionKey(t *testing.T) {
	by := port.By{Registrant: port.Registrant{Kind: port.RegistrantKindEngine}, Reason: "reopen"}
	key := func(id ids.ItemID, since int) ids.IdempotencyKey {
		s := taskSnap(flow.TaskEnded, []coretest.TaskEdit{func(tv *core.TaskView) {
			tv.Ledger.Issue = &port.IssueRef{}
			tv.Ledger.StatusSince = at(since)
		}})
		s.Tasks[id] = s.Tasks[theTask]
		f := task.Reopen(s, id, by)
		if len(f.Actions) != 1 {
			t.Fatalf("actions %+v", f.Actions)
		}
		return f.Actions[0].Key
	}
	want := ids.IdempotencyKey("reopen-task-issue/" + string(theTask) + "/" + fmt.Sprint(at(7).UnixNano()))
	if got := key(theTask, 7); got != want {
		t.Errorf("key %q, want %q", got, want)
	}
	if key(theTask, 7) == key(theTask, 8) {
		t.Error("two reopenings of a task at different times share a key")
	}
	if key(unitA, 7) == key(theTask, 7) {
		t.Error("two tasks share a key")
	}
}

// TestTaskReopenUnknownTask checks that reopening a task the snapshot does not
// hold still returns the ledger and flow writes and no action.
func TestTaskReopenUnknownTask(t *testing.T) {
	by := port.By{Registrant: port.Registrant{Kind: port.RegistrantKindEngine}, Reason: "reopen"}
	f := task.Reopen(taskSnap(flow.TaskEnded, nil), unitA, by)
	if len(f.Ledger) != 1 || len(f.Flow) != 1 || len(f.Actions) != 0 {
		t.Errorf("fragment %+v", f)
	}
}

// TestTaskReopenedForBoundaries checks the conditions the oldest-entry test
// leaves out: a task that is gone or ended, entries queued at the same time,
// and every origin that reopens a task.
func TestTaskReopenedForBoundaries(t *testing.T) {
	reopened := func(q ...core.QueueEntry) coretest.TaskEdit {
		return func(tv *core.TaskView) { tv.Ledger.Reopened = true; tv.Queue = q }
	}
	e := entry(1, flow.OriginReportConclusion, 1, unitA)
	t.Run("task not in the snapshot", func(t *testing.T) {
		if task.ReopenedFor(taskSnap(flow.TaskDecomposing, []coretest.TaskEdit{reopened(e)}), unitB, e) {
			t.Error("reopened for an entry of a task the snapshot does not hold")
		}
	})
	t.Run("task ended again", func(t *testing.T) {
		if task.ReopenedFor(taskSnap(flow.TaskEnded, []coretest.TaskEdit{reopened(e)}), theTask, e) {
			t.Error("reopened for an entry after the task ended")
		}
	})
	t.Run("queued at the same time", func(t *testing.T) {
		lower := entry(4, flow.OriginFaultFix, 3, unitA)
		higher := entry(5, flow.OriginReportCompletion, 3, unitA)
		s := taskSnap(flow.TaskDecomposing, []coretest.TaskEdit{reopened(higher, lower)})
		if !task.ReopenedFor(s, theTask, lower) {
			t.Error("the lower number of two entries queued together is not the one")
		}
		if task.ReopenedFor(s, theTask, higher) {
			t.Error("the higher number of two entries queued together is the one")
		}
	})
	for _, o := range []flow.QueueOrigin{
		flow.OriginFaultFix, flow.OriginLandedContentGone, flow.OriginReportConclusion,
		flow.OriginReportCompletion, flow.OriginExternalActionConsent, flow.OriginReopenReason,
	} {
		t.Run("origin "+string(o), func(t *testing.T) {
			only := entry(1, o, 1, unitA)
			if !task.ReopenedFor(taskSnap(flow.TaskDecomposing, []coretest.TaskEdit{reopened(only)}), theTask, only) {
				t.Error("an origin that reopens does not count")
			}
		})
	}
}
