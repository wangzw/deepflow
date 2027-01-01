package reconciletest

import (
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/reconcile"
)

func TestOnReadSnapshotOptions(t *testing.T) {
	unit := reconcile.Object{Project: "p1", Kind: reconcile.ObjectItem, ID: "u1"}
	entry := reconcile.Object{Project: "p1", Kind: reconcile.ObjectTrainEntry, ID: "e1"}
	elsewhere := reconcile.Object{Project: "p2", Kind: reconcile.ObjectItem, ID: "u9"}
	ref := reconcile.DependencyRef{
		Kind: reconcile.DependencyKindDependency, Project: "p1",
		Waiting: "u1", Counterpart: "u2", Until: "landed", Blocks: "start",
	}
	open := reconcile.OpenItemFact{Object: unit, State: "in-progress", Since: t0, Type: reconcile.ItemUnit}
	pending := reconcile.PendingFact{Project: "p1", ID: "q1", Items: []ids.ItemID{"u1"}, Unanswered: true}
	queued := reconcile.QueueEntryFact{Session: "s1", Item: "u1", Answers: ref, Since: t0}
	unmeetable := reconcile.UnmeetableFact{Ref: ref, Since: t0}
	sandbox := reconcile.SandboxFact{ID: "b1", State: reconcile.SandboxRecordNone}

	s := NewSnapshot(t0,
		WithOpenItem(open),
		WithPending(pending),
		WithQueueEntry(queued),
		WithUnmeetable(unmeetable),
		WithSandbox(sandbox),
		WithUnprocessed(unit),
		WithUnprocessed(entry),
		WithUnprocessed(elsewhere),
	)
	if len(s.Ledger.Open) != 1 || s.Ledger.Open[0] != open {
		t.Errorf("open items = %+v", s.Ledger.Open)
	}
	if len(s.Ledger.Pending) != 1 || s.Ledger.Pending[0].ID != "q1" || !s.Ledger.Pending[0].Unanswered {
		t.Errorf("pending items = %+v", s.Ledger.Pending)
	}
	if len(s.Flow.QueueEntries) != 1 || s.Flow.QueueEntries[0] != queued {
		t.Errorf("queue entries = %+v", s.Flow.QueueEntries)
	}
	if len(s.Flow.Unmeetable) != 1 || s.Flow.Unmeetable[0] != unmeetable {
		t.Errorf("unmeetable = %+v", s.Flow.Unmeetable)
	}
	if len(s.Sandboxes.Sandboxes) != 1 || s.Sandboxes.Sandboxes[0] != sandbox || !s.Sandboxes.BackendReachable {
		t.Errorf("sandboxes = %+v", s.Sandboxes)
	}
	if got := s.Unprocessed["p1"]; !slices.Equal(got, []reconcile.Object{unit, entry}) {
		t.Errorf("unprocessed in p1 = %+v", got)
	}
	if got := s.Unprocessed["p2"]; !slices.Equal(got, []reconcile.Object{elsewhere}) {
		t.Errorf("unprocessed in p2 = %+v", got)
	}

	var bare reconcile.Snapshot
	WithUnprocessed(entry)(&bare)
	if got := bare.Unprocessed["p1"]; !slices.Equal(got, []reconcile.Object{entry}) {
		t.Errorf("unprocessed on a snapshot without the map = %+v", bare.Unprocessed)
	}
}
