package reconciletest

import (
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/reconcile"
)

// WithOpenItem adds an open ledger item.
func WithOpenItem(i reconcile.OpenItemFact) SnapshotOption {
	return func(s *reconcile.Snapshot) { s.Ledger.Open = append(s.Ledger.Open, i) }
}

// WithPending adds a pending item for the user.
func WithPending(p reconcile.PendingFact) SnapshotOption {
	return func(s *reconcile.Snapshot) { s.Ledger.Pending = append(s.Ledger.Pending, p) }
}

// WithQueueEntry adds an entry of an architect's queue.
func WithQueueEntry(e reconcile.QueueEntryFact) SnapshotOption {
	return func(s *reconcile.Snapshot) { s.Flow.QueueEntries = append(s.Flow.QueueEntries, e) }
}

// WithUnmeetable adds an unmeetable dependency or wait of flow's current state.
func WithUnmeetable(u reconcile.UnmeetableFact) SnapshotOption {
	return func(s *reconcile.Snapshot) { s.Flow.Unmeetable = append(s.Flow.Unmeetable, u) }
}

// WithSandbox adds a sandbox of the backend.
func WithSandbox(b reconcile.SandboxFact) SnapshotOption {
	return func(s *reconcile.Snapshot) { s.Sandboxes.Sandboxes = append(s.Sandboxes.Sandboxes, b) }
}

// WithUnprocessed lists o under its project as having changes after the
// engine's processing position.
func WithUnprocessed(o reconcile.Object) SnapshotOption {
	return func(s *reconcile.Snapshot) {
		if s.Unprocessed == nil {
			s.Unprocessed = map[ids.ProjectID][]reconcile.Object{}
		}
		s.Unprocessed[o.Project] = append(s.Unprocessed[o.Project], o)
	}
}
