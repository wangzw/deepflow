package reconciletest

import (
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/reconcile"
)

// SnapshotOption adds facts to a Snapshot built by NewSnapshot.
type SnapshotOption func(*reconcile.Snapshot)

// NewSnapshot returns an empty valid snapshot at now: the sandbox backend is
// reachable and the maps are non-nil. Options add the common facts; it is not
// a builder of every fact.
func NewSnapshot(now time.Time, opts ...SnapshotOption) reconcile.Snapshot {
	s := reconcile.Snapshot{
		Now:         now,
		Sandboxes:   reconcile.SandboxFacts{BackendReachable: true},
		Unprocessed: map[ids.ProjectID][]reconcile.Object{},
		Limits:      reconcile.LimitSet{Projects: map[ids.ProjectID]reconcile.Limits{}},
	}
	for _, o := range opts {
		o(&s)
	}
	return s
}

// WithInterval sets the check interval.
func WithInterval(d time.Duration) SnapshotOption {
	return func(s *reconcile.Snapshot) { s.Interval = d }
}

// WithItem adds an item as flow sees it.
func WithItem(i reconcile.FlowItem) SnapshotOption {
	return func(s *reconcile.Snapshot) { s.Flow.Items = append(s.Flow.Items, i) }
}

// WithRun adds a run in progress.
func WithRun(r reconcile.RunFact) SnapshotOption {
	return func(s *reconcile.Snapshot) { s.Agent.Runs = append(s.Agent.Runs, r) }
}

// WithAction adds an engine action.
func WithAction(a reconcile.FlowAction) SnapshotOption {
	return func(s *reconcile.Snapshot) { s.Flow.Actions = append(s.Flow.Actions, a) }
}

// WithDependency adds a dependency or wait.
func WithDependency(d reconcile.DependencyFact) SnapshotOption {
	return func(s *reconcile.Snapshot) { s.Ledger.Dependencies = append(s.Ledger.Dependencies, d) }
}

// WithHold adds a hold.
func WithHold(h reconcile.HoldFact) SnapshotOption {
	return func(s *reconcile.Snapshot) { s.Ledger.Holds = append(s.Ledger.Holds, h) }
}

// WithTrainEntry adds a merge train entry.
func WithTrainEntry(e reconcile.TrainEntryFact) SnapshotOption {
	return func(s *reconcile.Snapshot) { s.Train.Entries = append(s.Train.Entries, e) }
}

// WithSegment adds a merge segment.
func WithSegment(f reconcile.SegmentFact) SnapshotOption {
	return func(s *reconcile.Snapshot) { s.Train.Segments = append(s.Train.Segments, f) }
}

// WithSessionWaits adds what a session waits for.
func WithSessionWaits(w reconcile.SessionWaitFact) SnapshotOption {
	return func(s *reconcile.Snapshot) { s.Flow.SessionWaits = append(s.Flow.SessionWaits, w) }
}

// WithStall adds a stall record of the engine.
func WithStall(f reconcile.StallFact) SnapshotOption {
	return func(s *reconcile.Snapshot) { s.Flow.Stalls = append(s.Flow.Stalls, f) }
}

// WithPeriod adds an excluded period.
func WithPeriod(p reconcile.Period) SnapshotOption {
	return func(s *reconcile.Snapshot) { s.Periods = append(s.Periods, p) }
}
