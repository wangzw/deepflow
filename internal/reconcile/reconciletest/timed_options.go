package reconciletest

import (
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/reconcile"
)

// WithBlockedAction adds a blocked action of the train.
func WithBlockedAction(f reconcile.BlockedActionFact) SnapshotOption {
	return func(s *reconcile.Snapshot) { s.Train.Blocked = append(s.Train.Blocked, f) }
}

// WithExternalProject adds the state of the observation of one project.
func WithExternalProject(f reconcile.ExternalProjectFact) SnapshotOption {
	return func(s *reconcile.Snapshot) { s.External.Projects = append(s.External.Projects, f) }
}

// WithLimits sets the limits of project, replacing any set before; the empty
// project sets the service default.
func WithLimits(project ids.ProjectID, l reconcile.Limits) SnapshotOption {
	return func(s *reconcile.Snapshot) {
		if project == "" {
			s.Limits.Default = l
			return
		}
		if s.Limits.Projects == nil {
			s.Limits.Projects = map[ids.ProjectID]reconcile.Limits{}
		}
		s.Limits.Projects[project] = l
	}
}
