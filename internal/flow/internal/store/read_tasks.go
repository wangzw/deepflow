package store

import (
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// TaskFilter selects task engine records; its lists work as UnitFilter's do.
type TaskFilter struct {
	Projects []ids.ProjectID
	Tasks    []ids.ItemID
}

// TaskRecords returns the engine records of the tasks f selects by project and
// then task.
func (s *Store) TaskRecords(ctx context.Context, tx *gorm.DB, f TaskFilter) ([]TaskRecord, error) {
	return list(ctx, s, tx, "task records", func(r taskRecordRow) TaskRecord { return r.TaskRecord },
		func(q *gorm.DB) *gorm.DB {
			return in(in(q, "project_id", f.Projects), "task_id", f.Tasks).Order("project_id, task_id")
		})
}

// UrgentFilter selects the units that carry an urgent mark; its lists work as
// UnitFilter's do.
type UrgentFilter struct {
	Projects []ids.ProjectID
	Branches []string
}

// UrgentUnit is a unit whose engine record carries an urgent mark.
type UrgentUnit struct {
	Project ids.ProjectID
	Unit    ids.ItemID
	// TargetBranch is the branch the unit boards urgently on.
	TargetBranch string
}

// UrgentUnits returns the units f selects whose engine record carries an
// urgent mark, by project, target branch and unit.
func (s *Store) UrgentUnits(ctx context.Context, tx *gorm.DB, f UrgentFilter) ([]UrgentUnit, error) {
	return list(ctx, s, tx, "urgent units", func(r unitRecordRow) UrgentUnit {
		return UrgentUnit{Project: r.Project, Unit: r.Unit, TargetBranch: r.UrgentBranch}
	}, func(q *gorm.DB) *gorm.DB {
		q = in(in(q, "project_id", f.Projects), "urgent_branch", f.Branches)
		return q.Where("urgent_branch <> ''").Order("project_id, urgent_branch, unit_id")
	})
}
