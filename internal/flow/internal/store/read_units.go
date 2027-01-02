package store

import (
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// UnitFilter selects records of units. Nil Projects means every project of
// the tenant, service level included, and []ids.ProjectID{""} service level
// only; nil Units means every unit.
//
// Every filter's lists work this way: a nil list does not filter, a list keeps
// the records whose field is one of its values and an empty one keeps none.
// The lists are ANDed and each is one IN condition, so a batch read of many
// units or objects is one statement per table.
type UnitFilter struct {
	Projects []ids.ProjectID
	Units    []ids.ItemID
}

func (f UnitFilter) apply(q *gorm.DB) *gorm.DB {
	return in(in(q, "project_id", f.Projects), "unit_id", f.Units)
}

// BatchFilter selects plan batches; its lists work as UnitFilter's do.
type BatchFilter struct {
	Projects []ids.ProjectID
	// Units keeps the batches with a member among them.
	Units []ids.ItemID
	// OpenOnly keeps only the batches not settled.
	OpenOnly bool
}

// PlanBatches returns the plan batches f selects with all their members, by
// project and then number; a batch's members come in the order they were
// written.
func (s *Store) PlanBatches(ctx context.Context, tx *gorm.DB, f BatchFilter) ([]PlanBatch, error) {
	type batchKey struct {
		project ids.ProjectID
		no      int64
	}
	var out []PlanBatch
	err := s.read(ctx, tx, "plan batches", func(tx *gorm.DB) error {
		q := in(tx, "project_id", f.Projects)
		if f.Units != nil {
			members := tx.Model(&batchMemberRow{}).Select("project_id, batch_no").Where("unit_id IN ?", f.Units)
			q = q.Where("(project_id, no) IN (?)", members)
		}
		if f.OpenOnly {
			q = q.Where("settled_at IS NULL")
		}
		var batches []planBatchRow
		if err := q.Order("project_id, no").Find(&batches).Error; err != nil || len(batches) == 0 {
			return err
		}
		keys := make([][]any, len(batches))
		index := make(map[batchKey]int, len(batches))
		out = make([]PlanBatch, len(batches))
		for i, b := range batches {
			keys[i] = []any{b.Project, b.No}
			index[batchKey{b.Project, b.No}] = i
			out[i] = b.PlanBatch
		}
		var members []batchMemberRow
		if err := tx.Where("(project_id, batch_no) IN ?", keys).Order("rowid").Find(&members).Error; err != nil {
			return err
		}
		for _, m := range members {
			b := &out[index[batchKey{m.ProjectID, m.BatchNo}]]
			b.Members = append(b.Members, m.BatchMember)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// DispatchFilter selects entries of the dispatcher queue; its list works as
// UnitFilter's does.
type DispatchFilter struct {
	Projects []ids.ProjectID
	// OpenOnly keeps only the entries not settled.
	OpenOnly bool
}

// DispatchEntries returns the entries f selects by project and then number.
func (s *Store) DispatchEntries(ctx context.Context, tx *gorm.DB, f DispatchFilter) ([]DispatchEntry, error) {
	return list(ctx, s, tx, "dispatch entries", func(r dispatchEntryRow) DispatchEntry { return r.DispatchEntry },
		func(q *gorm.DB) *gorm.DB {
			q = in(q, "project_id", f.Projects)
			if f.OpenOnly {
				q = q.Where("settled_at IS NULL")
			}
			return q.Order("project_id, no")
		})
}

// DispatcherRuns returns the dispatcher runs of projects, a list that works as
// UnitFilter.Projects does, by project.
func (s *Store) DispatcherRuns(ctx context.Context, tx *gorm.DB, projects []ids.ProjectID) ([]DispatcherRun, error) {
	return list(ctx, s, tx, "dispatcher runs", func(r dispatcherRunRow) DispatcherRun { return r.DispatcherRun },
		func(q *gorm.DB) *gorm.DB { return in(q, "project_id", projects).Order("project_id") })
}

// BranchFaults returns the target branch faults of projects, a list that works
// as UnitFilter.Projects does, by project and then target branch.
func (s *Store) BranchFaults(ctx context.Context, tx *gorm.DB, projects []ids.ProjectID) ([]BranchFault, error) {
	return list(ctx, s, tx, "branch faults", func(r branchFaultRow) BranchFault { return r.BranchFault },
		func(q *gorm.DB) *gorm.DB { return in(q, "project_id", projects).Order("project_id, target_branch") })
}

// TrainUnits returns the train side of the units f selects by project and then
// unit.
func (s *Store) TrainUnits(ctx context.Context, tx *gorm.DB, f UnitFilter) ([]TrainUnit, error) {
	return list(ctx, s, tx, "train units", func(r trainUnitRow) TrainUnit { return r.TrainUnit },
		func(q *gorm.DB) *gorm.DB { return f.apply(q).Order("project_id, unit_id") })
}

// TrainReports returns the merge train's reports about the units f selects by
// project and then number.
func (s *Store) TrainReports(ctx context.Context, tx *gorm.DB, f UnitFilter) ([]TrainReport, error) {
	return list(ctx, s, tx, "train reports", func(r trainReportRow) TrainReport { return r.TrainReport },
		func(q *gorm.DB) *gorm.DB { return f.apply(q).Order("project_id, no") })
}

// Worktrees returns the worktrees of the units f selects by project and then
// unit.
func (s *Store) Worktrees(ctx context.Context, tx *gorm.DB, f UnitFilter) ([]Worktree, error) {
	return list(ctx, s, tx, "worktrees", func(r worktreeRow) Worktree { return r.Worktree },
		func(q *gorm.DB) *gorm.DB { return f.apply(q).Order("project_id, unit_id") })
}

// UnitRecords returns the engine records of the units f selects by project and
// then unit.
func (s *Store) UnitRecords(ctx context.Context, tx *gorm.DB, f UnitFilter) ([]UnitRecord, error) {
	return list(ctx, s, tx, "unit records", func(r unitRecordRow) UnitRecord { return r.UnitRecord },
		func(q *gorm.DB) *gorm.DB { return f.apply(q).Order("project_id, unit_id") })
}

// HoldMarkFilter selects hold marks by unit and by the ledger's hold id; its
// lists work as UnitFilter's do.
type HoldMarkFilter struct {
	UnitFilter
	Holds []string
}

// HoldMarks returns the hold marks f selects by project, unit and hold.
func (s *Store) HoldMarks(ctx context.Context, tx *gorm.DB, f HoldMarkFilter) ([]HoldMark, error) {
	return list(ctx, s, tx, "hold marks", func(r holdMarkRow) HoldMark { return r.HoldMark },
		func(q *gorm.DB) *gorm.DB {
			return in(f.apply(q), "hold_id", f.Holds).Order("project_id, unit_id, hold_id")
		})
}
