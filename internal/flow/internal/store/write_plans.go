package store

import (
	"context"
	"fmt"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// AddPlanBatch adds b with the next number of its project and its members in
// the order given, and returns it. It returns ErrInvalid when b has no
// Project, a member has no Unit or repeats another's, or Reasons or a
// member's Detail is not JSON.
func (s *Store) AddPlanBatch(ctx context.Context, tx *gorm.DB, b PlanBatch) (PlanBatch, error) {
	row := planBatchRow{PlanBatch: b}
	err := s.write(ctx, tx, "plan batch", func(tx *gorm.DB) error {
		if err := validPlanBatch(b); err != nil {
			return err
		}
		if err := numberIn[planBatchRow](tx, "no", &row.No, b.Project)(); err != nil {
			return err
		}
		if err := tx.Create(&row).Error; err != nil {
			return err
		}
		return addMembers(tx, row.PlanBatch)
	})
	return putOutcome(row.PlanBatch, err)
}

// PutPlanBatch replaces batch b.No of b's project with b, and all its members
// with b's members in the order given. It returns ErrNotFound when there is no
// such batch, and ErrInvalid as AddPlanBatch does.
func (s *Store) PutPlanBatch(ctx context.Context, tx *gorm.DB, b PlanBatch) error {
	return s.write(ctx, tx, "plan batch", func(tx *gorm.DB) error {
		if err := validPlanBatch(b); err != nil {
			return err
		}
		var stored planBatchRow
		err := load(tx, &stored, fmt.Sprintf("plan batch %d of project %q", b.No, b.Project),
			"project_id = ? AND no = ?", b.Project, b.No)
		if err != nil {
			return err
		}
		if err := put(tx, &planBatchRow{PlanBatch: b}); err != nil {
			return err
		}
		if err := tx.Where("project_id = ? AND batch_no = ?", b.Project, b.No).Delete(&batchMemberRow{}).Error; err != nil {
			return err
		}
		return addMembers(tx, b)
	})
}

func validPlanBatch(b PlanBatch) error {
	errs := []error{need(b, "Project"), needJSON(b, "Reasons")}
	seen := make(map[ids.ItemID]bool, len(b.Members))
	for _, m := range b.Members {
		errs = append(errs, need(m, "Unit"), needJSON(m, "Detail"))
		if seen[m.Unit] {
			errs = append(errs, fmt.Errorf("%w: BatchMember.Unit %q is repeated", ErrInvalid, m.Unit))
		}
		seen[m.Unit] = true
	}
	return firstErr(errs...)
}

// addMembers inserts the members of b, a stored batch, in their order, which
// is the order PlanBatches reads them in.
func addMembers(tx *gorm.DB, b PlanBatch) error {
	if len(b.Members) == 0 {
		return nil
	}
	rows := make([]batchMemberRow, len(b.Members))
	for i, m := range b.Members {
		rows[i] = batchMemberRow{ProjectID: b.Project, BatchNo: b.No, BatchMember: m}
	}
	return tx.Create(&rows).Error
}

// AddDispatchEntry adds e with the next number of its project and returns it.
// It returns ErrConflict when e is running and another entry of its project
// is, and ErrInvalid when e has no Project.
func (s *Store) AddDispatchEntry(ctx context.Context, tx *gorm.DB, e DispatchEntry) (DispatchEntry, error) {
	row := dispatchEntryRow{DispatchEntry: e}
	err := s.write(ctx, tx, "dispatch entry", func(tx *gorm.DB) error {
		if err := need(e, "Project"); err != nil {
			return err
		}
		if err := numberIn[dispatchEntryRow](tx, "no", &row.No, e.Project)(); err != nil {
			return err
		}
		return conflict(tx.Create(&row).Error, runningEntry(e))
	})
	return putOutcome(row.DispatchEntry, err)
}

// PutDispatchEntry replaces entry e.No of e's project with e. It returns
// ErrNotFound when there is no such entry, ErrConflict when e is running and
// another entry of its project is, and ErrInvalid when e has no Project.
func (s *Store) PutDispatchEntry(ctx context.Context, tx *gorm.DB, e DispatchEntry) error {
	return s.write(ctx, tx, "dispatch entry", func(tx *gorm.DB) error {
		if err := need(e, "Project"); err != nil {
			return err
		}
		var stored dispatchEntryRow
		err := load(tx, &stored, fmt.Sprintf("dispatch entry %d of project %q", e.No, e.Project),
			"project_id = ? AND no = ?", e.Project, e.No)
		if err != nil {
			return err
		}
		return conflict(put(tx, &dispatchEntryRow{DispatchEntry: e}), runningEntry(e))
	})
}

func runningEntry(e DispatchEntry) string {
	return fmt.Sprintf("project %q has another running dispatch entry", e.Project)
}

// PutDispatcherRun inserts r or replaces the dispatcher run record of r's
// project with r. It returns ErrInvalid when r has no Project.
func (s *Store) PutDispatcherRun(ctx context.Context, tx *gorm.DB, r DispatcherRun) error {
	return s.putValid(ctx, tx, "dispatcher run", need(r, "Project"), &dispatcherRunRow{DispatcherRun: r})
}

// PutBranchFault inserts f or replaces the fault of f's project and target
// branch with f. It returns ErrInvalid when f has no Project or TargetBranch,
// or Evidence or Cause is not JSON.
func (s *Store) PutBranchFault(ctx context.Context, tx *gorm.DB, f BranchFault) error {
	return s.putValid(ctx, tx, "branch fault", firstErr(need(f, "Project", "TargetBranch"), needJSON(f, "Evidence", "Cause")),
		&branchFaultRow{BranchFault: f})
}
