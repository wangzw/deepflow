package store

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// PutTrainUnit inserts u or replaces the train side of u's unit with u. It
// returns ErrInvalid when u has no Project or Unit, when an entry of
// UnboardBy is empty, or when a handed dependency has no Kind, Waiting or
// Counterpart.
func (s *Store) PutTrainUnit(ctx context.Context, tx *gorm.DB, u TrainUnit) error {
	invalid := firstErr(need(u, "Project", "Unit"), needEntries(u, "UnboardBy"),
		needEntries(u, "HandedDependencies", "Kind", "Waiting", "Counterpart"))
	return s.putValid(ctx, tx, "train unit", invalid, &trainUnitRow{TrainUnit: u})
}

// PutTrainReport inserts r or replaces report r.No of r's project with r. It
// returns ErrConflict when r drops or changes an inapplicable answer the
// stored report has, and ErrInvalid when r has no Project, Unit or No, or
// Payload, Answer or an inapplicable answer's Answer is not JSON.
func (s *Store) PutTrainReport(ctx context.Context, tx *gorm.DB, r TrainReport) error {
	errs := []error{need(r, "Project", "Unit", "No"), needJSON(r, "Payload", "Answer")}
	for _, a := range r.Inapplicable {
		errs = append(errs, needJSON(a, "Answer"))
	}
	return s.write(ctx, tx, "train report", func(tx *gorm.DB) error {
		if err := firstErr(errs...); err != nil {
			return err
		}
		var stored trainReportRow
		if _, err := first(tx, &stored, "project_id = ? AND no = ?", r.Project, r.No); err != nil {
			return err
		}
		for _, old := range stored.Inapplicable {
			if !slices.ContainsFunc(r.Inapplicable, func(a InapplicableAnswer) bool {
				return a.At.Equal(old.At) && a.Reason == old.Reason && bytes.Equal(a.Answer, old.Answer)
			}) {
				return fmt.Errorf("%w: train report %d of project %q cannot drop or change the inapplicable answer of %s",
					ErrConflict, r.No, r.Project, old.At.Format(time.RFC3339))
			}
		}
		return put(tx, &trainReportRow{TrainReport: r})
	})
}

// PutWorktree inserts w or replaces the worktree of w's unit with w. It
// returns ErrInvalid when w has no Project or Unit.
func (s *Store) PutWorktree(ctx context.Context, tx *gorm.DB, w Worktree) error {
	return s.putValid(ctx, tx, "worktree", need(w, "Project", "Unit"), &worktreeRow{Worktree: w})
}

// PutUnitRecord inserts r or replaces the engine record of r's unit with r. It
// returns ErrInvalid when r has no Project or Unit.
func (s *Store) PutUnitRecord(ctx context.Context, tx *gorm.DB, r UnitRecord) error {
	return s.putValid(ctx, tx, "unit record", need(r, "Project", "Unit"), &unitRecordRow{UnitRecord: r})
}

// PutHoldMark inserts m or replaces the marks of m's hold with m. It returns
// ErrInvalid when m has no Project, Unit or Hold.
func (s *Store) PutHoldMark(ctx context.Context, tx *gorm.DB, m HoldMark) error {
	return s.putValid(ctx, tx, "hold mark", need(m, "Project", "Unit", "Hold"), &holdMarkRow{HoldMark: m})
}

// DeleteUnitRecords deletes the train side, the train reports, the worktree,
// the engine record and the hold marks of unit in project; deleting none
// registers no increment of the change sequence. It returns ErrInvalid when
// project or unit is empty.
func (s *Store) DeleteUnitRecords(ctx context.Context, tx *gorm.DB, project ids.ProjectID, unit ids.ItemID) error {
	return s.change(ctx, tx, "unit records", func(tx *gorm.DB) (bool, error) {
		switch {
		case project == "":
			return false, fmt.Errorf("%w: project is empty", ErrInvalid)
		case unit == "":
			return false, fmt.Errorf("%w: unit is empty", ErrInvalid)
		}
		var n int64
		for _, model := range []any{&trainUnitRow{}, &trainReportRow{}, &worktreeRow{}, &unitRecordRow{}, &holdMarkRow{}} {
			res := tx.Where("project_id = ? AND unit_id = ?", project, unit).Delete(model)
			if res.Error != nil {
				return false, res.Error
			}
			n += res.RowsAffected
		}
		return n > 0, nil
	})
}

// DeleteHoldMark deletes the marks of hold in project; deleting none registers
// no increment of the change sequence. It returns ErrInvalid when project or
// hold is empty.
func (s *Store) DeleteHoldMark(ctx context.Context, tx *gorm.DB, project ids.ProjectID, hold string) error {
	return s.change(ctx, tx, "hold mark deletion", func(tx *gorm.DB) (bool, error) {
		switch {
		case project == "":
			return false, fmt.Errorf("%w: project is empty", ErrInvalid)
		case hold == "":
			return false, fmt.Errorf("%w: hold is empty", ErrInvalid)
		}
		res := tx.Where("project_id = ? AND hold_id = ?", project, hold).Delete(&holdMarkRow{})
		return res.RowsAffected > 0, res.Error
	})
}

// DeleteBranchFault deletes the fault of target branch branch in project;
// deleting none registers no increment of the change sequence. It returns
// ErrInvalid when project or branch is empty.
func (s *Store) DeleteBranchFault(ctx context.Context, tx *gorm.DB, project ids.ProjectID, branch string) error {
	return s.change(ctx, tx, "branch fault deletion", func(tx *gorm.DB) (bool, error) {
		switch {
		case project == "":
			return false, fmt.Errorf("%w: project is empty", ErrInvalid)
		case branch == "":
			return false, fmt.Errorf("%w: branch is empty", ErrInvalid)
		}
		res := tx.Where("project_id = ? AND target_branch = ?", project, branch).Delete(&branchFaultRow{})
		return res.RowsAffected > 0, res.Error
	})
}

// putValid is write for a function that inserts or replaces row by its key,
// unless invalid, the outcome of checking the record, is not nil.
func (s *Store) putValid(ctx context.Context, tx *gorm.DB, what string, invalid error, row any) error {
	return s.write(ctx, tx, what, func(tx *gorm.DB) error {
		if invalid != nil {
			return invalid
		}
		return put(tx, row)
	})
}
