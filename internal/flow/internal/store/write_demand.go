package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// AddRequirement adds r, or returns the requirement already added under r's
// control and false. It returns ErrInvalid when r has no ID, Project, Control
// or Words.
func (s *Store) AddRequirement(ctx context.Context, tx *gorm.DB, r Requirement) (Requirement, bool, error) {
	row := requirementRow{Requirement: r}
	var added bool
	err := s.change(ctx, tx, "requirement", func(tx *gorm.DB) (bool, error) {
		if err := need(r, "ID", "Project", "Control", "Words"); err != nil {
			return false, err
		}
		var err error
		added, err = insertOrGet(tx, &row, nil, "control = ?", r.Control)
		return added, err
	})
	return addOutcome(row.Requirement, added, err)
}

// WithdrawRequirement records that requirement id was withdrawn at at under
// control and returns it; a requirement already withdrawn is returned as it
// is. It returns ErrNotFound when there is no such requirement.
func (s *Store) WithdrawRequirement(ctx context.Context, tx *gorm.DB, id ids.RequirementID, at time.Time,
	control ids.IdempotencyKey,
) (Requirement, error) {
	var row requirementRow
	err := s.change(ctx, tx, "requirement withdrawal", func(tx *gorm.DB) (bool, error) {
		if err := load(tx, &row, fmt.Sprintf("requirement %q", id), "id = ?", id); err != nil || row.WithdrawnAt != nil {
			return false, err
		}
		row.WithdrawnAt, row.WithdrawControl = &at, control
		return true, put(tx, &row)
	})
	return putOutcome(row.Requirement, err)
}

// AddGrant adds g with the next number of its project, or, when g's control
// is not empty and already added a grant, returns that grant and false. It
// returns ErrInvalid when g has no ID, Project, Words or Source.
func (s *Store) AddGrant(ctx context.Context, tx *gorm.DB, g Grant) (Grant, bool, error) {
	row := grantRow{Grant: g}
	var added bool
	err := s.change(ctx, tx, "grant", func(tx *gorm.DB) (bool, error) {
		if err := need(g, "ID", "Project", "Words", "Source"); err != nil {
			return false, err
		}
		var err error
		added, err = insertOrGet(tx, &row, numberIn[grantRow](tx, "no", &row.No, g.Project),
			"control = ? AND control <> ''", g.Control)
		return added, err
	})
	return addOutcome(row.Grant, added, err)
}

// RevokeGrant records that grant id of project was revoked at at under
// control and returns it; a grant already revoked is returned as it is. It
// returns ErrNotFound when project has no such grant, another project's
// grant included; an empty id names none.
func (s *Store) RevokeGrant(ctx context.Context, tx *gorm.DB, project ids.ProjectID, id string, at time.Time,
	control ids.IdempotencyKey,
) (Grant, error) {
	var row grantRow
	err := s.change(ctx, tx, "grant revocation", func(tx *gorm.DB) (bool, error) {
		where := "project_id = ? AND id = ? AND id <> ''"
		if err := load(tx, &row, fmt.Sprintf("grant %q of project %q", id, project), where, project, id); err != nil || row.RevokedAt != nil {
			return false, err
		}
		row.RevokedAt, row.RevokeControl = &at, control
		return true, put(tx, &row)
	})
	return putOutcome(row.Grant, err)
}

// AddDirective adds d with the next number of its project, or, when d's
// control is not empty and already added a directive, returns that directive
// and false. A deleted directive's number is not given again. It returns
// ErrInvalid when d has no ID, Project or Words.
func (s *Store) AddDirective(ctx context.Context, tx *gorm.DB, d Directive) (Directive, bool, error) {
	row := directiveRow{Directive: d}
	var added bool
	err := s.change(ctx, tx, "directive", func(tx *gorm.DB) (bool, error) {
		if err := need(d, "ID", "Project", "Words"); err != nil {
			return false, err
		}
		var err error
		added, err = insertOrGet(tx, &row, numberIn[directiveRow](tx, "no", &row.No, d.Project),
			"control = ? AND control <> ''", d.Control)
		return added, err
	})
	return addOutcome(row.Directive, added, err)
}

// DeleteDirective records that directive id of project was deleted at at
// under control and returns it; a directive already deleted is returned as it
// is. The row stays (design-flow "核心数据结构", row 项目的指示). It returns
// ErrNotFound when project has no such directive, another project's directive
// included; an empty id names none.
func (s *Store) DeleteDirective(ctx context.Context, tx *gorm.DB, project ids.ProjectID, id string, at time.Time,
	control ids.IdempotencyKey,
) (Directive, error) {
	var row directiveRow
	err := s.change(ctx, tx, "directive deletion", func(tx *gorm.DB) (bool, error) {
		where := "project_id = ? AND id = ? AND id <> ''"
		if err := load(tx, &row, fmt.Sprintf("directive %q of project %q", id, project), where, project, id); err != nil || row.DeletedAt != nil {
			return false, err
		}
		row.DeletedAt, row.DeleteControl = &at, control
		return true, put(tx, &row)
	})
	return putOutcome(row.Directive, err)
}

// PutReport inserts r or replaces the report with r's ID. It returns
// ErrInvalid when r has no ID, Project, FromProject or Progress, when an entry
// of Basis is empty, or when KnownItems, Conclusion or UserAnswer is not JSON.
func (s *Store) PutReport(ctx context.Context, tx *gorm.DB, r Report) error {
	return s.write(ctx, tx, "report", func(tx *gorm.DB) error {
		if err := firstErr(need(r, "ID", "Project", "FromProject", "Progress"), needEntries(r, "Basis")); err != nil {
			return err
		}
		if err := needJSON(r, "KnownItems", "Conclusion", "UserAnswer"); err != nil {
			return err
		}
		return put(tx, &reportRow{Report: r})
	})
}

// PutPolicy inserts p or replaces the policy of p's project. It returns
// ErrInvalid when Document is not JSON.
func (s *Store) PutPolicy(ctx context.Context, tx *gorm.DB, p Policy) error {
	return s.write(ctx, tx, "policy", func(tx *gorm.DB) error {
		if err := needJSON(p, "Document"); err != nil {
			return err
		}
		return put(tx, &policyRow{Policy: p})
	})
}

// StartPause records that project was paused at at under control and returns
// the pause, numbered after the project's earlier pauses. It returns
// ErrConflict when the project has a pause that has not ended.
func (s *Store) StartPause(ctx context.Context, tx *gorm.DB, project ids.ProjectID, at time.Time,
	control ids.IdempotencyKey,
) (Pause, error) {
	row := pauseRow{Pause: Pause{Project: project, StartedAt: at, PauseControl: control}}
	err := s.write(ctx, tx, "pause", func(tx *gorm.DB) error {
		return startPeriod(tx, &row, numberIn[pauseRow](tx, "no", &row.No, project),
			fmt.Sprintf("project %q has a pause that has not ended", project), "project_id = ? AND ended_at IS NULL", project)
	})
	return putOutcome(row.Pause, err)
}

// EndPause ends the pause of project that has not ended at at under control
// and returns it. It returns ErrNotFound when the project has no such pause.
func (s *Store) EndPause(ctx context.Context, tx *gorm.DB, project ids.ProjectID, at time.Time,
	control ids.IdempotencyKey,
) (Pause, error) {
	var row pauseRow
	err := s.write(ctx, tx, "pause end", func(tx *gorm.DB) error {
		err := load(tx, &row, fmt.Sprintf("a pause of project %q that has not ended", project),
			"project_id = ? AND ended_at IS NULL", project)
		if err != nil {
			return err
		}
		row.EndedAt, row.ResumeControl = &at, control
		return put(tx, &row)
	})
	return putOutcome(row.Pause, err)
}

// StartDispatchStop adds d, numbered after the earlier dispatch stops of its
// project, and returns it. It returns ErrConflict when the project has a stop
// for d's reason that has not ended, and ErrInvalid when d has no Project or
// Reason.
func (s *Store) StartDispatchStop(ctx context.Context, tx *gorm.DB, d DispatchStop) (DispatchStop, error) {
	row := dispatchStopRow{DispatchStop: d}
	err := s.write(ctx, tx, "dispatch stop", func(tx *gorm.DB) error {
		if err := need(d, "Project", "Reason"); err != nil {
			return err
		}
		return startPeriod(tx, &row, numberIn[dispatchStopRow](tx, "no", &row.No, d.Project),
			fmt.Sprintf("project %q has a dispatch stop for %q that has not ended", d.Project, d.Reason),
			"project_id = ? AND reason = ? AND ended_at IS NULL", d.Project, d.Reason)
	})
	return putOutcome(row.DispatchStop, err)
}

// PutDispatchStop replaces dispatch stop d.No of d's project with d. It
// returns ErrNotFound when there is no such stop, and ErrInvalid when d has no
// Project or Reason.
func (s *Store) PutDispatchStop(ctx context.Context, tx *gorm.DB, d DispatchStop) error {
	return s.write(ctx, tx, "dispatch stop", func(tx *gorm.DB) error {
		if err := need(d, "Project", "Reason"); err != nil {
			return err
		}
		var stored dispatchStopRow
		err := load(tx, &stored, fmt.Sprintf("dispatch stop %d of project %q", d.No, d.Project),
			"project_id = ? AND no = ?", d.Project, d.No)
		if err != nil {
			return err
		}
		return put(tx, &dispatchStopRow{DispatchStop: d})
	})
}

// errUnchanged is what a write's function returns to write when it found the
// tables as the call would leave them and wrote nothing.
var errUnchanged = errors.New("unchanged")

// change is write for a function that may find nothing to write: fn reports
// whether it wrote, and a call that wrote nothing registers no increment of
// the change sequence.
func (s *Store) change(ctx context.Context, tx *gorm.DB, what string, fn func(tx *gorm.DB) (bool, error)) error {
	err := s.write(ctx, tx, what, func(tx *gorm.DB) error {
		wrote, err := fn(tx)
		if err == nil && !wrote {
			return errUnchanged
		}
		return err
	})
	if errors.Is(err, errUnchanged) {
		return nil
	}
	return err
}

// need returns ErrInvalid naming the first of the named fields of rec, a
// record, that holds its zero value.
func need(rec any, names ...string) error {
	v := reflect.ValueOf(rec)
	for _, name := range names {
		if v.FieldByName(name).IsZero() {
			return fmt.Errorf("%w: %s.%s is empty", ErrInvalid, v.Type().Name(), name)
		}
	}
	return nil
}

// needEntries returns ErrInvalid naming field, a list field of rec, a record,
// when an entry of the list holds its zero value or, for a struct entry, one
// of the named fields of the entry does.
func needEntries(rec any, field string, names ...string) error {
	v := reflect.ValueOf(rec)
	entries := v.FieldByName(field)
	for i := range entries.Len() {
		entry := entries.Index(i)
		if entry.IsZero() {
			return fmt.Errorf("%w: %s.%s has an empty entry", ErrInvalid, v.Type().Name(), field)
		}
		for _, name := range names {
			if entry.FieldByName(name).IsZero() {
				return fmt.Errorf("%w: %s.%s has an entry without %s", ErrInvalid, v.Type().Name(), field, name)
			}
		}
	}
	return nil
}

// needJSON returns ErrInvalid naming the first of the named json.RawMessage
// fields of rec, a record, that is neither empty nor JSON.
func needJSON(rec any, names ...string) error {
	v := reflect.ValueOf(rec)
	for _, name := range names {
		if text := v.FieldByName(name).Bytes(); len(text) > 0 && !json.Valid(text) {
			return fmt.Errorf("%w: %s.%s is not JSON", ErrInvalid, v.Type().Name(), name)
		}
	}
	return nil
}

// numberIn returns a prepare function for insertOrGet that sets *n to the
// next value of column among project's rows of R's table.
func numberIn[R any](tx *gorm.DB, column string, n *int64, project ids.ProjectID) func() error {
	return func() (err error) {
		*n, err = nextNumber(tx, new(R), column, "project_id = ?", project)
		return err
	}
}

// startPeriod inserts row, a pause or a dispatch stop, numbered by number,
// unless where and args select a period that has not ended: then it returns
// ErrConflict described by what.
func startPeriod[R any](tx *gorm.DB, row *R, number func() error, what, where string, args ...any) error {
	inserted, err := insertOrGet(tx, row, number, where, args...)
	if err == nil && !inserted {
		err = fmt.Errorf("%w: %s", ErrConflict, what)
	}
	return conflict(err, what)
}

// load loads into row the row that where and args select. It returns
// ErrNotFound naming what when there is none.
func load[R any](tx *gorm.DB, row *R, what, where string, args ...any) error {
	ok, err := first(tx, row, where, args...)
	if err == nil && !ok {
		err = fmt.Errorf("%w: %s", ErrNotFound, what)
	}
	return err
}

// first loads into row the row that where and args select and reports whether
// there is one.
func first[R any](tx *gorm.DB, row *R, where string, args ...any) (bool, error) {
	var found []R
	if err := tx.Where(where, args...).Limit(1).Find(&found).Error; err != nil || len(found) == 0 {
		return false, err
	}
	*row = found[0]
	return true, nil
}

// put inserts row or replaces every column of the row with its primary key.
func put(tx *gorm.DB, row any) error {
	return tx.Clauses(clause.OnConflict{UpdateAll: true}).Create(row).Error
}

// addOutcome returns rec and added, or their zero values and err when err is
// not nil.
func addOutcome[Rec any](rec Rec, added bool, err error) (Rec, bool, error) {
	if err != nil {
		var zero Rec
		return zero, false, err
	}
	return rec, added, nil
}

// putOutcome returns rec, or its zero value and err when err is not nil.
func putOutcome[Rec any](rec Rec, err error) (Rec, error) {
	rec, _, err = addOutcome(rec, false, err)
	return rec, err
}
