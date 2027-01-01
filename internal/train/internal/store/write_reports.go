package store

import (
	"context"
	"fmt"
	"reflect"

	"gorm.io/gorm"
)

// PutReport inserts the train report or replaces the stored report of its
// Number. The answer is recorded once: replacing a stored answer with a
// different one, or with none, is ErrConflict, and giving the same answer
// again is accepted and keeps the stored answer with its AnsweredAt
// (design-train "答复的规则"). Changing Entry, Segment, Kind, Reason,
// Evidence, CanRetry, CanWaive or IssuedAt, or lowering Stopped, is
// ErrConflict, and so is a second unanswered report of one entry; none of
// them changes anything. In these comparisons a nil and an empty list are the
// same, and the stored Evidence is kept. PutReport creates the project's row
// as PutParams does.
func (s *Store) PutReport(ctx context.Context, tx *gorm.DB, r ReportRecord) error {
	return s.write(ctx, tx, fmt.Sprintf("put report %d of project %s", r.Number, r.Project), func(tx *gorm.DB) error {
		if err := r.check(); err != nil {
			return err
		}
		var stored []reportRow
		if err := tx.Where("project_id = ? AND number = ?", r.Project, r.Number).Limit(1).Find(&stored).Error; err != nil {
			return err
		}
		if len(stored) == 1 {
			old := stored[0].record()
			if err := r.sameReport(old); err != nil {
				return err
			}
			r.Evidence = old.Evidence
			if !old.AnsweredAt.IsZero() {
				r.AnswerKind, r.Answer, r.AnsweredAt = old.AnswerKind, old.Answer, old.AnsweredAt
			}
		}
		if err := ensureProject(tx, r.Project); err != nil {
			return err
		}
		row := newReportRow(r)
		return asConflict(replace(tx, &row), fmt.Sprintf("entry %d has another unanswered report", r.Entry))
	})
}

func (r ReportRecord) check() error {
	answered := !r.AnsweredAt.IsZero()
	err := checkFields(ErrInvalid, "is missing", []fieldCheck{
		{"ReportRecord.Project", r.Project != ""},
		{"ReportRecord.Number", r.Number > 0},
		{"ReportRecord.Entry", r.Entry > 0},
		{"ReportRecord.Kind", r.Kind != ""},
		{"ReportRecord.Reason", r.Reason != ""},
		{"ReportRecord.IssuedAt", !r.IssuedAt.IsZero()},
		{"ReportRecord.AnswerKind", !answered || r.AnswerKind != ""},
		{"ReportRecord.AnsweredAt", answered || (r.AnswerKind == "" && r.Answer == ReportAnswer{})},
	})
	if err == nil && r.Stopped < 0 {
		err = fmt.Errorf("%w: ReportRecord.Stopped %v is negative", ErrInvalid, r.Stopped)
	}
	return err
}

// sameReport returns ErrConflict naming the first field in which r would
// change what PutReport keeps of stored.
func (r ReportRecord) sameReport(stored ReportRecord) error {
	err := checkFields(ErrConflict, "differs from the stored report's", []fieldCheck{
		{"ReportRecord.Entry", r.Entry == stored.Entry},
		{"ReportRecord.Segment", r.Segment == stored.Segment},
		{"ReportRecord.Kind", r.Kind == stored.Kind},
		{"ReportRecord.Reason", r.Reason == stored.Reason},
		{"ReportRecord.Evidence", sameContent(reflect.ValueOf(r.Evidence), reflect.ValueOf(stored.Evidence))},
		{"ReportRecord.CanRetry", r.CanRetry == stored.CanRetry},
		{"ReportRecord.CanWaive", r.CanWaive == stored.CanWaive},
		{"ReportRecord.IssuedAt", r.IssuedAt.Equal(stored.IssuedAt)},
		{"ReportRecord.Answer", stored.AnsweredAt.IsZero() ||
			r.AnswerKind == stored.AnswerKind && sameContent(reflect.ValueOf(r.Answer), reflect.ValueOf(stored.Answer))},
	})
	if err == nil && r.Stopped < stored.Stopped {
		err = fmt.Errorf("%w: ReportRecord.Stopped %v is below the stored %v", ErrConflict, r.Stopped, stored.Stopped)
	}
	return err
}

// sameContent reports whether a and b, values of one type built from
// pointers, structs, slices and comparable values, hold the same content,
// taking a nil and an empty slice as the same.
func sameContent(a, b reflect.Value) bool {
	switch a.Kind() {
	case reflect.Pointer:
		if a.IsNil() || b.IsNil() {
			return a.IsNil() == b.IsNil()
		}
		return sameContent(a.Elem(), b.Elem())
	case reflect.Struct:
		for i := range a.NumField() {
			if !sameContent(a.Field(i), b.Field(i)) {
				return false
			}
		}
		return true
	case reflect.Slice:
		if a.Len() != b.Len() {
			return false
		}
		for i := range a.Len() {
			if !sameContent(a.Index(i), b.Index(i)) {
				return false
			}
		}
		return true
	default:
		return a.Equal(b)
	}
}
