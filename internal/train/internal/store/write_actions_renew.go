package store

import (
	"context"
	"fmt"

	"gorm.io/gorm"
)

// RenewAction reopens the project's finished action with a's Key and returns
// it as stored: it gets the project's next Seq, as AddAction gives it, and
// a's Payload, NextTryAt and CreatedAt, and its FinishedAt, CommandID, Step
// and Result are cleared. Its Attempts, FirstFailedAt, blocked fields and
// LastError are kept with keepFailures and cleared otherwise; a's other
// fields are not stored. It returns ErrNotFound when the project has no
// action with the key, ErrConflict, changing nothing, when the stored action
// is unfinished or differs from a in Kind, Target, Entry or Segment, and
// ErrInvalid when a has no Project, Key, Kind or CreatedAt or its Payload is
// not JSON.
func (s *Store) RenewAction(ctx context.Context, tx *gorm.DB, a ActionRecord, keepFailures bool) (ActionRecord, error) {
	var row actionRow
	err := s.write(ctx, tx, fmt.Sprintf("renew action %q of project %s", a.Key, a.Project), func(tx *gorm.DB) error {
		err := checkFields(ErrInvalid, "is missing", []fieldCheck{
			{"ActionRecord.Project", a.Project != ""},
			{"ActionRecord.Key", a.Key != ""},
			{"ActionRecord.Kind", a.Kind != ""},
			{"ActionRecord.CreatedAt", !a.CreatedAt.IsZero()},
		})
		if err == nil {
			err = checkJSON("ActionRecord.Payload", a.Payload)
		}
		if err != nil {
			return err
		}
		var stored []actionRow
		if err = tx.Where(`project_id = ? AND "key" = ?`, a.Project, a.Key).Limit(1).Find(&stored).Error; err != nil {
			return err
		}
		switch {
		case len(stored) == 0:
			return fmt.Errorf("%w: action %q of project %s", ErrNotFound, a.Key, a.Project)
		case stored[0].FinishedAt == nil:
			return fmt.Errorf("%w: action %q of project %s is unfinished", ErrConflict, a.Key, a.Project)
		}
		row = stored[0]
		if err = checkFields(ErrConflict, "differs from the stored action's", []fieldCheck{
			{"ActionRecord.Kind", a.Kind == row.Kind},
			{"ActionRecord.Target", a.Target == row.Target},
			{"ActionRecord.Entry", a.Entry == row.EntrySeq},
			{"ActionRecord.Segment", a.Segment == row.SegmentNumber},
		}); err != nil {
			return err
		}
		if row.Seq, err = nextNumber(tx, &actionRow{}, a.Project, "seq"); err != nil {
			return err
		}
		given := newActionRow(a)
		row.Payload, row.NextTryAt, row.CreatedAt = given.Payload, given.NextTryAt, given.CreatedAt
		row.FinishedAt, row.CommandID, row.Step, row.Result = nil, "", "", nil
		if !keepFailures {
			row.Attempts, row.FirstFailedAt, row.LastError = 0, nil, ""
			row.BlockedClass, row.BlockedDirectory, row.BlockedCredentials = "", "", nil
		}
		return replace(tx, &row)
	})
	if err != nil {
		return ActionRecord{}, err
	}
	return row.record(), nil
}
