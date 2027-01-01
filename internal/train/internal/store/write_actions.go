package store

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

var actionKey = uniqueKey{columns: []string{"project_id", "key"}}

// AddAction records a with the project's next Seq, one above the largest Seq
// of the project, and returns it with true; the Seq given is ignored. When
// the project has an action with a's Key, AddAction writes nothing: it
// returns the stored action and false if its Kind, Target, Entry, Segment
// and Payload equal a's, and ErrConflict naming the first that differs
// otherwise. a without a Project, Key, Kind or CreatedAt, or with a Payload
// or Result that is not JSON, is ErrInvalid. AddAction creates the project's
// row as PutParams does.
func (s *Store) AddAction(ctx context.Context, tx *gorm.DB, a ActionRecord) (ActionRecord, bool, error) {
	var stored actionRow
	var added bool
	err := s.write(ctx, tx, fmt.Sprintf("add action %q of project %s", a.Key, a.Project), func(tx *gorm.DB) error {
		err := checkFields(ErrInvalid, "is missing", []fieldCheck{
			{"ActionRecord.Project", a.Project != ""},
			{"ActionRecord.Key", a.Key != ""},
			{"ActionRecord.Kind", a.Kind != ""},
			{"ActionRecord.CreatedAt", !a.CreatedAt.IsZero()},
		})
		if err == nil {
			err = checkJSON("ActionRecord.Payload", a.Payload)
		}
		if err == nil {
			err = checkJSON("ActionRecord.Result", a.Result)
		}
		if err == nil {
			err = ensureProject(tx, a.Project)
		}
		if err != nil {
			return err
		}
		row := newActionRow(a)
		if row.Seq, err = nextNumber(tx, &actionRow{}, a.Project, "seq"); err != nil {
			return err
		}
		if stored, added, err = insertOrGet(tx, row, actionKey); err != nil || added {
			return err
		}
		return a.sameAction(stored.record())
	})
	if err != nil {
		return ActionRecord{}, false, err
	}
	return stored.record(), added, nil
}

// sameAction returns ErrConflict naming the first field AddAction compares in
// which a differs from stored, the action recorded under a's key.
func (a ActionRecord) sameAction(stored ActionRecord) error {
	return checkFields(ErrConflict, "differs from the stored action's", []fieldCheck{
		{"ActionRecord.Kind", a.Kind == stored.Kind},
		{"ActionRecord.Target", a.Target == stored.Target},
		{"ActionRecord.Entry", a.Entry == stored.Entry},
		{"ActionRecord.Segment", a.Segment == stored.Segment},
		{"ActionRecord.Payload", bytes.Equal(a.Payload, stored.Payload)},
	})
}

// UpdateAction sets Step, CommandID, Result, Attempts, NextTryAt,
// FirstFailedAt, BlockedClass, BlockedDirectory, BlockedCredentials,
// LastError and FinishedAt of the project's action with a's Key to a's and
// returns the action as stored; its other fields keep their stored values
// whatever a holds. It returns ErrNotFound when the project has no action
// with the key, ErrConflict, changing nothing, when the stored action is
// finished, and ErrInvalid when a has no Project or Key or its Result is not
// JSON.
func (s *Store) UpdateAction(ctx context.Context, tx *gorm.DB, a ActionRecord) (ActionRecord, error) {
	var row actionRow
	err := s.write(ctx, tx, fmt.Sprintf("update action %q of project %s", a.Key, a.Project), func(tx *gorm.DB) error {
		err := checkFields(ErrInvalid, "is missing", []fieldCheck{
			{"ActionRecord.Project", a.Project != ""},
			{"ActionRecord.Key", a.Key != ""},
		})
		if err == nil {
			err = checkJSON("ActionRecord.Result", a.Result)
		}
		if err != nil {
			return err
		}
		var stored []actionRow
		if err := tx.Where(`project_id = ? AND "key" = ?`, a.Project, a.Key).Limit(1).Find(&stored).Error; err != nil {
			return err
		}
		switch {
		case len(stored) == 0:
			return fmt.Errorf("%w: action %q of project %s", ErrNotFound, a.Key, a.Project)
		case stored[0].FinishedAt != nil:
			return fmt.Errorf("%w: action %q of project %s is finished", ErrConflict, a.Key, a.Project)
		}
		row = stored[0]
		given := newActionRow(a)
		row.Step, row.CommandID, row.Result, row.Attempts = given.Step, given.CommandID, given.Result, given.Attempts
		row.NextTryAt, row.FirstFailedAt, row.LastError, row.FinishedAt = given.NextTryAt, given.FirstFailedAt, given.LastError, given.FinishedAt
		row.BlockedClass, row.BlockedDirectory, row.BlockedCredentials = given.BlockedClass, given.BlockedDirectory, given.BlockedCredentials
		return replace(tx, &row)
	})
	if err != nil {
		return ActionRecord{}, err
	}
	return row.record(), nil
}

// PruneActions deletes the project's actions finished before before, except
// the project's action with the largest Seq and the actions under the keys
// keep, and returns how many it deleted. Keeping the largest keeps AddAction
// from giving its Seq out again.
func (s *Store) PruneActions(ctx context.Context, tx *gorm.DB, project ids.ProjectID, before time.Time,
	keep ...ids.IdempotencyKey,
) (int, error) {
	var n int
	err := s.write(ctx, tx, "prune the actions of project "+string(project), func(tx *gorm.DB) error {
		if err := checkProject(project); err != nil {
			return err
		}
		top, err := largest(tx, &actionRow{}, project, "seq")
		if err != nil {
			return err
		}
		doomed := tx.Where("project_id = ? AND finished_at < ? AND seq < ?", project, before, top)
		if len(keep) > 0 {
			doomed = doomed.Where(`"key" NOT IN ?`, keep)
		}
		res := doomed.Delete(&actionRow{})
		n = int(res.RowsAffected)
		return res.Error
	})
	if err != nil {
		return 0, err
	}
	return n, nil
}

// checkJSON returns ErrInvalid naming field unless m is empty or JSON.
func checkJSON(field string, m json.RawMessage) error {
	return checkFields(ErrInvalid, "is not JSON", []fieldCheck{{field, len(m) == 0 || json.Valid(m)}})
}

// nextNumber returns one above the largest value of column among the
// project's rows of model's table, 1 when the project has none.
func nextNumber(tx *gorm.DB, model any, project ids.ProjectID, column string) (int64, error) {
	top, err := largest(tx, model, project, column)
	return top + 1, err
}

// largest returns the largest value of column among the project's rows of
// model's table, 0 when the project has none.
func largest(tx *gorm.DB, model any, project ids.ProjectID, column string) (int64, error) {
	var top []int64
	if err := tx.Model(model).Where("project_id = ?", project).Pluck("COALESCE(MAX("+column+"), 0)", &top).Error; err != nil {
		return 0, err
	}
	if len(top) != 1 {
		return 0, fmt.Errorf("train store: largest %s of project %s: read %d rows", column, project, len(top))
	}
	return top[0], nil
}
