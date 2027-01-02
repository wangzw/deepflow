package store

import (
	"bytes"
	"context"
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// AddAction adds a with the tenant's next Seq, or returns the action recorded
// under a's Key and false, writing nothing, when its Kind, Object, Advancing
// and Payload equal a's. It returns ErrConflict when the key is recorded with
// other content, and when a is an unfinished advancing action and its object
// already has one (design-flow "核心数据结构"). It returns ErrInvalid when a
// has no Key, Kind, Object.Kind or Status, or Payload or Result is not JSON.
func (s *Store) AddAction(ctx context.Context, tx *gorm.DB, a Action) (Action, bool, error) {
	row := actionRow{Action: a}
	var added bool
	err := s.change(ctx, tx, "action", func(tx *gorm.DB) (bool, error) {
		err := firstErr(need(a, "Key", "Kind"), needKind(a.Object, "Action.Object"), need(a, "Status"),
			needJSON(a, "Payload", "Result"))
		if err != nil {
			return false, err
		}
		added, err = insertOrGet(tx, &row, func() error { return prepareAction(tx, &row) }, "key = ?", a.Key)
		stored := row.Action
		switch {
		case err != nil:
			return false, conflict(err, fmt.Sprintf("%s %q has an unfinished advancing action", a.Object.Kind, a.Object.ID))
		case !added && (stored.Kind != a.Kind || stored.Object != a.Object || stored.Advancing != a.Advancing ||
			!bytes.Equal(stored.Payload, a.Payload)):
			return false, fmt.Errorf("%w: action %q is recorded with other content", ErrConflict, a.Key)
		}
		return added, nil
	})
	return addOutcome(row.Action, added, err)
}

// prepareAction gives row, a new action, the tenant's next Seq, unless it is
// an unfinished advancing action and its object already has one: then it
// returns ErrConflict.
func prepareAction(tx *gorm.DB, row *actionRow) error {
	if a := row.Action; a.Advancing && a.FinishedAt == nil {
		var open actionRow
		ok, err := first(tx, &open, "project_id = ? AND object_kind = ? AND object_id = ? AND advancing = ? AND finished_at IS NULL",
			a.Project, a.Object.Kind, a.Object.ID, true)
		if err != nil {
			return err
		}
		if ok {
			return fmt.Errorf("%w: %s %q already has the unfinished advancing action %q", ErrConflict,
				a.Object.Kind, a.Object.ID, open.Key)
		}
	}
	var err error
	row.Seq, err = nextNumber(tx, &actionRow{}, "seq", "")
	return err
}

// PutAction replaces Status, Tries, Failures, StartedFailures, Counted,
// Attempts, StartedAt, NextTryAt, FirstFailureAt, FinishedAt, LastError, Cause
// and Result of the action with a's Key by a's and returns the action as stored;
// its other fields keep their stored values. It returns ErrNotFound when
// there is no such action, ErrConflict when it is finished, and ErrInvalid
// when a has no Key or Status or Result is not JSON.
func (s *Store) PutAction(ctx context.Context, tx *gorm.DB, a Action) (Action, error) {
	var row actionRow
	err := s.write(ctx, tx, "action", func(tx *gorm.DB) error {
		if err := firstErr(need(a, "Key", "Status"), needJSON(a, "Result")); err != nil {
			return err
		}
		if err := load(tx, &row, fmt.Sprintf("action %q", a.Key), "key = ?", a.Key); err != nil {
			return err
		}
		if row.FinishedAt != nil {
			return fmt.Errorf("%w: action %q is finished", ErrConflict, a.Key)
		}
		st := &row.Action
		st.Status, st.Tries, st.Failures, st.StartedFailures, st.Counted = a.Status, a.Tries, a.Failures, a.StartedFailures, a.Counted
		st.Attempts, st.LastError, st.Cause, st.Result = a.Attempts, a.LastError, a.Cause, a.Result
		st.StartedAt, st.NextTryAt, st.FirstFailureAt, st.FinishedAt = a.StartedAt, a.NextTryAt, a.FirstFailureAt, a.FinishedAt
		return put(tx, &row)
	})
	return putOutcome(row.Action, err)
}

// PruneActions deletes the actions of project finished before before, except
// the tenant's action with the largest Seq, and returns how many it deleted.
func (s *Store) PruneActions(ctx context.Context, tx *gorm.DB, project ids.ProjectID, before time.Time) (int, error) {
	return s.prune(ctx, tx, "action pruning", &actionRow{}, "seq", "project_id = ? AND finished_at < ?", project, before)
}

// PutTimer inserts t or replaces the timer of t's project with t's Key. It
// returns ErrInvalid when t has no Key or Payload is not JSON.
func (s *Store) PutTimer(ctx context.Context, tx *gorm.DB, t Timer) error {
	return s.write(ctx, tx, "timer", func(tx *gorm.DB) error {
		if err := firstErr(need(t, "Key"), needJSON(t, "Payload")); err != nil {
			return err
		}
		return put(tx, &timerRow{Timer: t})
	})
}

// DeleteTimer deletes the timer of project with key and reports whether there
// was one.
func (s *Store) DeleteTimer(ctx context.Context, tx *gorm.DB, project ids.ProjectID, key string) (bool, error) {
	n, err := s.remove(ctx, tx, "timer deletion", &timerRow{}, "project_id = ? AND key = ?", project, key)
	return n > 0, err
}

// remove deletes the rows of model's table that where and args select and
// returns how many; deleting none registers no increment of the change
// sequence.
func (s *Store) remove(ctx context.Context, tx *gorm.DB, what string, model any, where string, args ...any) (int, error) {
	var n int
	err := s.change(ctx, tx, what, func(tx *gorm.DB) (bool, error) {
		res := tx.Where(where, args...).Delete(model)
		n = int(res.RowsAffected)
		return n > 0, res.Error
	})
	if err != nil {
		return 0, err
	}
	return n, nil
}

// prune is remove for a table whose column is a number the store allocates in
// the tenant: it keeps the tenant's row with the largest value of column.
// Deleting that row would give its number out again, below a position a
// reader may already have passed.
func (s *Store) prune(ctx context.Context, tx *gorm.DB, what string, model any, column, where string, args ...any) (int, error) {
	var n int
	err := s.change(ctx, tx, what, func(tx *gorm.DB) (bool, error) {
		top, err := largestIn(tx, model, column, "")
		if err != nil {
			return false, err
		}
		res := tx.Where(where, args...).Where(column+" < ?", top).Delete(model)
		n = int(res.RowsAffected)
		return n > 0, res.Error
	})
	if err != nil {
		return 0, err
	}
	return n, nil
}

// needKind returns ErrInvalid when o has no Kind; name is o's field as
// <record type>.<field>.
func needKind(o Object, name string) error {
	if o.Kind == "" {
		return fmt.Errorf("%w: %s.Kind is empty", ErrInvalid, name)
	}
	return nil
}

// firstErr returns the first of errs that is not nil.
func firstErr(errs ...error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}
