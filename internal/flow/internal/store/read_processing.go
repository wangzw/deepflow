package store

import (
	"context"
	"fmt"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// Positions returns the positions of projects, a list that works as
// UnitFilter.Projects does, by project and then source.
func (s *Store) Positions(ctx context.Context, tx *gorm.DB, projects []ids.ProjectID) ([]Position, error) {
	return list(ctx, s, tx, "positions", func(r positionRow) Position { return r.Position },
		func(q *gorm.DB) *gorm.DB { return in(q, "project_id", projects).Order("project_id, source") })
}

// Inputs returns at most limit inputs of project numbered after after, in
// number order. It returns ErrInvalid when limit is not positive.
func (s *Store) Inputs(ctx context.Context, tx *gorm.DB, project ids.ProjectID, after int64, limit int) ([]Input, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("%w: limit %d is not positive", ErrInvalid, limit)
	}
	return list(ctx, s, tx, "inputs", func(r inputRow) Input { return r.Input },
		func(q *gorm.DB) *gorm.DB {
			return q.Where("project_id = ? AND seq > ?", project, after).Order("seq").Limit(limit)
		})
}

// Input returns input seq of project. It returns ErrNotFound when there is
// none.
func (s *Store) Input(ctx context.Context, tx *gorm.DB, project ids.ProjectID, seq int64) (Input, error) {
	input, ok, err := one(ctx, s, tx, "input", func(r inputRow) Input { return r.Input },
		func(q *gorm.DB) *gorm.DB { return q.Where("project_id = ? AND seq = ?", project, seq) })
	if err == nil && !ok {
		err = fmt.Errorf("%w: input %d of project %q", ErrNotFound, seq, project)
	}
	return input, err
}

// StallFilter selects stall records; its lists work as UnitFilter's do.
type StallFilter struct {
	Projects []ids.ProjectID
	// PresentOnly keeps only the stalls not cleared.
	PresentOnly bool
	Keys        []string
}

// Stalls returns the stalls f selects by project and then number.
func (s *Store) Stalls(ctx context.Context, tx *gorm.DB, f StallFilter) ([]Stall, error) {
	return list(ctx, s, tx, "stalls", func(r stallRow) Stall { return r.Stall },
		func(q *gorm.DB) *gorm.DB {
			q = in(q, "project_id", f.Projects)
			q = in(q, "key", f.Keys)
			if f.PresentOnly {
				q = q.Where("cleared_at IS NULL")
			}
			return q.Order("project_id, no")
		})
}

// ControlResult returns the control result id. It returns ErrNotFound when
// there is none.
func (s *Store) ControlResult(ctx context.Context, tx *gorm.DB, id ids.IdempotencyKey) (ControlResult, error) {
	c, ok, err := one(ctx, s, tx, "control result", func(r controlResultRow) ControlResult { return r.ControlResult },
		func(q *gorm.DB) *gorm.DB { return q.Where("id = ?", id) })
	if err == nil && !ok {
		err = fmt.Errorf("%w: control result %q", ErrNotFound, id)
	}
	return c, err
}

// ControlResultsAfter returns at most limit control results whose latest
// change has a position after after, in position order and each as it is now,
// and the last position returned, or after when it returns none. Positions
// follow commit order, so a reader that goes on from the last position misses
// no change (design-flow "给 `intake`、`dashboard` 和 `reconcile` 的查询"). It
// returns ErrInvalid when limit is not positive.
func (s *Store) ControlResultsAfter(ctx context.Context, tx *gorm.DB, after int64, limit int) ([]ControlResult, int64, error) {
	if limit <= 0 {
		return nil, 0, fmt.Errorf("%w: limit %d is not positive", ErrInvalid, limit)
	}
	out, err := list(ctx, s, tx, "control results", func(r controlResultRow) ControlResult { return r.ControlResult },
		func(q *gorm.DB) *gorm.DB { return q.Where("position > ?", after).Order("position").Limit(limit) })
	if err != nil {
		return nil, 0, err
	}
	if n := len(out); n > 0 {
		after = out[n-1].Position
	}
	return out, after, nil
}

// ControlResultFilter selects control results; its lists work as
// UnitFilter.Projects does.
type ControlResultFilter struct {
	Projects []ids.ProjectID
	// Kinds keeps the results of the controls of these kinds.
	Kinds []string
	// FinalOnly keeps only the results whose outcome will not change.
	FinalOnly bool
}

// ControlResults returns the control results f selects, in position order.
func (s *Store) ControlResults(ctx context.Context, tx *gorm.DB, f ControlResultFilter) ([]ControlResult, error) {
	return list(ctx, s, tx, "control results", func(r controlResultRow) ControlResult { return r.ControlResult },
		func(q *gorm.DB) *gorm.DB {
			q = in(in(q, "project_id", f.Projects), "kind", f.Kinds)
			if f.FinalOnly {
				q = q.Where("final = ?", true)
			}
			return q.Order("position")
		})
}

// ControlPosition returns the largest control result position, 0 when there
// is no control result.
func (s *Store) ControlPosition(ctx context.Context, tx *gorm.DB) (int64, error) {
	return s.largest(ctx, tx, &controlResultRow{}, "position")
}

// largest returns the largest value of the integer column of model's table, 0
// when the table has no row.
func (s *Store) largest(ctx context.Context, tx *gorm.DB, model any, column string) (int64, error) {
	var n int64
	err := s.read(ctx, tx, "the largest "+column, func(tx *gorm.DB) (err error) {
		n, err = largestIn(tx, model, column, "")
		return err
	})
	return n, err
}
