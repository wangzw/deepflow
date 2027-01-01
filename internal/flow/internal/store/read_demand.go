package store

import (
	"context"
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// RequirementFilter selects requirements; its lists work as UnitFilter's do.
type RequirementFilter struct {
	Projects []ids.ProjectID
	IDs      []ids.RequirementID
}

// Requirements returns the requirements f selects in submission order.
func (s *Store) Requirements(ctx context.Context, tx *gorm.DB, f RequirementFilter) ([]Requirement, error) {
	return list(ctx, s, tx, "requirements", func(r requirementRow) Requirement { return r.Requirement },
		func(q *gorm.DB) *gorm.DB {
			q = in(q, "project_id", f.Projects)
			return in(q, "id", f.IDs).Order("submitted_at, id")
		})
}

// GrantFilter selects grants; its lists work as UnitFilter's do.
type GrantFilter struct {
	Projects []ids.ProjectID
	IDs      []string
	// ValidAt keeps only the grants that at that time are neither revoked nor
	// expired; without it revoked and expired grants are returned too.
	ValidAt *time.Time
}

// Grants returns the grants f selects by project and then number.
func (s *Store) Grants(ctx context.Context, tx *gorm.DB, f GrantFilter) ([]Grant, error) {
	return list(ctx, s, tx, "grants", func(r grantRow) Grant { return r.Grant },
		func(q *gorm.DB) *gorm.DB {
			q = in(in(q, "project_id", f.Projects), "id", f.IDs)
			if at := f.ValidAt; at != nil {
				q = q.Where("(revoked_at IS NULL OR revoked_at > ?) AND (expires_at IS NULL OR expires_at > ?)", *at, *at)
			}
			return q.Order("project_id, no")
		})
}

// DirectiveFilter selects directives; its lists work as UnitFilter's do.
type DirectiveFilter struct {
	Projects []ids.ProjectID
	IDs      []string
	// IncludeDeleted adds the deleted directives.
	IncludeDeleted bool
}

// Directives returns the directives f selects by project and then number.
func (s *Store) Directives(ctx context.Context, tx *gorm.DB, f DirectiveFilter) ([]Directive, error) {
	return list(ctx, s, tx, "directives", func(r directiveRow) Directive { return r.Directive },
		func(q *gorm.DB) *gorm.DB {
			q = in(in(q, "project_id", f.Projects), "id", f.IDs)
			if !f.IncludeDeleted {
				q = q.Where("deleted_at IS NULL")
			}
			return q.Order("project_id, no")
		})
}

// ReportFilter selects cross-project reports by receiving project, sending
// project or identifier, so both sides find them (design-flow "给 `intake`、
// `dashboard` 和 `reconcile` 的查询"); its lists work as UnitFilter's do.
type ReportFilter struct {
	Projects     []ids.ProjectID
	FromProjects []ids.ProjectID
	IDs          []ids.ReportID
}

// Reports returns the reports f selects in the order they were received.
func (s *Store) Reports(ctx context.Context, tx *gorm.DB, f ReportFilter) ([]Report, error) {
	return list(ctx, s, tx, "reports", func(r reportRow) Report { return r.Report },
		func(q *gorm.DB) *gorm.DB {
			q = in(q, "project_id", f.Projects)
			q = in(q, "from_project_id", f.FromProjects)
			return in(q, "id", f.IDs).Order("received_at, id")
		})
}

// Policies returns the policies of projects, a list that works as
// UnitFilter.Projects does, by project.
func (s *Store) Policies(ctx context.Context, tx *gorm.DB, projects []ids.ProjectID) ([]Policy, error) {
	return list(ctx, s, tx, "policies", func(r policyRow) Policy { return r.Policy },
		func(q *gorm.DB) *gorm.DB { return in(q, "project_id", projects).Order("project_id") })
}

// PeriodFilter selects pauses or dispatch stops; its list works as
// UnitFilter's does.
type PeriodFilter struct {
	Projects []ids.ProjectID
	// OpenOnly keeps only the periods that have not ended.
	OpenOnly bool
	// EndedAfter keeps the open periods and those that ended after it, with
	// or without OpenOnly.
	EndedAfter *time.Time
}

// Pauses returns the pauses f selects by project and then number.
func (s *Store) Pauses(ctx context.Context, tx *gorm.DB, f PeriodFilter) ([]Pause, error) {
	return list(ctx, s, tx, "pauses", func(r pauseRow) Pause { return r.Pause },
		func(q *gorm.DB) *gorm.DB { return periods(q, f) })
}

// DispatchStops returns the dispatch stops f selects by project and then
// number.
func (s *Store) DispatchStops(ctx context.Context, tx *gorm.DB, f PeriodFilter) ([]DispatchStop, error) {
	return list(ctx, s, tx, "dispatch stops", func(r dispatchStopRow) DispatchStop { return r.DispatchStop },
		func(q *gorm.DB) *gorm.DB { return periods(q, f) })
}

func periods(q *gorm.DB, f PeriodFilter) *gorm.DB {
	q = in(q, "project_id", f.Projects)
	switch {
	case f.EndedAfter != nil:
		q = q.Where("(ended_at IS NULL OR ended_at > ?)", *f.EndedAfter)
	case f.OpenOnly:
		q = q.Where("ended_at IS NULL")
	}
	return q.Order("project_id, no")
}

// read runs fn in the caller's transaction tx or, when tx is nil, in a
// read-only transaction of its own, and wraps fn's error with what it read.
func (s *Store) read(ctx context.Context, tx *gorm.DB, what string, fn func(tx *gorm.DB) error) error {
	if err := dbtx.ReadOnly(ctx, s.db, tx, fn); err != nil {
		return fmt.Errorf("flow store: reading %s: %w", what, err)
	}
	return nil
}

// list returns the records of the rows of type R that query selects.
func list[R, Rec any](ctx context.Context, s *Store, tx *gorm.DB, what string, record func(R) Rec,
	query func(q *gorm.DB) *gorm.DB,
) ([]Rec, error) {
	var rows []R
	if err := s.read(ctx, tx, what, func(tx *gorm.DB) error { return query(tx).Find(&rows).Error }); err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, nil
	}
	out := make([]Rec, len(rows))
	for i, r := range rows {
		out[i] = record(r)
	}
	return out, nil
}

// one returns the record of the first row of type R that query selects, and
// false when it selects none.
func one[R, Rec any](ctx context.Context, s *Store, tx *gorm.DB, what string, record func(R) Rec,
	query func(q *gorm.DB) *gorm.DB,
) (Rec, bool, error) {
	recs, err := list(ctx, s, tx, what, record, func(q *gorm.DB) *gorm.DB { return query(q).Limit(1) })
	if err != nil || len(recs) == 0 {
		var none Rec
		return none, false, err
	}
	return recs[0], true, nil
}

// in narrows q to the rows whose column holds one of values. Nil values do not
// narrow it; an empty list selects no row.
func in[T any](q *gorm.DB, column string, values []T) *gorm.DB {
	if values == nil {
		return q
	}
	return q.Where(column+" IN ?", values)
}

// inObjects is in for the two columns <prefix>_kind and <prefix>_id that hold
// an Object.
func inObjects(q *gorm.DB, prefix string, objects []Object) *gorm.DB {
	switch {
	case objects == nil:
		return q
	case len(objects) == 0:
		return q.Where("FALSE")
	}
	pairs := make([][]any, len(objects))
	for i, o := range objects {
		pairs[i] = []any{o.Kind, o.ID}
	}
	return q.Where("("+prefix+"_kind, "+prefix+"_id) IN ?", pairs)
}
