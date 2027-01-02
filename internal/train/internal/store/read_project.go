package store

import (
	"context"
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
)

// TargetFilter selects target branches for Targets. Its conditions are ANDed;
// a nil list does not filter and an empty one matches nothing.
type TargetFilter struct {
	Projects []ids.ProjectID
	Targets  []string
	// WithUnfinishedEntries keeps the target branches that are broken or have
	// a boarding entry that has not ended.
	WithUnfinishedEntries bool
}

// PeriodFilter selects unavailable periods for Periods. Its conditions are
// ANDed; a nil list does not filter and an empty one matches nothing.
type PeriodFilter struct {
	Projects []ids.ProjectID
	// Targets holds target branch names; the empty name selects the periods
	// of a whole project.
	Targets []string
	Reasons []train.UnavailableReason
	// Since, when not zero, keeps the periods open at Since or ended after it.
	Since time.Time
	// Until, when not zero, keeps the periods started before Until.
	Until time.Time
	// Open keeps the periods that have not ended.
	Open bool
}

// The subquery names the tenant itself: the tenant plugin scopes only the
// statement's own table.
const unfinishedOrBroken = `(broken OR EXISTS (SELECT 1 FROM train_entries e
	WHERE e.tenant_id = train_targets.tenant_id AND e.project_id = train_targets.project_id
	AND e.target = train_targets.target AND e.ended_at IS NULL))`

// Project returns the project's record. A project with no row gives
// train.DefaultParams, counters of 1 and Known false, not an error
// (design-train "只读的状态").
func (s *Store) Project(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (ProjectRecord, error) {
	records, err := readRecords(ctx, s, tx, "project", func(q *gorm.DB) *gorm.DB {
		return q.Where("project_id = ?", project).Limit(1)
	}, projectRow.record)
	switch {
	case err != nil:
		return ProjectRecord{}, err
	case len(records) == 0:
		return defaultProject(project), nil
	}
	return records[0], nil
}

// Projects returns the records of the projects that have a row, in project id
// order.
func (s *Store) Projects(ctx context.Context, tx *gorm.DB) ([]ProjectRecord, error) {
	return readRecords(ctx, s, tx, "projects", func(q *gorm.DB) *gorm.DB {
		return q.Order("project_id")
	}, projectRow.record)
}

// Targets returns the target branches f selects, in project and then target
// name order.
func (s *Store) Targets(ctx context.Context, tx *gorm.DB, f TargetFilter) ([]TargetRecord, error) {
	return readRecords(ctx, s, tx, "targets", func(q *gorm.DB) *gorm.DB {
		q = whereIn(whereIn(q, "project_id", f.Projects), "target", f.Targets)
		if f.WithUnfinishedEntries {
			q = q.Where(unfinishedOrBroken)
		}
		return q.Order("project_id, target")
	}, targetRow.record)
}

// Periods returns the unavailable periods f selects, in order of their start,
// then project id and number.
func (s *Store) Periods(ctx context.Context, tx *gorm.DB, f PeriodFilter) ([]PeriodRecord, error) {
	return readRecords(ctx, s, tx, "periods", func(q *gorm.DB) *gorm.DB {
		return f.where(q).Order(`started_at, project_id, "no"`)
	}, periodRow.record)
}

// where applies f's conditions, without an order.
func (f PeriodFilter) where(q *gorm.DB) *gorm.DB {
	q = whereIn(whereIn(whereIn(q, "project_id", f.Projects), "target", f.Targets), "reason", f.Reasons)
	if !f.Since.IsZero() {
		q = q.Where("(ended_at IS NULL OR ended_at > ?)", f.Since)
	}
	if !f.Until.IsZero() {
		q = q.Where("started_at < ?", f.Until)
	}
	if f.Open {
		q = q.Where("ended_at IS NULL")
	}
	return q
}

// BaseCheck returns the result of the basic check command with the given
// digest on base, and false when there is none.
func (s *Store) BaseCheck(ctx context.Context, tx *gorm.DB, project ids.ProjectID, base train.Commit, digest string) (BaseCheckRecord, bool, error) {
	records, err := readRecords(ctx, s, tx, "base check", func(q *gorm.DB) *gorm.DB {
		return q.Where("project_id = ? AND base = ? AND command_digest = ?", project, base, digest).Limit(1)
	}, baseCheckRow.record)
	if err != nil || len(records) == 0 {
		return BaseCheckRecord{}, false, err
	}
	return records[0], true, nil
}

// BaseChecks returns the results of the basic check command with the given
// digest on any of bases, in base order. No bases give nil without a
// statement; a missing project or digest is refused with ErrInvalid.
func (s *Store) BaseChecks(ctx context.Context, tx *gorm.DB, project ids.ProjectID, digest string, bases []train.Commit) ([]BaseCheckRecord, error) {
	if err := checkFields(ErrInvalid, "is missing", []fieldCheck{{"project", project != ""}, {"digest", digest != ""}}); err != nil {
		return nil, err
	}
	if len(bases) == 0 {
		return nil, nil
	}
	return readRecords(ctx, s, tx, "base checks", func(q *gorm.DB) *gorm.DB {
		return q.Where("project_id = ? AND command_digest = ? AND base IN ?", project, digest, bases).Order("base")
	}, baseCheckRow.record)
}

func defaultProject(project ids.ProjectID) ProjectRecord {
	return ProjectRecord{
		Project:  project,
		Params:   train.DefaultParams(),
		Counters: Counters{NextEntrySeq: 1, NextReportNumber: 1, NextSegmentNumber: 1, NextEventSeq: 1},
	}
}

// ReadOnly runs fn in a read-only transaction the store opens with
// dbtx.ReadOnly, so the reads fn makes with its tx see one snapshot. The
// transaction commits when fn returns nil and rolls back otherwise; fn's error
// is returned unchanged, a failure to begin or commit as the driver reports
// it.
func (s *Store) ReadOnly(ctx context.Context, fn func(tx *gorm.DB) error) error {
	return dbtx.ReadOnly(ctx, s.db, nil, fn)
}

func (s *Store) read(ctx context.Context, tx *gorm.DB, what string, fn func(tx *gorm.DB) error) error {
	if err := dbtx.ReadOnly(ctx, s.db, tx, fn); err != nil {
		return fmt.Errorf("train store: read %s: %w", what, err)
	}
	return nil
}

func readRecords[R, Rec any](ctx context.Context, s *Store, tx *gorm.DB, what string, query func(*gorm.DB) *gorm.DB, record func(R) Rec) ([]Rec, error) {
	var rows []R
	if err := s.read(ctx, tx, what, func(tx *gorm.DB) error { return query(tx).Find(&rows).Error }); err != nil {
		return nil, err
	}
	return convertSlice(rows, record), nil
}

// whereIn leaves q as it is for nil values; empty ones match no row.
func whereIn[T any](q *gorm.DB, column string, values []T) *gorm.DB {
	if values == nil {
		return q
	}
	return q.Where(column+" IN ?", values)
}
