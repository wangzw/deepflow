package store

import (
	"context"
	"fmt"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
)

const maxPageLimit = 1000

// Position is the key of the last record of a page, which the next page of
// the same read starts after. Number is the entry's sequence number, the
// segment's, report's or period's number, or the action's or event's Seq;
// Base and Digest are used for base checks only, which have no Number.
//
// The page reads (EntryPage, SegmentPage, ReportPage, ActionPage, EventPage,
// PeriodPage and BaseCheckPage) return the records their filter selects after
// a Position, or from the first when it is nil, in project order and then in
// the order of the rest of the key, at most limit of them, with how many
// records the filter selects in all. They read both in tx, or in one
// read-only transaction they open when tx is nil. A limit outside 1 to 1000
// is refused with ErrInvalid.
type Position struct {
	Project ids.ProjectID
	Number  int64
	Base    train.Commit
	Digest  string
}

// EventFilter selects events for EventPage. Its conditions are ANDed; a nil
// list does not filter and an empty one matches nothing.
type EventFilter struct {
	Projects []ids.ProjectID
	Kinds    []train.EventKind
	// Targets holds the target branches of the events: those of the boarding
	// entries of entry events and those in the payload of target-broken,
	// target-recovered and landed-content-gone events. A sandbox event has no
	// target.
	Targets []string
}

// BaseCheckFilter selects basic check results for BaseCheckPage. Its
// conditions are ANDed; a nil list does not filter and an empty one matches
// nothing.
type BaseCheckFilter struct {
	Projects []ids.ProjectID
	// Passed, when not nil, keeps the results that passed as it says.
	Passed *bool
}

// EntryPage is the page read of boarding entries, each with its
// dependencies; see Position. f.NewestFirst and f.Limit set their own order
// and page and are refused with ErrInvalid.
func (s *Store) EntryPage(ctx context.Context, tx *gorm.DB, f EntryFilter, after *Position, limit int) ([]EntryRecord, int, error) {
	if err := checkFields(ErrInvalid, pageProblem, []fieldCheck{
		{"EntryFilter.NewestFirst", !f.NewestFirst},
		{"EntryFilter.Limit", f.Limit == 0},
	}); err != nil {
		return nil, 0, err
	}
	return readPage(ctx, s, tx, "entry page", &entryRow{}, numberOrder("seq"), f.where, after, limit, findEntries)
}

// SegmentPage is the page read of segments, each with its check runs in
// their order; see Position.
func (s *Store) SegmentPage(ctx context.Context, tx *gorm.DB, f SegmentFilter, after *Position, limit int) ([]SegmentRecord, int, error) {
	return readPage(ctx, s, tx, "segment page", &segmentRow{}, numberOrder("number"), f.where, after, limit, findSegments)
}

// ReportPage is the page read of reports; see Position.
func (s *Store) ReportPage(ctx context.Context, tx *gorm.DB, f ReportFilter, after *Position, limit int) ([]ReportRecord, int, error) {
	return readPage(ctx, s, tx, "report page", &reportRow{}, numberOrder("number"), f.where, after, limit, findRows(reportRow.record))
}

// ActionPage is the page read of action records, in Seq order within a
// project; see Position. f.After and f.Limit set their own page and are
// refused with ErrInvalid.
func (s *Store) ActionPage(ctx context.Context, tx *gorm.DB, f ActionFilter, after *Position, limit int) ([]ActionRecord, int, error) {
	if err := checkFields(ErrInvalid, pageProblem, []fieldCheck{
		{"ActionFilter.After", f.After == 0},
		{"ActionFilter.Limit", f.Limit == 0},
	}); err != nil {
		return nil, 0, err
	}
	return readPage(ctx, s, tx, "action page", &actionRow{}, numberOrder("seq"), f.where, after, limit, findRows(actionRow.record))
}

// EventPage is the page read of events, each payload decoded as Events
// decodes it; see Position. An event whose payload does not decode fails the
// read with an error naming its number.
func (s *Store) EventPage(ctx context.Context, tx *gorm.DB, f EventFilter, after *Position, limit int) ([]train.Event, int, error) {
	return readPage(ctx, s, tx, "event page", &eventRow{}, numberOrder("seq"), f.where, after, limit,
		func(tx *gorm.DB, query func(*gorm.DB) *gorm.DB) ([]train.Event, error) {
			var rows []eventRow
			if err := query(tx).Find(&rows).Error; err != nil {
				return nil, err
			}
			return eventsOf(rows)
		})
}

// PeriodPage is the page read of unavailable periods; see Position.
func (s *Store) PeriodPage(ctx context.Context, tx *gorm.DB, f PeriodFilter, after *Position, limit int) ([]PeriodRecord, int, error) {
	return readPage(ctx, s, tx, "period page", &periodRow{}, numberOrder(`"no"`), f.where, after, limit, findRows(periodRow.record))
}

// BaseCheckPage is the page read of basic check results, in base and then
// digest order within a project; see Position.
func (s *Store) BaseCheckPage(ctx context.Context, tx *gorm.DB, f BaseCheckFilter, after *Position, limit int) ([]BaseCheckRecord, int, error) {
	return readPage(ctx, s, tx, "base check page", &baseCheckRow{}, baseCheckOrder, f.where, after, limit, findRows(baseCheckRow.record))
}

func (f EventFilter) where(q *gorm.DB) *gorm.DB {
	q = whereIn(whereIn(q, "project_id", f.Projects), "kind", f.Kinds)
	if f.Targets == nil {
		return q
	}
	return q.Where("(entry_target IN ? OR (kind IN ? AND json_extract(payload, '$.Target') IN ?))", f.Targets, targetPayloadKinds, f.Targets)
}

// targetPayloadKinds are the kinds of the events that belong to a target
// branch and carry its name in the payload.
var targetPayloadKinds = []train.EventKind{train.EventTargetBroken, train.EventTargetRecovered, train.EventLandedContentGone}

func (f BaseCheckFilter) where(q *gorm.DB) *gorm.DB {
	q = whereIn(q, "project_id", f.Projects)
	if f.Passed != nil {
		q = q.Where("passed = ?", *f.Passed)
	}
	return q
}

const pageProblem = "cannot be set in a page read"

// pageOrder is the key a table's page reads follow: its columns, the
// condition that keeps the rows after a Position and the Position's values
// for that condition.
type pageOrder struct {
	columns, after string
	values         func(Position) []any
}

func numberOrder(column string) pageOrder {
	return pageOrder{
		columns: "project_id, " + column,
		after:   "(project_id, " + column + ") > (?, ?)",
		values:  func(p Position) []any { return []any{p.Project, p.Number} },
	}
}

var baseCheckOrder = pageOrder{
	columns: "project_id, base, command_digest",
	after:   "(project_id, base, command_digest) > (?, ?, ?)",
	values:  func(p Position) []any { return []any{p.Project, p.Base, p.Digest} },
}

// readPage counts the rows of model's table that where selects and reads,
// with find, at most limit of them after after in order o, both in one
// transaction.
func readPage[Rec any](ctx context.Context, s *Store, tx *gorm.DB, what string, model any, o pageOrder,
	where func(*gorm.DB) *gorm.DB, after *Position, limit int, find func(tx *gorm.DB, query func(*gorm.DB) *gorm.DB) ([]Rec, error),
) ([]Rec, int, error) {
	if limit < 1 || limit > maxPageLimit {
		return nil, 0, fmt.Errorf("%w: page limit %d is not between 1 and %d", ErrInvalid, limit, maxPageLimit)
	}
	page := func(q *gorm.DB) *gorm.DB {
		q = where(q)
		if after != nil {
			q = q.Where(o.after, o.values(*after)...)
		}
		return q.Order(o.columns).Limit(limit)
	}
	var records []Rec
	var total int64
	err := s.read(ctx, tx, what, func(tx *gorm.DB) error {
		err := where(tx.Model(model)).Count(&total).Error
		if err == nil {
			records, err = find(tx, page)
		}
		return err
	})
	if err != nil {
		return nil, 0, err
	}
	return records, int(total), nil
}

// findRows returns a find for readPage that converts each row with record.
func findRows[R, Rec any](record func(R) Rec) func(*gorm.DB, func(*gorm.DB) *gorm.DB) ([]Rec, error) {
	return func(tx *gorm.DB, query func(*gorm.DB) *gorm.DB) ([]Rec, error) {
		var rows []R
		if err := query(tx).Find(&rows).Error; err != nil {
			return nil, err
		}
		return convertSlice(rows, record), nil
	}
}
