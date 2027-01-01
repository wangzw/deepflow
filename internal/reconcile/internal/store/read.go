package store

import (
	"context"
	"encoding/base64"
	"fmt"
	"strconv"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/reconcile"
)

// cursorPrefix starts the text of every cursor Records gives out.
const cursorPrefix = "appeared-before:"

// encodeCursor returns the cursor of the page of records that appeared before
// pos.
func encodeCursor(pos uint64) string {
	return base64.RawURLEncoding.EncodeToString([]byte(cursorPrefix + strconv.FormatUint(pos, 10)))
}

// parseCursor returns the position encodeCursor encoded in s, and zero for
// the empty cursor. Anything else is ErrInvalidQuery.
func parseCursor(s string) (uint64, error) {
	if s == "" {
		return 0, nil
	}
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err == nil {
		text, ok := strings.CutPrefix(string(b), cursorPrefix)
		pos, perr := strconv.ParseUint(text, 10, 64)
		if ok && perr == nil && pos > 0 && encodeCursor(pos) == s {
			return pos, nil
		}
	}
	return 0, fmt.Errorf("%w: cursor %q was not given by this service", reconcile.ErrInvalidQuery, s)
}

// readState returns the tenant's check state, the zero row before the first
// write.
func readState(tx *gorm.DB) (CheckStateRow, error) {
	var row CheckStateRow
	if err := tx.Limit(1).Find(&row).Error; err != nil {
		return CheckStateRow{}, err
	}
	return row, nil
}

func checkedAt(state CheckStateRow) time.Time {
	if state.CheckedAt == nil {
		return time.Time{}
	}
	return utc(*state.CheckedAt)
}

func checkResults(tx *gorm.DB, kind string) ([]CheckResultRow, error) {
	var rows []CheckResultRow
	if err := tx.Where("kind = ?", kind).Order("ref").Find(&rows).Error; err != nil {
		return nil, err
	}
	return rows, nil
}

// presentKnown returns the marks of the present records that are known, by
// key.
func presentKnown(tx *gorm.DB) (map[reconcile.CauseKey]*reconcile.Known, error) {
	var rows []AnomalyRecordRow
	err := tx.Select("cause_key", "known_reason", "known_at").
		Where("cleared_pos IS NULL AND known_at IS NOT NULL").
		Find(&rows).Error
	if err != nil {
		return nil, err
	}
	known := make(map[reconcile.CauseKey]*reconcile.Known, len(rows))
	for _, r := range rows {
		if r.KnownReason != nil && r.KnownAt != nil {
			known[reconcile.CauseKey(r.CauseKey)] = &reconcile.Known{Reason: *r.KnownReason, At: utc(*r.KnownAt)}
		}
	}
	return known, nil
}

// Current returns the findings of the last saved check composed with the
// stall records the StallSource reads in the same transaction, each with the
// mark of the present record of its key. CheckedAt is zero before the first
// saved check.
func (s *Store) Current(ctx context.Context, tx *gorm.DB) (reconcile.CurrentAnomalies, error) {
	var out reconcile.CurrentAnomalies
	err := dbtx.ReadOnly(ctx, s.db, tx, func(tx *gorm.DB) error {
		state, err := readState(tx)
		if err != nil {
			return err
		}
		rows, err := checkResults(tx, resultKindAnomaly)
		if err != nil {
			return err
		}
		found := make([]reconcile.Anomaly, len(rows))
		for i, r := range rows {
			if found[i], err = r.finding(); err != nil {
				return err
			}
		}
		known, err := presentKnown(tx)
		if err != nil {
			return err
		}
		stalls, err := s.stalls.Stalls(ctx, tx)
		if err != nil {
			return fmt.Errorf("reading the engine's stall records: %w", err)
		}
		anomalies := compose(found, stalls)
		for i := range anomalies {
			anomalies[i].Known = known[anomalies[i].Key]
		}
		out = reconcile.CurrentAnomalies{Anomalies: anomalies, CheckedAt: checkedAt(state)}
		return nil
	})
	if err != nil {
		return reconcile.CurrentAnomalies{}, err
	}
	return out, nil
}

// WaitingUnits returns the waiting units of the last saved check, by item id.
// CheckedAt is zero before the first saved check.
func (s *Store) WaitingUnits(ctx context.Context, tx *gorm.DB) (reconcile.WaitingUnits, error) {
	var out reconcile.WaitingUnits
	err := dbtx.ReadOnly(ctx, s.db, tx, func(tx *gorm.DB) error {
		state, err := readState(tx)
		if err != nil {
			return err
		}
		rows, err := checkResults(tx, resultKindWaitingUnit)
		if err != nil {
			return err
		}
		units := make([]reconcile.WaitingUnit, len(rows))
		for i, r := range rows {
			if units[i], err = r.waitingUnit(); err != nil {
				return err
			}
		}
		out = reconcile.WaitingUnits{Units: units, CheckedAt: checkedAt(state)}
		return nil
	})
	if err != nil {
		return reconcile.WaitingUnits{}, err
	}
	return out, nil
}

// filterRecords returns the records of tx that match the filters of q.
func filterRecords(tx *gorm.DB, q reconcile.RecordQuery) *gorm.DB {
	tx = tx.Model(&AnomalyRecordRow{})
	if q.Project != "" {
		tx = tx.Where("EXISTS (SELECT 1 FROM json_each(reconcile_anomaly_records.projects) WHERE json_each.value = ?)",
			string(q.Project))
	}
	if q.Key != "" {
		tx = tx.Where("cause_key = ?", string(q.Key))
	}
	if q.Known != nil {
		if *q.Known {
			tx = tx.Where("known_at IS NOT NULL")
		} else {
			tx = tx.Where("known_at IS NULL")
		}
	}
	if q.Present != nil {
		if *q.Present {
			tx = tx.Where("cleared_pos IS NULL")
		} else {
			tx = tx.Where("cleared_pos IS NOT NULL")
		}
	}
	return tx
}

func records(rows []AnomalyRecordRow) ([]reconcile.Record, error) {
	list := make([]reconcile.Record, len(rows))
	for i, r := range rows {
		rec, err := r.record()
		if err != nil {
			return nil, err
		}
		list[i] = rec
	}
	return list, nil
}

// Records returns a page of the records that match q, newest appearance
// first. Total counts every match; Next is empty on the last page. It returns
// reconcile.ErrInvalidQuery for a non-positive limit or a cursor that Records
// did not give for this tenant.
func (s *Store) Records(ctx context.Context, tx *gorm.DB, q reconcile.RecordQuery) (reconcile.RecordPage, error) {
	if q.Limit <= 0 {
		return reconcile.RecordPage{}, fmt.Errorf("%w: limit %d is not positive", reconcile.ErrInvalidQuery, q.Limit)
	}
	before, cursorErr := parseCursor(q.Cursor)
	if cursorErr != nil {
		return reconcile.RecordPage{}, cursorErr
	}
	var page reconcile.RecordPage
	err := dbtx.ReadOnly(ctx, s.db, tx, func(tx *gorm.DB) error {
		var err error
		page, err = recordPage(tx, q, before)
		return err
	})
	if err != nil {
		return reconcile.RecordPage{}, err
	}
	return page, nil
}

// recordPage reads the page of q whose records appeared before the position
// before, or the first page when before is zero.
func recordPage(tx *gorm.DB, q reconcile.RecordQuery, before uint64) (reconcile.RecordPage, error) {
	state, err := readState(tx)
	if err != nil {
		return reconcile.RecordPage{}, err
	}
	if before > state.LastPos {
		return reconcile.RecordPage{}, fmt.Errorf("%w: cursor %q was not given by this service", reconcile.ErrInvalidQuery, q.Cursor)
	}
	var total int64
	if err = filterRecords(tx, q).Count(&total).Error; err != nil {
		return reconcile.RecordPage{}, err
	}
	query := filterRecords(tx, q)
	if before > 0 {
		query = query.Where("appeared_pos < ?", before)
	}
	var rows []AnomalyRecordRow
	if err = query.Order("appeared_pos DESC").Limit(q.Limit + 1).Find(&rows).Error; err != nil {
		return reconcile.RecordPage{}, err
	}
	page := reconcile.RecordPage{Total: int(total)}
	if len(rows) > q.Limit {
		rows = rows[:q.Limit]
		page.Next = encodeCursor(rows[len(rows)-1].AppearedPos)
	}
	if page.Records, err = records(rows); err != nil {
		return reconcile.RecordPage{}, err
	}
	return page, nil
}

// RecordsSince returns at most limit appearances and clearings with a
// position after after, in position order, each with the record as it is
// now. Last is the position of the last change returned, or after when there
// is none. It returns reconcile.ErrInvalidQuery for a non-positive limit and
// reconcile.ErrInvalidPosition for a position beyond the last one given out.
func (s *Store) RecordsSince(ctx context.Context, tx *gorm.DB, after reconcile.Position, limit int) (reconcile.RecordChanges, error) {
	if limit <= 0 {
		return reconcile.RecordChanges{}, fmt.Errorf("%w: limit %d is not positive", reconcile.ErrInvalidQuery, limit)
	}
	var out reconcile.RecordChanges
	err := dbtx.ReadOnly(ctx, s.db, tx, func(tx *gorm.DB) error {
		state, err := readState(tx)
		if err != nil {
			return err
		}
		if uint64(after) > state.LastPos {
			return fmt.Errorf("%w: %d is beyond the last position %d", reconcile.ErrInvalidPosition, after, state.LastPos)
		}
		var appeared, cleared []AnomalyRecordRow
		err = tx.Where("appeared_pos > ?", uint64(after)).Order("appeared_pos").Limit(limit).Find(&appeared).Error
		if err != nil {
			return err
		}
		err = tx.Where("cleared_pos > ?", uint64(after)).Order("cleared_pos").Limit(limit).Find(&cleared).Error
		if err != nil {
			return err
		}
		out, err = mergeChanges(appeared, cleared, limit)
		if err != nil {
			return err
		}
		if out.Last == 0 {
			out.Last = after
		}
		return nil
	})
	if err != nil {
		return reconcile.RecordChanges{}, err
	}
	return out, nil
}

// LastPosition returns the position of the newest appearance or clearing of
// the tenant, zero before the first.
func (s *Store) LastPosition(ctx context.Context, tx *gorm.DB) (reconcile.Position, error) {
	var last reconcile.Position
	err := dbtx.ReadOnly(ctx, s.db, tx, func(tx *gorm.DB) error {
		state, err := readState(tx)
		last = reconcile.Position(state.LastPos)
		return err
	})
	if err != nil {
		return 0, err
	}
	return last, nil
}

// mergeChanges returns the first limit changes of the appearances and the
// clearings, each list in position order, with Last the position of the last
// change and zero when there is none.
func mergeChanges(appeared, cleared []AnomalyRecordRow, limit int) (reconcile.RecordChanges, error) {
	var out reconcile.RecordChanges
	for len(out.Changes) < limit && (len(appeared) > 0 || len(cleared) > 0) {
		var row AnomalyRecordRow
		change := reconcile.RecordChange{Kind: reconcile.RecordAppeared}
		if len(cleared) == 0 || (len(appeared) > 0 && appeared[0].AppearedPos < *cleared[0].ClearedPos) {
			row, appeared = appeared[0], appeared[1:]
			change.Pos = reconcile.Position(row.AppearedPos)
		} else {
			row, cleared = cleared[0], cleared[1:]
			change.Kind = reconcile.RecordCleared
			change.Pos = reconcile.Position(*row.ClearedPos)
		}
		rec, err := row.record()
		if err != nil {
			return reconcile.RecordChanges{}, err
		}
		change.Record = rec
		out.Changes = append(out.Changes, change)
		out.Last = change.Pos
	}
	return out, nil
}

func periods(rows []ExcludedPeriodRow) []reconcile.Period {
	list := make([]reconcile.Period, len(rows))
	for i, r := range rows {
		list[i] = r.period()
	}
	return list
}

func orderPeriods(tx *gorm.DB) *gorm.DB {
	return tx.Order("start_at").Order("kind").Order("scope_project").Order("scope_kind").Order("scope_id")
}

// OpenPeriods returns the excluded periods that have not ended, by start.
func (s *Store) OpenPeriods(ctx context.Context, tx *gorm.DB) ([]reconcile.Period, error) {
	var rows []ExcludedPeriodRow
	err := dbtx.ReadOnly(ctx, s.db, tx, func(tx *gorm.DB) error {
		return orderPeriods(tx.Where("end_at IS NULL")).Find(&rows).Error
	})
	if err != nil {
		return nil, err
	}
	return periods(rows), nil
}

// Periods returns the excluded periods that have not ended and those that
// ended after endedAfter, by start.
func (s *Store) Periods(ctx context.Context, tx *gorm.DB, endedAfter time.Time) ([]reconcile.Period, error) {
	var rows []ExcludedPeriodRow
	err := dbtx.ReadOnly(ctx, s.db, tx, func(tx *gorm.DB) error {
		return orderPeriods(tx.Where("(end_at IS NULL OR end_at > ?)", endedAfter.UTC())).Find(&rows).Error
	})
	if err != nil {
		return nil, err
	}
	return periods(rows), nil
}

// LastAlive returns the last recorded instant the service was alive, zero
// when none is recorded.
func (s *Store) LastAlive(ctx context.Context, tx *gorm.DB) (time.Time, error) {
	var state CheckStateRow
	err := dbtx.ReadOnly(ctx, s.db, tx, func(tx *gorm.DB) error {
		var err error
		state, err = readState(tx)
		return err
	})
	if err != nil || state.AliveAt == nil {
		return time.Time{}, err
	}
	return utc(*state.AliveAt), nil
}
