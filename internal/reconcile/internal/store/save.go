package store

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/reconcile"
)

// ErrInvalidCheck is returned by SaveCheck and RecordAlive for an input that
// breaks their contract; nothing is written then.
var ErrInvalidCheck = errors.New("reconcile store: invalid check")

// createBatch is the number of rows one insert statement carries.
const createBatch = 100

// CheckResult is what one successful check stores.
type CheckResult struct {
	// At is the Now of the check's Snapshot, taken before the Snapshot's read
	// transaction began.
	At time.Time
	// Found are the anomalies reconcile itself found, one per key, each of
	// source reconcile.SourceReconcile.
	Found []reconcile.Anomaly
	// Stalls are the engine's stall records of the same Snapshot.
	Stalls []reconcile.StallFact
	// Waiting are the waiting units of the check.
	Waiting []reconcile.WaitingUnit
	// Opened are the periods to open, each with a nil End.
	Opened []reconcile.Period
	// Closed are periods with an End. Each closes the stored open period of
	// the same kind, scope and start, or is stored as a closed period when
	// there is none.
	Closed []reconcile.Period
}

func (r CheckResult) validate() error {
	if r.At.IsZero() {
		return fmt.Errorf("%w: the check time is zero", ErrInvalidCheck)
	}
	seen := make(map[reconcile.CauseKey]bool, len(r.Found))
	for _, a := range r.Found {
		if _, err := reconcile.ParseCauseKey(string(a.Key)); err != nil {
			return fmt.Errorf("%w: finding %q: %w", ErrInvalidCheck, a.Key, err)
		}
		if seen[a.Key] {
			return fmt.Errorf("%w: finding %s is listed twice", ErrInvalidCheck, a.Key)
		}
		seen[a.Key] = true
		if a.Source != reconcile.SourceReconcile {
			return fmt.Errorf("%w: finding %s has source %s, want %s", ErrInvalidCheck, a.Key, a.Source, reconcile.SourceReconcile)
		}
	}
	for _, p := range r.Opened {
		if p.End != nil {
			return fmt.Errorf("%w: the period %s from %v to open has an end", ErrInvalidCheck, p.Kind, p.Start)
		}
	}
	for _, p := range r.Closed {
		if p.End == nil {
			return fmt.Errorf("%w: the period %s from %v to close has no end", ErrInvalidCheck, p.Kind, p.Start)
		}
	}
	return nil
}

// SaveCheck stores the result of a check in one transaction: it replaces the
// check results with r.Found and r.Waiting; updates the records from the
// composition of r.Found and r.Stalls, a new record for a key without a
// present one and a clearing for a present record whose key is absent, except
// one that appeared after r.At; stores the periods; and sets the check time.
// It never changes a record's known mark. Positions are given to the
// appearances, then to the clearings, each in key order. The change sequence
// rises after the commit. It returns ErrInvalidCheck, writing nothing, when a
// key of r.Found repeats or does not parse, a finding's source is not
// reconcile.SourceReconcile, r.At is zero, a period to open has an end or a
// period to close has none.
func (s *Store) SaveCheck(ctx context.Context, r CheckResult) error {
	if err := r.validate(); err != nil {
		return err
	}
	return db.Transact(ctx, s.db, func(ctx context.Context, tx *gorm.DB) error {
		if err := changeseq.BumpAfterCommit(ctx, s.seq); err != nil {
			return err
		}
		state, err := loadState(tx)
		if err != nil {
			return err
		}
		if err = replaceResults(tx, r.Found, r.Waiting); err != nil {
			return err
		}
		last, err := updateRecords(tx, compose(r.Found, r.Stalls), r.At, state.LastPos)
		if err != nil {
			return err
		}
		if err = storePeriods(tx, r.Closed, r.Opened); err != nil {
			return err
		}
		return updateState(tx, state, map[string]any{"checked_at": r.At.UTC(), "last_pos": last})
	})
}

// RecordAlive sets the instant the service was last alive to at and, when gap
// is not nil, stores it as a closed period in the same transaction. It does
// not advance the change sequence: nothing the read interface returns
// changes. It returns ErrInvalidCheck, writing nothing, when at is zero or gap
// has no end.
func (s *Store) RecordAlive(ctx context.Context, at time.Time, gap *reconcile.Period) error {
	if at.IsZero() {
		return fmt.Errorf("%w: the alive instant is zero", ErrInvalidCheck)
	}
	if gap != nil && gap.End == nil {
		return fmt.Errorf("%w: the gap %s from %v has no end", ErrInvalidCheck, gap.Kind, gap.Start)
	}
	return db.Transact(ctx, s.db, func(_ context.Context, tx *gorm.DB) error {
		state, err := loadState(tx)
		if err != nil {
			return err
		}
		if gap != nil {
			if err = storeClosed(tx, *gap); err != nil {
				return err
			}
		}
		return updateState(tx, state, map[string]any{"alive_at": at.UTC()})
	})
}

// loadState returns the tenant's check state, creating its row the first
// time.
func loadState(tx *gorm.DB) (CheckStateRow, error) {
	var row CheckStateRow
	res := tx.Limit(1).Find(&row)
	if res.Error != nil {
		return CheckStateRow{}, res.Error
	}
	if res.RowsAffected == 0 {
		if err := tx.Create(&row).Error; err != nil {
			return CheckStateRow{}, err
		}
	}
	return row, nil
}

// updateState sets columns of the tenant's check state that loadState read
// as old. The row must still have the last position old has.
func updateState(tx *gorm.DB, old CheckStateRow, columns map[string]any) error {
	return updateOne(tx.Model(&CheckStateRow{}).Where("last_pos = ?", old.LastPos), "the check state", columns)
}

// updateOne sets columns of the one row that query selects.
func updateOne(query *gorm.DB, what string, columns map[string]any) error {
	res := query.Updates(columns)
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected != 1 {
		return fmt.Errorf("reconcile store: updating %s changed %d rows, want 1", what, res.RowsAffected)
	}
	return nil
}

// replaceResults replaces the tenant's check results with the findings and
// the waiting units.
func replaceResults(tx *gorm.DB, found []reconcile.Anomaly, waiting []reconcile.WaitingUnit) error {
	err := tx.Where("kind IN ?", []string{resultKindAnomaly, resultKindWaitingUnit}).Delete(&CheckResultRow{}).Error
	if err != nil {
		return err
	}
	rows := make([]CheckResultRow, 0, len(found)+len(waiting))
	for _, a := range found {
		row, err := findingRow(a)
		if err != nil {
			return err
		}
		rows = append(rows, row)
	}
	for _, u := range waiting {
		row, err := waitingUnitRow(u)
		if err != nil {
			return err
		}
		rows = append(rows, row)
	}
	if len(rows) == 0 {
		return nil
	}
	return tx.CreateInBatches(rows, createBatch).Error
}

// seenRow returns the columns of a record that a check seeing the anomaly at
// the instant at sets: everything but the positions, the clearing and the
// known mark.
func seenRow(a reconcile.Anomaly, at time.Time) (AnomalyRecordRow, error) {
	affected, err := encodeAffected(a.Affected)
	if err != nil {
		return AnomalyRecordRow{}, fmt.Errorf("anomaly %s: %w", a.Key, err)
	}
	projects, err := encodeProjects(a.Affected)
	if err != nil {
		return AnomalyRecordRow{}, fmt.Errorf("anomaly %s: %w", a.Key, err)
	}
	return AnomalyRecordRow{
		CauseKey:      string(a.Key),
		Source:        text(a.Source),
		StopsDispatch: a.StopsDispatch,
		Affected:      affected,
		Projects:      projects,
		Since:         a.Since.UTC(),
		AppearedAt:    at,
		LastSeenAt:    at,
	}, nil
}

// updateRecords brings the records in line with the anomalies of a check at
// the instant at and returns the last position given out, the first new one
// being last+1. A present record of an anomaly's key is updated, one without
// a present record gets a new record, and a present record whose key is not
// among the anomalies is cleared unless it appeared after at.
func updateRecords(tx *gorm.DB, anomalies []reconcile.Anomaly, at time.Time, last uint64) (uint64, error) {
	var present []AnomalyRecordRow
	if err := tx.Where("cleared_pos IS NULL").Order("cause_key").Find(&present).Error; err != nil {
		return 0, err
	}
	unseen := make(map[string]AnomalyRecordRow, len(present))
	for _, r := range present {
		unseen[r.CauseKey] = r
	}
	sorted := slices.SortedFunc(slices.Values(anomalies), func(a, b reconcile.Anomaly) int {
		return strings.Compare(string(a.Key), string(b.Key))
	})
	at = at.UTC()
	for _, a := range sorted {
		row, err := seenRow(a, at)
		if err != nil {
			return 0, err
		}
		r, ok := unseen[row.CauseKey]
		if !ok {
			last++
			row.AppearedPos = last
			if err = tx.Create(&row).Error; err != nil {
				return 0, err
			}
			continue
		}
		delete(unseen, row.CauseKey)
		err = updateOne(tx.Model(&AnomalyRecordRow{}).Where("appeared_pos = ?", r.AppearedPos), "record "+row.CauseKey,
			map[string]any{
				"source":         row.Source,
				"stops_dispatch": row.StopsDispatch,
				"affected":       row.Affected,
				"projects":       row.Projects,
				"since":          row.Since,
				"last_seen_at":   at,
			})
		if err != nil {
			return 0, err
		}
	}
	for _, r := range present {
		if _, ok := unseen[r.CauseKey]; !ok || r.AppearedAt.After(at) {
			continue
		}
		last++
		err := updateOne(tx.Model(&AnomalyRecordRow{}).Where("appeared_pos = ?", r.AppearedPos), "record "+r.CauseKey,
			map[string]any{"cleared_at": at, "cleared_pos": last})
		if err != nil {
			return 0, err
		}
	}
	return last, nil
}

// samePeriod selects the periods of the kind and scope of row.
func samePeriod(tx *gorm.DB, row ExcludedPeriodRow) *gorm.DB {
	return tx.Model(&ExcludedPeriodRow{}).Where("kind = ? AND scope_project = ? AND scope_kind = ? AND scope_id = ?",
		row.Kind, row.ScopeProject, row.ScopeKind, row.ScopeID)
}

// storePeriods closes or stores the closed periods, then opens the periods
// to open, so that a period that closes and one of the same kind and scope
// that opens in one check both take effect.
func storePeriods(tx *gorm.DB, closed, opened []reconcile.Period) error {
	for _, p := range closed {
		if err := storeClosed(tx, p); err != nil {
			return err
		}
	}
	for _, p := range opened {
		if err := storeOpened(tx, p); err != nil {
			return err
		}
	}
	return nil
}

// storeOpened stores an open period unless a period of its kind and scope is
// open.
func storeOpened(tx *gorm.DB, p reconcile.Period) error {
	row := newExcludedPeriodRow(p)
	var open int64
	if err := samePeriod(tx, row).Where("end_at IS NULL").Count(&open).Error; err != nil {
		return err
	}
	if open > 0 {
		return nil
	}
	return tx.Create(&row).Error
}

// storeClosed ends the open period of the kind, scope and start of a closed
// period. Without one it stores the closed period, unless a period of the
// same kind, scope and start is stored already.
func storeClosed(tx *gorm.DB, p reconcile.Period) error {
	row := newExcludedPeriodRow(p)
	res := samePeriod(tx, row).Where("start_at = ? AND end_at IS NULL", row.StartAt).Update("end_at", row.EndAt.UTC())
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected > 0 {
		return nil
	}
	var stored int64
	if err := samePeriod(tx, row).Where("start_at = ?", row.StartAt).Count(&stored).Error; err != nil {
		return err
	}
	if stored > 0 {
		return nil
	}
	return tx.Create(&row).Error
}
