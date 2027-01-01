// Package read answers reads of telemetry's tables: the Reader that backs
// telemetry.Reads and the query kinds of those tables.
package read

import (
	"context"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/telemetry"
	"github.com/wangzw/deepflow/internal/telemetry/internal/store"
)

// Reader reads telemetry's tables and reports its change sequence: it has
// every method of telemetry.Reads but CommandRecords, plus Commands, which
// returns the command records as stored. ctx carries the tenant; a ctx without
// one fails with an error matching tenant.ErrNoTenantInContext. A tx parameter
// is the caller's read-only transaction, used as given; nil means the method
// reads in a read-only transaction of its own. Safe for concurrent use when
// the waiter is.
type Reader struct {
	db *gorm.DB
	w  changeseq.Waiter
}

// New returns a Reader on db whose change sequence is w's.
func New(db *gorm.DB, w changeseq.Waiter) *Reader {
	return &Reader{db: db, w: w}
}

// ChangeSeq returns the waiter's current sequence.
func (r *Reader) ChangeSeq() uint64 { return r.w.ChangeSeq() }

// WaitChange returns what the waiter's WaitChange returns for ctx and seen.
func (r *Reader) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	return r.w.WaitChange(ctx, seen)
}

// RunDetail returns the summary and completion state of run, or an error
// matching telemetry.ErrUnknownRun when telemetry has no record of it.
func (r *Reader) RunDetail(ctx context.Context, tx *gorm.DB, run ids.RunID) (telemetry.RunDetail, error) {
	return readOnly(ctx, r, tx, func(tx *gorm.DB) (telemetry.RunDetail, error) {
		return store.RunDetail(ctx, tx, run)
	})
}

// RunDetails is the batch form of RunDetail: a run telemetry has no record of
// is absent from the map, and a run given twice is answered once.
func (r *Reader) RunDetails(ctx context.Context, tx *gorm.DB, runs []ids.RunID) (map[ids.RunID]telemetry.RunDetail, error) {
	return readOnly(ctx, r, tx, func(tx *gorm.DB) (map[ids.RunID]telemetry.RunDetail, error) {
		return store.RunDetails(ctx, tx, runs)
	})
}

// Commands returns the stored completion state and command records of each
// of runs telemetry has a record of, the commands ordered by time then
// tool-use id. It completes no run: a run that ended without completion comes
// back pending with the commands received so far.
func (r *Reader) Commands(ctx context.Context, tx *gorm.DB, runs []ids.RunID) (map[ids.RunID]telemetry.RunCommands, error) {
	return readOnly(ctx, r, tx, func(tx *gorm.DB) (map[ids.RunID]telemetry.RunCommands, error) {
		return store.Commands(ctx, tx, runs)
	})
}

// DropCounts returns the drop counts whose UTC day lies between the UTC days
// of from and to, inclusive, ordered by day then reason.
func (r *Reader) DropCounts(ctx context.Context, tx *gorm.DB, from, to time.Time) ([]telemetry.DropCount, error) {
	return readOnly(ctx, r, tx, func(tx *gorm.DB) ([]telemetry.DropCount, error) {
		return store.DropCounts(ctx, tx, from, to)
	})
}

// readOnly runs read with dbtx.ReadOnly on the reader's database and tx, and
// returns the zero value with any error.
func readOnly[T any](ctx context.Context, r *Reader, tx *gorm.DB, read func(tx *gorm.DB) (T, error)) (T, error) {
	var out T
	err := dbtx.ReadOnly(ctx, r.db, tx, func(tx *gorm.DB) error {
		var err error
		out, err = read(tx)
		return err
	})
	if err != nil {
		var zero T
		return zero, err
	}
	return out, nil
}
