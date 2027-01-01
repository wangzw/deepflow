package store

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"

	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
)

// Transact runs fn in a write transaction opened with speed's db.Transact and
// returns fn's error unchanged; the transaction commits when fn returns nil and
// rolls back otherwise. The store's writes take the ctx and tx fn receives. The
// first of them that succeeds registers one increment of the change sequence,
// run after the outermost commit and never after a rollback (design-dashboard
// "等变化"). With a ctx from an open Transact of this store it opens a savepoint
// in that transaction instead, with its own registration, dropped when the
// savepoint rolls back.
func (s *Store) Transact(ctx context.Context, fn func(ctx context.Context, tx *gorm.DB) error) error {
	handle := s.db
	if outer := s.openScope(ctx); outer != nil {
		handle = outer.tx
	}
	return db.Transact(ctx, handle, func(ctx context.Context, tx *gorm.DB) error {
		sc := &writeScope{store: s, ctx: ctx, tx: tx}
		defer sc.close()
		return fn(context.WithValue(ctx, scopeKey{}, sc), tx)
	})
}

type scopeKey struct{}

type writeScope struct {
	store *Store
	// ctx is what db.Transact handed over: the increment registers with its
	// scope, whatever ctx the write was given.
	ctx context.Context
	tx  *gorm.DB

	mu     sync.Mutex
	closed bool
	bumped bool
}

func (s *Store) openScope(ctx context.Context) *writeScope {
	sc, _ := ctx.Value(scopeKey{}).(*writeScope)
	if sc == nil || sc.store != s {
		return nil
	}
	sc.mu.Lock()
	defer sc.mu.Unlock()
	if sc.closed {
		return nil
	}
	return sc
}

func (sc *writeScope) close() {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	sc.closed = true
}

// write is the guard of every write function: before fn runs it refuses with
// ErrOutsideTransact a ctx without an open scope of this store and a tx that is
// not the scope's own transaction, and after the scope's first fn that
// succeeds it registers the increment of the change sequence.
func (s *Store) write(ctx context.Context, tx *gorm.DB, what string, fn func(tx *gorm.DB) error) error {
	sc := s.openScope(ctx)
	if sc == nil || tx == nil {
		return fmt.Errorf("%w: writing %s", ErrOutsideTransact, what)
	}
	if !samePool(tx.Statement.ConnPool, sc.tx.Statement.ConnPool) {
		return fmt.Errorf("%w: writing %s on a handle that is not the transaction of its Transact", ErrOutsideTransact, what)
	}
	if err := fn(tx.WithContext(ctx)); err != nil {
		return fmt.Errorf("flow store: writing %s: %w", what, err)
	}
	sc.mu.Lock()
	defer sc.mu.Unlock()
	if sc.bumped {
		return nil
	}
	if err := changeseq.BumpAfterCommit(sc.ctx, s.seq); err != nil {
		return fmt.Errorf("flow store: writing %s: %w", what, err)
	}
	sc.bumped = true
	return nil
}

// samePool reports whether a and b are the same connection, a transaction's
// when a handle is in one. It compares them only when both are of one
// comparable type, since == on an incomparable one panics.
func samePool(a, b gorm.ConnPool) bool {
	if a == nil || b == nil {
		return false
	}
	va, vb := reflect.ValueOf(a), reflect.ValueOf(b)
	return va.Type() == vb.Type() && va.Comparable() && a == b
}

// nextNumber returns one more than the largest value of column in model's
// table among the rows where and args select, or among all of the tenant's
// when where is empty. Write transactions run one at a time, so numbers follow
// commit order (design-flow "给 `intake`、`dashboard` 和 `reconcile` 的查询").
// No write deletes the row that holds the largest number of its scope (see
// prune), so a number is never given out twice.
func nextNumber(tx *gorm.DB, model any, column, where string, args ...any) (int64, error) {
	n, err := largestIn(tx, model, column, where, args...)
	if err != nil {
		return 0, err
	}
	return n + 1, nil
}

// largestIn returns the largest value of column in model's table among the
// rows where and args select, or among all of the tenant's when where is
// empty, and 0 when there is none.
func largestIn(tx *gorm.DB, model any, column, where string, args ...any) (int64, error) {
	q := tx.Model(model).Select("COALESCE(MAX(" + column + "), 0)")
	if where != "" {
		q = q.Where(where, args...)
	}
	var n int64
	if err := q.Find(&n).Error; err != nil {
		return 0, err
	}
	return n, nil
}

// insertOrGet inserts row unless its table has a row that where and args
// select; then it loads that row into row instead. Before inserting it calls
// prepare, when not nil, to fill in what only a new row needs, such as its
// number. It reports whether it inserted.
func insertOrGet[R any](tx *gorm.DB, row *R, prepare func() error, where string, args ...any) (bool, error) {
	var found []R
	if err := tx.Where(where, args...).Limit(1).Find(&found).Error; err != nil {
		return false, err
	}
	if len(found) > 0 {
		*row = found[0]
		return false, nil
	}
	if prepare != nil {
		if err := prepare(); err != nil {
			return false, err
		}
	}
	if err := tx.Create(row).Error; err != nil {
		return false, err
	}
	return true, nil
}

// conflict turns a key clash on an index the calling function's contract
// covers into that function's ErrConflict, described by what. Any other error,
// db.ErrBusy among them, is returned as it is.
func conflict(err error, what string) error {
	if errors.Is(err, gorm.ErrDuplicatedKey) {
		return fmt.Errorf("%w: %s", ErrConflict, what)
	}
	return err
}
