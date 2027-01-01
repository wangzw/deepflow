package store

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// Transact runs fn in a write transaction opened with speed's db.Transact,
// which begins IMMEDIATE on SQLite, and returns fn's error unchanged; the
// transaction commits when fn returns nil and rolls back otherwise. The write
// functions accept only the ctx fn receives, or one derived from it, with the
// tx fn receives. When a write function succeeded in fn, train's change
// sequence grows by one after the commit and before Transact returns; it does
// not grow after a rollback or when no write function succeeded
// (design-train "只读的状态"). Called with a ctx of this store's Transact
// while that Transact's fn runs, Transact opens a savepoint in the same
// transaction instead; a write in the savepoint grows the sequence only when
// the savepoint and the outermost transaction both commit.
func (s *Store) Transact(ctx context.Context, fn func(ctx context.Context, tx *gorm.DB) error) error {
	handle := s.db
	if outer := s.scopeOf(ctx); outer != nil {
		handle = outer.tx
	}
	return db.Transact(ctx, handle, func(ctx context.Context, tx *gorm.DB) error {
		scope := &writeScope{store: s, tx: tx}
		defer scope.end()
		return fn(context.WithValue(ctx, writeScopeKey{}, scope), tx)
	})
}

type writeScopeKey struct{}

// writeScope belongs to one run of the fn given to Transact.
type writeScope struct {
	store *Store
	tx    *gorm.DB

	mu     sync.Mutex
	ended  bool
	bumped bool
}

// scopeOf returns the scope of this store's Transact that ctx carries while
// its fn runs, and nil otherwise.
func (s *Store) scopeOf(ctx context.Context) *writeScope {
	scope, _ := ctx.Value(writeScopeKey{}).(*writeScope)
	if scope == nil || scope.store != s {
		return nil
	}
	scope.mu.Lock()
	defer scope.mu.Unlock()
	if scope.ended {
		return nil
	}
	return scope
}

func (w *writeScope) end() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.ended = true
}

// changed registers the change sequence's bump with the transaction of ctx,
// once per scope.
func (w *writeScope) changed(ctx context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.bumped {
		return nil
	}
	if err := changeseq.BumpAfterCommit(ctx, w.store.seq); err != nil {
		return fmt.Errorf("train store: register the change: %w", err)
	}
	w.bumped = true
	return nil
}

// write is how every write function starts. It returns ErrOutsideTransact,
// without calling fn, unless ctx comes from this store's Transact whose fn is
// running and tx is in that Transact's transaction. Otherwise it calls fn with
// tx bound to ctx and wraps fn's error with what; after fn's first success in
// a scope it registers the change sequence's bump.
func (s *Store) write(ctx context.Context, tx *gorm.DB, what string, fn func(tx *gorm.DB) error) error {
	scope := s.scopeOf(ctx)
	if scope == nil || tx == nil || tx.Statement == nil || tx.Statement.ConnPool != scope.tx.Statement.ConnPool {
		return fmt.Errorf("%w: %s", ErrOutsideTransact, what)
	}
	if err := fn(tx.WithContext(ctx)); err != nil {
		return fmt.Errorf("train store: %s: %w", what, err)
	}
	return scope.changed(ctx)
}

// uniqueKey names a primary key or unique index by its columns after
// tenant_id and, for a partial index, by the index's condition as the
// migration writes it.
type uniqueKey struct {
	columns []string
	where   string
}

var projectKey = uniqueKey{columns: []string{"project_id"}}

func (k uniqueKey) ignoreClash() clause.OnConflict {
	columns := []clause.Column{{Name: "tenant_id"}}
	for _, c := range k.columns {
		columns = append(columns, clause.Column{Name: c})
	}
	c := clause.OnConflict{Columns: columns, DoNothing: true}
	if k.where != "" {
		c.TargetWhere = clause.Where{Exprs: []clause.Expression{clause.Expr{SQL: k.where}}}
	}
	return c
}

// insertOrGet inserts row unless a stored row has the same values in key, and
// returns the stored row and whether it is the one just inserted. A clash on
// any other unique key fails with the database's gorm.ErrDuplicatedKey.
func insertOrGet[R any](tx *gorm.DB, row R, key uniqueKey) (R, bool, error) {
	var stored R
	res := tx.Clauses(key.ignoreClash()).Create(&row)
	switch {
	case res.Error != nil:
		return stored, false, res.Error
	case res.RowsAffected == 1:
		return row, true, nil
	}
	columns := make([]any, len(key.columns))
	for i, c := range key.columns {
		columns[i] = c
	}
	q := tx.Where(&row, columns...)
	if key.where != "" {
		q = q.Where(key.where)
	}
	if err := q.Take(&stored).Error; err != nil {
		return stored, false, err
	}
	return stored, false, nil
}

// counter is a column of train_projects that numbers a project's records.
type counter string

const eventSeqCounter counter = "next_event_seq"

// ensureProject inserts the project's row, every counter at 1, unless the
// project has one.
func ensureProject(tx *gorm.DB, project ids.ProjectID) error {
	row := projectRow{ProjectID: project, NextEntrySeq: 1, NextReportNumber: 1, NextSegmentNumber: 1, NextEventSeq: 1}
	return tx.Clauses(projectKey.ignoreClash()).Create(&row).Error
}

// allocate takes n consecutive numbers from the project's counter c, moves
// the counter past them and returns the first; n below 1 is ErrInvalid. It
// creates the project's row when the project has none. Because the database
// runs write transactions one at a time, numbers taken inside Transact are
// handed out in the order the transactions commit.
func allocate(tx *gorm.DB, project ids.ProjectID, c counter, n int64) (int64, error) {
	if n < 1 {
		return 0, fmt.Errorf("%w: %d numbers of %s", ErrInvalid, n, c)
	}
	if err := ensureProject(tx, project); err != nil {
		return 0, err
	}
	column := string(c)
	err := tx.Model(&projectRow{}).Where("project_id = ?", project).Update(column, gorm.Expr(column+" + ?", n)).Error
	if err != nil {
		return 0, err
	}
	var next []int64
	if err := tx.Model(&projectRow{}).Where("project_id = ?", project).Pluck(column, &next).Error; err != nil {
		return 0, err
	}
	if len(next) != 1 {
		return 0, fmt.Errorf("train store: %s of project %s: read %d rows", c, project, len(next))
	}
	return next[0] - n, nil
}

// asConflict returns ErrConflict with reason when err is a clash on a unique
// key, and err otherwise. A write calls it only on a statement whose one
// possible clash is on a key its contract names.
func asConflict(err error, reason string) error {
	if errors.Is(err, gorm.ErrDuplicatedKey) {
		return fmt.Errorf("%w: %s", ErrConflict, reason)
	}
	return err
}
