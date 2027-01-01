package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// Persist inserts and updates the rows of w in the caller's write transaction
// tx, as IF-0047-5 states: the new items, events, constraints, holds, plan
// versions, submissions, decisions and pending items first, then the updates,
// deletions and sizes, then the corrections, notes, answers and withdrawals. It
// applies no ledger rule, ignores w.By and w.Duplicate and stops at the first
// error, leaving the rollback to the caller. A record the rows cannot hold is
// refused with ErrInvalid, an update of a row that is not there with
// ErrNotFound, and a write that a row already there excludes with ErrConflict.
// tx must be a transaction; nil or a handle outside one is refused with
// dbtx.ErrNotTransaction.
func (s *Store) Persist(ctx context.Context, tx *gorm.DB, w model.Writes) error {
	if _, ok := tenant.FromContext(ctx); !ok {
		return fmt.Errorf("ledger store: persist: %w", tenant.ErrNoTenantInContext)
	}
	if tx == nil {
		return fmt.Errorf("ledger store: persist: %w", dbtx.ErrNotTransaction)
	}
	if _, ok := tx.Statement.ConnPool.(gorm.TxCommitter); !ok {
		return fmt.Errorf("ledger store: persist: %w", dbtx.ErrNotTransaction)
	}
	if err := checkPayloads(w); err != nil {
		return fmt.Errorf("ledger store: persist: %w", err)
	}
	p := &persister{tx: tx.WithContext(ctx), projects: map[ids.ItemID]ids.ProjectID{}}
	steps := []func(model.Writes) error{
		p.items, p.events, p.constraints, p.holds, p.planVersions, p.submissions, p.decisions, p.pendings,
		p.itemUpdates, p.deletions, p.sizes, p.constraintReasons, p.constraintRemovals,
		p.holdUpdates, p.holdReleases, p.repoints,
		p.corrections, p.pendingNotes, p.pendingAnswers, p.pendingWithdrawals,
	}
	for _, step := range steps {
		if err := step(w); err != nil {
			return fmt.Errorf("ledger store: persist: %w", err)
		}
	}
	return nil
}

// persister is the state of one Persist: the transaction and the projects of
// the items it looked up.
type persister struct {
	tx         *gorm.DB
	projects   map[ids.ItemID]ids.ProjectID
	nextSeq    int64
	seqStarted bool
}

// create inserts row, mapping a duplicate key to ErrConflict and a missing
// referenced row to ErrNotFound.
func (p *persister) create(what string, row any) error {
	return mapWriteError(what, p.tx.Create(row).Error)
}

func mapWriteError(what string, err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, gorm.ErrDuplicatedKey):
		return fmt.Errorf("%w: %s already exists: %w", ErrConflict, what, err)
	case errors.Is(err, gorm.ErrForeignKeyViolated):
		return fmt.Errorf("%w: %s refers to a row that is not there: %w", ErrNotFound, what, err)
	}
	return fmt.Errorf("%s: %w", what, err)
}

// projectOf returns the project of an item, which must be there.
func (p *persister) projectOf(item ids.ItemID) (ids.ProjectID, error) {
	if project, ok := p.projects[item]; ok {
		return project, nil
	}
	var found []ids.ProjectID
	err := p.tx.Model(&itemRow{}).Where("id = ?", item).Limit(1).Pluck("project_id", &found).Error
	if err != nil {
		return "", fmt.Errorf("read the project of item %s: %w", item, err)
	}
	if len(found) == 0 {
		return "", fmt.Errorf("%w: item %s", ErrNotFound, item)
	}
	p.projects[item] = found[0]
	return found[0], nil
}

// exists reports whether model has a row matching the condition.
func (p *persister) exists(model any, cond string, args ...any) (bool, error) {
	var n int64
	if err := p.tx.Model(model).Where(cond, args...).Count(&n).Error; err != nil {
		return false, err
	}
	return n > 0, nil
}

// guarded runs an update that matched no row and tells whether the row is not
// there (ErrNotFound) or only excluded by the update's guard (ErrConflict).
func (p *persister) guarded(model any, what, cond string, args ...any) error {
	there, err := p.exists(model, cond, args...)
	if err != nil {
		return fmt.Errorf("look up %s: %w", what, err)
	}
	if there {
		return fmt.Errorf("%w: %s", ErrConflict, what)
	}
	return fmt.Errorf("%w: %s", ErrNotFound, what)
}

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalid, fmt.Sprintf(format, args...))
}

func needID[T ~string](what, field string, v T) error {
	if v == "" {
		return invalid("%s: %s is empty", what, field)
	}
	return nil
}

func needValid[E interface {
	~string
	Valid() bool
}](what, field string, v E) error {
	if !v.Valid() {
		return invalid("%s: %s is %q", what, field, v)
	}
	return nil
}

// needRemovalTime refuses a removal, release, withdrawal or deletion without a
// time, which its columns would hold as none.
func needRemovalTime(what, field string, r *ledger.Removal) error {
	if r != nil && r.At.IsZero() {
		return invalid("%s: %s.At is zero", what, field)
	}
	return nil
}

func needRegistrant(what, field string, r ledger.Registrant) error {
	if !r.Kind.Valid() {
		return invalid("%s: %s has registrant kind %q", what, field, r.Kind)
	}
	return nil
}
