package store

import (
	"context"

	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/external"
)

// Store reads and writes external's tables. Every write method commits in a
// transaction of its own; query methods run in the caller's transaction, or in
// a read-only one of their own when given none. The tenant is the one ctx
// carries. A Store is safe for concurrent use.
type Store struct {
	d        db.Database
	projects changeseq.Seq
	changes  changeseq.Seq
}

// New returns a Store over the database d.
func New(d db.Database) *Store {
	return &Store{d: d, projects: changeseq.New(), changes: changeseq.New()}
}

// ProjectsChanged grows after a Confirm that changed something commits; nothing
// else moves it.
func (s *Store) ProjectsChanged() changeseq.Waiter { return s.projects }

// ChangesAppended grows once after every commit of a transaction that appended
// external changes.
func (s *Store) ChangesAppended() changeseq.Waiter { return s.changes }

// transact runs fn in a transaction of its own, opened with db.Transact.
func (s *Store) transact(ctx context.Context, fn func(ctx context.Context, tx *gorm.DB) error) error {
	return db.Transact(ctx, s.d.DB(), fn)
}

// appendChanges appends changes in tx, the transaction db.Transact handed to
// the caller with ctx, numbering them in order from one more than the highest
// number of the tenant, and has ChangesAppended grow once after the
// transaction commits. Each change's Number is ignored. A transaction calls it
// at most once, with all the changes it appends.
//
// The numbers follow commit order because writers are serialised: speed's
// SQLite begins every write transaction IMMEDIATE.
func (s *Store) appendChanges(ctx context.Context, tx *gorm.DB, changes []external.Change) error {
	if len(changes) == 0 {
		return nil
	}
	var highest int64
	if err := tx.Model(&ChangeRow{}).Select("COALESCE(MAX(number), 0)").Scan(&highest).Error; err != nil {
		return err
	}
	rows := make([]ChangeRow, len(changes))
	for i, c := range changes {
		content, err := contentOf(c).Encode()
		if err != nil {
			return err
		}
		rows[i] = ChangeRow{
			Number:     highest + int64(i) + 1,
			ProjectID:  string(c.Project),
			Kind:       string(c.Kind),
			AppendedAt: c.At.UTC(),
			Content:    content,
		}
	}
	if err := tx.Create(&rows).Error; err != nil {
		return err
	}
	return changeseq.BumpAfterCommit(ctx, s.changes)
}
