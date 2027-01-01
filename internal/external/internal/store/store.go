package store

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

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

// changeContent is the content column of external_changes: the fields of a
// change that depend on its kind, as JSON.
type changeContent struct {
	Issue        *issueContent         `json:"issue,omitempty"`
	Comment      *commentContent       `json:"comment,omitempty"`
	CloseReason  external.CloseReason  `json:"close_reason,omitempty"`
	Branch       string                `json:"branch,omitempty"`
	OldHead      string                `json:"old_head,omitempty"`
	NewHead      string                `json:"new_head,omitempty"`
	BranchGone   bool                  `json:"branch_gone,omitempty"`
	TokenFailure external.TokenFailure `json:"token_failure,omitempty"`
}

type issueContent struct {
	Ref string `json:"ref"`
	URL string `json:"url"`
}

type commentContent struct {
	ID     string    `json:"id"`
	URL    string    `json:"url"`
	Author string    `json:"author"`
	At     time.Time `json:"at"`
}

func encodeChange(c external.Change) (string, error) {
	var content changeContent
	if c.Issue != (external.IssueRef{}) {
		content.Issue = &issueContent{Ref: c.Issue.Ref, URL: c.Issue.URL}
	}
	if c.Comment != nil {
		content.Comment = &commentContent{ID: c.Comment.ID, URL: c.Comment.URL, Author: c.Comment.Author, At: c.Comment.At.UTC()}
	}
	content.CloseReason = c.CloseReason
	content.Branch, content.OldHead, content.NewHead = c.Branch, c.OldHead, c.NewHead
	content.BranchGone = c.BranchGone
	content.TokenFailure = c.TokenFailure
	b, err := json.Marshal(content)
	if err != nil {
		return "", fmt.Errorf("external store: encode the content of a %s change: %w", c.Kind, err)
	}
	return string(b), nil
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
		content, err := encodeChange(c)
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
