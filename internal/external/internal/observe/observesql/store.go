// Package observesql implements the observation store of package observe over
// external's tables.
package observesql

import (
	"context"
	"fmt"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
	"github.com/wangzw/deepflow/internal/external/internal/store"
)

// Store implements observe.Store over the tables of package store. Every Save
// method commits in a transaction of its own opened with db.Transact; Changes
// and State read in the caller's transaction, or like the other methods in a
// read-only one of their own. Change numbers increase within a tenant. A Store
// is safe for concurrent use.
type Store struct {
	db    *gorm.DB
	clock clock.Clock
}

// New returns a Store over the database handle that takes the time a branch
// was observed from clk.
func New(handle *gorm.DB, clk clock.Clock) *Store { return &Store{db: handle, clock: clk} }

// project is a confirmed project or a pending first registration.
type project struct {
	pending  bool
	since    time.Time
	interval time.Duration
}

func lookup(tx *gorm.DB, id ids.ProjectID) (project, error) {
	var confirmed []store.ProjectRow
	if err := tx.Where("id = ?", string(id)).Limit(1).Find(&confirmed).Error; err != nil {
		return project{}, err
	}
	if len(confirmed) > 0 {
		return project{since: confirmed[0].ConfirmedAt.UTC(), interval: confirmed[0].ObserveInterval}, nil
	}
	var pending []store.PendingRegistrationRow
	if err := tx.Where("project_id = ? AND is_new = ?", string(id), true).Limit(1).Find(&pending).Error; err != nil {
		return project{}, err
	}
	if len(pending) > 0 {
		return project{pending: true, interval: pending[0].ObserveInterval}, nil
	}
	return project{}, fmt.Errorf("%w: %s", external.ErrProjectNotFound, id)
}

// read runs fn for the project in tx, or in a read-only transaction of its
// own when tx is nil.
func (s *Store) read(ctx context.Context, tx *gorm.DB, id ids.ProjectID, fn func(tx *gorm.DB, p project) error) error {
	return dbtx.ReadOnly(ctx, s.db, tx, func(tx *gorm.DB) error {
		p, err := lookup(tx, id)
		if err != nil {
			return err
		}
		return fn(tx, p)
	})
}

// save runs write and appends changes in one transaction of its own, after
// checking the project and the changes.
func (s *Store) save(ctx context.Context, id ids.ProjectID, changes []external.Change, write func(tx *gorm.DB) error) error {
	return db.Transact(ctx, s.db, func(_ context.Context, tx *gorm.DB) error {
		if _, err := lookup(tx, id); err != nil {
			return err
		}
		for i, c := range changes {
			if c.Project != id {
				return fmt.Errorf("%w: change %d names project %q, not %q", external.ErrInvalid, i, c.Project, id)
			}
			if !c.Kind.Valid() {
				return fmt.Errorf("%w: change %d has kind %q", external.ErrInvalid, i, c.Kind)
			}
		}
		if err := write(tx); err != nil {
			return err
		}
		return appendChanges(tx, changes)
	})
}

// appendChanges numbers changes from one more than the tenant's highest.
// Speed's SQLite begins every write transaction IMMEDIATE, so the numbers
// follow commit order.
func appendChanges(tx *gorm.DB, changes []external.Change) error {
	if len(changes) == 0 {
		return nil
	}
	var highest int64
	if err := tx.Model(&store.ChangeRow{}).Select("COALESCE(MAX(number), 0)").Scan(&highest).Error; err != nil {
		return err
	}
	rows := make([]store.ChangeRow, len(changes))
	for i, c := range changes {
		content, err := store.ContentOf(c).Encode()
		if err != nil {
			return err
		}
		rows[i] = store.ChangeRow{
			Number:     highest + int64(i) + 1,
			ProjectID:  string(c.Project),
			Kind:       string(c.Kind),
			AppendedAt: c.At.UTC(),
			Content:    content,
		}
	}
	return tx.Create(&rows).Error
}

// setProgress sets columns of the project's progress row, creating the row
// first when there is none.
func setProgress(tx *gorm.DB, id ids.ProjectID, values map[string]any) error {
	if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&store.ObservationProgressRow{ProjectID: string(id)}).Error; err != nil {
		return err
	}
	return tx.Model(&store.ObservationProgressRow{}).Where("project_id = ?", string(id)).Updates(values).Error
}

// progress returns the project's progress row, the zero row when there is
// none.
func progress(tx *gorm.DB, id ids.ProjectID) (store.ObservationProgressRow, error) {
	var rows []store.ObservationProgressRow
	if err := tx.Where("project_id = ?", string(id)).Limit(1).Find(&rows).Error; err != nil {
		return store.ObservationProgressRow{}, err
	}
	if len(rows) == 0 {
		return store.ObservationProgressRow{}, nil
	}
	return rows[0], nil
}

// instant returns *t in UTC, or otherwise when t is nil.
func instant(t *time.Time, otherwise time.Time) time.Time {
	if t == nil {
		return otherwise
	}
	return t.UTC()
}

// roundOf returns the latest round of r; one that did not succeed has a
// Failure.
func roundOf(r store.ObservationProgressRow) external.Round {
	if r.LastRoundStartedAt == nil {
		return external.Round{}
	}
	round := external.Round{Started: r.LastRoundStartedAt.UTC(), Succeeded: r.LastRoundSucceeded}
	if !round.Succeeded {
		round.Failure = &external.RoundFailure{
			Cause:    external.Cause(r.LastRoundCause),
			Text:     r.LastRoundText,
			ResumeAt: instant(r.LastRoundResumeAt, time.Time{}),
		}
	}
	return round
}

// Interval implements observe.Store.
func (s *Store) Interval(ctx context.Context, id ids.ProjectID) (time.Duration, error) {
	var interval time.Duration
	err := s.read(ctx, nil, id, func(_ *gorm.DB, p project) error {
		interval = p.interval
		return nil
	})
	return interval, err
}

// Progress implements observe.Store.
func (s *Store) Progress(ctx context.Context, id ids.ProjectID) (time.Time, time.Time, error) {
	var issues, comments time.Time
	err := s.read(ctx, nil, id, func(tx *gorm.DB, p project) error {
		row, err := progress(tx, id)
		if err != nil {
			return err
		}
		issues, comments = instant(row.IssuePosition, p.since), instant(row.CommentPosition, p.since)
		return nil
	})
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	return issues, comments, nil
}

func issuesOf(tx *gorm.DB, id ids.ProjectID) ([]external.IssueState, error) {
	var rows []store.IssueRow
	if err := tx.Where("project_id = ?", string(id)).Order("item_id").Find(&rows).Error; err != nil {
		return nil, err
	}
	var out []external.IssueState
	for _, r := range rows {
		out = append(out, external.IssueState{
			Item:  ids.ItemID(r.ItemID),
			Issue: external.IssueRef{Ref: r.IssueRef, URL: r.IssueURL},
			Open:  r.Open,
		})
	}
	return out, nil
}

// Issues implements observe.Store; the issues are ordered by item.
func (s *Store) Issues(ctx context.Context, id ids.ProjectID) ([]external.IssueState, error) {
	var out []external.IssueState
	err := s.read(ctx, nil, id, func(tx *gorm.DB, _ project) error {
		var err error
		out, err = issuesOf(tx, id)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// StoredComments implements observe.Store.
func (s *Store) StoredComments(ctx context.Context, id ids.ProjectID, commentIDs []string) ([]string, error) {
	var out []string
	err := s.read(ctx, nil, id, func(tx *gorm.DB, _ project) error {
		if len(commentIDs) == 0 {
			return nil
		}
		return tx.Model(&store.CommentRow{}).Where("project_id = ? AND comment_id IN ?", string(id), commentIDs).
			Pluck("comment_id", &out).Error
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// TargetBranches implements observe.Store.
func (s *Store) TargetBranches(ctx context.Context, id ids.ProjectID) ([]string, error) {
	var out []string
	err := s.read(ctx, nil, id, func(tx *gorm.DB, _ project) error {
		return tx.Model(&store.TargetBranchRow{}).Where("project_id = ?", string(id)).Order("branch").
			Pluck("branch", &out).Error
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func branchesOf(tx *gorm.DB, id ids.ProjectID) ([]external.BranchState, error) {
	var rows []store.TargetBranchRow
	if err := tx.Where("project_id = ? AND observed = ?", string(id), true).Order("branch").Find(&rows).Error; err != nil {
		return nil, err
	}
	var out []external.BranchState
	for _, r := range rows {
		out = append(out, external.BranchState{
			Branch: r.Branch,
			Head:   r.Head,
			Exists: r.BranchExists,
			Check:  external.CheckSummary{State: external.ConclusionState(r.CheckState), URL: r.CheckURL},
		})
	}
	return out, nil
}

// Branches implements observe.Store; the branches are ordered by name.
func (s *Store) Branches(ctx context.Context, id ids.ProjectID) ([]external.BranchState, error) {
	var out []external.BranchState
	err := s.read(ctx, nil, id, func(tx *gorm.DB, _ project) error {
		var err error
		out, err = branchesOf(tx, id)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// SaveIssues implements observe.Store.
func (s *Store) SaveIssues(ctx context.Context, id ids.ProjectID, issues []external.IssueState, changes []external.Change, position time.Time) error {
	return s.save(ctx, id, changes, func(tx *gorm.DB) error {
		for _, is := range issues {
			err := tx.Model(&store.IssueRow{}).Where("project_id = ? AND issue_ref = ?", string(id), is.Issue.Ref).
				Update("open", is.Open).Error
			if err != nil {
				return err
			}
		}
		return setProgress(tx, id, map[string]any{"issue_position": position.UTC()})
	})
}

// SaveComments implements observe.Store.
func (s *Store) SaveComments(ctx context.Context, id ids.ProjectID, comments []forge.Comment, changes []external.Change, position time.Time) error {
	return s.save(ctx, id, changes, func(tx *gorm.DB) error {
		if len(comments) > 0 {
			rows := make([]store.CommentRow, len(comments))
			for i, c := range comments {
				rows[i] = store.CommentRow{
					ProjectID: string(id),
					CommentID: c.ID,
					IssueRef:  c.Issue.Ref,
					URL:       c.URL,
					Author:    c.Author,
					WrittenAt: c.At.UTC(),
				}
			}
			if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&rows).Error; err != nil {
				return err
			}
		}
		return setProgress(tx, id, map[string]any{"comment_position": position.UTC()})
	})
}

// SaveBranches implements observe.Store. The branches are recorded as observed
// at the clock's time. A branch that is not a recorded target branch is
// ignored.
func (s *Store) SaveBranches(ctx context.Context, id ids.ProjectID, branches []external.BranchState, changes []external.Change) error {
	return s.save(ctx, id, changes, func(tx *gorm.DB) error {
		at := clock.NowUTC(s.clock)
		for _, b := range branches {
			err := tx.Model(&store.TargetBranchRow{}).Where("project_id = ? AND branch = ?", string(id), b.Branch).
				Updates(map[string]any{
					"observed":      true,
					"head":          b.Head,
					"branch_exists": b.Exists,
					"check_state":   string(b.Check.State),
					"check_url":     b.Check.URL,
					"observed_at":   at,
				}).Error
			if err != nil {
				return err
			}
		}
		return nil
	})
}

// SaveRound implements observe.Store. The Failure of a round that succeeded
// is not stored.
func (s *Store) SaveRound(ctx context.Context, id ids.ProjectID, round external.Round) error {
	values := map[string]any{
		"last_round_started_at": round.Started.UTC(),
		"last_round_succeeded":  round.Succeeded,
		"last_round_cause":      "",
		"last_round_text":       "",
		"last_round_resume_at":  nil,
	}
	switch f := round.Failure; {
	case round.Succeeded:
		values["last_success_at"] = round.Started.UTC()
	case f != nil:
		values["last_round_cause"] = string(f.Cause)
		values["last_round_text"] = f.Text
		if !f.ResumeAt.IsZero() {
			values["last_round_resume_at"] = f.ResumeAt.UTC()
		}
	}
	return s.save(ctx, id, nil, func(tx *gorm.DB) error { return setProgress(tx, id, values) })
}

// Changes implements observe.Store.
func (s *Store) Changes(ctx context.Context, tx *gorm.DB, id ids.ProjectID, after int64, limit int) ([]external.Change, error) {
	var out []external.Change
	err := s.read(ctx, tx, id, func(tx *gorm.DB, _ project) error {
		if limit <= 0 {
			return fmt.Errorf("%w: limit %d is not positive", external.ErrInvalid, limit)
		}
		var rows []store.ChangeRow
		err := tx.Where("project_id = ? AND number > ?", string(id), after).Order("number").Limit(limit).Find(&rows).Error
		if err != nil {
			return err
		}
		for _, r := range rows {
			c, err := store.ChangeOf(r)
			if err != nil {
				return err
			}
			out = append(out, c)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// State implements observe.Store; the issues are ordered by item and the
// branches by name.
func (s *Store) State(ctx context.Context, tx *gorm.DB, id ids.ProjectID) (external.State, error) {
	st := external.State{Project: id}
	err := s.read(ctx, tx, id, func(tx *gorm.DB, p project) error {
		if p.pending {
			return nil
		}
		st.Since = p.since
		var err error
		if st.Issues, err = issuesOf(tx, id); err != nil {
			return err
		}
		var comments []store.CommentRow
		if err = tx.Where("project_id = ?", string(id)).Order("written_at, comment_id").Find(&comments).Error; err != nil {
			return err
		}
		byIssue := map[string][]external.Comment{}
		for _, c := range comments {
			byIssue[c.IssueRef] = append(byIssue[c.IssueRef], external.Comment{ID: c.CommentID, URL: c.URL, Author: c.Author, At: c.WrittenAt.UTC()})
		}
		for i := range st.Issues {
			st.Issues[i].Comments = byIssue[st.Issues[i].Issue.Ref]
		}
		if st.Branches, err = branchesOf(tx, id); err != nil {
			return err
		}
		row, err := progress(tx, id)
		if err != nil {
			return err
		}
		st.LastSuccess = instant(row.LastSuccessAt, time.Time{})
		st.LastRound = roundOf(row)
		return nil
	})
	if err != nil {
		return external.State{}, err
	}
	return st, nil
}
