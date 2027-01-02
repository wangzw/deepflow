package store

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// ChangeSeq returns the current change sequence.
func (s *Store) ChangeSeq() uint64 { return s.seq.ChangeSeq() }

// WaitChange waits on the change sequence given to New.
func (s *Store) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	return s.seq.WaitChange(ctx, seen)
}

// RunChanges returns the changes of stream with Seq > after, ascending, at
// most limit. A non-positive limit or an unparsable stream gives
// agent.ErrInvalidRequest; an unknown project stream gives an empty list.
func (s *Store) RunChanges(ctx context.Context, tx *gorm.DB, stream agent.ChangeStream, after uint64, limit int) ([]agent.RunChange, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("%w: limit %d is not positive", agent.ErrInvalidRequest, limit)
	}
	if _, err := agent.ParseChangeStream(string(stream)); err != nil {
		return nil, err
	}
	var out []agent.RunChange
	err := dbtx.ReadOnly(ctx, s.handle, tx, func(tx *gorm.DB) error {
		var rows []RunChangeRow
		if err := tx.Where("stream = ? AND seq > ?", string(stream), after).Order("seq").Limit(limit).Find(&rows).Error; err != nil {
			return err
		}
		for _, r := range rows {
			out = append(out, r.change())
		}
		return nil
	})
	return out, err
}

// Run returns one run. Error: agent.ErrUnknownRun.
func (s *Store) Run(ctx context.Context, tx *gorm.DB, id ids.RunID) (agent.RunRecord, error) {
	var rec agent.RunRecord
	err := dbtx.ReadOnly(ctx, s.handle, tx, func(tx *gorm.DB) error {
		var rows []RunRow
		if err := tx.Where("id = ?", string(id)).Limit(1).Find(&rows).Error; err != nil {
			return err
		}
		if len(rows) == 0 {
			return unknown(agent.ErrUnknownRun, string(id))
		}
		recs, _, err := s.runRecords(ctx, tx, rows)
		if err != nil {
			return err
		}
		rec = recs[0]
		return nil
	})
	return rec, err
}

// Runs returns the runs q selects, ordered by start time, then identifier. The
// selection is in SQL and is exactly what q.Matches accepts; the times stored
// are compared as UTC text.
func (s *Store) Runs(ctx context.Context, tx *gorm.DB, q agent.RunQuery) ([]agent.RunRecord, error) {
	if err := q.Validate(); err != nil {
		return nil, err
	}
	var out []agent.RunRecord
	err := dbtx.ReadOnly(ctx, s.handle, tx, func(tx *gorm.DB) error {
		var rows []RunRow
		scope, scoped, err := runSessionScope(tx, q)
		if err != nil {
			return err
		}
		fetch := func(sessions []string) error {
			db := tx.Model(&RunRow{})
			if sessions != nil {
				db = db.Where("session_id IN ?", sessions)
			}
			if len(q.Runs) > 0 {
				db = db.Where("id IN ?", texts(q.Runs))
			}
			var part []RunRow
			cond, args := endedCondition(q)
			if ferr := db.Where(cond, args...).Find(&part).Error; ferr != nil {
				return ferr
			}
			rows = append(rows, part...)
			return nil
		}
		if scoped {
			err = chunked(scope, fetch)
		} else {
			err = fetch(nil)
		}
		if err != nil {
			return err
		}
		sortRuns(rows)
		out, _, err = s.runRecords(ctx, tx, rows)
		return err
	})
	return out, err
}

// runSessionScope returns the sessions whose runs q may select, each once so
// that no run is fetched twice, and whether q restricts by session at all.
func runSessionScope(tx *gorm.DB, q agent.RunQuery) ([]string, bool, error) {
	if len(q.Projects) == 0 && len(q.Items) == 0 && len(q.Kinds) == 0 {
		if len(q.Sessions) == 0 {
			return nil, false, nil
		}
		scope := texts(q.Sessions)
		slices.Sort(scope)
		return slices.Compact(scope), true, nil
	}
	db := tx.Model(&SessionRow{})
	if len(q.Sessions) > 0 {
		db = db.Where("id IN ?", texts(q.Sessions))
	}
	if len(q.Projects) > 0 {
		db = db.Where("project_id IN ?", texts(q.Projects))
	}
	if len(q.Items) > 0 {
		db = db.Where("item_id IN ?", texts(q.Items))
	}
	if len(q.Kinds) > 0 {
		db = db.Where("kind IN ?", texts(q.Kinds))
	}
	scope := []string{}
	if err := db.Pluck("id", &scope).Error; err != nil {
		return nil, false, err
	}
	return scope, true, nil
}

// endedCondition is the SQL form of the running and ended switches and the
// window of RunQuery.Matches.
func endedCondition(q agent.RunQuery) (string, []any) {
	ended := "outcome_kind IS NOT NULL"
	var args []any
	if !q.EndedFrom.IsZero() {
		ended += " AND ended_at >= ?"
		args = append(args, q.EndedFrom.UTC())
	}
	if !q.EndedTo.IsZero() {
		ended += " AND ended_at < ?"
		args = append(args, q.EndedTo.UTC())
	}
	switch {
	case q.Running && q.Ended:
		return "outcome_kind IS NULL OR (" + ended + ")", args
	case q.Running:
		return "outcome_kind IS NULL", nil
	default:
		return ended, args
	}
}

// Session returns one session. Error: agent.ErrUnknownSession.
func (s *Store) Session(ctx context.Context, tx *gorm.DB, id ids.SessionID) (agent.SessionRecord, error) {
	var rec agent.SessionRecord
	err := dbtx.ReadOnly(ctx, s.handle, tx, func(tx *gorm.DB) error {
		var rows []SessionRow
		if err := tx.Where("id = ?", string(id)).Limit(1).Find(&rows).Error; err != nil {
			return err
		}
		if len(rows) == 0 {
			return unknown(agent.ErrUnknownSession, string(id))
		}
		recs, err := sessionRecords(tx, rows)
		if err != nil {
			return err
		}
		rec = recs[0]
		return nil
	})
	return rec, err
}

// Sessions returns the sessions q selects, ordered by creation time, then
// identifier. The selection is in SQL and is exactly what q.Matches accepts.
func (s *Store) Sessions(ctx context.Context, tx *gorm.DB, q agent.SessionQuery) ([]agent.SessionRecord, error) {
	if err := q.Validate(); err != nil {
		return nil, err
	}
	var out []agent.SessionRecord
	err := dbtx.ReadOnly(ctx, s.handle, tx, func(tx *gorm.DB) error {
		db := tx.Model(&SessionRow{})
		for _, f := range []struct {
			column string
			values []string
		}{
			{"id", texts(q.Sessions)},
			{"project_id", texts(q.Projects)},
			{"item_id", texts(q.Items)},
			{"kind", texts(q.Kinds)},
			{"state", texts(q.States)},
			{"sandbox_id", texts(q.Sandboxes)},
		} {
			if len(f.values) > 0 {
				db = db.Where(f.column+" IN ?", f.values)
			}
		}
		var rows []SessionRow
		if err := db.Order("created_at, id").Find(&rows).Error; err != nil {
			return err
		}
		var err error
		out, err = sessionRecords(tx, rows)
		return err
	})
	return out, err
}

// sessionRecords builds the records of rows, with each session's runs in
// start order.
func sessionRecords(tx *gorm.DB, rows []SessionRow) ([]agent.SessionRecord, error) {
	runs := make(map[ids.SessionID][]RunRow)
	sessionIDs := make([]ids.SessionID, len(rows))
	for i, r := range rows {
		sessionIDs[i] = r.ID
	}
	err := chunked(sessionIDs, func(part []ids.SessionID) error {
		var found []RunRow
		if err := tx.Select("id", "session_id", "started_at").Where("session_id IN ?", texts(part)).Find(&found).Error; err != nil {
			return err
		}
		for _, f := range found {
			runs[f.SessionID] = append(runs[f.SessionID], f)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	out := make([]agent.SessionRecord, len(rows))
	for i, r := range rows {
		list := runs[r.ID]
		sortRuns(list)
		var runIDs []ids.RunID
		for _, run := range list {
			runIDs = append(runIDs, run.ID)
		}
		out[i] = r.record(runIDs)
	}
	return out, nil
}

// Question returns one question. Error: agent.ErrUnknownQuestion.
func (s *Store) Question(ctx context.Context, tx *gorm.DB, id agent.QuestionID) (agent.QuestionRecord, error) {
	var rec agent.QuestionRecord
	err := dbtx.ReadOnly(ctx, s.handle, tx, func(tx *gorm.DB) error {
		var rows []QuestionRow
		if err := tx.Where("id = ?", string(id)).Limit(1).Find(&rows).Error; err != nil {
			return err
		}
		if len(rows) == 0 {
			return unknown(agent.ErrUnknownQuestion, string(id))
		}
		rec = rows[0].record()
		return nil
	})
	return rec, err
}

// UnansweredQuestions returns the questions without an answer that the
// sessions of items raised, ordered by time raised, then identifier. No item
// gives agent.ErrInvalidRequest.
func (s *Store) UnansweredQuestions(ctx context.Context, tx *gorm.DB, items []ids.ItemID) ([]agent.UnansweredQuestion, error) {
	if len(items) == 0 {
		return nil, fmt.Errorf("%w: no item", agent.ErrInvalidRequest)
	}
	var out []agent.UnansweredQuestion
	err := dbtx.ReadOnly(ctx, s.handle, tx, func(tx *gorm.DB) error {
		var sessions []SessionRow
		if err := tx.Select("id", "item_id", "kind").Where("item_id IN ?", texts(items)).Find(&sessions).Error; err != nil {
			return err
		}
		byID := make(map[ids.SessionID]SessionRow, len(sessions))
		sessionIDs := make([]ids.SessionID, len(sessions))
		for i, r := range sessions {
			byID[r.ID] = r
			sessionIDs[i] = r.ID
		}
		return chunked(sessionIDs, func(part []ids.SessionID) error {
			var rows []QuestionRow
			if err := tx.Where("session_id IN ? AND answer_source = ''", texts(part)).Find(&rows).Error; err != nil {
				return err
			}
			for _, q := range rows {
				sess := byID[q.SessionID]
				out = append(out, agent.UnansweredQuestion{
					ID: q.ID, Run: q.RunID, Session: q.SessionID, Item: sess.ItemID, Kind: sess.Kind, AskedAt: q.AskedAt,
				})
			}
			return nil
		})
	})
	slices.SortFunc(out, func(a, b agent.UnansweredQuestion) int {
		return cmp.Or(a.AskedAt.Compare(b.AskedAt), strings.Compare(string(a.ID), string(b.ID)))
	})
	return out, err
}
