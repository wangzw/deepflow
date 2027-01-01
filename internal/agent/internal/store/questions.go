package store

import (
	"context"
	"fmt"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
)

// RecordQuestion registers the question q.Run asks at the clock's time and
// appends question_asked to the stream of q.TargetProject. The bool is true
// when q.ID was already registered; that question is returned as it is and
// nothing is appended. Errors: agent.ErrUnknownRun, and an error wrapping
// agent.ErrInvalidRequest when q.TargetProject is not a project identifier.
func (s *Store) RecordQuestion(ctx context.Context, q port.QuestionInput) (agent.QuestionRecord, bool, error) {
	stream := questionStream(q.TargetProject)
	if _, err := agent.ParseChangeStream(string(stream)); err != nil {
		return agent.QuestionRecord{}, false, fmt.Errorf("question %s: target project: %w", q.ID, err)
	}
	var out agent.QuestionRecord
	repeat := false
	err := s.write(ctx, func(_ context.Context, tx *gorm.DB) error {
		r, err := runByID(tx, q.Run)
		if err != nil {
			return err
		}
		found, err := findQuestion(tx, q.ID)
		if err != nil {
			return err
		}
		if len(found) > 0 {
			out, repeat = found[0].record(), true
			return nil
		}
		row := QuestionRow{
			ID: q.ID, RunID: q.Run, SessionID: r.SessionID, TargetItemID: q.Target,
			TargetProjectID: q.TargetProject, Text: q.Text, AskedAt: s.now(),
		}
		if err = tx.Create(&row).Error; err != nil {
			return err
		}
		_, err = appendChange(tx, stream, agent.RunChange{
			Kind: agent.ChangeQuestionAsked, At: row.AskedAt, Run: row.RunID, Session: row.SessionID, Question: row.ID,
		})
		out = row.record()
		return err
	})
	if err != nil {
		return agent.QuestionRecord{}, false, err
	}
	return out, repeat, nil
}

// AnswerQuestion stores a as the answer to question q, with a.At in UTC, and
// appends question_answered to the stream of q's target project. The bool is
// true when q already had an answer; that answer is kept and returned. Errors:
// agent.ErrUnknownQuestion, and an error wrapping agent.ErrInvalidRequest for
// an invalid source, or a.Run set for a source other than run or empty for
// source run.
func (s *Store) AnswerQuestion(ctx context.Context, q agent.QuestionID, a agent.Answer) (agent.Answer, bool, error) {
	if !a.Source.Valid() {
		return agent.Answer{}, false, fmt.Errorf("%w: answer source %q", agent.ErrInvalidRequest, a.Source)
	}
	if (a.Source == agent.AnswerFromRun) != (a.Run != "") {
		return agent.Answer{}, false, fmt.Errorf("%w: an answer has a run exactly when its source is run: source %q, run %q",
			agent.ErrInvalidRequest, a.Source, a.Run)
	}
	var out agent.Answer
	kept := false
	err := s.write(ctx, func(_ context.Context, tx *gorm.DB) error {
		found, err := findQuestion(tx, q)
		if err != nil {
			return err
		}
		if len(found) == 0 {
			return unknown(agent.ErrUnknownQuestion, string(q))
		}
		if rec := found[0].record(); rec.Answer != nil {
			out, kept = *rec.Answer, true
			return nil
		}
		out, err = answer(tx, found[0], a)
		return err
	})
	if err != nil {
		return agent.Answer{}, false, err
	}
	return out, kept, nil
}

// answer stores a, already checked, as the answer to the unanswered question
// row and appends question_answered, with a.At in UTC.
func answer(tx *gorm.DB, row QuestionRow, a agent.Answer) (agent.Answer, error) {
	at := a.At.UTC()
	set := QuestionRow{AnswerText: a.Text, AnswerSource: a.Source, AnswerRunID: a.Run, AnsweredAt: &at}
	err := tx.Model(&QuestionRow{}).Where("id = ?", string(row.ID)).
		Select("answer_text", "answer_source", "answer_run_id", "answered_at").Updates(&set).Error
	if err != nil {
		return agent.Answer{}, err
	}
	_, err = appendChange(tx, questionStream(row.TargetProjectID), agent.RunChange{
		Kind: agent.ChangeQuestionAnswered, At: at, Run: a.Run, Question: row.ID,
	})
	if err != nil {
		return agent.Answer{}, err
	}
	return agent.Answer{Text: a.Text, Source: a.Source, Run: a.Run, At: at}, nil
}

func findQuestion(tx *gorm.DB, id agent.QuestionID) ([]QuestionRow, error) {
	var rows []QuestionRow
	err := tx.Where("id = ?", string(id)).Limit(1).Find(&rows).Error
	return rows, err
}
