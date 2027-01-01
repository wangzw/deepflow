package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
)

var _ port.Store = (*Store)(nil)

// RecordOutcome is port.Store's method. The answers, both kinds of change
// record and, when the session ends, its end time carry in.EndedAt. When
// every earlier run of the session is skipped, the base is zero. An end value
// with a negative count or cost is recorded as missing with
// port.EndValueUnreadable. An invalid or not_started outcome kind, a
// SessionAfter other than idle or ended, and an end value given together with
// a reason it is missing or neither of them give an error wrapping
// agent.ErrInvalidRequest.
func (s *Store) RecordOutcome(ctx context.Context, in port.OutcomeInput) error {
	if err := checkOutcome(in); err != nil {
		return err
	}
	if in.Cumulative != nil && negative(*in.Cumulative) {
		in.Cumulative, in.EndValueMissing = nil, port.EndValueUnreadable
	}
	return s.write(ctx, func(_ context.Context, tx *gorm.DB) error {
		r, err := runByID(tx, in.Run)
		if err != nil || r.OutcomeKind != nil {
			return err
		}
		session, err := sessionByID(tx, r.SessionID)
		if err != nil {
			return err
		}
		usage, err := runTotal(tx, r, in.Cumulative)
		if err != nil {
			return err
		}
		end := in.EndedAt.UTC()
		if err = endRun(tx, in, end, usage); err != nil {
			return err
		}
		after := SessionRow{State: in.SessionAfter}
		if in.SessionAfter == agent.SessionEnded {
			after.EndedAt = &end
		}
		if err = updateSession(tx, session.ID, after, "state", "ended_at"); err != nil {
			return err
		}
		outcome := in.Outcome
		_, err = appendChange(tx, sessionStream(session.Kind, session.owner()), agent.RunChange{
			Kind: agent.ChangeOutcome, At: end, Run: r.ID, Session: session.ID, Outcome: &outcome,
		})
		if err != nil {
			return err
		}
		return answerReplies(tx, r.ID, in.Outcome.Result, end)
	})
}

func checkOutcome(in port.OutcomeInput) error {
	var problem string
	switch {
	case !in.Outcome.Kind.Valid() || in.Outcome.Kind == agent.OutcomeNotStarted:
		problem = fmt.Sprintf("outcome kind %q", in.Outcome.Kind)
	case in.SessionAfter != agent.SessionIdle && in.SessionAfter != agent.SessionEnded:
		problem = fmt.Sprintf("session state after the run %q", in.SessionAfter)
	case in.Cumulative == nil && !in.EndValueMissing.Valid():
		problem = fmt.Sprintf("no end value, and the reason %q is not valid", in.EndValueMissing)
	case in.Cumulative != nil && in.EndValueMissing != "":
		problem = fmt.Sprintf("an end value together with the reason %q it is missing", in.EndValueMissing)
	default:
		return nil
	}
	return fmt.Errorf("%w: run %s: %s", agent.ErrInvalidRequest, in.Run, problem)
}

func negative(u agent.Usage) bool {
	if u.Cost < 0 {
		return true
	}
	for _, m := range u.Models {
		if t := m.Tokens; t.Input < 0 || t.Output < 0 || t.CacheRead < 0 || t.CacheWrite < 0 {
			return true
		}
	}
	return false
}

// runTotal returns the usage of run r whose end value is end, nil when the run
// has no total.
func runTotal(tx *gorm.DB, r RunRow, end *agent.Usage) (*agent.Usage, error) {
	if end == nil {
		return nil, nil
	}
	base, ok, err := usageBase(tx, r)
	if err != nil || !ok {
		return nil, err
	}
	u, err := end.Sub(base)
	switch {
	case errors.Is(err, agent.ErrUsageDecreased):
		return nil, nil
	case err != nil:
		return nil, err
	}
	return &u, nil
}

// usageBase returns the base of run r; ok is false when r has none.
func usageBase(tx *gorm.DB, r RunRow) (base agent.Usage, ok bool, err error) {
	if r.FreshTranscript {
		return agent.Usage{}, true, nil
	}
	// Every other run of the session began before r: a session runs one run at
	// a time, and r has no outcome yet.
	var found []RunRow
	err = tx.Where("session_id = ? AND id <> ? AND (end_value_cost IS NOT NULL OR end_value_missing = ? OR "+
		"(fresh_transcript = ? AND end_value_missing = ?))",
		string(r.SessionID), string(r.ID), string(port.EndValueUnreadable), true, string(port.EndValueNotLeft)).
		Order("started_at DESC, id DESC").Limit(1).Find(&found).Error
	switch {
	case err != nil:
		return agent.Usage{}, false, err
	case len(found) == 0, found[0].EndValueMissing == string(port.EndValueNotLeft):
		return agent.Usage{}, true, nil
	case found[0].EndValueCost == nil:
		return agent.Usage{}, false, nil
	}
	base, err = endValue(tx, found[0])
	return base, err == nil, err
}

// endValue reads the end value of run r, which has one.
func endValue(tx *gorm.DB, r RunRow) (agent.Usage, error) {
	var rows []RunModelUsageRow
	if err := tx.Where("run_id = ? AND role = ?", string(r.ID), UsageRoleEnd).Order("model").Find(&rows).Error; err != nil {
		return agent.Usage{}, err
	}
	u := agent.Usage{Cost: *r.EndValueCost, NoCost: r.EndValueNoCost}
	for _, m := range rows {
		u.Models = append(u.Models, agent.ModelUsage{Model: m.ModelName, Tokens: agent.Tokens{
			Input: m.InputTokens, Output: m.OutputTokens, CacheRead: m.CacheReadTokens, CacheWrite: m.CacheWriteTokens,
		}})
	}
	return u, nil
}

// endRun writes the outcome, end time, model, end value and usage of in.Run.
func endRun(tx *gorm.DB, in port.OutcomeInput, end time.Time, usage *agent.Usage) error {
	kind, outcome := in.Outcome.Kind, in.Outcome
	set := RunRow{
		OutcomeKind: &kind, Outcome: &outcome, EndedAt: &end, ModelName: in.Model,
		EndValueMissing: string(in.EndValueMissing),
	}
	if in.Cumulative != nil {
		c := in.Cumulative.Cost
		set.EndValueCost, set.EndValueNoCost = &c, in.Cumulative.NoCost
	}
	if usage != nil {
		c := usage.Cost
		set.UsageCost, set.UsageNoCost, set.UsageSource = &c, usage.NoCost, agent.UsageSourceTotal
	}
	err := updateRun(tx, in.Run, set, "outcome_kind", "outcome", "ended_at", "model",
		"end_value_cost", "end_value_no_cost", "end_value_missing",
		"usage_cost", "usage_no_cost", "usage_source", "usage_possibly_low")
	if err != nil {
		return err
	}
	if in.Cumulative != nil {
		if err = putModelUsage(tx, in.Run, UsageRoleEnd, *in.Cumulative); err != nil {
			return err
		}
	}
	if usage != nil {
		return putModelUsage(tx, in.Run, UsageRoleUsage, *usage)
	}
	return nil
}

// putModelUsage replaces the rows of run and role with the models of u,
// adding up a model named more than once.
func putModelUsage(tx *gorm.DB, run ids.RunID, role string, u agent.Usage) error {
	merged, err := agent.Usage{}.Add(agent.Usage{Models: u.Models})
	if err != nil {
		return err
	}
	if err = tx.Where("run_id = ? AND role = ?", string(run), role).Delete(&RunModelUsageRow{}).Error; err != nil {
		return err
	}
	if len(merged.Models) == 0 {
		return nil
	}
	rows := make([]RunModelUsageRow, len(merged.Models))
	for i, m := range merged.Models {
		rows[i] = RunModelUsageRow{
			RunID: run, Role: role, ModelName: m.Model, InputTokens: m.Tokens.Input,
			OutputTokens: m.Tokens.Output, CacheReadTokens: m.Tokens.CacheRead, CacheWriteTokens: m.Tokens.CacheWrite,
		}
	}
	return tx.Create(&rows).Error
}

// answerReplies stores each reply of result whose To is an unanswered question
// as that question's answer from run at time at.
func answerReplies(tx *gorm.DB, run ids.RunID, result *agent.Result, at time.Time) error {
	if result == nil {
		return nil
	}
	for _, reply := range result.Replies {
		found, err := findQuestion(tx, agent.QuestionID(reply.To))
		if err != nil {
			return err
		}
		if len(found) == 0 || found[0].AnswerSource != "" {
			continue
		}
		if _, err = answer(tx, found[0], agent.Answer{Text: reply.Text, Source: agent.AnswerFromRun, Run: run, At: at}); err != nil {
			return err
		}
	}
	return nil
}
