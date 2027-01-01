package store

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/money"
)

// inChunk is the most values one IN list carries.
const inChunk = 500

// chunked calls fn with consecutive slices of at most inChunk items.
func chunked[T any](items []T, fn func([]T) error) error {
	for len(items) > 0 {
		n := min(len(items), inChunk)
		if err := fn(items[:n]); err != nil {
			return err
		}
		items = items[n:]
	}
	return nil
}

func texts[T ~string](vs []T) []string {
	out := make([]string, len(vs))
	for i, v := range vs {
		out[i] = string(v)
	}
	return out
}

func timeOrZero(t *time.Time) time.Time {
	if t == nil {
		return time.Time{}
	}
	return *t
}

func unknown(sentinel error, id string) error { return fmt.Errorf("%w: %s", sentinel, id) }

func (r SessionRow) owner() agent.Owner {
	return agent.Owner{
		Project: r.ProjectID, Item: r.ItemID, Submission: r.SubmissionID,
		Report: r.ReportID, Conversation: r.ConversationID,
	}
}

func (r SessionRow) record(runs []ids.RunID) agent.SessionRecord {
	return agent.SessionRecord{
		ID: r.ID, Kind: r.Kind, Owner: r.owner(), State: r.State, SandboxID: r.SandboxID,
		CreatedAt: r.CreatedAt, EndedAt: timeOrZero(r.EndedAt), Runs: runs,
	}
}

func (r RunChangeRow) change() agent.RunChange {
	return agent.RunChange{
		Stream: r.Stream, Seq: r.Seq, Kind: r.Kind, At: r.At, Run: r.RunID, Session: r.SessionID,
		Outcome: r.Outcome, Question: r.QuestionID, Message: r.MessageID, Purpose: r.Purpose,
	}
}

func (r QuestionRow) record() agent.QuestionRecord {
	q := agent.QuestionRecord{
		ID: r.ID, Run: r.RunID, Session: r.SessionID, Target: r.TargetItemID,
		TargetProject: r.TargetProjectID, Text: r.Text, AskedAt: r.AskedAt,
	}
	if r.AnswerSource != "" {
		q.Answer = &agent.Answer{Text: r.AnswerText, Source: r.AnswerSource, Run: r.AnswerRunID, At: timeOrZero(r.AnsweredAt)}
	}
	return q
}

func (r InputMessageRow) state() port.MessageState {
	return port.MessageState{
		Message:     port.Message{ID: r.ID, Purpose: r.Purpose, Text: r.Text},
		WrittenAt:   timeOrZero(r.WrittenAt),
		ConfirmedAt: timeOrZero(r.ConfirmedAt),
	}
}

func cost(c *money.MicroUSD) money.MicroUSD {
	if c == nil {
		return 0
	}
	return *c
}

// runUsage returns the usage of the run, nil when it has none.
func runUsage(r RunRow, rows []RunModelUsageRow) *agent.RunUsage {
	if r.UsageSource == "" {
		return nil
	}
	u := &agent.RunUsage{
		Usage:  agent.Usage{Cost: cost(r.UsageCost), NoCost: r.UsageNoCost},
		Source: r.UsageSource, PossiblyLow: r.UsagePossiblyLow,
	}
	for _, m := range rows {
		if m.Role != UsageRoleUsage {
			continue
		}
		u.Models = append(u.Models, agent.ModelUsage{Model: m.ModelName, Tokens: agent.Tokens{
			Input: m.InputTokens, Output: m.OutputTokens, CacheRead: m.CacheReadTokens, CacheWrite: m.CacheWriteTokens,
		}})
	}
	return u
}

// runRecords builds the records of rows, which are in the context's tenant. It
// reads the sessions and the usage rows of the runs and calls CommandActivity
// once. It returns the session rows it read, by identifier.
func (s *Store) runRecords(ctx context.Context, tx *gorm.DB, rows []RunRow) ([]agent.RunRecord, map[ids.SessionID]SessionRow, error) {
	sessions := make(map[ids.SessionID]SessionRow)
	if len(rows) == 0 {
		return nil, sessions, nil
	}
	var sessionIDs []ids.SessionID
	var runIDs []ids.RunID
	var commands []ids.CommandID
	for _, r := range rows {
		if _, ok := sessions[r.SessionID]; !ok {
			sessions[r.SessionID] = SessionRow{}
			sessionIDs = append(sessionIDs, r.SessionID)
		}
		runIDs = append(runIDs, r.ID)
		if r.CommandID != "" {
			commands = append(commands, r.CommandID)
		}
	}
	err := chunked(sessionIDs, func(part []ids.SessionID) error {
		var found []SessionRow
		if err := tx.Where("id IN ?", texts(part)).Find(&found).Error; err != nil {
			return err
		}
		for _, f := range found {
			sessions[f.ID] = f
		}
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	usage := make(map[ids.RunID][]RunModelUsageRow)
	err = chunked(runIDs, func(part []ids.RunID) error {
		var found []RunModelUsageRow
		if ferr := tx.Where("run_id IN ?", texts(part)).Order("run_id, model").Find(&found).Error; ferr != nil {
			return ferr
		}
		for _, f := range found {
			usage[f.RunID] = append(usage[f.RunID], f)
		}
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	var activity map[ids.CommandID]time.Time
	if len(commands) > 0 {
		if activity, err = s.exec.CommandActivity(ctx, tx, commands); err != nil {
			return nil, nil, fmt.Errorf("command activity: %w", err)
		}
	}
	out := make([]agent.RunRecord, len(rows))
	for i, r := range rows {
		ss := sessions[r.SessionID]
		out[i] = agent.RunRecord{
			ID: r.ID, Session: r.SessionID, Kind: ss.Kind, Owner: ss.owner(), Layer: agent.LayerOf(ss.Kind, ss.owner()),
			AllowedKinds: r.AllowedKinds, Credentials: r.Credentials, CommandID: r.CommandID,
			StartedAt: r.StartedAt, EndedAt: timeOrZero(r.EndedAt), Outcome: r.Outcome,
			Interrupted: r.Interrupted, TerminatedByUser: r.TerminatedByUser, Model: r.ModelName,
			LastOutputAt: activity[r.CommandID], StopRequestedAt: timeOrZero(r.StopRequestedAt),
			Usage: runUsage(r, usage[r.ID]),
		}
	}
	return out, sessions, nil
}

// sortRuns orders rows by start time, then identifier.
func sortRuns(rows []RunRow) {
	slices.SortFunc(rows, func(a, b RunRow) int {
		if c := a.StartedAt.Compare(b.StartedAt); c != 0 {
			return c
		}
		return strings.Compare(string(a.ID), string(b.ID))
	})
}
