package store

import (
	"context"
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// BeginRun is port.Store's method. A held key returns its run when the call is
// the same operation: a start whose key created the run's session, or a resume
// of that session with another key; any other call with a held key, a resume
// with a key that created a session and a start naming an existing session
// give agent.ErrKeyConflict. A start whose key a not-started run released
// registers on the session that key created, whatever in.Session says.
// in.EndedArchitect is kept only for an ended architect, whose end time is
// cleared while it runs; an ended architect without it gives an error wrapping
// agent.ErrSessionEnded and agent.ErrInvalidRequest. in.TokenDigest is written
// with the run row. When in.FirstInput is set, the first-input message is
// registered with empty text.
func (s *Store) BeginRun(ctx context.Context, in port.BeginRun) (port.BegunRun, error) {
	var out port.BegunRun
	err := s.write(ctx, func(_ context.Context, tx *gorm.DB) error {
		var err error
		out, err = s.beginRun(tx, in)
		return err
	})
	if err != nil {
		return port.BegunRun{}, err
	}
	return out, nil
}

func (s *Store) beginRun(tx *gorm.DB, in port.BeginRun) (port.BegunRun, error) {
	var held []RunRow
	if err := tx.Where("idempotency_key = ?", string(in.Key)).Limit(1).Find(&held).Error; err != nil {
		return port.BegunRun{}, err
	}
	if len(held) > 0 {
		return existingRun(tx, in, held[0])
	}
	var created []SessionRow
	if err := tx.Where("start_key = ?", string(in.Key)).Limit(1).Find(&created).Error; err != nil {
		return port.BegunRun{}, err
	}
	now := s.now()
	var session SessionRow
	var mode agent.EndedArchitectMode
	switch {
	case in.New != nil && len(created) == 0:
		var err error
		if session, err = createSession(tx, in, now); err != nil {
			return port.BegunRun{}, err
		}
	case in.New != nil:
		session = created[0]
		if err := runnable(session, ""); err != nil {
			return port.BegunRun{}, err
		}
	case len(created) > 0:
		return port.BegunRun{}, keyConflict(in.Key)
	default:
		var err error
		if session, err = sessionByID(tx, in.Session); err != nil {
			return port.BegunRun{}, err
		}
		if err := runnable(session, in.EndedArchitect); err != nil {
			return port.BegunRun{}, err
		}
		if session.State == agent.SessionEnded {
			mode = in.EndedArchitect
		}
	}
	run := RunRow{
		ID: in.Run, SessionID: session.ID, IdempotencyKey: in.Key, Message: in.Message,
		CommandLine: in.CommandLine, AllowedKinds: in.AllowedKinds, Credentials: in.Credentials,
		FreshTranscript: in.FreshTranscript, EndedArchitect: mode, TokenDigest: in.TokenDigest, StartedAt: now,
	}
	if err := tx.Create(&run).Error; err != nil {
		return port.BegunRun{}, err
	}
	if in.FirstInput != "" {
		first := InputMessageRow{RunID: run.ID, ID: in.FirstInput, Seq: 1, Purpose: agent.PurposeFirstInput}
		if err := tx.Create(&first).Error; err != nil {
			return port.BegunRun{}, err
		}
	}
	if session.State != agent.SessionRunning {
		running := SessionRow{State: agent.SessionRunning}
		if err := updateSession(tx, session.ID, running, "state", "ended_at"); err != nil {
			return port.BegunRun{}, err
		}
	}
	return port.BegunRun{Session: session.ID, Run: run.ID, Message: run.Message, CommandLine: run.CommandLine}, nil
}

// existingRun answers a call whose key the run holds.
func existingRun(tx *gorm.DB, in port.BeginRun, run RunRow) (port.BegunRun, error) {
	session, err := sessionByID(tx, run.SessionID)
	if err != nil {
		return port.BegunRun{}, err
	}
	startKey := session.StartKey == in.Key
	if startKey != (in.New != nil) || (!startKey && run.SessionID != in.Session) {
		return port.BegunRun{}, keyConflict(in.Key)
	}
	return port.BegunRun{
		Session: run.SessionID, Run: run.ID, Existing: true,
		Message: run.Message, CommandLine: run.CommandLine, CommandID: run.CommandID, UnknownReason: run.UnknownReason,
	}, nil
}

// createSession inserts the session a start names, already running.
func createSession(tx *gorm.DB, in port.BeginRun, now time.Time) (SessionRow, error) {
	var taken int64
	if err := tx.Model(&SessionRow{}).Where("id = ?", string(in.Session)).Count(&taken).Error; err != nil {
		return SessionRow{}, err
	}
	if taken > 0 {
		return SessionRow{}, fmt.Errorf("%w: session %s exists", agent.ErrKeyConflict, in.Session)
	}
	o := in.New.Owner
	launch := in.New.Launch
	row := SessionRow{
		ID: in.Session, StartKey: in.Key, Kind: in.New.Kind, ProjectID: o.Project, ItemID: o.Item,
		SubmissionID: o.Submission, ReportID: o.Report, ConversationID: o.Conversation,
		State: agent.SessionRunning, Launch: &launch, CreatedAt: now,
	}
	if err := tx.Create(&row).Error; err != nil {
		return SessionRow{}, err
	}
	return row, nil
}

// runnable checks that a run may begin on session; mode is the caller's
// ended-architect mode.
func runnable(session SessionRow, mode agent.EndedArchitectMode) error {
	switch {
	case session.State == agent.SessionRunning:
		return fmt.Errorf("%w: %s", agent.ErrSessionRunning, session.ID)
	case session.State != agent.SessionEnded:
		return nil
	case session.Kind != agent.KindArchitect:
		return fmt.Errorf("%w: %s", agent.ErrSessionEnded, session.ID)
	case mode == "":
		return fmt.Errorf("%w: %w: EndedArchitect is required to resume the ended architect %s",
			agent.ErrSessionEnded, agent.ErrInvalidRequest, session.ID)
	}
	return nil
}

func keyConflict(key ids.IdempotencyKey) error {
	return fmt.Errorf("%w: key %q is recorded for another session or operation", agent.ErrKeyConflict, key)
}
