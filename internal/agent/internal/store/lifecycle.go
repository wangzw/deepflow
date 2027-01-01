package store

import (
	"context"
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// RecordCommand records the command started for the run and the reason whether
// it started is unknown. The same identifier again changes nothing; an empty
// one, or another one once the run has a command, gives an error wrapping
// agent.ErrInvalidRequest. Error: agent.ErrUnknownRun.
func (s *Store) RecordCommand(ctx context.Context, run ids.RunID, cmd ids.CommandID, unknownReason string) error {
	if cmd == "" {
		return fmt.Errorf("%w: run %s: no command identifier", agent.ErrInvalidRequest, run)
	}
	return s.write(ctx, func(_ context.Context, tx *gorm.DB) error {
		r, err := runByID(tx, run)
		if err != nil {
			return err
		}
		switch r.CommandID {
		case cmd:
			return nil
		case "":
			return updateRun(tx, run, RunRow{CommandID: cmd, UnknownReason: unknownReason}, "command_id", "unknown_reason")
		}
		return fmt.Errorf("%w: run %s has command %s, not %s", agent.ErrInvalidRequest, run, r.CommandID, cmd)
	})
}

// RecordNotStarted gives the run the outcome not_started with reason, the
// missing names and detail as its one problem line, ends it at the clock's
// time, releases its key and returns the session to idle, or to ended at that
// time after a resume of an ended architect. It appends no change record and
// leaves a run that has an outcome as it is. Error: agent.ErrUnknownRun.
func (s *Store) RecordNotStarted(ctx context.Context, run ids.RunID, reason agent.NotStartedReason, missing []string, detail string) error {
	return s.write(ctx, func(_ context.Context, tx *gorm.DB) error {
		r, err := runByID(tx, run)
		if err != nil || r.OutcomeKind != nil {
			return err
		}
		now := s.now()
		kind := agent.OutcomeNotStarted
		outcome := &agent.Outcome{Kind: kind, NotStartedReason: reason, MissingCredentials: missing}
		if detail != "" {
			outcome.Problems = []string{detail}
		}
		ended := RunRow{OutcomeKind: &kind, Outcome: outcome, EndedAt: &now}
		if err := updateRun(tx, run, ended, "outcome_kind", "outcome", "ended_at", "idempotency_key"); err != nil {
			return err
		}
		before := SessionRow{State: agent.SessionIdle}
		if r.EndedArchitect != "" {
			before = SessionRow{State: agent.SessionEnded, EndedAt: &now}
		}
		return updateSession(tx, r.SessionID, before, "state", "ended_at")
	})
}

// SetSandbox records the session's sandbox. Error: agent.ErrUnknownSession.
func (s *Store) SetSandbox(ctx context.Context, session ids.SessionID, sandbox ids.SandboxID) error {
	return s.setSession(ctx, session, SessionRow{SandboxID: sandbox}, "sandbox_id")
}

// SetBriefVersion records the version of the role brief the session was given.
// Error: agent.ErrUnknownSession.
func (s *Store) SetBriefVersion(ctx context.Context, session ids.SessionID, version string) error {
	return s.setSession(ctx, session, SessionRow{BriefVersion: version}, "brief_version")
}

func (s *Store) setSession(ctx context.Context, session ids.SessionID, set SessionRow, column string) error {
	return s.write(ctx, func(_ context.Context, tx *gorm.DB) error {
		if _, err := sessionByID(tx, session); err != nil {
			return err
		}
		return updateSession(tx, session, set, column)
	})
}

// SetRunToken stores the digest of the run's token, replacing an earlier one.
// The digest is opaque to the store. Error: agent.ErrUnknownRun.
func (s *Store) SetRunToken(ctx context.Context, run ids.RunID, digest string) error {
	return s.write(ctx, func(_ context.Context, tx *gorm.DB) error {
		if _, err := runByID(tx, run); err != nil {
			return err
		}
		return updateRun(tx, run, RunRow{TokenDigest: digest}, "token_digest")
	})
}

// EndSession ends an idle session at the given time and, for an assistant
// session, appends session_ended to the assistant stream. The bool is true
// when the session had already ended; nothing changes then. Errors:
// agent.ErrUnknownSession, agent.ErrSessionRunning.
func (s *Store) EndSession(ctx context.Context, session ids.SessionID, at time.Time) (bool, error) {
	already := false
	err := s.write(ctx, func(_ context.Context, tx *gorm.DB) error {
		row, err := sessionByID(tx, session)
		if err != nil {
			return err
		}
		switch row.State {
		case agent.SessionEnded:
			already = true
			return nil
		case agent.SessionRunning:
			return fmt.Errorf("%w: %s", agent.ErrSessionRunning, session)
		}
		end := at.UTC()
		if err = updateSession(tx, session, SessionRow{State: agent.SessionEnded, EndedAt: &end}, "state", "ended_at"); err != nil {
			return err
		}
		if row.Kind != agent.KindAssistant {
			return nil
		}
		_, err = appendChange(tx, sessionStream(row.Kind, row.owner()), agent.RunChange{Kind: agent.ChangeSessionEnded, At: end, Session: session})
		return err
	})
	if err != nil {
		return false, err
	}
	return already, nil
}
