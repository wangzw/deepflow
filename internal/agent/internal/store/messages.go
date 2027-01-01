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

// RecordMessage registers m on the run with the run's next registration
// number. The bool is true when m.ID was already registered on the run; that
// message is returned as it is. Errors: agent.ErrUnknownRun, and an error
// wrapping agent.ErrInvalidRequest for an invalid purpose.
func (s *Store) RecordMessage(ctx context.Context, run ids.RunID, m port.Message) (port.MessageState, bool, error) {
	if !m.Purpose.Valid() {
		return port.MessageState{}, false, fmt.Errorf("%w: message purpose %q", agent.ErrInvalidRequest, m.Purpose)
	}
	var out port.MessageState
	repeat := false
	err := s.write(ctx, func(_ context.Context, tx *gorm.DB) error {
		if _, err := runByID(tx, run); err != nil {
			return err
		}
		found, err := findMessage(tx, run, m.ID)
		if err != nil {
			return err
		}
		if len(found) > 0 {
			out, repeat = found[0].state(), true
			return nil
		}
		var last []InputMessageRow
		if err := tx.Select("seq").Where("run_id = ?", string(run)).Order("seq DESC").Limit(1).Find(&last).Error; err != nil {
			return err
		}
		row := InputMessageRow{RunID: run, ID: m.ID, Seq: 1, Purpose: m.Purpose, Text: m.Text}
		if len(last) > 0 {
			row.Seq = last[0].Seq + 1
		}
		if err := tx.Create(&row).Error; err != nil {
			return err
		}
		out = row.state()
		return nil
	})
	if err != nil {
		return port.MessageState{}, false, err
	}
	return out, repeat, nil
}

// RecordMessageWritten records at as the time the message was written; a
// message that has a write time keeps it. Errors: agent.ErrUnknownRun, and an
// error wrapping agent.ErrInvalidRequest for a message the run does not have.
func (s *Store) RecordMessageWritten(ctx context.Context, run ids.RunID, msg agent.MessageID, at time.Time) error {
	return s.write(ctx, func(_ context.Context, tx *gorm.DB) error {
		_, m, err := runMessage(tx, run, msg)
		if err != nil || m.WrittenAt != nil {
			return err
		}
		written := at.UTC()
		return updateMessage(tx, run, msg, InputMessageRow{WrittenAt: &written}, "written_at")
	})
}

// RecordMessageConfirmed records at as the time the message was confirmed and,
// for a first input or user message of an assistant session, appends
// message_confirmed to the assistant stream. A confirmed message keeps its
// time and nothing is appended. Errors: agent.ErrUnknownRun, and an error
// wrapping agent.ErrInvalidRequest for a message the run does not have.
func (s *Store) RecordMessageConfirmed(ctx context.Context, run ids.RunID, msg agent.MessageID, at time.Time) error {
	return s.write(ctx, func(_ context.Context, tx *gorm.DB) error {
		r, m, err := runMessage(tx, run, msg)
		if err != nil || m.ConfirmedAt != nil {
			return err
		}
		confirmed := at.UTC()
		if err = updateMessage(tx, run, msg, InputMessageRow{ConfirmedAt: &confirmed}, "confirmed_at"); err != nil {
			return err
		}
		if m.Purpose != agent.PurposeFirstInput && m.Purpose != agent.PurposeUser {
			return nil
		}
		session, err := sessionByID(tx, r.SessionID)
		if err != nil || session.Kind != agent.KindAssistant {
			return err
		}
		_, err = appendChange(tx, sessionStream(session.Kind, session.owner()), agent.RunChange{
			Kind: agent.ChangeMessageConfirmed, At: confirmed, Run: run, Session: r.SessionID,
			Message: msg, Purpose: m.Purpose,
		})
		return err
	})
}

// RecordStop records a stop request of level at the given time. The bool is
// true for the first request of that level on the run. The first stop sets the
// run's stop time, the first interrupt its interrupted flag and the first
// terminate its terminated-by-user flag; later requests change nothing.
// Errors: agent.ErrUnknownRun, and an error wrapping agent.ErrInvalidRequest
// for an invalid level.
func (s *Store) RecordStop(ctx context.Context, run ids.RunID, level port.StopLevel, at time.Time) (bool, error) {
	if !level.Valid() {
		return false, fmt.Errorf("%w: stop level %q", agent.ErrInvalidRequest, level)
	}
	first := false
	err := s.write(ctx, func(_ context.Context, tx *gorm.DB) error {
		r, err := runByID(tx, run)
		if err != nil {
			return err
		}
		var set RunRow
		var column string
		switch level {
		case port.StopLevelStop:
			if r.StopRequestedAt != nil {
				return nil
			}
			stopped := at.UTC()
			set, column = RunRow{StopRequestedAt: &stopped}, "stop_requested_at"
		case port.StopLevelInterrupt:
			if r.Interrupted {
				return nil
			}
			set, column = RunRow{Interrupted: true}, "interrupted"
		case port.StopLevelTerminate:
			if r.TerminatedByUser {
				return nil
			}
			set, column = RunRow{TerminatedByUser: true}, "terminated_by_user"
		}
		first = true
		return updateRun(tx, run, set, column)
	})
	if err != nil {
		return false, err
	}
	return first, nil
}

func findMessage(tx *gorm.DB, run ids.RunID, msg agent.MessageID) ([]InputMessageRow, error) {
	var rows []InputMessageRow
	err := tx.Where("run_id = ? AND id = ?", string(run), string(msg)).Limit(1).Find(&rows).Error
	return rows, err
}

// runMessage reads the run and one of its messages. Errors:
// agent.ErrUnknownRun, and an error wrapping agent.ErrInvalidRequest for a
// message the run does not have.
func runMessage(tx *gorm.DB, run ids.RunID, msg agent.MessageID) (RunRow, InputMessageRow, error) {
	r, err := runByID(tx, run)
	if err != nil {
		return RunRow{}, InputMessageRow{}, err
	}
	found, err := findMessage(tx, run, msg)
	if err != nil {
		return RunRow{}, InputMessageRow{}, err
	}
	if len(found) == 0 {
		return RunRow{}, InputMessageRow{}, fmt.Errorf("%w: run %s has no message %q", agent.ErrInvalidRequest, run, msg)
	}
	return r, found[0], nil
}

// updateMessage sets the named columns of one message to their values in set.
func updateMessage(tx *gorm.DB, run ids.RunID, msg agent.MessageID, set InputMessageRow, columns ...string) error {
	return tx.Model(&InputMessageRow{}).Where("run_id = ? AND id = ?", string(run), string(msg)).
		Select(columns).Updates(&set).Error
}
