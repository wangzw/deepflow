package intake

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// stuckOwed is what a conversation's columns say about its stuck report.
type stuckOwed struct {
	ID          string
	SessionID   string
	StuckRaised bool
	StuckRunID  string
}

// tellStuck makes the stuck reports a owes to flow once the transaction that
// stored them committed. A failure is logged; the report stays owed in the
// conversation's columns.
func (d *assistantDispatcher) tellStuck(ctx context.Context, a applied) {
	if a.Clear != nil {
		_ = d.clearStuck(ctx, *a.Clear)
	}
	if a.Propose != nil {
		_ = d.proposeStuck(ctx, *a.Propose)
	}
}

// proposeStuck reports s to flow. A report that names no run is logged as a
// defect and not made.
func (d *assistantDispatcher) proposeStuck(ctx context.Context, s StuckAssistant) error {
	if s.Run == "" {
		logLine(ctx, slog.LevelError, "intake: defect: a stuck assistant names no run; nothing is reported", s.Conversation, nil)
		return nil
	}
	if err := d.c.Flow.ProposeStuck(ctx, s); err != nil {
		logLine(ctx, slog.LevelWarn, "intake: flow did not take a stuck report", s.Conversation, err,
			slog.String("run", string(s.Run)))
		return err
	}
	return nil
}

// clearStuck withdraws the report made for s.Run, then empties stuck_run_id of
// s's conversation while it still names that run and no wish to report
// stands.
func (d *assistantDispatcher) clearStuck(ctx context.Context, s StuckAssistant) error {
	err := d.c.Flow.ClearStuck(ctx, s)
	if err == nil {
		err = d.write(ctx, func(ctx context.Context, tx *gorm.DB) (bool, error) {
			res := tx.WithContext(ctx).Model(&conversationRow{}).
				Where("id = ? AND stuck_run_id = ? AND stuck_raised = ?", string(s.Conversation), string(s.Run), false).
				Updates(map[string]any{"stuck_run_id": ""})
			if res.Error != nil {
				return false, fmt.Errorf("intake: empty stuck_run_id of %s: %w", s.Conversation, res.Error)
			}
			return res.RowsAffected > 0, nil
		})
	}
	if err != nil {
		logLine(ctx, slog.LevelWarn, "intake: the withdrawal of a stuck report did not complete", s.Conversation, err,
			slog.String("run", string(s.Run)))
	}
	return err
}

// stuckAtStart makes again, for every conversation of the tenant of ctx, the
// stuck report its columns say flow may not have: a proposal while the wish
// stands and the conversation is not being discarded, a clear while
// stuck_run_id names a run and no wish stands. It returns the failures
// joined.
func (d *assistantDispatcher) stuckAtStart(ctx context.Context) error {
	var owed []stuckOwed
	err := dbtx.ReadOnly(ctx, d.c.DB, nil, func(tx *gorm.DB) error {
		return tx.Model(&conversationRow{}).
			Where("stuck_run_id <> '' AND discarded_at IS NULL AND (stuck_raised = ? OR discard_requested_at IS NULL)", false).
			Order("id").Find(&owed).Error
	})
	if err != nil {
		return fmt.Errorf("intake: read the stuck reports owed: %w", err)
	}
	var errs []error
	for _, o := range owed {
		if !d.running() {
			return nil
		}
		s := StuckAssistant{Run: ids.RunID(o.StuckRunID), Session: ids.SessionID(o.SessionID), Conversation: ids.ConversationID(o.ID)}
		if o.StuckRaised {
			errs = append(errs, d.proposeStuck(ctx, s))
		} else {
			errs = append(errs, d.clearStuck(ctx, s))
		}
	}
	return errors.Join(errs...)
}
