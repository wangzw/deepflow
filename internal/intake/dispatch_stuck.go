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

// proposeStuck reports s to flow. When s names no run, the run flow's port
// reported is stored afterwards, so the later withdrawal names it.
func (d *assistantDispatcher) proposeStuck(ctx context.Context, s StuckAssistant) error {
	run, err := d.c.Flow.ProposeStuck(ctx, s)
	if err != nil {
		logLine(ctx, slog.LevelWarn, "intake: flow did not take a stuck report", s.Conversation, err,
			slog.String("run", string(s.Run)))
		return err
	}
	if s.Run != "" {
		return nil
	}
	if err = d.storeStuckRun(ctx, s.Conversation, run); err != nil {
		logLine(ctx, slog.LevelWarn, "intake: the run of a stuck report was not stored", s.Conversation, err,
			slog.String("run", string(run)))
		return err
	}
	return nil
}

// storeStuckRun stores run in stuck_run_id of conv while it names no run and
// conv is not discarded. A wish to report that is withdrawn meanwhile leaves
// the withdrawal of run owed.
func (d *assistantDispatcher) storeStuckRun(ctx context.Context, conv ids.ConversationID, run ids.RunID) error {
	return d.write(ctx, func(ctx context.Context, tx *gorm.DB) (bool, error) {
		res := tx.WithContext(ctx).Model(&conversationRow{}).
			Where("id = ? AND stuck_run_id = '' AND discarded_at IS NULL", string(conv)).
			Updates(map[string]any{"stuck_run_id": string(run)})
		if res.Error != nil {
			return false, fmt.Errorf("intake: store stuck_run_id of %s: %w", conv, res.Error)
		}
		return res.RowsAffected > 0, nil
	})
}

// clearStuck withdraws the report made for s.Run, then empties stuck_run_id of
// s's conversation while it still names that run and no wish to report
// stands. When the conversation is then at its limit and not being
// discarded, the same transaction stores the wish to report its latest run
// that has ended, which is reported after the commit.
func (d *assistantDispatcher) clearStuck(ctx context.Context, s StuckAssistant) error {
	var raise *StuckAssistant
	err := d.c.Flow.ClearStuck(ctx, s)
	if err == nil {
		err = d.write(ctx, func(ctx context.Context, tx *gorm.DB) (bool, error) {
			raise = nil
			res := tx.WithContext(ctx).Model(&conversationRow{}).
				Where("id = ? AND stuck_run_id = ? AND stuck_raised = ?", string(s.Conversation), string(s.Run), false).
				Updates(map[string]any{"stuck_run_id": ""})
			if res.Error != nil {
				return false, fmt.Errorf("intake: empty stuck_run_id of %s: %w", s.Conversation, res.Error)
			}
			if res.RowsAffected == 0 {
				return false, nil
			}
			var raiseErr error
			raise, raiseErr = d.raiseOwed(ctx, tx, s.Conversation)
			return true, raiseErr
		})
	}
	if err != nil {
		logLine(ctx, slog.LevelWarn, "intake: the withdrawal of a stuck report did not complete", s.Conversation, err,
			slog.String("run", string(s.Run)))
		return err
	}
	if raise != nil {
		return d.proposeStuck(ctx, *raise)
	}
	return nil
}

// raiseOwed stores, in tx, the wish to report the latest ended run of conv
// when conv has no report, is at its limit and is not being discarded, and
// returns the report owed, nil when none is.
func (d *assistantDispatcher) raiseOwed(ctx context.Context, tx *gorm.DB, conv ids.ConversationID) (*StuckAssistant, error) {
	c, stuckRun, err := conversationOf(ctx, tx, conv)
	if err != nil || c.StuckRaised || stuckRun != "" || discarding(c) {
		return nil, err
	}
	limit, err := d.limitOf(ctx, tx, c)
	if err != nil || c.Failures < limit {
		return nil, err
	}
	run, err := latestEndedRun(ctx, tx, conv)
	if err != nil {
		return nil, err
	}
	if err = setConversation(ctx, tx, conv, map[string]any{"stuck_raised": true, "stuck_run_id": string(run)}); err != nil {
		return nil, err
	}
	return &StuckAssistant{Run: run, Session: ids.SessionID(c.SessionID), Conversation: conv}, nil
}

// latestEndedRun returns the run of the ended row of conv with the highest
// attempt number among those that name a run, empty when none does.
func latestEndedRun(ctx context.Context, tx *gorm.DB, conv ids.ConversationID) (ids.RunID, error) {
	var rows []runRow
	if err := tx.WithContext(ctx).Where("conversation_id = ? AND outcome <> '' AND run_id <> ''", string(conv)).
		Find(&rows).Error; err != nil {
		return "", fmt.Errorf("intake: read the ended runs of %s: %w", conv, err)
	}
	var (
		run    ids.RunID
		latest int
	)
	for _, row := range rows {
		_, n, err := parseRunKey(ids.IdempotencyKey(row.Key))
		if err != nil {
			return "", err
		}
		if n > latest {
			run, latest = ids.RunID(row.RunID), n
		}
	}
	return run, nil
}

// stuckAtStart makes again, for every conversation of the tenant of ctx, the
// stuck report its columns say flow may not have: a proposal while the wish
// stands and the conversation is not being discarded, whether or not
// stuck_run_id names a run yet, a clear while stuck_run_id names a run and
// no wish stands. It returns the failures joined.
func (d *assistantDispatcher) stuckAtStart(ctx context.Context) error {
	var owed []stuckOwed
	err := dbtx.ReadOnly(ctx, d.c.DB, nil, func(tx *gorm.DB) error {
		return tx.Model(&conversationRow{}).
			Where("discarded_at IS NULL AND ((stuck_raised = ? AND discard_requested_at IS NULL) OR (stuck_raised = ? AND stuck_run_id <> ''))", true, false).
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
