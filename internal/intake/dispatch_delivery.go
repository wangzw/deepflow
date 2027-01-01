package intake

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// applyConfirmed marks words a run confirmed as delivered, settled and
// received by that run: for the first input every entry its row handed, for
// a user message the entry its identifier names. A confirmation for a row
// that ended, or an identifier that names no user words, changes nothing.
func applyConfirmed(ctx context.Context, tx *gorm.DB, ch AssistantChange) (applied, error) {
	row, err := rowOfRun(ctx, tx, ch.Run)
	if err != nil {
		return applied{}, err
	}
	conv := ids.ConversationID(row.ConversationID)
	a := applied{Conversation: conv}
	if row.Outcome != "" {
		return a, nil
	}
	var nos []EntryNo
	if ch.FirstInput {
		if err := json.Unmarshal([]byte(row.Entries), &nos); err != nil {
			return applied{}, fmt.Errorf("intake: entries of run row %s: %w", row.Key, err)
		}
	} else if no, err := parseMessageID(ch.Message); err == nil {
		nos = []EntryNo{no}
	}
	delivered, settled, run := DeliveryDelivered, true, ch.Run
	for _, no := range nos {
		_, err := updateEntry(ctx, tx, conv, no, entryChange{Delivery: &delivered, Run: &run, Settled: &settled})
		if err != nil && !errors.Is(err, errEntryNotFound) {
			return applied{}, err
		}
	}
	return a, nil
}

// applySessionEnded completes the discard of the conversation whose session
// ended: discarded_at is set, the stuck wish dropped, with no report owed to
// flow, and every open row of the conversation ends abandoned. A
// conversation that is not being discarded, or a session no conversation
// has, changes nothing.
func (d *assistantDispatcher) applySessionEnded(ctx context.Context, tx *gorm.DB, ch AssistantChange) (applied, error) {
	if ch.Session == "" {
		return applied{}, nil
	}
	var c conversationRow
	err := tx.WithContext(ctx).Where("session_id = ?", string(ch.Session)).Take(&c).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return applied{}, nil
	}
	if err != nil {
		return applied{}, fmt.Errorf("intake: read the conversation of session %s: %w", ch.Session, err)
	}
	conv := ids.ConversationID(c.ID)
	a := applied{Conversation: conv}
	if c.DiscardRequestedAt == nil || c.DiscardedAt != nil {
		return a, nil
	}
	now := d.c.Clock.Now()
	if err = setConversation(ctx, tx, conv, map[string]any{
		"discarded_at": now, "stuck_raised": false, "stuck_run_id": "",
	}); err != nil {
		return applied{}, err
	}
	if err = tx.WithContext(ctx).Model(&runRow{}).Where("conversation_id = ? AND outcome = ''", string(conv)).
		Updates(map[string]any{"outcome": string(OutcomeAbandoned), "outcome_reason": reasonDiscarding, "ended_at": now}).Error; err != nil {
		return applied{}, fmt.Errorf("intake: end the open rows of %s: %w", conv, err)
	}
	return a, nil
}
