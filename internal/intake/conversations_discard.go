package intake

import (
	"context"
	"errors"
	"fmt"

	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
)

var _ Conversations = (*conversationService)(nil)

// Discard implements Conversations. When handing the session to flow fails,
// it returns the error and the conversation stays discarding; a later Discard
// hands it again with the stored key.
func (s *conversationService) Discard(ctx context.Context, conv ids.ConversationID, key ids.IdempotencyKey) (ConversationState, error) {
	if _, err := ids.ParseKey(string(key)); err != nil {
		return "", fmt.Errorf("%w: key: %w", ErrInvalidRequest, err)
	}
	var row conversationRow
	err := db.Transact(ctx, s.c.DB, func(ctx context.Context, tx *gorm.DB) error {
		var err error
		if row, err = conversationForWrite(tx, conv); err != nil {
			return err
		}
		if row.DiscardRequestedAt != nil {
			return nil
		}
		var dispatched int64
		if err = tx.Model(&runRow{}).Where("conversation_id = ? AND dispatched_at IS NOT NULL", row.ID).
			Count(&dispatched).Error; err != nil {
			return fmt.Errorf("intake: look for dispatched runs: %w", err)
		}
		now := s.c.Clock.Now()
		row.DiscardKey = string(key)
		row.DiscardRequestedAt = &now
		set := map[string]any{"discard_key": row.DiscardKey, "discard_requested_at": now}
		if dispatched == 0 {
			row.DiscardedAt = &now
			set["discarded_at"] = now
		}
		if err = tx.Model(&conversationRow{}).Where("id = ?", row.ID).Updates(set).Error; err != nil {
			return fmt.Errorf("intake: store discard: %w", err)
		}
		if err = changeseq.BumpAfterCommit(ctx, s.c.Seq); err != nil {
			return fmt.Errorf("intake: bump after commit: %w", err)
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	s.c.Dispatch.wake(conv)
	if row.DiscardedAt != nil {
		return StateDiscarded, nil
	}
	if row.SessionID != "" {
		if err := s.handDiscard(ctx, row); err != nil {
			return "", err
		}
	}
	return StateDiscarding, nil
}

// resumeDiscards hands every discarding conversation of the tenant of ctx
// that has a session to flow with its stored discard key. It tries every one
// and returns the failures joined; it writes nothing.
func (s *conversationService) resumeDiscards(ctx context.Context) error {
	var rows []conversationRow
	err := dbtx.ReadOnly(ctx, s.c.DB, nil, func(tx *gorm.DB) error {
		if err := tx.Where("discard_requested_at IS NOT NULL AND discarded_at IS NULL AND session_id <> ''").
			Order("discard_requested_at, id").Find(&rows).Error; err != nil {
			return fmt.Errorf("intake: find discarding conversations: %w", err)
		}
		return nil
	})
	if err != nil {
		return err
	}
	var errs []error
	for _, row := range rows {
		errs = append(errs, s.handDiscard(ctx, row))
	}
	return errors.Join(errs...)
}

// handDiscard hands the session of row, a discarding conversation, to flow
// with the stored discard key. It must be called outside any transaction.
func (s *conversationService) handDiscard(ctx context.Context, row conversationRow) error {
	err := s.c.Flow.DiscardConversation(ctx, ids.ConversationID(row.ID), ids.SessionID(row.SessionID),
		ids.IdempotencyKey(row.DiscardKey))
	if err != nil {
		return fmt.Errorf("intake: hand discarding conversation %s to flow: %w", row.ID, err)
	}
	return nil
}
