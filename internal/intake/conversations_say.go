package intake

import (
	"context"
	"errors"
	"fmt"

	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// Say implements Conversations.
func (s *conversationService) Say(ctx context.Context, req SayRequest) (Entry, error) {
	if err := req.Validate(); err != nil {
		return Entry{}, err
	}
	var (
		entry   Entry
		created bool
	)
	err := db.Transact(ctx, s.c.DB, func(ctx context.Context, tx *gorm.DB) error {
		conv, err := conversationForWrite(tx, req.Conversation)
		if err != nil {
			return err
		}
		// The repeat comes before the discard refusal: a page that lost the
		// answer to its words gets them back even after discarding.
		var existing entryRow
		err = tx.Where("conversation_id = ? AND kind = ? AND key = ?",
			conv.ID, string(EntryUser), string(req.Key)).Take(&existing).Error
		switch {
		case err == nil:
			entry = entryFromRow(existing)
			return nil
		case !errors.Is(err, gorm.ErrRecordNotFound):
			return fmt.Errorf("intake: look up words key: %w", err)
		case conv.DiscardedAt != nil:
			return fmt.Errorf("%w: %s is discarded", ErrConversationDiscarded, conv.ID)
		case conv.DiscardRequestedAt != nil:
			return fmt.Errorf("%w: %s is discarding", ErrConversationDiscarded, conv.ID)
		}
		entry, _, err = appendEntry(ctx, tx, newEntry{
			Conversation: req.Conversation,
			Kind:         EntryUser,
			Time:         s.c.Clock.Now(),
			Text:         req.Text,
			Key:          string(req.Key),
			Delivery:     DeliveryReceived,
		})
		if err != nil {
			return err
		}
		if _, err = s.c.Dispatch.accept(ctx, tx, req.Conversation, entry.No); err != nil {
			return fmt.Errorf("intake: accept words %d: %w", entry.No, err)
		}
		if err = changeseq.BumpAfterCommit(ctx, s.c.Seq); err != nil {
			return fmt.Errorf("intake: bump after commit: %w", err)
		}
		created = true
		return nil
	})
	if err != nil {
		return Entry{}, err
	}
	if created {
		s.c.Dispatch.wake(req.Conversation)
	}
	return entry, nil
}

// conversationForWrite reads the row of conv in tx, the caller's write
// transaction, or returns ErrConversationNotFound.
func conversationForWrite(tx *gorm.DB, conv ids.ConversationID) (conversationRow, error) {
	var row conversationRow
	switch err := tx.Where("id = ?", string(conv)).Take(&row).Error; {
	case errors.Is(err, gorm.ErrRecordNotFound):
		return conversationRow{}, ErrConversationNotFound
	case err != nil:
		return conversationRow{}, fmt.Errorf("intake: read conversation: %w", err)
	}
	return row, nil
}
