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

// Create implements Conversations.
func (s *conversationService) Create(ctx context.Context, req CreateRequest) (ids.ConversationID, error) {
	if err := req.Validate(); err != nil {
		return "", err
	}
	var conv ids.ConversationID
	err := db.Transact(ctx, s.c.DB, func(ctx context.Context, tx *gorm.DB) error {
		// Keep the key lookup in the write transaction: it begins IMMEDIATE,
		// so a concurrent Create with the same key waits and then finds the row.
		var existing conversationRow
		switch err := tx.Where("create_key = ?", string(req.Key)).Take(&existing).Error; {
		case err == nil:
			conv = ids.ConversationID(existing.ID)
			return nil
		case !errors.Is(err, gorm.ErrRecordNotFound):
			return fmt.Errorf("intake: look up create key: %w", err)
		}
		if req.Project != "" {
			ok, err := s.c.Projects.ProjectRegistered(ctx, tx, req.Project)
			if err != nil {
				return fmt.Errorf("intake: check project %s: %w", req.Project, err)
			}
			if !ok {
				return fmt.Errorf("%w: %s", ErrProjectNotRegistered, req.Project)
			}
		}
		pos, err := s.c.Digest.tail(ctx, tx)
		if err != nil {
			return fmt.Errorf("intake: digest tail: %w", err)
		}
		now := s.c.Clock.Now()
		row := conversationRow{
			ID:             string(ids.New[ids.ConversationID]()),
			CreateKey:      string(req.Key),
			ProjectID:      string(req.Project),
			DigestPosition: string(pos),
			CreatedAt:      now,
			ActiveAt:       now,
		}
		if err := tx.Create(&row).Error; err != nil {
			return fmt.Errorf("intake: insert conversation: %w", err)
		}
		if err := changeseq.BumpAfterCommit(ctx, s.c.Seq); err != nil {
			return fmt.Errorf("intake: bump after commit: %w", err)
		}
		conv = ids.ConversationID(row.ID)
		return nil
	})
	if err != nil {
		return "", err
	}
	return conv, nil
}
