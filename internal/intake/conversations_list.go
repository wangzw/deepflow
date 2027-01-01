package intake

import (
	"context"
	"fmt"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// List implements Conversations.
func (s *conversationService) List(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]ConversationSummary, error) {
	var facts []*conversationFacts
	err := dbtx.ReadOnly(ctx, s.c.DB, tx, func(tx *gorm.DB) error {
		q := tx.Where("discarded_at IS NULL")
		if project != "" {
			q = q.Where("project_id = ? OR project_id = ''", string(project))
		}
		var rows []conversationRow
		if err := q.Order("active_at DESC, created_at DESC, id DESC").Find(&rows).Error; err != nil {
			return fmt.Errorf("intake: list conversations: %w", err)
		}
		var err error
		facts, err = loadConversationFacts(ctx, tx, rows)
		return err
	})
	if err != nil {
		return nil, err
	}
	return s.conversationSummaries(ctx, facts)
}
