package intake

import (
	"context"
	"fmt"
	"slices"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// conversationExists reports whether the tenant of ctx has conv, discarded or
// not, reading in tx.
func conversationExists(ctx context.Context, tx *gorm.DB, conv ids.ConversationID) (bool, error) {
	var n int64
	if err := tx.WithContext(ctx).Model(&conversationRow{}).Where("id = ?", string(conv)).Count(&n).Error; err != nil {
		return false, fmt.Errorf("intake: look up conversation: %w", err)
	}
	return n > 0, nil
}

// ReadEntries implements Conversations.
func (s *conversationService) ReadEntries(ctx context.Context, tx *gorm.DB, conv ids.ConversationID, r EntryRange) (EntryPage, error) {
	if err := r.Validate(); err != nil {
		return EntryPage{}, err
	}
	var page EntryPage
	err := dbtx.ReadOnly(ctx, s.c.DB, tx, func(tx *gorm.DB) error {
		ok, err := conversationExists(ctx, tx, conv)
		if err != nil {
			return err
		}
		if !ok {
			return ErrConversationNotFound
		}
		page, err = readEntryPage(tx, conv, r)
		return err
	})
	if err != nil {
		return EntryPage{}, err
	}
	return page, nil
}

// readEntryPage reads the range part and the rereads of r for conv.
func readEntryPage(tx *gorm.DB, conv ids.ConversationID, r EntryRange) (EntryPage, error) {
	q := tx.Where("conversation_id = ?", string(conv))
	var rangeRows []entryRow
	switch {
	case r.Tail:
		q = q.Order("no DESC")
	case r.Before > 0:
		q = q.Where("no < ?", int64(r.Before)).Order("no DESC")
	default:
		q = q.Where("no > ?", int64(r.After)).Order("no ASC")
	}
	if err := q.Limit(r.Limit).Find(&rangeRows).Error; err != nil {
		return EntryPage{}, fmt.Errorf("intake: read entries: %w", err)
	}
	slices.SortFunc(rangeRows, func(a, b entryRow) int { return int(a.No - b.No) })

	var earlierBelow int64
	switch {
	case len(rangeRows) > 0:
		earlierBelow = rangeRows[0].No
	case r.Before > 0:
		earlierBelow = int64(r.Before)
	case !r.Tail:
		earlierBelow = int64(r.After) + 1
	}
	page := EntryPage{}
	if earlierBelow > 0 {
		var n int64
		if err := tx.Model(&entryRow{}).Where("conversation_id = ? AND no < ?", string(conv), earlierBelow).
			Limit(1).Count(&n).Error; err != nil {
			return EntryPage{}, fmt.Errorf("intake: look for earlier entries: %w", err)
		}
		page.Earlier = n > 0
	}

	have := make(map[int64]bool, len(rangeRows))
	for _, row := range rangeRows {
		have[row.No] = true
	}
	var extra []int64
	for _, no := range r.Reread {
		if !have[int64(no)] && !slices.Contains(extra, int64(no)) {
			extra = append(extra, int64(no))
		}
	}
	rows := rangeRows
	if len(extra) > 0 {
		var reread []entryRow
		if err := tx.Where("conversation_id = ? AND no IN ?", string(conv), extra).Find(&reread).Error; err != nil {
			return EntryPage{}, fmt.Errorf("intake: reread entries: %w", err)
		}
		rows = append(rows, reread...)
		slices.SortFunc(rows, func(a, b entryRow) int { return int(a.No - b.No) })
	}
	page.Entries = make([]Entry, len(rows))
	for i, row := range rows {
		page.Entries[i] = entryFromRow(row)
	}
	return page, nil
}

// ReadLive implements Conversations.
func (s *conversationService) ReadLive(ctx context.Context, conv ids.ConversationID, from LivePosition) (LiveReply, error) {
	err := dbtx.ReadOnly(ctx, s.c.DB, nil, func(tx *gorm.DB) error {
		ok, err := conversationExists(ctx, tx, conv)
		if err != nil {
			return err
		}
		if !ok {
			return ErrConversationNotFound
		}
		return nil
	})
	if err != nil {
		return LiveReply{}, err
	}
	return s.c.Live.read(ctx, conv, from)
}
