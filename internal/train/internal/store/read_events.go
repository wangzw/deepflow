package store

import (
	"context"
	"fmt"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
)

// Events returns the project's events numbered after after, in number order,
// at most limit of them, each payload decoded by train.DecodePayload. An
// event whose payload does not decode fails the read with an error naming
// its number. A limit that is not positive is refused with ErrInvalid.
func (s *Store) Events(ctx context.Context, tx *gorm.DB, project ids.ProjectID, after int64, limit int) ([]train.Event, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("%w: event limit %d is not positive", ErrInvalid, limit)
	}
	var rows []eventRow
	if err := s.read(ctx, tx, "events", func(tx *gorm.DB) error {
		return tx.Where("project_id = ? AND seq > ?", project, after).Order("seq").Limit(limit).Find(&rows).Error
	}); err != nil {
		return nil, err
	}
	return eventsOf(rows)
}

// eventsOf returns the events of rows, in their order; the first payload
// that does not decode fails it.
func eventsOf(rows []eventRow) ([]train.Event, error) {
	events := make([]train.Event, len(rows))
	for i, r := range rows {
		var err error
		if events[i], err = r.event(); err != nil {
			return nil, err
		}
	}
	return events, nil
}
