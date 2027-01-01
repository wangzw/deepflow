package service

import (
	"context"
	"fmt"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
)

// maxEvents is the most events one ReadEvents returns.
const maxEvents = 1000

// ReadEvents returns the project's events after the given sequence number,
// at most limit, reading in tx or, when tx is nil, in a read-only
// transaction of its own.
func (s *Service) ReadEvents(ctx context.Context, tx *gorm.DB, project ids.ProjectID, after int64, limit int) ([]train.Event, error) {
	if after < 0 || limit < 1 || limit > maxEvents {
		return nil, fmt.Errorf("%w: ReadEvents: after %d and limit %d are not after >= 0 and 1 <= limit <= %d",
			train.ErrInvalidRequest, after, limit, maxEvents)
	}
	return s.store.Events(ctx, tx, project, after, limit)
}

// ChangeSeq returns train's change sequence.
func (s *Service) ChangeSeq() uint64 { return s.store.ChangeSeq() }

// WaitChange returns train's change sequence once it is greater than seen.
func (s *Service) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	return s.store.WaitChange(ctx, seen)
}
