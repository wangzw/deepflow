package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// write runs fn in a transaction of its own opened with db.Transact on the
// store's handle, passing fn the ctx db.Transact hands it, and raises the
// change sequence once after the commit. A unique-constraint refusal comes back
// wrapping agent.ErrKeyConflict; other errors come back as they are.
func (s *Store) write(ctx context.Context, fn func(ctx context.Context, tx *gorm.DB) error) error {
	err := db.Transact(ctx, s.handle, func(ctx context.Context, tx *gorm.DB) error {
		if err := changeseq.BumpAfterCommit(ctx, s.seq); err != nil {
			return err
		}
		return fn(ctx, tx)
	})
	if errors.Is(err, gorm.ErrDuplicatedKey) && !errors.Is(err, agent.ErrKeyConflict) {
		return fmt.Errorf("%w: %w", agent.ErrKeyConflict, err)
	}
	return err
}

// now is the clock's reading in UTC, for the times the store registers.
func (s *Store) now() time.Time { return clock.NowUTC(s.clock) }

// runByID reads one run. Error: agent.ErrUnknownRun.
func runByID(tx *gorm.DB, id ids.RunID) (RunRow, error) {
	var rows []RunRow
	if err := tx.Where("id = ?", string(id)).Limit(1).Find(&rows).Error; err != nil {
		return RunRow{}, err
	}
	if len(rows) == 0 {
		return RunRow{}, unknown(agent.ErrUnknownRun, string(id))
	}
	return rows[0], nil
}

// sessionByID reads one session. Error: agent.ErrUnknownSession.
func sessionByID(tx *gorm.DB, id ids.SessionID) (SessionRow, error) {
	var rows []SessionRow
	if err := tx.Where("id = ?", string(id)).Limit(1).Find(&rows).Error; err != nil {
		return SessionRow{}, err
	}
	if len(rows) == 0 {
		return SessionRow{}, unknown(agent.ErrUnknownSession, string(id))
	}
	return rows[0], nil
}

// updateRun sets the named columns of one run to their values in set.
func updateRun(tx *gorm.DB, id ids.RunID, set RunRow, columns ...string) error {
	return tx.Model(&RunRow{}).Where("id = ?", string(id)).Select(columns).Updates(&set).Error
}

// updateSession sets the named columns of one session to their values in set.
func updateSession(tx *gorm.DB, id ids.SessionID, set SessionRow, columns ...string) error {
	return tx.Model(&SessionRow{}).Where("id = ?", string(id)).Select(columns).Updates(&set).Error
}
