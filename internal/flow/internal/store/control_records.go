package store

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// ControlRecord is one entry of the control-record log: the recorded result a
// control returned with, or a later change of it (design-flow "核心数据结构",
// row 控制的结果). Target is stored so that a record reads without its control
// result, which pruning may have deleted.
type ControlRecord struct {
	// Position is the tenant's commit-ordered position, from 1.
	Position     int64              `gorm:"primaryKey"`
	Control      ids.IdempotencyKey `gorm:"column:control_id"`
	Project      ids.ProjectID      `gorm:"column:project_id"`
	Conversation ids.ConversationID `gorm:"column:conversation_id"`
	ControlKind  string
	Kind         string `gorm:"column:record_kind"`
	Target       string
	Outcome      string
	Reason       string
	Result       json.RawMessage `gorm:"serializer:flowjson"`
	At           time.Time       `gorm:"column:recorded_at"`
}

// AddControlRecord adds r with the tenant's next control record position,
// from 1, and returns it as stored. It returns ErrInvalid when r has no
// Control, ControlKind, Kind, Target, Outcome or At, or a Result that is not
// JSON, and ErrNotFound when no control result has the ID r.Control.
func (s *Store) AddControlRecord(ctx context.Context, tx *gorm.DB, r ControlRecord) (ControlRecord, error) {
	row := controlRecordRow{ControlRecord: r}
	err := s.write(ctx, tx, "control record", func(tx *gorm.DB) error {
		if err := need(r, "Control", "ControlKind", "Kind", "Target", "Outcome", "At"); err != nil {
			return err
		}
		if err := needJSON(r, "Result"); err != nil {
			return err
		}
		var stored controlResultRow
		if err := load(tx, &stored, fmt.Sprintf("control result %q", r.Control), "id = ?", r.Control); err != nil {
			return err
		}
		var err error
		if row.Position, err = nextNumber(tx, &controlRecordRow{}, "position", ""); err != nil {
			return err
		}
		return tx.Create(&row).Error
	})
	return row.ControlRecord, err
}

// ControlRecordsAfter returns at most limit control records with a position
// after after, in position order, and the last position returned, or after
// when it returns none. It returns ErrInvalid when limit is not positive.
func (s *Store) ControlRecordsAfter(ctx context.Context, tx *gorm.DB, after int64, limit int) ([]ControlRecord, int64, error) {
	if limit <= 0 {
		return nil, 0, fmt.Errorf("%w: limit %d is not positive", ErrInvalid, limit)
	}
	out, err := list(ctx, s, tx, "control records", func(r controlRecordRow) ControlRecord { return r.ControlRecord },
		func(q *gorm.DB) *gorm.DB { return q.Where("position > ?", after).Order("position").Limit(limit) })
	if err != nil {
		return nil, 0, err
	}
	if n := len(out); n > 0 {
		after = out[n-1].Position
	}
	return out, after, nil
}

// ControlRecordTail returns the largest control record position, 0 when there
// is no control record.
func (s *Store) ControlRecordTail(ctx context.Context, tx *gorm.DB) (int64, error) {
	return s.largest(ctx, tx, &controlRecordRow{}, "position")
}

// LastControlRecord returns the control record of control with the largest
// position, and false when it has none.
func (s *Store) LastControlRecord(ctx context.Context, tx *gorm.DB, control ids.IdempotencyKey) (ControlRecord, bool, error) {
	return one(ctx, s, tx, "control record", func(r controlRecordRow) ControlRecord { return r.ControlRecord },
		func(q *gorm.DB) *gorm.DB { return q.Where("control_id = ?", control).Order("position DESC") })
}
