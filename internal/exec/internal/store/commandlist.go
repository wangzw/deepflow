package store

import (
	"context"
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

// CommandFilter selects command records. Zero fields do not filter.
type CommandFilter struct {
	Sandbox   ids.SandboxID
	Project   ids.ProjectID
	State     exec.CommandState
	Origin    exec.OriginID
	MainClone string
	From, To  time.Time
}

// CommandPosition is the last record of a page of ListCommandsBy.
type CommandPosition struct {
	At time.Time
	ID ids.CommandID
}

// ListCommandsBy returns at most limit command records of the context's tenant
// that match f, newest first by (CreatedAt, ID) descending, strictly after the
// position after when it is not nil. From is inclusive and To exclusive; times
// are compared as UTC. The creation sequence number is not part of the order.
func ListCommandsBy(ctx context.Context, tx *gorm.DB, f CommandFilter, after *CommandPosition, limit int) ([]Command, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("%w: limit %d is not positive", exec.ErrInvalidRequest, limit)
	}
	query := filterCommands(tx.WithContext(ctx), f)
	if after != nil {
		at := after.At.UTC()
		query = query.Where("created_at < ? OR (created_at = ? AND id < ?)", at, at, after.ID)
	}
	return findCommands(query.Order("created_at DESC, id DESC").Limit(limit))
}

// CountCommands returns the number of command records of the context's tenant
// that match f.
func CountCommands(ctx context.Context, tx *gorm.DB, f CommandFilter) (int, error) {
	var n int64
	if err := filterCommands(tx.WithContext(ctx), f).Count(&n).Error; err != nil {
		return 0, fmt.Errorf("count commands: %w", err)
	}
	return int(n), nil
}

func filterCommands(tx *gorm.DB, f CommandFilter) *gorm.DB {
	query := tx.Model(&commandRow{})
	if f.Sandbox != "" {
		query = query.Where("sandbox_id = ?", f.Sandbox)
	}
	if f.Project != "" {
		query = query.Where("project_id = ?", f.Project)
	}
	if f.State != "" {
		query = query.Where("state = ?", f.State)
	}
	if f.Origin != "" {
		query = query.Where("origin_id = ?", f.Origin)
	}
	if f.MainClone != "" {
		query = query.Where("main_clone = ?", f.MainClone)
	}
	if !f.From.IsZero() {
		query = query.Where("created_at >= ?", f.From.UTC())
	}
	if !f.To.IsZero() {
		query = query.Where("created_at < ?", f.To.UTC())
	}
	return query
}
