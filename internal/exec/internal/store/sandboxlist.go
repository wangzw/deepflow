package store

import (
	"context"
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

// SandboxFilter selects sandbox records. Zero fields do not filter.
type SandboxFilter struct {
	Project ids.ProjectID
	Kind    exec.SandboxKind
	State   SandboxState
}

// SandboxPosition is the last record of a page of ListSandboxes.
type SandboxPosition struct {
	At time.Time
	ID ids.SandboxID
}

// ListSandboxes returns at most limit sandbox records of the context's tenant
// that match f, newest first by (CreatedAt, ID) descending, strictly after the
// position after when it is not nil. Times are compared as UTC.
func ListSandboxes(ctx context.Context, tx *gorm.DB, f SandboxFilter, after *SandboxPosition, limit int) ([]Sandbox, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("%w: limit %d is not positive", exec.ErrInvalidRequest, limit)
	}
	query := filterSandboxes(tx.WithContext(ctx).Model(&sandboxRow{}), f)
	if after != nil {
		at := after.At.UTC()
		query = query.Where("created_at < ? OR (created_at = ? AND id < ?)", at, at, after.ID)
	}
	var rows []sandboxRow
	if err := query.Order("created_at DESC, id DESC").Limit(limit).Find(&rows).Error; err != nil {
		return nil, fmt.Errorf("list sandboxes: %w", err)
	}
	out := make([]Sandbox, len(rows))
	for i, r := range rows {
		out[i] = r.record()
	}
	return out, nil
}

// CountSandboxes returns the number of sandbox records of the context's tenant
// that match f.
func CountSandboxes(ctx context.Context, tx *gorm.DB, f SandboxFilter) (int, error) {
	var n int64
	if err := filterSandboxes(tx.WithContext(ctx).Model(&sandboxRow{}), f).Count(&n).Error; err != nil {
		return 0, fmt.Errorf("count sandboxes: %w", err)
	}
	return int(n), nil
}

func filterSandboxes(query *gorm.DB, f SandboxFilter) *gorm.DB {
	if f.Project != "" {
		query = query.Where("project_id = ?", f.Project)
	}
	if f.Kind != "" {
		query = query.Where("kind = ?", f.Kind)
	}
	if f.State != "" {
		query = query.Where("state = ?", f.State)
	}
	return query
}
