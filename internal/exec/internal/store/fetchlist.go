package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

// ErrNoFetch is returned when a fetch record does not exist.
var ErrNoFetch = errors.New("exec store: no such fetch record")

// FetchFilter selects fetch records. Zero fields do not filter. From is
// inclusive and To exclusive.
type FetchFilter struct {
	Command  ids.CommandID
	Project  ids.ProjectID
	Origin   exec.OriginID
	OK       *bool
	From, To time.Time
}

// FetchPosition is the last record of a page of ListFetches.
type FetchPosition struct {
	At      time.Time
	Command ids.CommandID
	Seq     int
}

// ListFetches returns at most limit records of the context's tenant that match
// f, newest first by (At, Command, Seq) descending, strictly after the
// position after when it is not nil. Times are compared as UTC.
func ListFetches(ctx context.Context, tx *gorm.DB, f FetchFilter, after *FetchPosition, limit int) ([]Fetch, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("%w: limit %d is not positive", exec.ErrInvalidRequest, limit)
	}
	query := filterFetches(tx.WithContext(ctx).Model(&fetchRow{}), f)
	if after != nil {
		at := after.At.UTC()
		query = query.Where("at < ? OR (at = ? AND (command_id < ? OR (command_id = ? AND seq < ?)))",
			at, at, after.Command, after.Command, after.Seq)
	}
	var rows []fetchRow
	if err := query.Order("at DESC, command_id DESC, seq DESC").Limit(limit).Find(&rows).Error; err != nil {
		return nil, fmt.Errorf("list fetches: %w", err)
	}
	out := make([]Fetch, len(rows))
	for i, r := range rows {
		out[i] = r.record()
	}
	return out, nil
}

// CountFetches returns the number of records of the context's tenant that
// match f.
func CountFetches(ctx context.Context, tx *gorm.DB, f FetchFilter) (int, error) {
	var n int64
	if err := filterFetches(tx.WithContext(ctx).Model(&fetchRow{}), f).Count(&n).Error; err != nil {
		return 0, fmt.Errorf("count fetches: %w", err)
	}
	return int(n), nil
}

// FetchByKey returns the record of the command with the sequence number seq,
// or ErrNoFetch.
func FetchByKey(ctx context.Context, tx *gorm.DB, command ids.CommandID, seq int) (Fetch, error) {
	var row fetchRow
	err := tx.WithContext(ctx).Take(&row, "command_id = ? AND seq = ?", command, seq).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return Fetch{}, ErrNoFetch
		}
		return Fetch{}, fmt.Errorf("read fetch: %w", err)
	}
	return row.record(), nil
}

func filterFetches(query *gorm.DB, f FetchFilter) *gorm.DB {
	if f.Command != "" {
		query = query.Where("command_id = ?", f.Command)
	}
	if f.Project != "" {
		query = query.Where("project_id = ?", f.Project)
	}
	if f.Origin != "" {
		query = query.Where("origin_id = ?", f.Origin)
	}
	if f.OK != nil {
		query = query.Where("ok = ?", *f.OK)
	}
	if !f.From.IsZero() {
		query = query.Where("at >= ?", f.From.UTC())
	}
	if !f.To.IsZero() {
		query = query.Where("at < ?", f.To.UTC())
	}
	return query
}
