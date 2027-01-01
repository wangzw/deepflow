package store

import (
	"context"
	"fmt"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// InsertFetch appends a record of a taking of named credentials to the
// command's records with the next Seq of the command and the command's
// project, whatever f.Seq and f.Project say, and returns it as stored. It
// returns exec.ErrNoSuchCommand when the command has no record.
func InsertFetch(ctx context.Context, tx *gorm.DB, f Fetch) (Fetch, error) {
	command, err := commandByID(ctx, tx, f.Command)
	if err != nil {
		return Fetch{}, err
	}
	f.Project = command.ProjectID
	h := tx.WithContext(ctx)
	var last int64
	err = h.Model(&fetchRow{}).Where("command_id = ?", f.Command).Select("COALESCE(MAX(seq), 0)").Scan(&last).Error
	if err != nil {
		return Fetch{}, fmt.Errorf("allocate fetch sequence: %w", err)
	}
	f.Seq = int(last) + 1
	row := newFetchRow(f)
	if err := h.Create(&row).Error; err != nil {
		return Fetch{}, fmt.Errorf("insert fetch: %w", err)
	}
	return row.record(), nil
}

// Fetches returns the records of each of the commands in Seq order, also for a
// command whose own record was deleted. A command without records is absent
// from the map.
func Fetches(ctx context.Context, tx *gorm.DB, commands []ids.CommandID) (map[ids.CommandID][]Fetch, error) {
	out := make(map[ids.CommandID][]Fetch)
	if len(commands) == 0 {
		return out, nil
	}
	var rows []fetchRow
	err := tx.WithContext(ctx).Where("command_id IN ?", commands).Order("command_id, seq").Find(&rows).Error
	if err != nil {
		return nil, fmt.Errorf("read fetches: %w", err)
	}
	for _, r := range rows {
		out[r.CommandID] = append(out[r.CommandID], r.record())
	}
	return out, nil
}
