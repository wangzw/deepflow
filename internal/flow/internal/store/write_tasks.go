package store

import (
	"context"
	"fmt"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// PutTaskRecord inserts r or replaces the engine record of r's task with r. It
// returns ErrInvalid when r has no Project or Task.
func (s *Store) PutTaskRecord(ctx context.Context, tx *gorm.DB, r TaskRecord) error {
	return s.putValid(ctx, tx, "task record", need(r, "Project", "Task"), &taskRecordRow{TaskRecord: r})
}

// DeleteTaskRecord deletes the engine record of task in project; deleting none
// registers no increment of the change sequence. It returns ErrInvalid when
// project or task is empty.
func (s *Store) DeleteTaskRecord(ctx context.Context, tx *gorm.DB, project ids.ProjectID, task ids.ItemID) error {
	return s.change(ctx, tx, "task record", func(tx *gorm.DB) (bool, error) {
		switch {
		case project == "":
			return false, fmt.Errorf("%w: project is empty", ErrInvalid)
		case task == "":
			return false, fmt.Errorf("%w: task is empty", ErrInvalid)
		}
		res := tx.Where("project_id = ? AND task_id = ?", project, task).Delete(&taskRecordRow{})
		return res.RowsAffected > 0, res.Error
	})
}
