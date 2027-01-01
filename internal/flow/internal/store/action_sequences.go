package store

import (
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// ActionSequence is the number of advancing actions ever recorded about one
// object of a project (design-flow "核心数据结构", row 动作记录). Pruning the
// actions leaves it.
type ActionSequence struct {
	Project ids.ProjectID
	Object  Object
	Count   int
}

// SequenceFilter selects action sequences; its lists work as UnitFilter's do.
type SequenceFilter struct {
	Projects []ids.ProjectID
	Objects  []Object
}

// BumpActionSequence adds one to the sequence of o in project and returns the
// new count. It returns ErrInvalid when o has no Kind.
func (s *Store) BumpActionSequence(ctx context.Context, tx *gorm.DB, project ids.ProjectID, o Object) (int, error) {
	row := actionSequenceRow{ProjectID: project, ObjectKind: o.Kind, ObjectID: o.ID}
	err := s.write(ctx, tx, "action sequence", func(tx *gorm.DB) error {
		if err := needKind(o, "ActionSequence.Object"); err != nil {
			return err
		}
		if _, err := first(tx, &row, "project_id = ? AND object_kind = ? AND object_id = ?", project, o.Kind, o.ID); err != nil {
			return err
		}
		row.Count++
		return put(tx, &row)
	})
	if err != nil {
		return 0, err
	}
	return row.Count, nil
}

// ActionSequences returns the sequences f selects by project and then object;
// an object never bumped has none.
func (s *Store) ActionSequences(ctx context.Context, tx *gorm.DB, f SequenceFilter) ([]ActionSequence, error) {
	return list(ctx, s, tx, "action sequences", actionSequenceRow.record, func(q *gorm.DB) *gorm.DB {
		return inObjects(in(q, "project_id", f.Projects), "object", f.Objects).Order("project_id, object_kind, object_id")
	})
}
