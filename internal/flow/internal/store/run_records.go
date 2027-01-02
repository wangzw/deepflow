package store

import (
	"context"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// RunRecord is the record of the runs of one role's sessions on one object of
// a project (design-flow "核心数据结构", row 条目上的运行): Run, whose start's
// result the engine has processed and whose outcome it has not, and
// Processed, the last run whose outcome it has processed.
type RunRecord struct {
	Project    ids.ProjectID
	Object     Object
	Role       string
	Run        ids.RunID
	Processed  ids.RunID
	RecordedAt time.Time
}

// RunRecordFilter selects run records; its lists work as UnitFilter's do.
// Current keeps only the records that have a current run.
type RunRecordFilter struct {
	Projects []ids.ProjectID
	Objects  []Object
	Roles    []string
	Current  bool
}

// PutRunRecord inserts r or replaces the record of r's project, object and
// role. It returns ErrInvalid when r has no Object.Kind or no Role.
func (s *Store) PutRunRecord(ctx context.Context, tx *gorm.DB, r RunRecord) error {
	row := &runRecordRow{
		ProjectID: r.Project, ObjectKind: r.Object.Kind, ObjectID: r.Object.ID, SessionKind: r.Role,
		RunID: r.Run, ProcessedRunID: r.Processed, RecordedAt: r.RecordedAt,
	}
	return s.putValid(ctx, tx, "run record", firstErr(needKind(r.Object, "RunRecord.Object"), need(r, "Role")), row)
}

// RunRecords returns the records f selects by project, object and then role.
func (s *Store) RunRecords(ctx context.Context, tx *gorm.DB, f RunRecordFilter) ([]RunRecord, error) {
	return list(ctx, s, tx, "run records", runRecordRow.record, func(q *gorm.DB) *gorm.DB {
		q = inObjects(in(in(q, "project_id", f.Projects), "session_kind", f.Roles), "object", f.Objects)
		if f.Current {
			q = q.Where("run_id <> ''")
		}
		return q.Order("project_id, object_kind, object_id, session_kind")
	})
}
