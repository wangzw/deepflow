package store

import (
	"context"
	"fmt"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// PutSegment inserts the segment with its check runs, or replaces the stored
// segment of its Number and its check runs as a set, numbered in the order of
// Checks. Changing Entry, Target, Base, Tip, Branch, Urgent or BuildStartedAt
// of a stored segment is ErrConflict and changes nothing. A new segment whose
// boarding entry does not exist is ErrNotFound.
func (s *Store) PutSegment(ctx context.Context, tx *gorm.DB, seg SegmentRecord) error {
	return s.write(ctx, tx, fmt.Sprintf("put segment %d of project %s", seg.Number, seg.Project), func(tx *gorm.DB) error {
		if err := seg.check(); err != nil {
			return err
		}
		var stored []segmentRow
		if err := tx.Where("project_id = ? AND number = ?", seg.Project, seg.Number).Limit(1).Find(&stored).Error; err != nil {
			return err
		}
		if len(stored) == 1 {
			if err := seg.sameIdentity(stored[0].record()); err != nil {
				return err
			}
		} else if err := entryExists(tx, seg.Project, seg.Entry); err != nil {
			return err
		}
		row := newSegmentRow(seg)
		if err := replace(tx, &row); err != nil {
			return err
		}
		err := tx.Where("project_id = ? AND segment_number = ?", seg.Project, seg.Number).Delete(&checkRunRow{}).Error
		if checks := newCheckRunRows(seg); err == nil && len(checks) > 0 {
			err = tx.Create(&checks).Error
		}
		return err
	})
}

func (seg SegmentRecord) check() error {
	checks := []fieldCheck{
		{"SegmentRecord.Project", seg.Project != ""},
		{"SegmentRecord.Number", seg.Number > 0},
		{"SegmentRecord.Entry", seg.Entry > 0},
		{"SegmentRecord.Target", seg.Target != ""},
		{"SegmentRecord.Base", seg.Base != ""},
		{"SegmentRecord.Tip", seg.Tip != ""},
		{"SegmentRecord.Branch", seg.Branch != ""},
		{"SegmentRecord.State", seg.State != ""},
		{"SegmentRecord.BuildStartedAt", !seg.BuildStartedAt.IsZero()},
	}
	for i, c := range seg.Checks {
		checks = append(checks,
			fieldCheck{fmt.Sprintf("SegmentRecord.Checks[%d].Name", i), c.Name != ""},
			fieldCheck{fmt.Sprintf("SegmentRecord.Checks[%d].StartedAt", i), !c.StartedAt.IsZero()})
	}
	return checkFields(ErrInvalid, "is missing", checks)
}

// sameIdentity returns ErrConflict naming the first field that PutSegment
// never changes and that differs between seg and stored.
func (seg SegmentRecord) sameIdentity(stored SegmentRecord) error {
	return checkFields(ErrConflict, "differs from the stored segment's", []fieldCheck{
		{"SegmentRecord.Entry", seg.Entry == stored.Entry},
		{"SegmentRecord.Target", seg.Target == stored.Target},
		{"SegmentRecord.Base", seg.Base == stored.Base},
		{"SegmentRecord.Tip", seg.Tip == stored.Tip},
		{"SegmentRecord.Branch", seg.Branch == stored.Branch},
		{"SegmentRecord.Urgent", seg.Urgent == stored.Urgent},
		{"SegmentRecord.BuildStartedAt", seg.BuildStartedAt.Equal(stored.BuildStartedAt)},
	})
}

// entryExists returns ErrNotFound unless the project has the boarding entry
// numbered seq.
func entryExists(tx *gorm.DB, project ids.ProjectID, seq int64) error {
	var n int64
	if err := tx.Model(&entryRow{}).Where("project_id = ? AND seq = ?", project, seq).Count(&n).Error; err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("%w: entry %d of project %s", ErrNotFound, seq, project)
	}
	return nil
}
