package store

import (
	"context"
	"fmt"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// PutEntry inserts the boarding entry with its dependencies, or replaces the
// stored entry of its Seq and its dependencies as a set. Changing Unit,
// Approval, Target, Range, Location or SubmittedAt of a stored entry is
// ErrConflict, and so is a second unfinished entry of one unit (design-train
// "错误与失败语义"); neither changes anything. PutEntry creates the
// project's row as PutParams does.
func (s *Store) PutEntry(ctx context.Context, tx *gorm.DB, e EntryRecord) error {
	return s.write(ctx, tx, fmt.Sprintf("put entry %d of project %s", e.Seq, e.Project), func(tx *gorm.DB) error {
		if err := e.check(); err != nil {
			return err
		}
		var stored []entryRow
		if err := tx.Where("project_id = ? AND seq = ?", e.Project, e.Seq).Limit(1).Find(&stored).Error; err != nil {
			return err
		}
		if len(stored) == 1 {
			if err := e.sameIdentity(stored[0].record()); err != nil {
				return err
			}
		}
		if err := ensureProject(tx, e.Project); err != nil {
			return err
		}
		row := newEntryRow(e)
		if err := replace(tx, &row); err != nil {
			return asConflict(err, fmt.Sprintf("unit %s has another unfinished entry", e.Unit))
		}
		err := tx.Where("project_id = ? AND entry_seq = ?", e.Project, e.Seq).Delete(&dependencyRow{}).Error
		if deps := newDependencyRows(e); err == nil && len(deps) > 0 {
			err = tx.Create(&deps).Error
		}
		return err
	})
}

func (e EntryRecord) check() error {
	checks := []fieldCheck{
		{"EntryRecord.Project", e.Project != ""},
		{"EntryRecord.Seq", e.Seq > 0},
		{"EntryRecord.Unit", e.Unit != ""},
		{"EntryRecord.Approval", e.Approval != ""},
		{"EntryRecord.Target", e.Target != ""},
		{"EntryRecord.Priority", e.Priority != ""},
		{"EntryRecord.Range.From", e.Range.From != ""},
		{"EntryRecord.Range.To", e.Range.To != ""},
		{"EntryRecord.State", e.State != ""},
		{"EntryRecord.StateSince", !e.StateSince.IsZero()},
		{"EntryRecord.SubmittedAt", !e.SubmittedAt.IsZero()},
	}
	for i, d := range e.Dependencies {
		checks = append(checks,
			fieldCheck{fmt.Sprintf("EntryRecord.Dependencies[%d].Unit", i), d.Unit != ""},
			fieldCheck{fmt.Sprintf("EntryRecord.Dependencies[%d].Until", i), d.Until != ""})
	}
	if err := checkFields(ErrInvalid, "is missing", checks); err != nil {
		return err
	}
	seen := make(map[ids.ItemID]bool, len(e.Dependencies))
	for i, d := range e.Dependencies {
		if seen[d.Unit] {
			return fmt.Errorf("%w: EntryRecord.Dependencies[%d] repeats unit %s", ErrInvalid, i, d.Unit)
		}
		seen[d.Unit] = true
	}
	return nil
}

// sameIdentity returns ErrConflict naming the first field that PutEntry never
// changes and that differs between e and stored.
func (e EntryRecord) sameIdentity(stored EntryRecord) error {
	return checkFields(ErrConflict, "differs from the stored entry's", []fieldCheck{
		{"EntryRecord.Unit", e.Unit == stored.Unit},
		{"EntryRecord.Approval", e.Approval == stored.Approval},
		{"EntryRecord.Target", e.Target == stored.Target},
		{"EntryRecord.Range", e.Range == stored.Range},
		{"EntryRecord.Location", e.Location == stored.Location},
		{"EntryRecord.SubmittedAt", e.SubmittedAt.Equal(stored.SubmittedAt)},
	})
}
