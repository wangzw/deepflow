package store

import (
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
)

// SegmentFilter selects segments for Segments. Its conditions are ANDed; a
// nil list does not filter and an empty one matches nothing.
type SegmentFilter struct {
	Projects []ids.ProjectID
	Targets  []string
	// Entries holds the sequence numbers of the segments' boarding entries.
	Entries []int64
	Numbers []int64
	States  []train.SegmentState
	// OnTrain keeps the segments on the train, which are those neither landed
	// nor voided (design-train "UML 图").
	OnTrain bool
}

// ReportFilter selects reports for Reports. Its conditions are ANDed; a nil
// list does not filter and an empty one matches nothing.
type ReportFilter struct {
	Projects []ids.ProjectID
	// Entries holds the sequence numbers of the reported boarding entries.
	Entries []int64
	Numbers []train.ReportNumber
	// Unanswered keeps the reports that have no answer.
	Unanswered bool
}

var endedSegmentStates = []train.SegmentState{train.SegmentLanded, train.SegmentVoided}

// Segments returns the segments f selects, each with its check runs in their
// order, in number order, then project id: one statement for the segments and
// one for all their check runs, whatever their number.
func (s *Store) Segments(ctx context.Context, tx *gorm.DB, f SegmentFilter) ([]SegmentRecord, error) {
	var rows []segmentRow
	var checks []checkRunRow
	err := s.read(ctx, tx, "segments", func(tx *gorm.DB) error {
		if err := f.query(tx).Find(&rows).Error; err != nil || len(rows) == 0 {
			return err
		}
		keys := f.query(tx.Model(&segmentRow{})).Select("tenant_id, project_id, number")
		return tx.Where("(tenant_id, project_id, segment_number) IN (?)", keys).Order("ordinal").Find(&checks).Error
	})
	if err != nil {
		return nil, err
	}
	bySegment := make(map[recordKey][]train.CheckRun)
	for _, c := range checks {
		k := recordKey{c.ProjectID, c.SegmentNumber}
		bySegment[k] = append(bySegment[k], c.check())
	}
	return convertSlice(rows, func(r segmentRow) SegmentRecord {
		segment := r.record()
		segment.Checks = bySegment[recordKey{r.ProjectID, r.Number}]
		return segment
	}), nil
}

func (f SegmentFilter) query(q *gorm.DB) *gorm.DB {
	q = whereIn(whereIn(whereIn(q, "project_id", f.Projects), "target", f.Targets), "entry_seq", f.Entries)
	q = whereIn(whereIn(q, "number", f.Numbers), "state", f.States)
	if f.OnTrain {
		q = q.Where("state NOT IN ?", endedSegmentStates)
	}
	return q.Order("number, project_id")
}

// Reports returns the reports f selects, in number order, then project id.
func (s *Store) Reports(ctx context.Context, tx *gorm.DB, f ReportFilter) ([]ReportRecord, error) {
	return readRecords(ctx, s, tx, "reports", func(q *gorm.DB) *gorm.DB {
		q = whereIn(whereIn(whereIn(q, "project_id", f.Projects), "entry_seq", f.Entries), "number", f.Numbers)
		if f.Unanswered {
			q = q.Where("answered_at IS NULL")
		}
		return q.Order("number, project_id")
	}, reportRow.record)
}
