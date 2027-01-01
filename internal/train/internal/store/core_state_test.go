package store

import (
	"context"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
)

// TestCoreStateRoundTrip checks that a target branch's tip updates and
// rollback walk, the tip update at which an entry was recorded landed and a
// segment's unknown landing go through the store's writes and reads
// unchanged, and that a segment voided and later found landed keeps its void
// reason.
func TestCoreStateRoundTrip(t *testing.T) {
	s, tn := openSeqStore(t)
	putTarget := func(target TargetRecord) writeFn {
		return func(ctx context.Context, tx *gorm.DB) error { return s.PutTarget(ctx, tx, target) }
	}
	readTarget := func() TargetRecord {
		t.Helper()
		targets, err := s.Targets(tn.first, nil, TargetFilter{Projects: []ids.ProjectID{projA}})
		if err != nil || len(targets) != 1 {
			t.Fatalf("Targets = %+v, %v; want one target", targets, err)
		}
		return targets[0]
	}

	target := TargetRecord{
		Project: projA, Target: "main", Tip: "tip-3", TargetExists: true, TipUpdates: 3,
		RollbackWalk: &RollbackWalk{From: "tip-3", Tip: "tip-1", Start: 3, Below: 2, First: 2, Gone: []GoneUnit{
			{Entry: 2, Unit: "unit-b", Approval: "approval-b", LandedTip: "tip-2"},
			{Entry: 1, Unit: "unit-a", Approval: "approval-a", LandedTip: "base-1", AsLanded: true},
		}},
	}
	mustCommit(t, s, tn.first, putTarget(target))
	checkRecord(t, "target with a rollback walk", readTarget(), target)
	target.RollbackWalk, target.TipUpdates = nil, 4
	mustCommit(t, s, tn.first, putTarget(target))
	checkRecord(t, "target after the walk", readTarget(), target)

	entry := testEntry(projA, 1, "unit-a", "main", train.EntryLanded)
	entry.LandedTipUpdate, entry.EndedAt = 3, minutes(2)
	mustCommit(t, s, tn.first, putEntry(s, entry))
	checkRecord(t, "landed entry", readEntry(t, s, tn.first, projA, 1), entry)

	segment := testSegment(projA, 1, 1, "main", train.SegmentPassed)
	segment.LandingKey, segment.LandingUnknown = "land-1", true
	mustCommit(t, s, tn.first, putSegment(s, segment))
	checkRecord(t, "segment with an unknown landing", readSegment(t, s, tn.first, projA, 1), segment)
	segment.State, segment.VoidReason, segment.LandingKey, segment.LandingUnknown = train.SegmentVoided, train.VoidTargetChanged, "", false
	mustCommit(t, s, tn.first, putSegment(s, segment))
	segment.State = train.SegmentLanded
	mustCommit(t, s, tn.first, putSegment(s, segment))
	checkRecord(t, "voided segment found landed", readSegment(t, s, tn.first, projA, 1), segment)
}
