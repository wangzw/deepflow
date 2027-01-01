package store

import (
	"context"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
)

// TestCoreStateRoundTrip checks that every field of the core's state that a
// target, entry, build, segment or report record holds goes through the
// store's writes and reads unchanged, set and then cleared where the core
// clears it, and that a voided segment found landed keeps its voided time
// without a void reason.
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
		CheckUsage: 4, TipFailedChecks: []string{"test", "lint"}, LandedSincePass: []ids.ItemID{"unit-b", "unit-a"},
		LandedWhileBroken: 1, FetchedTip: "tip-4", FetchedAgainst: "tip-3",
		YieldPreparation: &YieldPreparation{
			Entry: 2, Segment: 5, ResumeKey: "resume-2", Resumed: true, CredentialsKey: "credentials-2", CredentialsChecked: true,
		},
	}
	mustCommit(t, s, tn.first, putTarget(target))
	checkRecord(t, "target with a rollback walk and a yield preparation", readTarget(), target)
	target.RollbackWalk, target.TipUpdates, target.TipFailedChecks, target.LandedSincePass = nil, 4, nil, nil
	target.FetchedTip, target.FetchedAgainst, target.YieldPreparation = "", "", nil
	mustCommit(t, s, tn.first, putTarget(target))
	checkRecord(t, "target after the walk and the yield", readTarget(), target)

	entry := testEntry(projA, 1, "unit-a", "main", train.EntryLanded)
	entry.LandedTipUpdate, entry.EndedAt = 3, minutes(2)
	mustCommit(t, s, tn.first, putEntry(s, entry))
	checkRecord(t, "landed entry", readEntry(t, s, tn.first, projA, 1), entry)
	building := testEntry(projA, 2, "unit-b", "main", train.EntryBuilding)
	building.RestorePending = true
	building.Build = &Build{
		Segment: 2, Base: "tip-3", Step: train.ActionBasicCheck, StepKey: "check-2", Tip: "build-2", Branch: "train/main/2",
		CompareFetchedTip: true, Redo: true, ChangedFiles: []string{"b.go", "a.go"}, BasicCheckOutput: "FAIL ./...",
		ContainsKey: "contains-2", CredentialsKey: "credentials-2", Urgent: true, OnBase: true,
		BaseCheckDigest: DigestCommand("make check"),
	}
	mustCommit(t, s, tn.first, putEntry(s, building))
	checkRecord(t, "entry with a build on its base", readEntry(t, s, tn.first, projA, 2), building)

	segment := testSegment(projA, 1, 1, "main", train.SegmentPassed)
	segment.LandingKey, segment.LandingUnknown = "land-1", true
	mustCommit(t, s, tn.first, putSegment(s, segment))
	checkRecord(t, "segment with an unknown landing", readSegment(t, s, tn.first, projA, 1), segment)
	segment.State, segment.VoidReason, segment.LandingKey, segment.LandingUnknown = train.SegmentVoided, train.VoidTargetChanged, "", false
	segment.StateTimes = StateTimes{train.SegmentVoided: minutes(3)}
	mustCommit(t, s, tn.first, putSegment(s, segment))
	segment.State, segment.VoidReason, segment.StateTimes[train.SegmentLanded] = train.SegmentLanded, "", minutes(4)
	mustCommit(t, s, tn.first, putSegment(s, segment))
	checkRecord(t, "voided segment found landed", readSegment(t, s, tn.first, projA, 1), segment)
	failed := testSegment(projA, 2, 1, "main", train.SegmentFailed)
	failed.ChangedFiles, failed.PolledAt, failed.FailedChecks, failed.RetryDue = []string{"b.go", "a.go"}, minutes(5), []string{"lint", "test"}, true
	mustCommit(t, s, tn.first, putSegment(s, failed))
	checkRecord(t, "failed segment due a retry", readSegment(t, s, tn.first, projA, 2), failed)

	report := testReport(projA, 1, 2)
	report.Stopped, report.StoppedSince = time.Minute, minutes(6)
	mustCommit(t, s, tn.first, putReport(s, report))
	checkRecord(t, "report whose deadline stopped", readReport(t, s, tn.first, projA, 1), report)
	report.Stopped, report.StoppedSince = 2*time.Minute, time.Time{}
	mustCommit(t, s, tn.first, putReport(s, report))
	checkRecord(t, "report whose deadline counts again", readReport(t, s, tn.first, projA, 1), report)
}
