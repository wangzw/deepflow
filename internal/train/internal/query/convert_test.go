package query

import (
	"context"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// TestRecordConversions checks every field the entry, segment, report,
// period and sandbox views take from stored records: the waiver's evidence
// from the answered report, the open report, the segment on the train, the
// land-as-landed base while unfinished, and a voided segment's reason,
// position and state times.
func TestRecordConversions(t *testing.T) {
	f := newFixture(t)
	by := ids.RunID("00000000-0000-4000-a000-000000000001")
	failed := train.Evidence{
		Base:         commit('c'),
		FailedChecks: []train.FailedCheck{{Name: "unit", Link: "https://ci/1", Class: train.FailureTestOrCode, Retryable: true}},
		ChangedFiles: []string{"a.go"},
	}

	e1 := entry(projA, 1)
	e1.State, e1.StateSince, e1.Urgent, e1.Priority = train.EntryOnTrain, minutes(8), true, train.PriorityHigh
	e1.Held, e1.HeldAt, e1.BlockingSince, e1.Report = true, minutes(9), minutes(10), 1
	r1 := store.ReportRecord{
		Project: projA, Number: 1, Entry: 1, Segment: 1, Kind: train.ReportNeedsJudgement,
		Reason: train.ReasonCheckFailedUnrelated, Evidence: failed, CanRetry: true, CanWaive: true,
		IssuedAt: minutes(7), AnswerKind: train.AnswerWaive, AnsweredAt: minutes(8),
		Answer: store.ReportAnswer{Waiver: &train.Waiver{Reason: "flaky", By: by, Report: 1}},
	}
	s1 := segment(projA, 1, 1)
	s1.Position, s1.BranchLink, s1.State, s1.Urgent = 1, "https://git/train/1", train.SegmentPassed, true
	s1.CheckRequestRef, s1.CheckRequestLink, s1.Retries = "cr-1", "https://git/cr/1", 1
	s1.WaiverReason, s1.WaiverBy, s1.WaiverReport, s1.LandingKey = "flaky", by, 1, "land/1"
	s1.Checks = []train.CheckRun{
		{Name: "unit", Link: "https://ci/1", StartedAt: minutes(2), EndedAt: minutes(5)},
		{Name: "unit", Link: "https://ci/2", StartedAt: minutes(6), EndedAt: minutes(7)},
	}
	s1.StateTimes = store.StateTimes{
		train.SegmentPassed: minutes(8), train.SegmentAwaitingCheck: minutes(1),
		train.SegmentChecking: minutes(6), train.SegmentFailed: minutes(7),
	}

	e2 := entry(projA, 2)
	e2.State, e2.Report = train.EntryAwaitingAnswer, 2
	r2 := store.ReportRecord{
		Project: projA, Number: 2, Entry: 2, Segment: 2, Kind: train.ReportNeedsAuthor,
		Reason: train.ReasonCheckFailedRelated, Evidence: failed, CanRetry: true, IssuedAt: minutes(11),
	}
	s2 := segment(projA, 2, 2)
	s2.Position, s2.State, s2.WaitingForAhead = 2, train.SegmentFailed, true

	e3 := entry(projA, 3)
	e3.LandAsLandedBase, e3.Report = commit('e'), 3
	r3 := store.ReportRecord{
		Project: projA, Number: 3, Entry: 3, Segment: 3, Kind: train.ReportNeedsJudgement,
		Reason: train.ReasonContentOnBase, IssuedAt: minutes(3), AnswerKind: train.AnswerLandAsLanded, AnsweredAt: minutes(4),
	}
	s3 := segment(projA, 3, 3)
	s3.Position, s3.State, s3.VoidReason = 3, train.SegmentVoided, train.VoidAnswered
	s3.StateTimes = store.StateTimes{train.SegmentAwaitingCheck: minutes(1), train.SegmentVoided: minutes(1)}

	e4 := entry(projA, 4)
	e4.State, e4.LandAsLandedBase, e4.EndedAt = train.EntryLanded, commit('f'), minutes(20)

	f.put(f.first, e1, e2, e3, e4, s1, s2, s3, r1, r2, r3)
	f.put(f.first, store.PeriodRecord{Project: projA, Target: "main", Reason: train.UnavailableFull, StartedAt: minutes(1), EndedAt: minutes(2)})
	err := f.store.Transact(f.first, func(ctx context.Context, tx *gorm.DB) error {
		return f.store.SetSandbox(ctx, tx, projA, &store.SandboxRecord{Cause: train.SandboxCredentialsMissing, Credentials: []string{"NPM_TOKEN"}})
	})
	if err != nil {
		t.Fatalf("SetSandbox: %v", err)
	}

	entries, err := f.store.Entries(f.first, nil, store.EntryFilter{})
	if err != nil {
		t.Fatalf("Entries: %v", err)
	}
	segments, err := f.store.Segments(f.first, nil, store.SegmentFilter{})
	if err != nil {
		t.Fatalf("Segments: %v", err)
	}
	reports, err := f.store.Reports(f.first, nil, store.ReportFilter{})
	if err != nil {
		t.Fatalf("Reports: %v", err)
	}
	rs := newRecords(entries, segments, reports)

	base := func(seq int64) train.EntryView {
		e := entry(projA, seq)
		return train.EntryView{
			ID: store.EntryIDOf(seq), Unit: e.Unit, Approval: e.Approval, Target: "main", State: train.EntryQueued,
			StateSince: minutes(0), Priority: train.PriorityNormal, Seq: seq, Range: e.Range,
			BuildLocation: e.Location, SubmittedAt: minutes(0),
		}
	}
	v1 := base(1)
	v1.State, v1.StateSince, v1.Urgent, v1.Priority = train.EntryOnTrain, minutes(8), true, train.PriorityHigh
	v1.Held, v1.HeldSince, v1.BlockingSince, v1.Segment = true, minutes(9), minutes(10), "1"
	v2 := base(2)
	v2.State, v2.Segment = train.EntryAwaitingAnswer, "2"
	v2.OpenReport = &train.ReportView{
		Number: 2, Kind: train.ReportNeedsAuthor, Reason: train.ReasonCheckFailedRelated,
		IssuedAt: minutes(11), Evidence: failed, CanRetry: true,
	}
	v3 := base(3)
	v3.BaseWait = &train.BaseWait{Base: commit('e')}
	v4 := base(4)
	v4.State, v4.EndedAt = train.EntryLanded, minutes(20)
	for i, want := range []train.EntryView{v1, v2, v3, v4} {
		checkEqual(t, "entry "+string(want.ID), rs.entry(entries[i]), want)
	}

	segView := func(number int64) train.SegmentView {
		s := segment(projA, number, number)
		return train.SegmentView{
			ID: store.SegmentIDOf(number), Entry: store.EntryIDOf(number), Unit: unitOf(number), Approval: approvalOf(number),
			Target: "main", Base: s.Base, Tip: s.Tip, Branch: s.Branch, State: train.SegmentAwaitingCheck,
			BuildStartedAt: minutes(0),
		}
	}
	w1 := segView(1)
	w1.Position, w1.BranchLink, w1.State, w1.Urgent, w1.Retries = 1, s1.BranchLink, train.SegmentPassed, true, 1
	w1.CheckRequest = &train.CheckRequestRef{Ref: "cr-1", Link: "https://git/cr/1"}
	w1.Checks = s1.Checks
	w1.Waiver = &train.Waiver{Reason: "flaky", By: by, Report: 1, Evidence: failed}
	w1.LandingIntent = true
	w1.States = []train.StateTime{
		{State: train.SegmentAwaitingCheck, At: minutes(1)},
		{State: train.SegmentChecking, At: minutes(6)},
		{State: train.SegmentFailed, At: minutes(7)},
		{State: train.SegmentPassed, At: minutes(8)},
	}
	w2 := segView(2)
	w2.Position, w2.State, w2.WaitingForAhead = 2, train.SegmentFailed, true
	w3 := segView(3)
	w3.State, w3.VoidReason = train.SegmentVoided, train.VoidAnswered
	w3.States = []train.StateTime{{State: train.SegmentAwaitingCheck, At: minutes(1)}, {State: train.SegmentVoided, At: minutes(1)}}
	for i, want := range []train.SegmentView{w1, w2, w3} {
		checkEqual(t, "segment "+string(want.ID), rs.segment(segments[i]), want)
	}

	checkEqual(t, "answered report", reportView(reports[0]), train.ReportView{
		Number: 1, Kind: train.ReportNeedsJudgement, Reason: train.ReasonCheckFailedUnrelated, IssuedAt: minutes(7),
		Evidence: failed, CanRetry: true, CanWaive: true, Answer: train.AnswerWaive, AnsweredAt: minutes(8),
	})

	periods, err := f.store.Periods(f.first, nil, store.PeriodFilter{})
	if err != nil || len(periods) != 1 {
		t.Fatalf("Periods = %v, %v; want one period", periods, err)
	}
	checkEqual(t, "period", periodView(periods[0]), train.UnavailablePeriod{
		Project: projA, Target: "main", Reason: train.UnavailableFull, Start: minutes(1), End: minutes(2),
	})

	project, err := f.store.Project(f.first, nil, projA)
	if err != nil {
		t.Fatalf("Project: %v", err)
	}
	checkEqual(t, "sandbox condition", sandboxCondition(project.Sandbox),
		&train.SandboxCondition{Cause: train.SandboxCredentialsMissing, Credentials: []string{"NPM_TOKEN"}})
	if c := sandboxCondition(nil); c != nil {
		t.Errorf("sandboxCondition(nil) = %+v, want nil", c)
	}
}
