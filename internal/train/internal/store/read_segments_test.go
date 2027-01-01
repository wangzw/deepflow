package store

import (
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
)

// TestSegmentReads checks each field of SegmentFilter, the order of Segments
// and that each segment comes with its own check runs in their order.
func TestSegmentReads(t *testing.T) {
	s, tn := openStore(t)
	h := tn.db.WithContext(tn.first)
	a3 := testSegment(projA, 3, 2, "main", train.SegmentChecking)
	a3.Position, a3.BranchLink, a3.Urgent, a3.Retries = 2, "https://git/train/main/3", true, 1
	a3.CheckRequestRef, a3.CheckRequestLink, a3.CheckKey = "request-3", "https://git/pull/3", "check-3"
	a3.StateTimes = StateTimes{train.SegmentAwaitingCheck: minutes(1), train.SegmentChecking: minutes(2)}
	a3.Checks = []train.CheckRun{
		{Name: "zeta", Link: "https://ci/zeta", StartedAt: minutes(2), EndedAt: minutes(3)},
		{Name: "alpha", StartedAt: minutes(4)},
	}
	a4 := testSegment(projA, 4, 3, "main", train.SegmentAwaitingCheck)
	for _, seg := range []SegmentRecord{
		a3, testSegment(projB, 1, 2, "main", train.SegmentPassed), testSegment(projA, 1, 1, "release", train.SegmentLanded),
		a4, testSegment(projA, 2, 2, "main", train.SegmentVoided),
	} {
		seedSegment(t, h, seg)
	}

	name := func(seg SegmentRecord) string { return short(seg.Project, seg.Number) }
	for _, c := range []struct {
		name   string
		filter SegmentFilter
		want   []string
	}{
		{"no filter", SegmentFilter{}, []string{"a1", "b1", "a2", "a3", "a4"}},
		{"projects", SegmentFilter{Projects: []ids.ProjectID{projA}}, []string{"a1", "a2", "a3", "a4"}},
		{"targets", SegmentFilter{Targets: []string{"release"}}, []string{"a1"}},
		{"entries", SegmentFilter{Entries: []int64{2}}, []string{"b1", "a2", "a3"}},
		{"numbers", SegmentFilter{Numbers: []int64{4, 2}}, []string{"a2", "a4"}},
		{"states", SegmentFilter{States: []train.SegmentState{train.SegmentChecking, train.SegmentPassed}}, []string{"b1", "a3"}},
		{"empty states", SegmentFilter{States: []train.SegmentState{}}, nil},
		{"on the train", SegmentFilter{OnTrain: true}, []string{"b1", "a3", "a4"}},
		{"combined", SegmentFilter{Projects: []ids.ProjectID{projA}, Entries: []int64{2}, OnTrain: true}, []string{"a3"}},
	} {
		got, err := s.Segments(tn.first, nil, c.filter)
		checkNames(t, c.name, got, err, name, c.want...)
	}

	got, err := s.Segments(tn.first, nil, SegmentFilter{Projects: []ids.ProjectID{projA}, Numbers: []int64{4, 3}})
	checkNames(t, "segments a3 and a4", got, err, name, "a3", "a4")
	if len(got) == 2 {
		checkRecord(t, "segment a3", got[0], a3)
		checkRecord(t, "segment a4", got[1], a4)
	}
}

// TestReportReads checks each field of ReportFilter and the order of Reports.
func TestReportReads(t *testing.T) {
	s, tn := openStore(t)
	h := tn.db.WithContext(tn.first)
	a1 := ReportRecord{
		Project: projA, Number: 1, Entry: 1, Segment: 3, Kind: train.ReportNeedsJudgement,
		Reason: train.ReasonCheckFailedUnrelated, CanRetry: true, CanWaive: true, IssuedAt: minutes(1), Stopped: 90 * time.Second,
		Evidence:   train.Evidence{Base: "base", FailedChecks: []train.FailedCheck{{Name: "race", Files: []string{"a.go"}}}},
		AnswerKind: train.AnswerWaive, Answer: ReportAnswer{Waiver: &train.Waiver{Reason: "known flake", By: "run-1", Report: 1}},
		AnsweredAt: minutes(2),
	}
	insertRow(t, h, sampleReport(projA, 3, 1))
	insertRow(t, h, sampleReport(projB, 1, 1))
	insertRow(t, h, newReportRow(a1))
	insertRow(t, h, sampleReport(projA, 2, 2))

	name := func(r ReportRecord) string { return short(r.Project, r.Number) }
	for _, c := range []struct {
		name   string
		filter ReportFilter
		want   []string
	}{
		{"no filter", ReportFilter{}, []string{"a1", "b1", "a2", "a3"}},
		{"projects", ReportFilter{Projects: []ids.ProjectID{projB}}, []string{"b1"}},
		{"entries", ReportFilter{Entries: []int64{1}}, []string{"a1", "b1", "a3"}},
		{"numbers", ReportFilter{Numbers: []train.ReportNumber{3, 2}}, []string{"a2", "a3"}},
		{"empty numbers", ReportFilter{Numbers: []train.ReportNumber{}}, nil},
		{"unanswered", ReportFilter{Unanswered: true}, []string{"b1", "a2", "a3"}},
		{"combined", ReportFilter{Projects: []ids.ProjectID{projA}, Entries: []int64{1}, Unanswered: true}, []string{"a3"}},
	} {
		got, err := s.Reports(tn.first, nil, c.filter)
		checkNames(t, c.name, got, err, name, c.want...)
	}
	got, err := s.Reports(tn.first, nil, ReportFilter{Projects: []ids.ProjectID{projA}, Numbers: []train.ReportNumber{1}})
	checkNames(t, "report a1", got, err, name, "a1")
	if len(got) == 1 {
		checkRecord(t, "report a1", got[0], a1)
	}
}
