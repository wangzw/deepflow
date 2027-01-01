package store

import (
	"context"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
)

func testReport(project ids.ProjectID, number train.ReportNumber, entry int64) ReportRecord {
	return ReportRecord{
		Project: project, Number: number, Entry: entry, Kind: train.ReportNeedsAuthor,
		Reason: train.ReasonReplayConflict, IssuedAt: schemaEpoch,
	}
}

func putReport(s *Store, r ReportRecord) writeFn {
	return func(ctx context.Context, tx *gorm.DB) error { return s.PutReport(ctx, tx, r) }
}

func readReport(t *testing.T, s *Store, ctx context.Context, project ids.ProjectID, number train.ReportNumber) ReportRecord {
	t.Helper()
	got, err := s.Reports(ctx, nil, ReportFilter{Projects: []ids.ProjectID{project}, Numbers: []train.ReportNumber{number}})
	if err != nil || len(got) != 1 {
		t.Fatalf("Reports(%s, %d) = %+v, %v; want one report", project, number, got, err)
	}
	return got[0]
}

func reportName(r ReportRecord) string { return short(r.Project, r.Number) }

// TestPutReportAnswerOnce checks that PutReport inserts a report, lets Stopped
// grow and refuses it shrinking, records an answer once and accepts the same
// answer again keeping the stored one, and refuses another answer, no answer
// and a change of a field it never changes with ErrConflict and nothing
// stored; and that a report without a required field, or with an answer and
// no answer time, is ErrInvalid naming the field.
func TestPutReportAnswerOnce(t *testing.T) {
	s, tn := openSeqStore(t)
	r := testReport(projA, 5, 3)
	r.Kind, r.Reason, r.Segment, r.CanRetry, r.CanWaive = train.ReportNeedsJudgement, train.ReasonCheckFailedUnrelated, 7, true, true
	r.Evidence = train.Evidence{
		Base: "base-1", ChangedFiles: []string{"b.go", "a.go"}, Basis: "unrelated test",
		FailedChecks: []train.FailedCheck{{Name: "e2e", Link: "https://ci/1", Class: train.FailureTimeout, Retryable: true}},
	}
	mustCommit(t, s, tn.first, putReport(s, r))
	checkRecord(t, "issued", readReport(t, s, tn.first, projA, 5), r)
	r.Stopped = 2 * time.Minute
	mustCommit(t, s, tn.first, putReport(s, r))
	checkRecord(t, "stopped", readReport(t, s, tn.first, projA, 5), r)
	shorter := r
	shorter.Stopped = time.Minute
	checkRefused(t, "a shorter Stopped", commit(t, s, tn.first, putReport(s, shorter)), ErrConflict, "ReportRecord.Stopped")

	waiver := train.Waiver{Reason: "known flaky test", By: "run-4", Report: 5, Evidence: r.Evidence}
	r.AnswerKind, r.Answer, r.AnsweredAt = train.AnswerWaive, ReportAnswer{Waiver: &waiver}, minutes(8)
	mustCommit(t, s, tn.first, putReport(s, r))
	checkRecord(t, "answered", readReport(t, s, tn.first, projA, 5), r)

	again := r
	sameWaiver := waiver
	sameWaiver.Evidence.ConflictFiles = []string{}
	again.Answer, again.AnsweredAt, again.Stopped = ReportAnswer{Waiver: &sameWaiver}, minutes(9), 3*time.Minute
	again.Evidence.ConflictFiles = []string{}
	mustCommit(t, s, tn.first, putReport(s, again))
	r.Stopped = again.Stopped
	checkRecord(t, "the same answer again", readReport(t, s, tn.first, projA, 5), r)

	otherWaiver := waiver
	otherWaiver.Reason = "another reason"
	for _, c := range []struct {
		name   string
		change func(*ReportRecord)
	}{
		{"another kind", func(r *ReportRecord) { r.AnswerKind, r.Answer = train.AnswerRetry, ReportAnswer{} }},
		{"another waiver", func(r *ReportRecord) { r.Answer = ReportAnswer{Waiver: &otherWaiver} }},
		{"no answer", func(r *ReportRecord) { r.AnswerKind, r.Answer, r.AnsweredAt = "", ReportAnswer{}, time.Time{} }},
	} {
		changed := r
		c.change(&changed)
		checkRefused(t, c.name, commit(t, s, tn.first, putReport(s, changed)), ErrConflict, "ReportRecord.Answer")
	}
	for _, c := range []struct {
		field  string
		change func(*ReportRecord)
	}{
		{"Entry", func(r *ReportRecord) { r.Entry = 4 }},
		{"Segment", func(r *ReportRecord) { r.Segment = 0 }},
		{"Kind", func(r *ReportRecord) { r.Kind = train.ReportNeedsAuthor }},
		{"Reason", func(r *ReportRecord) { r.Reason = train.ReasonRetryLimit }},
		{"Evidence", func(r *ReportRecord) { r.Evidence.ChangedFiles = []string{"a.go"} }},
		{"Evidence", func(r *ReportRecord) {
			r.Evidence.FailedChecks = []train.FailedCheck{{Name: "e2e", Link: "https://ci/1", Class: train.FailureTimeout}}
		}},
		{"CanRetry", func(r *ReportRecord) { r.CanRetry = false }},
		{"CanWaive", func(r *ReportRecord) { r.CanWaive = false }},
		{"IssuedAt", func(r *ReportRecord) { r.IssuedAt = minutes(1) }},
	} {
		changed := r
		changed.Stopped = 4 * time.Minute
		c.change(&changed)
		checkRefused(t, "changing "+c.field, commit(t, s, tn.first, putReport(s, changed)), ErrConflict, "ReportRecord."+c.field)
	}
	checkRecord(t, "report after the refusals", readReport(t, s, tn.first, projA, 5), r)

	for _, c := range []struct {
		field  string
		change func(*ReportRecord)
	}{
		{"Project", func(r *ReportRecord) { r.Project = "" }},
		{"Number", func(r *ReportRecord) { r.Number = 0 }},
		{"Entry", func(r *ReportRecord) { r.Entry = 0 }},
		{"Kind", func(r *ReportRecord) { r.Kind = "" }},
		{"Reason", func(r *ReportRecord) { r.Reason = "" }},
		{"IssuedAt", func(r *ReportRecord) { r.IssuedAt = time.Time{} }},
		{"AnswerKind", func(r *ReportRecord) { r.AnsweredAt = minutes(1) }},
		{"AnsweredAt", func(r *ReportRecord) { r.AnswerKind = train.AnswerRetry }},
		{"AnsweredAt", func(r *ReportRecord) { r.Answer = ReportAnswer{Fix: &FixedSegment{Base: "base", Tip: "tip"}} }},
		{"Stopped", func(r *ReportRecord) { r.Stopped = -time.Second }},
	} {
		invalid := testReport(projA, 6, 3)
		c.change(&invalid)
		checkRefused(t, "a report without "+c.field, commit(t, s, tn.first, putReport(s, invalid)), ErrInvalid, "ReportRecord."+c.field)
	}
	got, err := s.Reports(tn.first, nil, ReportFilter{})
	checkNames(t, "reports after the refused writes", got, err, reportName, "a5")
}

// TestOneUnansweredReportPerEntry checks that a second unanswered report of
// an entry is ErrConflict with nothing stored, that the rule holds per entry,
// project and tenant, and that a new report of the entry is accepted once the
// first is answered.
func TestOneUnansweredReportPerEntry(t *testing.T) {
	s, tn := openSeqStore(t)
	first, second := testReport(projA, 1, 3), testReport(projA, 2, 3)
	second.Kind, second.Reason = train.ReportNeedsJudgement, train.ReasonRetryLimit
	mustCommit(t, s, tn.first, putReport(s, first))
	checkRefused(t, "a second unanswered report", commit(t, s, tn.first, putReport(s, second)), ErrConflict, "entry 3 has")
	got, err := s.Reports(tn.first, nil, ReportFilter{})
	checkNames(t, "reports after the refusal", got, err, reportName, "a1")

	mustCommit(t, s, tn.first, putReport(s, testReport(projA, 3, 4)))
	mustCommit(t, s, tn.first, putReport(s, testReport(projB, 2, 3)))
	mustCommit(t, s, tn.second, putReport(s, testReport(projA, 2, 3)))

	first.AnswerKind, first.Answer, first.AnsweredAt = train.AnswerFix, ReportAnswer{Fix: &FixedSegment{Base: "base", Tip: "fixed"}}, minutes(2)
	mustCommit(t, s, tn.first, putReport(s, first))
	mustCommit(t, s, tn.first, putReport(s, second))
	got, err = s.Reports(tn.first, nil, ReportFilter{Projects: []ids.ProjectID{projA}, Entries: []int64{3}, Unanswered: true})
	checkNames(t, "unanswered reports of entry 3", got, err, reportName, "a2")
	checkRecord(t, "answered report", readReport(t, s, tn.first, projA, 1), first)
	checkRecord(t, "new report", readReport(t, s, tn.first, projA, 2), second)
}

// TestReportNumbersPerProject checks that report numbers belong to a project:
// its target branches share them, so a number taken by an entry on one branch
// is ErrConflict for an entry on another, while another project and another
// tenant have the number free; and that PutReport creates the project's row
// and leaves its counters, which the caller advances, alone.
func TestReportNumbersPerProject(t *testing.T) {
	s, tn := openSeqStore(t)
	counters := Counters{NextEntrySeq: 3, NextReportNumber: 3, NextSegmentNumber: 1, NextEventSeq: 1}
	mustCommit(t, s, tn.first, func(ctx context.Context, tx *gorm.DB) error {
		for _, e := range []EntryRecord{
			testEntry(projA, 1, "unit-1", "main", train.EntryAwaitingAnswer),
			testEntry(projA, 2, "unit-2", "release", train.EntryAwaitingAnswer),
		} {
			if err := s.PutEntry(ctx, tx, e); err != nil {
				return err
			}
		}
		return s.AdvanceCounters(ctx, tx, projA, counters)
	})
	onRelease, onMain := testReport(projA, 2, 2), testReport(projA, 1, 1)
	mustCommit(t, s, tn.first, putReport(s, onRelease))
	mustCommit(t, s, tn.first, putReport(s, onMain))
	taken := testReport(projA, 1, 2)
	checkRefused(t, "a number taken on another branch", commit(t, s, tn.first, putReport(s, taken)), ErrConflict, "ReportRecord.Entry")

	mustCommit(t, s, tn.first, putReport(s, testReport(projB, 1, 2)))
	mustCommit(t, s, tn.second, putReport(s, testReport(projA, 1, 2)))
	got, err := s.Reports(tn.first, nil, ReportFilter{})
	checkNames(t, "reports", got, err, reportName, "a1", "b1", "a2")
	checkRecord(t, "report 1", readReport(t, s, tn.first, projA, 1), onMain)
	checkRecord(t, "project with its counters", readProject(t, s, tn.first, projA),
		ProjectRecord{Project: projA, Known: true, Params: train.DefaultParams(), Counters: counters})
	for _, p := range []struct {
		ctx     context.Context
		project ids.ProjectID
	}{{tn.first, projB}, {tn.second, projA}} {
		checkRecord(t, "project created by PutReport", readProject(t, s, p.ctx, p.project),
			ProjectRecord{Project: p.project, Known: true, Params: train.DefaultParams(), Counters: ones})
	}
}
