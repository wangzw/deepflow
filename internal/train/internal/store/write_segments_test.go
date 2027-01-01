package store

import (
	"context"
	"slices"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
)

func putSegment(s *Store, seg SegmentRecord) writeFn {
	return func(ctx context.Context, tx *gorm.DB) error { return s.PutSegment(ctx, tx, seg) }
}

func readSegments(t *testing.T, s *Store, ctx context.Context, project ids.ProjectID, numbers ...int64) []SegmentRecord {
	t.Helper()
	got, err := s.Segments(ctx, nil, SegmentFilter{Projects: []ids.ProjectID{project}, Numbers: numbers})
	if err != nil {
		t.Fatalf("Segments(%s, %v): %v", project, numbers, err)
	}
	return got
}

func readSegment(t *testing.T, s *Store, ctx context.Context, project ids.ProjectID, number int64) SegmentRecord {
	t.Helper()
	got := readSegments(t, s, ctx, project, number)
	if len(got) != 1 {
		t.Fatalf("Segments(%s, %d) = %+v; want one segment", project, number, got)
	}
	return got[0]
}

// TestPutSegmentLifecycle checks that PutSegment inserts a segment only when
// its boarding entry exists in the project and tenant, then replaces its
// state, position, retries, waiver, flags, keys and state times through a
// life from awaiting a check to voided, zero values included, and that a
// segment without a required field is ErrInvalid naming it.
func TestPutSegmentLifecycle(t *testing.T) {
	s, tn := openSeqStore(t)
	seg := testSegment(projA, 7, 3, "main", train.SegmentAwaitingCheck)
	seg.Urgent, seg.BranchLink = true, "https://git/train/main/7"
	seg.StateTimes = StateTimes{train.SegmentAwaitingCheck: minutes(1)}
	mustCommit(t, s, tn.first, putEntry(s, testEntry(projB, 3, "unit-b", "main", train.EntryOnTrain)))
	mustCommit(t, s, tn.second, putEntry(s, testEntry(projA, 3, "unit-b", "main", train.EntryOnTrain)))
	checkRefused(t, "a segment without its entry", commit(t, s, tn.first, putSegment(s, seg)), ErrNotFound, "entry 3")
	if got := readSegments(t, s, tn.first, projA); len(got) != 0 {
		t.Fatalf("segments after the refusal = %+v, want none", got)
	}

	mustCommit(t, s, tn.first, putEntry(s, testEntry(projA, 3, "unit-b", "main", train.EntryOnTrain)))
	for _, step := range []struct {
		name   string
		change func(*SegmentRecord)
	}{
		{"awaiting check", func(*SegmentRecord) {}},
		{"checking", func(seg *SegmentRecord) {
			seg.State, seg.Position, seg.CheckKey = train.SegmentChecking, 2, "check-1"
			seg.CheckRequestRef, seg.CheckRequestLink = "request-1", "https://git/checks/1"
			seg.StateTimes = StateTimes{train.SegmentAwaitingCheck: minutes(1), train.SegmentChecking: minutes(2)}
		}},
		{"failed, waiting for the ones ahead", func(seg *SegmentRecord) {
			seg.State, seg.Retries, seg.WaitingForAhead, seg.CheckKey = train.SegmentFailed, 1, true, ""
			seg.StateTimes = StateTimes{train.SegmentChecking: minutes(2), train.SegmentFailed: minutes(3)}
		}},
		{"waived and landing", func(seg *SegmentRecord) {
			seg.State, seg.Position, seg.WaitingForAhead, seg.LandingKey = train.SegmentPassed, 1, false, "land-1"
			seg.WaiverReason, seg.WaiverBy, seg.WaiverReport = "flaky check", "run-9", 4
		}},
		{"voided", func(seg *SegmentRecord) {
			seg.State, seg.Position, seg.Retries, seg.LandingKey, seg.VoidReason = train.SegmentVoided, 0, 0, "", train.VoidCascaded
			seg.WaiverReason, seg.WaiverBy, seg.WaiverReport, seg.StateTimes = "", "", 0, nil
			seg.CheckRequestRef, seg.CheckRequestLink, seg.BranchLink = "", "", ""
		}},
	} {
		step.change(&seg)
		mustCommit(t, s, tn.first, putSegment(s, seg))
		checkRecord(t, step.name, readSegment(t, s, tn.first, projA, 7), seg)
	}

	for _, c := range []struct {
		field  string
		change func(*SegmentRecord)
	}{
		{"Project", func(seg *SegmentRecord) { seg.Project = "" }},
		{"Number", func(seg *SegmentRecord) { seg.Number = 0 }},
		{"Entry", func(seg *SegmentRecord) { seg.Entry = 0 }},
		{"Target", func(seg *SegmentRecord) { seg.Target = "" }},
		{"Base", func(seg *SegmentRecord) { seg.Base = "" }},
		{"Tip", func(seg *SegmentRecord) { seg.Tip = "" }},
		{"Branch", func(seg *SegmentRecord) { seg.Branch = "" }},
		{"State", func(seg *SegmentRecord) { seg.State = "" }},
		{"BuildStartedAt", func(seg *SegmentRecord) { seg.BuildStartedAt = time.Time{} }},
		{"Checks[1].Name", func(seg *SegmentRecord) { seg.Checks[1].Name = "" }},
		{"Checks[0].StartedAt", func(seg *SegmentRecord) { seg.Checks[0].StartedAt = time.Time{} }},
	} {
		invalid := testSegment(projA, 8, 3, "main", train.SegmentAwaitingCheck)
		invalid.Checks = []train.CheckRun{{Name: "unit", StartedAt: minutes(1)}, {Name: "lint", StartedAt: minutes(1)}}
		c.change(&invalid)
		checkRefused(t, "a segment without "+c.field, commit(t, s, tn.first, putSegment(s, invalid)), ErrInvalid, "SegmentRecord."+c.field)
	}
	if got := readSegments(t, s, tn.first, projA, 8); len(got) != 0 {
		t.Errorf("segments after the refused writes = %+v, want none", got)
	}
}

// TestSegmentChecksReplaced checks that PutSegment replaces a segment's check
// runs as a set numbered in the order given, a shorter list dropping the rest,
// and leaves another segment's check runs alone.
func TestSegmentChecksReplaced(t *testing.T) {
	s, tn := openSeqStore(t)
	mustCommit(t, s, tn.first, putEntry(s, testEntry(projA, 1, "unit-1", "main", train.EntryOnTrain)))
	other := testSegment(projA, 1, 1, "main", train.SegmentVoided)
	other.Checks = []train.CheckRun{{Name: "unit", StartedAt: minutes(1), EndedAt: minutes(2)}}
	mustCommit(t, s, tn.first, putSegment(s, other))
	seg := testSegment(projA, 2, 1, "main", train.SegmentChecking)
	for _, checks := range [][]train.CheckRun{
		{
			{Name: "unit", Link: "https://ci/3", StartedAt: minutes(3)},
			{Name: "lint", Link: "https://ci/4", StartedAt: minutes(4), EndedAt: minutes(5)},
			{Name: "build", StartedAt: minutes(2)},
		},
		{{Name: "unit", Link: "https://ci/3", StartedAt: minutes(3), EndedAt: minutes(6)}, {Name: "lint", StartedAt: minutes(4)}},
		nil,
		{{Name: "e2e", Link: "https://ci/7", StartedAt: minutes(7)}},
	} {
		seg.Checks = checks
		mustCommit(t, s, tn.first, putSegment(s, seg))
		checkRecord(t, "check runs", readSegment(t, s, tn.first, projA, 2).Checks, checks)
		var ordinals, want []int
		for i := range checks {
			want = append(want, i+1)
		}
		err := tn.db.WithContext(tn.first).Model(&checkRunRow{}).Where("segment_number = ?", 2).Order("ordinal").Pluck("ordinal", &ordinals).Error
		if err != nil || !slices.Equal(ordinals, want) {
			t.Errorf("stored ordinals = %v, %v; want %v", ordinals, err, want)
		}
	}
	checkRecord(t, "other segment", readSegment(t, s, tn.first, projA, 1), other)
	if got := readSegments(t, s, tn.first, projA); !slices.EqualFunc(got, []int64{1, 2}, func(seg SegmentRecord, n int64) bool { return seg.Number == n }) {
		t.Errorf("segments = %+v, want 1 and 2", got)
	}
}

// TestSegmentImmutableFields checks that PutSegment refuses to change a field
// it never changes, with ErrConflict naming it and nothing stored, check runs
// included, and that BuildStartedAt compares as an instant.
func TestSegmentImmutableFields(t *testing.T) {
	s, tn := openSeqStore(t)
	mustCommit(t, s, tn.first, putEntry(s, testEntry(projA, 1, "unit-1", "main", train.EntryOnTrain)))
	mustCommit(t, s, tn.first, putEntry(s, testEntry(projA, 2, "unit-2", "release", train.EntryOnTrain)))
	seg := testSegment(projA, 1, 1, "main", train.SegmentAwaitingCheck)
	seg.Checks = []train.CheckRun{{Name: "unit", StartedAt: minutes(1)}}
	mustCommit(t, s, tn.first, putSegment(s, seg))
	for _, c := range []struct {
		field  string
		change func(*SegmentRecord)
	}{
		{"Entry", func(seg *SegmentRecord) { seg.Entry = 2 }},
		{"Target", func(seg *SegmentRecord) { seg.Target = "release" }},
		{"Base", func(seg *SegmentRecord) { seg.Base = "base-2" }},
		{"Tip", func(seg *SegmentRecord) { seg.Tip = "tip-2" }},
		{"Branch", func(seg *SegmentRecord) { seg.Branch = "train/main/9" }},
		{"Urgent", func(seg *SegmentRecord) { seg.Urgent = true }},
		{"BuildStartedAt", func(seg *SegmentRecord) { seg.BuildStartedAt = minutes(1) }},
	} {
		changed := seg
		changed.State, changed.Retries, changed.Checks = train.SegmentChecking, 1, nil
		c.change(&changed)
		checkRefused(t, "changing "+c.field, commit(t, s, tn.first, putSegment(s, changed)), ErrConflict, "SegmentRecord."+c.field)
	}
	checkRecord(t, "segment after the refusals", readSegment(t, s, tn.first, projA, 1), seg)

	seg.BuildStartedAt = seg.BuildStartedAt.In(time.FixedZone("UTC+8", 8*60*60))
	seg.State = train.SegmentChecking
	mustCommit(t, s, tn.first, putSegment(s, seg))
	checkRecord(t, "segment with BuildStartedAt in another zone", readSegment(t, s, tn.first, projA, 1), seg)
}
