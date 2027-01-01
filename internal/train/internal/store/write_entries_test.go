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

func putEntry(s *Store, e EntryRecord) writeFn {
	return func(ctx context.Context, tx *gorm.DB) error { return s.PutEntry(ctx, tx, e) }
}

func readEntry(t *testing.T, s *Store, ctx context.Context, project ids.ProjectID, seq int64) EntryRecord {
	t.Helper()
	got, err := s.Entries(ctx, nil, EntryFilter{Projects: []ids.ProjectID{project}, Seqs: []int64{seq}})
	if err != nil || len(got) != 1 {
		t.Fatalf("Entries(%s, %d) = %+v, %v; want one entry", project, seq, got, err)
	}
	return got[0]
}

// withSortedDependencies returns e with its dependencies in the unit order
// Entries reads them in.
func withSortedDependencies(e EntryRecord) EntryRecord {
	e.Dependencies = sortedDependencies(e.Dependencies)
	return e
}

// TestPutEntryLifecycle checks that PutEntry inserts an entry and then
// replaces its state, flags, times, report, Fix and Build through a life from
// queued to landed, nil and zero values included.
func TestPutEntryLifecycle(t *testing.T) {
	s, tn := openSeqStore(t)
	e := testEntry(projA, 3, "unit-b", "main", train.EntryQueued)
	e.Urgent, e.Location = true, "/work/unit-b"
	e.Dependencies = []train.Dependency{{Unit: "unit-z", Until: train.StepLanded}, {Unit: "unit-a", Until: train.StepBoarded}}
	for _, step := range []struct {
		name   string
		change func(*EntryRecord)
	}{
		{"queued", func(*EntryRecord) {}},
		{"building", func(e *EntryRecord) {
			e.State, e.StateSince, e.Priority, e.Urgent = train.EntryBuilding, minutes(1), train.PriorityHigh, false
			e.Build = &Build{Segment: 4, Base: "base-1", Step: train.ActionReplay, StepKey: "step-1"}
		}},
		{"held", func(e *EntryRecord) {
			e.Held, e.HeldAt, e.HoldYieldPending, e.BlockingSince, e.LocalFailures = true, minutes(2), true, minutes(2), 2
			e.Build = &Build{Segment: 4, Base: "base-1", Step: train.ActionPush, Tip: "tip-1", Branch: "train/main/4"}
		}},
		{"awaiting answer", func(e *EntryRecord) {
			e.State, e.StateSince, e.Build, e.Report = train.EntryAwaitingAnswer, minutes(3), nil, 5
			e.Held, e.HeldAt, e.HoldYieldPending, e.BlockingSince = false, time.Time{}, false, time.Time{}
			e.Fix = &FixedSegment{Base: "base-1", Tip: "tip-2", Fixes: []train.Commit{"fix-2", "fix-1"}}
		}},
		{"landed", func(e *EntryRecord) {
			e.State, e.StateSince, e.Fix, e.Report, e.LocalFailures = train.EntryLanded, minutes(9), nil, 0, 0
			e.LandAsLandedBase, e.GoneReported, e.EndedAt = "base-2", true, minutes(9)
		}},
	} {
		step.change(&e)
		mustCommit(t, s, tn.first, putEntry(s, e))
		checkRecord(t, step.name, readEntry(t, s, tn.first, projA, 3), withSortedDependencies(e))
	}
}

// TestPutEntryImmutableFields checks that PutEntry refuses to change a field
// it never changes, with ErrConflict naming it and nothing stored, and that
// SubmittedAt compares as an instant.
func TestPutEntryImmutableFields(t *testing.T) {
	s, tn := openSeqStore(t)
	e := testEntry(projA, 1, "unit-1", "main", train.EntryQueued)
	e.Location = "/work/unit-1"
	mustCommit(t, s, tn.first, putEntry(s, e))
	for _, c := range []struct {
		field  string
		change func(*EntryRecord)
	}{
		{"Unit", func(e *EntryRecord) { e.Unit = "unit-2" }},
		{"Approval", func(e *EntryRecord) { e.Approval = "approval-2" }},
		{"Target", func(e *EntryRecord) { e.Target = "release" }},
		{"Range", func(e *EntryRecord) { e.Range.From = "from-2" }},
		{"Range", func(e *EntryRecord) { e.Range.To = "to-2" }},
		{"Location", func(e *EntryRecord) { e.Location = "/work/other" }},
		{"SubmittedAt", func(e *EntryRecord) { e.SubmittedAt = minutes(1) }},
	} {
		changed := e
		changed.State, changed.StateSince = train.EntryBuilding, minutes(3)
		c.change(&changed)
		checkRefused(t, "changing "+c.field, commit(t, s, tn.first, putEntry(s, changed)), ErrConflict, "EntryRecord."+c.field)
	}
	checkRecord(t, "entry after the refusals", readEntry(t, s, tn.first, projA, 1), e)

	e.SubmittedAt = e.SubmittedAt.In(time.FixedZone("UTC+8", 8*60*60))
	e.State = train.EntryBuilding
	mustCommit(t, s, tn.first, putEntry(s, e))
	checkRecord(t, "entry with SubmittedAt in another zone", readEntry(t, s, tn.first, projA, 1), e)
}

// TestOneUnfinishedEntryPerUnit checks that a second unfinished entry of a
// unit is ErrConflict with nothing stored, whether inserted or reopened, that
// a new entry of the unit is accepted once the first has ended, and that the
// rule holds per project and tenant.
func TestOneUnfinishedEntryPerUnit(t *testing.T) {
	s, tn := openSeqStore(t)
	first := testEntry(projA, 1, "unit-1", "main", train.EntryQueued)
	second := testEntry(projA, 2, "unit-1", "release", train.EntryQueued)
	second.Dependencies = []train.Dependency{{Unit: "unit-9", Until: train.StepLanded}}
	mustCommit(t, s, tn.first, putEntry(s, first))
	checkRefused(t, "a second unfinished entry", commit(t, s, tn.first, putEntry(s, second)), ErrConflict, "unit unit-1 has")
	got, err := s.Entries(tn.first, nil, EntryFilter{})
	checkNames(t, "entries after the refusal", got, err, func(e EntryRecord) string { return short(e.Project, e.Seq) }, "a1")
	var deps int64
	if err := tn.db.WithContext(tn.first).Model(&dependencyRow{}).Count(&deps).Error; err != nil || deps != 0 {
		t.Errorf("dependency rows after the refusal = %d, %v; want none", deps, err)
	}

	mustCommit(t, s, tn.first, putEntry(s, testEntry(projB, 2, "unit-1", "main", train.EntryQueued)))
	mustCommit(t, s, tn.second, putEntry(s, testEntry(projA, 2, "unit-1", "main", train.EntryQueued)))

	first.State, first.StateSince, first.EndedAt = train.EntryAlighted, minutes(4), minutes(4)
	mustCommit(t, s, tn.first, putEntry(s, first))
	mustCommit(t, s, tn.first, putEntry(s, second))
	reopened := first
	reopened.State, reopened.EndedAt = train.EntryQueued, time.Time{}
	checkRefused(t, "reopening the ended entry", commit(t, s, tn.first, putEntry(s, reopened)), ErrConflict, "unit unit-1 has")
	checkRecord(t, "ended entry", readEntry(t, s, tn.first, projA, 1), first)
	checkRecord(t, "new entry", readEntry(t, s, tn.first, projA, 2), second)
}

// TestEntryDependenciesReplaced checks that PutEntry replaces an entry's
// dependencies as a set, removed ones gone and the Until of a kept one
// changed, and leaves another entry's dependencies on the same units alone.
func TestEntryDependenciesReplaced(t *testing.T) {
	s, tn := openSeqStore(t)
	e := testEntry(projA, 1, "unit-1", "main", train.EntryQueued)
	e.Dependencies = []train.Dependency{
		{Unit: "unit-c", Until: train.StepLanded}, {Unit: "unit-a", Until: train.StepBoarded}, {Unit: "unit-b", Until: train.StepLanded},
	}
	other := testEntry(projA, 2, "unit-2", "main", train.EntryQueued)
	other.Dependencies = []train.Dependency{{Unit: "unit-a", Until: train.StepLanded}, {Unit: "unit-b", Until: train.StepBoarded}}
	mustCommit(t, s, tn.first, putEntry(s, e))
	mustCommit(t, s, tn.first, putEntry(s, other))
	for _, deps := range [][]train.Dependency{
		{{Unit: "unit-d", Until: train.StepLanded}, {Unit: "unit-b", Until: train.StepBoarded}},
		nil,
		{{Unit: "unit-a", Until: train.StepLanded}},
	} {
		e.Dependencies = slices.Clone(deps)
		mustCommit(t, s, tn.first, putEntry(s, e))
		if got := readEntry(t, s, tn.first, projA, 1).Dependencies; !slices.Equal(got, sortedDependencies(deps)) {
			t.Errorf("dependencies after writing %v = %v, want %v", deps, got, sortedDependencies(deps))
		}
	}
	checkRecord(t, "other entry", readEntry(t, s, tn.first, projA, 2), withSortedDependencies(other))
}
