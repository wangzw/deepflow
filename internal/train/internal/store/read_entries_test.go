package store

import (
	"errors"
	"fmt"
	"maps"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
)

// TestEntryReads checks each field of EntryFilter, the orders of Entries and
// that each entry comes with its own dependencies, a limited read included.
func TestEntryReads(t *testing.T) {
	s, tn := openStore(t)
	h := tn.db.WithContext(tn.first)
	a3 := testEntry(projA, 3, "unit-a", "main", train.EntryQueued)
	a3.Urgent, a3.Priority, a3.Location = true, train.PriorityHigh, "/work/unit-a"
	a3.Held, a3.HeldAt, a3.BlockingSince = true, minutes(4), minutes(5)
	a3.Fix = &FixedSegment{Base: "fix-base", Tip: "fix-tip", Fixes: []train.Commit{"fix-1"}}
	a3.Build = &Build{Segment: 7, Base: "build-base", Step: train.ActionReplay, StepKey: "replay-1"}
	a3.Report, a3.LocalFailures = 2, 1
	a3.Dependencies = []train.Dependency{{Unit: "unit-z", Until: train.StepLanded}, {Unit: "unit-y", Until: train.StepBoarded}}
	a1 := testEntry(projA, 1, "unit-c", "release", train.EntryLanded)
	a1.EndedAt = minutes(60)
	a4 := testEntry(projA, 4, "unit-c", "main", train.EntryAlighted)
	a4.EndedAt = minutes(180)
	for _, e := range []EntryRecord{a3, testEntry(projB, 2, "unit-a", "main", train.EntryBuilding), a1, a4, testEntry(projA, 2, "unit-b", "main", train.EntryOnTrain)} {
		seedEntry(t, h, e)
	}

	name := func(e EntryRecord) string { return short(e.Project, e.Seq) }
	for _, c := range []struct {
		name   string
		filter EntryFilter
		want   []string
	}{
		{"no filter", EntryFilter{}, []string{"a1", "a2", "b2", "a3", "a4"}},
		{"projects", EntryFilter{Projects: []ids.ProjectID{projB}}, []string{"b2"}},
		{"empty projects", EntryFilter{Projects: []ids.ProjectID{}}, nil},
		{"targets", EntryFilter{Targets: []string{"release"}}, []string{"a1"}},
		{"units", EntryFilter{Units: []ids.ItemID{"unit-a"}}, []string{"b2", "a3"}},
		{"seqs", EntryFilter{Seqs: []int64{3, 1}}, []string{"a1", "a3"}},
		{"states", EntryFilter{States: []train.EntryState{train.EntryLanded, train.EntryAlighted}}, []string{"a1", "a4"}},
		{"unfinished", EntryFilter{Unfinished: true}, []string{"a2", "b2", "a3"}},
		{"ended after", EntryFilter{EndedAfter: minutes(120)}, []string{"a4"}},
		{"newest first", EntryFilter{NewestFirst: true}, []string{"a4", "a3", "a2", "b2", "a1"}},
		{"limit", EntryFilter{Limit: 2}, []string{"a1", "a2"}},
		{"combined", EntryFilter{Projects: []ids.ProjectID{projA}, Targets: []string{"main"}, Unfinished: true}, []string{"a2", "a3"}},
	} {
		got, err := s.Entries(tn.first, nil, c.filter)
		checkNames(t, c.name, got, err, name, c.want...)
	}

	got, err := s.Entries(tn.first, nil, EntryFilter{Projects: []ids.ProjectID{projA}, NewestFirst: true, Limit: 2})
	checkNames(t, "newest first with a limit", got, err, name, "a4", "a3")
	if len(got) == 2 {
		checkRecord(t, "entry a4", got[0], a4)
		a3.Dependencies = sortedDependencies(a3.Dependencies)
		checkRecord(t, "entry a3", got[1], a3)
	}
	if _, err := s.Entries(tn.first, nil, EntryFilter{Limit: -1}); !errors.Is(err, ErrInvalid) {
		t.Errorf("Entries with a negative limit: error %v, want ErrInvalid", err)
	}
}

// TestBatchReadsOneStatement checks that reading 50 entries on 3 target
// branches, with their segments and reports, takes one statement for each
// table, dependencies and check runs included.
func TestBatchReadsOneStatement(t *testing.T) {
	s, tn := openStore(t)
	h := tn.db.WithContext(tn.first)
	targets := []string{"main", "release", "dev"}
	var seqs []int64
	for i := range 50 {
		seq, target := int64(50-i), targets[i%len(targets)]
		entry := testEntry(projA, seq, ids.ItemID(fmt.Sprintf("unit-%02d", i)), target, train.EntryOnTrain)
		entry.Dependencies = []train.Dependency{{Unit: "unit-dep", Until: train.StepLanded}}
		seedEntry(t, h, entry)
		segment := testSegment(projA, seq, seq, target, train.SegmentChecking)
		segment.Checks = []train.CheckRun{{Name: "lint", StartedAt: schemaEpoch}}
		seedSegment(t, h, segment)
		insertRow(t, h, sampleReport(projA, train.ReportNumber(seq), seq))
		seqs = append(seqs, seq)
	}

	statements := make(map[string]int)
	if err := tn.db.Callback().Query().After("gorm:query").Register("train-store-test:count", func(tx *gorm.DB) {
		if !tx.DryRun {
			statements[tx.Statement.Table]++
		}
	}); err != nil {
		t.Fatalf("register the statement counter: %v", err)
	}
	entries, err := s.Entries(tn.first, nil, EntryFilter{Projects: []ids.ProjectID{projA}, Targets: targets})
	if err != nil {
		t.Fatalf("Entries: %v", err)
	}
	segments, err := s.Segments(tn.first, nil, SegmentFilter{Entries: seqs})
	if err != nil {
		t.Fatalf("Segments: %v", err)
	}
	reports, err := s.Reports(tn.first, nil, ReportFilter{Entries: seqs})
	if err != nil {
		t.Fatalf("Reports: %v", err)
	}
	if len(entries) != 50 || len(segments) != 50 || len(reports) != 50 {
		t.Fatalf("read %d entries, %d segments, %d reports; want 50 each", len(entries), len(segments), len(reports))
	}
	for i := range 50 {
		if len(entries[i].Dependencies) != 1 || len(segments[i].Checks) != 1 {
			t.Errorf("entry %d has %d dependencies and segment %d %d check runs, want 1 each",
				entries[i].Seq, len(entries[i].Dependencies), segments[i].Number, len(segments[i].Checks))
		}
	}
	want := map[string]int{tableEntries: 1, tableDependencies: 1, tableSegments: 1, tableCheckRuns: 1, tableReports: 1}
	if !maps.Equal(statements, want) {
		t.Errorf("statements per table = %v, want %v", statements, want)
	}
}
