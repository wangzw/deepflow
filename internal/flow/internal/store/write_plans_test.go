package store

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// TestPlanBatchWithMembers checks that plan batches are numbered in each
// project with their members in the order given, that PutPlanBatch replaces a
// batch and all its members, and that it refuses an unknown batch.
func TestPlanBatchWithMembers(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	batch := func(project ids.ProjectID, members ...BatchMember) PlanBatch {
		return PlanBatch{
			Project: project, Task: "task-a", Run: "run-a", Step: "checking", Reasons: json.RawMessage(`["new unit"]`),
			Members: members, CreatedAt: at(1),
		}
	}
	memberC := BatchMember{Unit: "unit-c", Version: 2, Conclusion: "passed", Detail: json.RawMessage(`{"checks":3}`)}
	memberA := BatchMember{Unit: "unit-a", Version: 1}
	added := make([]PlanBatch, 0, 3)
	for _, c := range []struct {
		b  PlanBatch
		no int64
	}{
		{batch(projectB, memberC, memberA), 1},
		{batch(projectA, memberA), 1},
		{batch(projectB, memberC), 2},
	} {
		want := c.b
		want.No = c.no
		got, err := inTx(tn.first, s, func(ctx context.Context, tx *gorm.DB) (PlanBatch, error) {
			return s.AddPlanBatch(ctx, tx, c.b)
		})
		if err != nil || !sameRecord(got, want) {
			t.Fatalf("AddPlanBatch of %s: %+v, %v; want number %d", c.b.Project, got, err, c.no)
		}
		added = append(added, got)
	}
	replaced := added[0]
	replaced.Step, replaced.SettledAt, replaced.Reasons = "settled", ptr(at(3)), nil
	replaced.Members = []BatchMember{{Unit: "unit-d", Version: 1, Conclusion: "failed"}, memberC}
	emptied := added[2]
	emptied.Members = nil
	for _, b := range []PlanBatch{replaced, emptied} {
		if err := putIn(tn.first, s, s.PutPlanBatch, b); err != nil {
			t.Fatalf("PutPlanBatch %d of %s: %v", b.No, b.Project, err)
		}
	}
	got, err := s.PlanBatches(tn.first, nil, BatchFilter{Projects: []ids.ProjectID{projectB}})
	if err != nil || !sameRecord(got, []PlanBatch{replaced, emptied}) {
		t.Errorf("batches of %s: %+v, %v; want %+v and %+v", projectB, got, err, replaced, emptied)
	}
	withA, err := s.PlanBatches(tn.first, nil, BatchFilter{Units: []ids.ItemID{"unit-a"}})
	if err != nil || len(withA) != 1 || withA[0].Project != projectA {
		t.Errorf("batches with unit-a: %+v, %v; want only batch 1 of %s", withA, err, projectA)
	}
	unknown := replaced
	unknown.No = 9
	if err = putIn(tn.first, s, s.PutPlanBatch, unknown); !errors.Is(err, ErrNotFound) {
		t.Errorf("PutPlanBatch of an unknown batch: %v, want ErrNotFound", err)
	}
	next, err := inTx(tn.first, s, func(ctx context.Context, tx *gorm.DB) (PlanBatch, error) {
		return s.AddPlanBatch(ctx, tx, batch(projectB))
	})
	if err != nil || next.No != 3 {
		t.Errorf("AddPlanBatch after the replacements: %+v, %v; want number 3", next, err)
	}
	checkSeq(t, "after four additions, two replacements and a refused one", s, 6)
}

// TestOneRunningDispatchEntry checks that a project has at most one running
// dispatcher entry through AddDispatchEntry and PutDispatchEntry, that waiting
// entries are not limited, that the running entry may change and that another
// may start once it settles.
func TestOneRunningDispatchEntry(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	entry := func(project ids.ProjectID, kind string, started bool) DispatchEntry {
		e := DispatchEntry{
			Project: project, Kind: kind, TargetBranch: "main", Batches: []int64{3, 1}, CreatedAt: at(1),
		}
		if started {
			e.StartedAt, e.Session = ptr(at(2)), "session-a"
		}
		return e
	}
	add := func(e DispatchEntry) (DispatchEntry, error) {
		return inTx(tn.first, s, func(ctx context.Context, tx *gorm.DB) (DispatchEntry, error) {
			return s.AddDispatchEntry(ctx, tx, e)
		})
	}
	var entries []DispatchEntry
	for i, e := range []DispatchEntry{
		entry(projectA, "compare", false), entry(projectA, "compare", false), entry(projectA, "find cause", true),
		entry(projectB, "find cause", true),
	} {
		got, err := add(e)
		if want := []int64{1, 2, 3, 1}[i]; err != nil || got.No != want {
			t.Fatalf("AddDispatchEntry %d: %+v, %v; want number %d", i, got, err, want)
		}
		entries = append(entries, got)
	}
	if _, err := add(entry(projectA, "compare", true)); !errors.Is(err, ErrConflict) {
		t.Errorf("AddDispatchEntry of a second running entry: %v, want ErrConflict", err)
	}
	waiting, running := entries[0], entries[2]
	waiting.StartedAt, waiting.Session = ptr(at(3)), "session-b"
	if err := putIn(tn.first, s, s.PutDispatchEntry, waiting); !errors.Is(err, ErrConflict) {
		t.Errorf("PutDispatchEntry starting entry 1 while 3 runs: %v, want ErrConflict", err)
	}
	running.Session = "session-c"
	if err := putIn(tn.first, s, s.PutDispatchEntry, running); err != nil {
		t.Errorf("PutDispatchEntry changing the running entry: %v", err)
	}
	running.SettledAt, running.Outcome = ptr(at(4)), "found"
	for _, e := range []DispatchEntry{running, waiting} {
		if err := putIn(tn.first, s, s.PutDispatchEntry, e); err != nil {
			t.Fatalf("PutDispatchEntry %d after entry 3 settled: %v", e.No, err)
		}
	}
	open, err := s.DispatchEntries(tn.first, nil, DispatchFilter{Projects: []ids.ProjectID{projectA}, OpenOnly: true})
	if err != nil || !sameRecord(open, []DispatchEntry{waiting, entries[1]}) {
		t.Errorf("open entries of %s: %+v, %v; want entry 1 running and entry 2 waiting", projectA, open, err)
	}
	unknown := waiting
	unknown.No = 9
	if err := putIn(tn.first, s, s.PutDispatchEntry, unknown); !errors.Is(err, ErrNotFound) {
		t.Errorf("PutDispatchEntry of an unknown entry: %v, want ErrNotFound", err)
	}
	checkSeq(t, "after four additions, three changes and three refused writes", s, 7)
}

// TestBranchFaultPut checks that PutBranchFault inserts a fault per project
// and target branch and replaces the fault with the same key.
func TestBranchFaultPut(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	fault := func(branch, step string) BranchFault {
		return BranchFault{
			Project: projectA, TargetBranch: branch, Step: step, Evidence: json.RawMessage(`{"job":"unit-tests"}`),
			OpenedAt: at(1), UpdatedAt: at(1),
		}
	}
	onMain, onRelease := fault("main", "finding cause"), fault("release", "recorded")
	changed := onMain
	changed.Step, changed.Cause, changed.CauseAt, changed.Task = "repairing", json.RawMessage(`{"unit":"unit-a"}`), ptr(at(2)), "task-a"
	changed.RepairUnits, changed.Pending, changed.Evidence, changed.UpdatedAt = []ids.ItemID{"unit-c", "unit-b"}, "pending-a", nil, at(3)
	for _, f := range []BranchFault{onMain, onRelease, changed} {
		if err := putIn(tn.first, s, s.PutBranchFault, f); err != nil {
			t.Fatalf("PutBranchFault %s %s: %v", f.TargetBranch, f.Step, err)
		}
	}
	got, err := s.BranchFaults(tn.first, nil, []ids.ProjectID{projectA})
	if err != nil || !sameRecord(got, []BranchFault{changed, onRelease}) {
		t.Errorf("BranchFaults: %+v, %v; want the replaced fault of main and the fault of release", got, err)
	}
	if got, err := s.BranchFaults(tn.second, nil, nil); err != nil || len(got) != 0 {
		t.Errorf("BranchFaults of the other tenant: %+v, %v; want none", got, err)
	}
	checkSeq(t, "after three puts", s, 3)
}

// TestPlanBatchRefusesRepeatedUnit checks that AddPlanBatch and PutPlanBatch
// refuse a batch whose members repeat a unit with ErrInvalid naming
// BatchMember.Unit, before any statement, and write nothing.
func TestPlanBatchRefusesRepeatedUnit(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	batch := PlanBatch{Project: projectA, Members: []BatchMember{{Unit: "unit-a"}}, CreatedAt: at(1)}
	stored, err := inTx(tn.first, s, func(ctx context.Context, tx *gorm.DB) (PlanBatch, error) { return s.AddPlanBatch(ctx, tx, batch) })
	if err != nil {
		t.Fatalf("AddPlanBatch: %v", err)
	}
	repeated := stored
	repeated.Members = []BatchMember{{Unit: "unit-a", Version: 1}, {Unit: "unit-b"}, {Unit: "unit-a", Version: 2}}

	statements := 0
	count := func(*gorm.DB) { statements++ }
	callbacks := tn.db.Callback()
	for name, register := range map[string]func() error{
		"create": func() error { return callbacks.Create().Before("gorm:create").Register("test:count", count) },
		"query":  func() error { return callbacks.Query().Before("gorm:query").Register("test:count", count) },
		"update": func() error { return callbacks.Update().Before("gorm:update").Register("test:count", count) },
		"delete": func() error { return callbacks.Delete().Before("gorm:delete").Register("test:count", count) },
		"row":    func() error { return callbacks.Row().Before("gorm:row").Register("test:count", count) },
		"raw":    func() error { return callbacks.Raw().Before("gorm:raw").Register("test:count", count) },
	} {
		if regErr := register(); regErr != nil {
			t.Fatalf("register the %s callback: %v", name, regErr)
		}
	}
	for name, write := range map[string]func(context.Context, *gorm.DB) error{
		"AddPlanBatch": func(ctx context.Context, tx *gorm.DB) error {
			_, addErr := s.AddPlanBatch(ctx, tx, repeated)
			return addErr
		},
		"PutPlanBatch": func(ctx context.Context, tx *gorm.DB) error { return s.PutPlanBatch(ctx, tx, repeated) },
	} {
		statements = 0
		writeErr := s.Transact(tn.first, write)
		if !errors.Is(writeErr, ErrInvalid) || !strings.Contains(writeErr.Error(), "BatchMember.Unit") {
			t.Errorf("%s with a repeated unit: %v, want ErrInvalid naming BatchMember.Unit", name, writeErr)
		}
		if statements != 0 {
			t.Errorf("%s with a repeated unit ran %d statements, want none", name, statements)
		}
	}
	got, err := s.PlanBatches(tn.first, nil, BatchFilter{})
	if err != nil || !sameRecord(got, []PlanBatch{stored}) {
		t.Errorf("PlanBatches after the refused writes: %+v, %v; want %+v", got, err, stored)
	}
	checkSeq(t, "after the refused writes", s, 1)
}

// TestDispatcherRunPut checks that PutDispatcherRun keeps one record per
// project, replacing the one recorded, the last run processed with it, and
// that DispatcherRuns narrows by project and tenant.
func TestDispatcherRunPut(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	first := DispatcherRun{Project: projectA, Run: "run-a1", RecordedAt: at(1)}
	second := DispatcherRun{Project: projectA, Processed: "run-a1", RecordedAt: at(2)}
	other := DispatcherRun{Project: projectB, Run: "run-b2", Processed: "run-b1", RecordedAt: at(1)}
	for _, r := range []DispatcherRun{first, other, second} {
		if err := putIn(tn.first, s, s.PutDispatcherRun, r); err != nil {
			t.Fatalf("PutDispatcherRun %s: %v", r.Run, err)
		}
	}
	read := func(projects []ids.ProjectID) []DispatcherRun {
		t.Helper()
		got, err := s.DispatcherRuns(tn.first, nil, projects)
		if err != nil {
			t.Fatalf("DispatcherRuns: %v", err)
		}
		return got
	}
	if got := read(nil); !sameRecord(got, []DispatcherRun{second, other}) {
		t.Errorf("DispatcherRuns: %+v, want the replaced record of project a and the record of project b", got)
	}
	if got := read([]ids.ProjectID{projectB}); !sameRecord(got, []DispatcherRun{other}) {
		t.Errorf("DispatcherRuns of project b: %+v, want %+v", got, other)
	}
	if got, err := s.DispatcherRuns(tn.second, nil, nil); err != nil || len(got) != 0 {
		t.Errorf("DispatcherRuns of the other tenant: %+v, %v; want none", got, err)
	}
	checkSeq(t, "after three puts", s, 3)
	if err := s.PutDispatcherRun(tn.first, nil, first); !errors.Is(err, ErrOutsideTransact) {
		t.Errorf("PutDispatcherRun outside Transact: %v, want ErrOutsideTransact", err)
	}
}

// TestDispatcherRunWritesValidate checks that PutDispatcherRun refuses a
// record without Project, naming the field and writing nothing.
func TestDispatcherRunWritesValidate(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	for _, c := range missing(s.PutDispatcherRun, DispatcherRun{Project: projectA, Run: "run-a1", RecordedAt: at(1)}, "Project") {
		if err := s.Transact(tn.first, c.write); !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), c.field) {
			t.Errorf("%s: %v, want ErrInvalid naming it", c.field, err)
		}
	}
	checkSeq(t, "after the refused writes", s, 0)
}
