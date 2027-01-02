package store

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

func readTasks(t *testing.T, ctx context.Context, s *Store, f TaskFilter) []TaskRecord {
	t.Helper()
	got, err := s.TaskRecords(ctx, nil, f)
	if err != nil {
		t.Fatalf("TaskRecords(%+v): %v", f, err)
	}
	return got
}

// TestTaskRecordPutAndRead checks that PutTaskRecord inserts and replaces by
// task, that TaskRecords narrows by project and by task as a filter does and
// returns records by project and then task, and that a write outside Transact
// is refused.
func TestTaskRecordPutAndRead(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	rec := TaskRecord{Project: projectA, Task: "task-a", UpdatedAt: at(1)}
	returned := rec
	returned.ArchitectReturned, returned.UpdatedAt = true, at(2)
	unconcluded := returned
	unconcluded.UnconcludedRuns, unconcluded.UnconcludedMissing = []ids.RunID{"run-1", "run-2"}, "the plan is missing"
	for _, want := range []TaskRecord{rec, returned, unconcluded, returned, rec} {
		if err := putIn(tn.first, s, s.PutTaskRecord, want); err != nil {
			t.Fatalf("PutTaskRecord: %v", err)
		}
		if got := readTasks(t, tn.first, s, TaskFilter{}); !sameRecord(got, []TaskRecord{want}) {
			t.Fatalf("TaskRecords: %+v, want only %+v", got, want)
		}
	}
	if err := s.PutTaskRecord(tn.first, nil, rec); !errors.Is(err, ErrOutsideTransact) {
		t.Errorf("PutTaskRecord outside Transact: %v, want ErrOutsideTransact", err)
	}

	// Ids whose text order differs from the order they are written in.
	all := []TaskRecord{
		{Project: projectB, Task: "task-b", ArchitectReturned: true},
		{Project: projectB, Task: "task-c"},
		{Project: projectA, Task: "task-d"},
	}
	for _, r := range all {
		if err := putIn(tn.first, s, s.PutTaskRecord, r); err != nil {
			t.Fatalf("PutTaskRecord %s: %v", r.Task, err)
		}
	}
	// PutTaskRecord refuses a task without a project, so a service-level row
	// is seeded.
	seed(t, tn.db.WithContext(tn.first), &taskRecordRow{TaskRecord: TaskRecord{Task: "task-s"}})
	tasks := func(recs []TaskRecord) []ids.ItemID {
		return unitsOf(recs, func(r TaskRecord) ids.ItemID { return r.Task })
	}
	for _, c := range []struct {
		name string
		f    TaskFilter
		want []ids.ItemID
	}{
		{"no filter", TaskFilter{}, []ids.ItemID{"task-s", "task-a", "task-d", "task-b", "task-c"}},
		{"project a", TaskFilter{Projects: []ids.ProjectID{projectA}}, []ids.ItemID{"task-a", "task-d"}},
		{"service level", TaskFilter{Projects: []ids.ProjectID{""}}, []ids.ItemID{"task-s"}},
		{"no project", TaskFilter{Projects: []ids.ProjectID{}}, nil},
		{"tasks", TaskFilter{Tasks: []ids.ItemID{"task-c", "task-a", "task-none"}}, []ids.ItemID{"task-a", "task-c"}},
		{"no task", TaskFilter{Tasks: []ids.ItemID{}}, nil},
		{"project and task", TaskFilter{Projects: []ids.ProjectID{projectA}, Tasks: []ids.ItemID{"task-a", "task-b"}}, []ids.ItemID{"task-a"}},
	} {
		if got := tasks(readTasks(t, tn.first, s, c.f)); !slices.Equal(got, c.want) {
			t.Errorf("%s: tasks %v, want %v", c.name, got, c.want)
		}
	}
	got := readTasks(t, tn.first, s, TaskFilter{Tasks: []ids.ItemID{"task-b"}})
	if !sameRecord(got, []TaskRecord{all[0]}) {
		t.Errorf("TaskRecords of task-b: %+v, want %+v", got, all[0])
	}
}

// TestTaskRecordDelete checks that DeleteTaskRecord deletes the record of one
// task and no other, that deleting none leaves the change sequence alone and
// that it refuses an empty project or task.
func TestTaskRecordDelete(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	err := s.Transact(tn.first, func(ctx context.Context, tx *gorm.DB) error {
		return firstErr(
			s.PutTaskRecord(ctx, tx, TaskRecord{Project: projectA, Task: "task-b"}),
			s.PutTaskRecord(ctx, tx, TaskRecord{Project: projectA, Task: "task-a"}),
		)
	})
	if err != nil {
		t.Fatalf("writing the records: %v", err)
	}
	deleteIn := func(project ids.ProjectID, task ids.ItemID) error {
		return s.Transact(tn.first, func(ctx context.Context, tx *gorm.DB) error {
			return s.DeleteTaskRecord(ctx, tx, project, task)
		})
	}
	for _, c := range []struct {
		project ids.ProjectID
		task    ids.ItemID
	}{{projectA, "task-b"}, {projectA, "task-b"}, {projectB, "task-a"}} {
		if err := deleteIn(c.project, c.task); err != nil {
			t.Fatalf("DeleteTaskRecord %s %s: %v", c.project, c.task, err)
		}
	}
	checkSeq(t, "after the writes, one deletion and two that deleted nothing", s, 2)
	if got := readTasks(t, tn.first, s, TaskFilter{}); !sameRecord(got, []TaskRecord{{Project: projectA, Task: "task-a"}}) {
		t.Errorf("TaskRecords after deleting task-b's: %+v, want only task-a's", got)
	}
	for _, c := range []struct {
		project ids.ProjectID
		task    ids.ItemID
		field   string
	}{{"", "task-a", "project"}, {projectA, "", "task"}} {
		if err := deleteIn(c.project, c.task); !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), c.field) {
			t.Errorf("DeleteTaskRecord(%q, %q): %v, want ErrInvalid naming the %s", c.project, c.task, err, c.field)
		}
	}
	checkSeq(t, "after the refused deletions", s, 2)
}

// TestTaskRecordWritesValidate checks that a write of a task record without a
// Project or Task is refused naming the field and writes nothing.
func TestTaskRecordWritesValidate(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	for _, c := range missing(s.PutTaskRecord, TaskRecord{Project: projectA, Task: "task-a", UpdatedAt: at(1)}, "Project", "Task") {
		err := s.Transact(tn.first, c.write)
		if !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), c.field) {
			t.Errorf("%s: %v, want ErrInvalid naming it", c.field, err)
		}
	}
	checkSeq(t, "after the refused writes", s, 0)
	if got := readTasks(t, tn.first, s, TaskFilter{}); len(got) != 0 {
		t.Errorf("TaskRecords after the refused writes: %+v, want none", got)
	}
}

// TestTaskRecordBumpsOnce checks that a Transact that puts task records
// increments the change sequence once after it commits, and a rolled back one
// not at all.
func TestTaskRecordBumpsOnce(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	put := func(ctx context.Context, tx *gorm.DB, tasks ...ids.ItemID) error {
		for _, task := range tasks {
			if err := s.PutTaskRecord(ctx, tx, TaskRecord{Project: projectA, Task: task}); err != nil {
				return err
			}
		}
		return nil
	}
	err := s.Transact(tn.first, func(ctx context.Context, tx *gorm.DB) error {
		if err := put(ctx, tx, "task-a", "task-b"); err != nil {
			return err
		}
		checkSeq(t, "inside Transact", s, 0)
		return nil
	})
	if err != nil {
		t.Fatalf("Transact: %v", err)
	}
	checkSeq(t, "after the commit", s, 1)
	err = s.Transact(tn.first, func(ctx context.Context, tx *gorm.DB) error {
		return firstErr(put(ctx, tx, "task-c"), errFn)
	})
	if !errors.Is(err, errFn) {
		t.Errorf("Transact: %v, want fn's error", err)
	}
	checkSeq(t, "after the rollback", s, 1)
	if got := readTasks(t, tn.first, s, TaskFilter{Tasks: []ids.ItemID{"task-c"}}); len(got) != 0 {
		t.Errorf("TaskRecords after the rollback: %+v, want task-c's not there", got)
	}
}
