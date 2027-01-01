package store

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"testing"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// putUnits writes the engine record of each unit in its own Transact, the
// urgent mark of unit being marks[unit], for the units of project.
func putUnits(t *testing.T, ctx context.Context, s *Store, project ids.ProjectID, marks map[ids.ItemID]string) {
	t.Helper()
	for unit, branch := range marks {
		rec := UnitRecord{Project: project, Unit: unit, UrgentBranch: branch, UpdatedAt: at(1)}
		if err := putIn(ctx, s, s.PutUnitRecord, rec); err != nil {
			t.Fatalf("PutUnitRecord %s: %v", unit, err)
		}
	}
}

func readUrgent(t *testing.T, ctx context.Context, s *Store, f UrgentFilter) []UrgentUnit {
	t.Helper()
	got, err := s.UrgentUnits(ctx, nil, f)
	if err != nil {
		t.Fatalf("UrgentUnits(%+v): %v", f, err)
	}
	return got
}

func urgentText(recs []UrgentUnit) []string {
	out := make([]string, len(recs))
	for i, r := range recs {
		out[i] = fmt.Sprintf("%s/%s/%s", r.Project, r.TargetBranch, r.Unit)
	}
	return out
}

// TestUrgentUnitsRead checks which units UrgentUnits lists, how Projects and
// Branches narrow them and the order of the result.
func TestUrgentUnitsRead(t *testing.T) {
	tn := openTenants(t)
	s := newStore(t, tn.db)
	putUnits(t, tn.first, s, projectB, map[ids.ItemID]string{"unit-e": "main", "unit-f": ""})
	putUnits(t, tn.first, s, projectA, map[ids.ItemID]string{"unit-c": "release", "unit-b": "main", "unit-d": "", "unit-a": "main"})
	for _, c := range []struct {
		name string
		f    UrgentFilter
		want []string
	}{
		{"no filter", UrgentFilter{}, []string{"project-a/main/unit-a", "project-a/main/unit-b", "project-a/release/unit-c", "project-b/main/unit-e"}},
		{"project b", UrgentFilter{Projects: []ids.ProjectID{projectB}}, []string{"project-b/main/unit-e"}},
		{"branch main", UrgentFilter{Branches: []string{"main"}}, []string{"project-a/main/unit-a", "project-a/main/unit-b", "project-b/main/unit-e"}},
		{"project a and release", UrgentFilter{Projects: []ids.ProjectID{projectA}, Branches: []string{"release"}}, []string{"project-a/release/unit-c"}},
		{"no project", UrgentFilter{Projects: []ids.ProjectID{}}, []string{}},
		{"no branch", UrgentFilter{Branches: []string{}}, []string{}},
		{"an unmarked branch", UrgentFilter{Branches: []string{""}}, []string{}},
	} {
		if got := urgentText(readUrgent(t, tn.first, s, c.f)); !slices.Equal(got, c.want) {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
	got := readUrgent(t, tn.first, s, UrgentFilter{Projects: []ids.ProjectID{projectB}})
	if want := []UrgentUnit{{Project: projectB, Unit: "unit-e", TargetBranch: "main"}}; !sameRecord(got, want) {
		t.Errorf("UrgentUnits of project b: %+v, want %+v", got, want)
	}
}

// TestUrgentMarkLifecycle checks that a unit is listed while its engine record
// carries a mark, under the branch the last write names, and is not listed
// once a later write clears the mark or its records are deleted.
func TestUrgentMarkLifecycle(t *testing.T) {
	tn := openTenants(t)
	s := newStore(t, tn.db)
	check := func(when string, want ...string) {
		t.Helper()
		if got := urgentText(readUrgent(t, tn.first, s, UrgentFilter{})); !slices.Equal(got, append([]string{}, want...)) {
			t.Errorf("%s: %v, want %v", when, got, want)
		}
	}
	put := func(unit ids.ItemID, branch string) {
		t.Helper()
		putUnits(t, tn.first, s, projectA, map[ids.ItemID]string{unit: branch})
	}
	put("unit-a", "main")
	put("unit-b", "main")
	check("after marking both", "project-a/main/unit-a", "project-a/main/unit-b")
	put("unit-a", "")
	check("after clearing unit-a's mark", "project-a/main/unit-b")
	put("unit-b", "release")
	check("after moving unit-b to release", "project-a/release/unit-b")
	err := s.Transact(tn.first, func(ctx context.Context, tx *gorm.DB) error {
		return s.DeleteUnitRecords(ctx, tx, projectA, "unit-b")
	})
	if err != nil {
		t.Fatalf("DeleteUnitRecords: %v", err)
	}
	check("after deleting unit-b's records")
}

// TestTaskRecordsOneStatement checks that reading 50 tasks of two projects by
// their ids returns exactly those tasks with one statement, and that
// UrgentUnits is one statement for the units of both.
func TestTaskRecordsOneStatement(t *testing.T) {
	tn := openTenants(t)
	ctx, s := tn.first, newStore(t, tn.db)
	var (
		tasks []ids.ItemID
		rows  []taskRecordRow
		units []unitRecordRow
	)
	// 51 tasks, named in the reverse of their order, alternating between the
	// projects; the last is not read.
	for i := range 51 {
		project := []ids.ProjectID{projectA, projectB}[i%2]
		task := ids.ItemID(fmt.Sprintf("task-%02d", 50-i))
		if i < 50 {
			tasks = append(tasks, task)
		}
		rows = append(rows, taskRecordRow{TaskRecord: TaskRecord{Project: project, Task: task}})
		units = append(units, unitRecordRow{UnitRecord: UnitRecord{Project: project, Unit: task, UrgentBranch: "main"}})
	}
	seed(t, tn.db.WithContext(ctx), &rows, &units)

	statements := map[string]int{}
	countStatement := func(db *gorm.DB) {
		if !db.DryRun {
			statements[db.Statement.Table]++
		}
	}
	if err := tn.db.Callback().Query().After("gorm:query").Register("test:statements", countStatement); err != nil {
		t.Fatalf("register the query callback: %v", err)
	}
	if err := tn.db.Callback().Row().After("gorm:row").Register("test:statements", countStatement); err != nil {
		t.Fatalf("register the row callback: %v", err)
	}

	got, err := s.TaskRecords(ctx, nil, TaskFilter{Projects: []ids.ProjectID{projectA, projectB}, Tasks: tasks})
	if err != nil {
		t.Fatalf("TaskRecords: %v", err)
	}
	gotTasks := unitsOf(got, func(r TaskRecord) ids.ItemID { return r.Task })
	slices.Sort(gotTasks)
	if want := slices.Sorted(slices.Values(tasks)); !slices.Equal(gotTasks, want) {
		t.Errorf("TaskRecords returned %d tasks %v, want the %d tasks read", len(gotTasks), gotTasks, len(want))
	}
	if want := map[string]int{"flow_task_records": 1}; !maps.Equal(statements, want) {
		t.Errorf("TaskRecords issued statements %v, want %v", statements, want)
	}

	clear(statements)
	urgent, err := s.UrgentUnits(ctx, nil, UrgentFilter{Projects: []ids.ProjectID{projectA, projectB}, Branches: []string{"main"}})
	if err != nil || len(urgent) != 51 {
		t.Errorf("UrgentUnits returned %d units, %v, want 51", len(urgent), err)
	}
	if want := map[string]int{"flow_unit_records": 1}; !maps.Equal(statements, want) {
		t.Errorf("UrgentUnits issued statements %v, want %v", statements, want)
	}
}

// TestTaskSideTenantScoped checks that the task record and urgent unit reads
// and writes see only their tenant's rows and refuse a context without one.
func TestTaskSideTenantScoped(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	rec := TaskRecord{Project: projectA, Task: "task-a", ArchitectReturned: true}
	if err := putIn(tn.first, s, s.PutTaskRecord, rec); err != nil {
		t.Fatalf("PutTaskRecord in the first tenant: %v", err)
	}
	putUnits(t, tn.first, s, projectA, map[ids.ItemID]string{"unit-a": "main"})
	if got := readTasks(t, tn.second, s, TaskFilter{}); len(got) != 0 {
		t.Errorf("TaskRecords of the second tenant: %+v, want none", got)
	}
	if got := readUrgent(t, tn.second, s, UrgentFilter{}); len(got) != 0 {
		t.Errorf("UrgentUnits of the second tenant: %+v, want none", got)
	}

	other := rec
	other.ArchitectReturned = false
	if err := putIn(tn.second, s, s.PutTaskRecord, other); err != nil {
		t.Fatalf("PutTaskRecord of the same task in the second tenant: %v", err)
	}
	putUnits(t, tn.second, s, projectA, map[ids.ItemID]string{"unit-a": "release"})
	if got := readTasks(t, tn.first, s, TaskFilter{}); !sameRecord(got, []TaskRecord{rec}) {
		t.Errorf("TaskRecords of the first tenant: %+v, want %+v", got, rec)
	}
	if got := readTasks(t, tn.second, s, TaskFilter{}); !sameRecord(got, []TaskRecord{other}) {
		t.Errorf("TaskRecords of the second tenant: %+v, want %+v", got, other)
	}
	for ctx, want := range map[context.Context]string{tn.first: "project-a/main/unit-a", tn.second: "project-a/release/unit-a"} {
		if got := urgentText(readUrgent(t, ctx, s, UrgentFilter{})); !slices.Equal(got, []string{want}) {
			t.Errorf("UrgentUnits: %v, want %v", got, want)
		}
	}

	err := s.Transact(tn.second, func(ctx context.Context, tx *gorm.DB) error {
		return s.DeleteTaskRecord(ctx, tx, projectA, "task-a")
	})
	if err != nil {
		t.Fatalf("DeleteTaskRecord in the second tenant: %v", err)
	}
	if got := readTasks(t, tn.first, s, TaskFilter{}); !sameRecord(got, []TaskRecord{rec}) {
		t.Errorf("TaskRecords of the first tenant after the second deleted its own: %+v, want %+v", got, rec)
	}

	if _, err := s.TaskRecords(t.Context(), nil, TaskFilter{}); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("TaskRecords without a tenant: %v, want tenant.ErrNoTenantInContext", err)
	}
	if _, err := s.UrgentUnits(t.Context(), nil, UrgentFilter{}); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("UrgentUnits without a tenant: %v, want tenant.ErrNoTenantInContext", err)
	}
}
