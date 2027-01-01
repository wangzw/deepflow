package planprep_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/planprep"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/flow/port/porttest"
)

const (
	unitA = ids.ItemID("unit-a")
	unitB = ids.ItemID("unit-b")
	unitC = ids.ItemID("unit-c")
	taskX = ids.ItemID("task-x")
	taskY = ids.ItemID("task-y")
)

// briefWorld is a ledger with open units and tasks and the files of their
// copies.
type briefWorld struct {
	files  *memFiles
	ledger *porttest.Ledger
}

// version makes a version whose copy exists in files.
func (w *briefWorld) version(n int, content, base string) port.PlanVersion {
	p := copyPathOf(content, base)
	w.files.data[p] = []byte(content)
	return port.PlanVersion{Version: n, CopyPath: p, Digest: digestOf(content)}
}

func newBriefWorld(open []port.ItemInfo, units map[ids.ItemID]port.UnitValues, tasks map[ids.ItemID]port.TaskValues) *briefWorld {
	w := &briefWorld{files: newFiles(nil), ledger: &porttest.Ledger{}}
	w.ledger.OpenItemsFunc = func(context.Context, *gorm.DB, ids.ProjectID) ([]port.ItemInfo, error) {
		return open, nil
	}
	w.ledger.UnitsFunc = func(_ context.Context, _ *gorm.DB, us []ids.ItemID) ([]port.UnitValues, error) {
		var out []port.UnitValues
		for _, u := range us {
			out = append(out, units[u])
		}
		return out, nil
	}
	w.ledger.TasksFunc = func(_ context.Context, _ *gorm.DB, ts []ids.ItemID) ([]port.TaskValues, error) {
		var out []port.TaskValues
		for _, t := range ts {
			out = append(out, tasks[t])
		}
		return out, nil
	}
	return w
}

func openUnit(u, task ids.ItemID) port.ItemInfo {
	return port.ItemInfo{ID: u, Kind: port.ItemKindUnit, Project: testProject, Task: task, Unit: u}
}

func openTask(t ids.ItemID) port.ItemInfo {
	return port.ItemInfo{ID: t, Kind: port.ItemKindTask, Project: testProject, Task: t}
}

func vf(item ids.ItemID, v port.PlanVersion) planprep.VersionFile {
	return planprep.VersionFile{Item: item, Version: v.Version, Path: v.CopyPath, Digest: v.Digest}
}

// TestCollationBriefOrdersVersions checks that the versions of the batches
// are listed in the order the batches and their members are given, that the
// entry number is carried, and that a version is taken from the member's
// own version number, not the current one.
func TestCollationBriefOrdersVersions(t *testing.T) {
	w := newBriefWorld(nil, nil, nil)
	a1, a2 := w.version(1, "a one", "plan.md"), w.version(2, "a two", "plan.md")
	b3 := w.version(3, "b three", "plan.md")
	c1 := w.version(1, "c one", "plan.md")
	units := map[ids.ItemID]port.UnitValues{
		unitA: {ID: unitA, Versions: []port.PlanVersion{a1, a2}, Current: 2},
		unitB: {ID: unitB, Versions: []port.PlanVersion{b3}, Current: 3},
		unitC: {ID: unitC, Versions: []port.PlanVersion{c1}, Current: 1},
	}
	w.ledger.UnitsFunc = func(_ context.Context, _ *gorm.DB, us []ids.ItemID) ([]port.UnitValues, error) {
		var out []port.UnitValues
		for _, u := range us {
			out = append(out, units[u])
		}
		return out, nil
	}
	w.ledger.OpenItemsFunc = func(context.Context, *gorm.DB, ids.ProjectID) ([]port.ItemInfo, error) { return nil, nil }
	batches := []core.Batch{
		{No: 7, Members: []flow.BatchUnit{{Unit: unitB, Version: 3}, {Unit: unitA, Version: 1}}},
		{No: 5, Members: []flow.BatchUnit{{Unit: unitC, Version: 1}}},
	}

	got, err := planprep.CollationBrief(enterTenant(t), nil, w.ledger, w.files, testProject, 42, batches)
	if err != nil {
		t.Fatal(err)
	}
	if got.Entry != 42 {
		t.Errorf("Entry = %d, want 42", got.Entry)
	}
	want := []planprep.VersionFile{vf(unitB, b3), vf(unitA, a1), vf(unitC, c1)}
	if !slices.Equal(got.Versions, want) {
		t.Errorf("Versions = %+v, want %+v", got.Versions, want)
	}

	t.Run("a version the ledger lacks", func(t *testing.T) {
		bad := []core.Batch{{No: 1, Members: []flow.BatchUnit{{Unit: unitA, Version: 9}}}}
		_, err := planprep.CollationBrief(enterTenant(t), nil, w.ledger, w.files, testProject, 1, bad)
		if !errors.Is(err, core.ErrInvalid) {
			t.Fatalf("error = %v, want core.ErrInvalid", err)
		}
	})
}

// TestCollationBriefInterfaceListsOrPlans checks that each unit that has not
// ended contributes its task's current interface list, once per task, or its
// own current plan when the task has none, and that ended units do not.
func TestCollationBriefInterfaceListsOrPlans(t *testing.T) {
	w := newBriefWorld(nil, nil, nil)
	a2 := w.version(2, "a two", "plan.md")
	b1 := w.version(1, "b one", "plan.md")
	c1 := w.version(1, "c one", "plan.md")
	x1, x2 := w.version(1, "x one", "interfaces.md"), w.version(2, "x two", "interfaces.md")
	open := []port.ItemInfo{openTask(taskX), openUnit(unitA, taskX), openUnit(unitB, taskX), openUnit(unitC, taskY), openTask(taskY)}
	units := map[ids.ItemID]port.UnitValues{
		unitA: {ID: unitA, Task: taskX, Versions: []port.PlanVersion{a2}, Current: 2},
		unitB: {ID: unitB, Task: taskX, Versions: []port.PlanVersion{b1}, Current: 1},
		unitC: {ID: unitC, Task: taskY, Versions: []port.PlanVersion{c1}, Current: 1},
	}
	tasks := map[ids.ItemID]port.TaskValues{
		taskX: {ID: taskX, Versions: []port.PlanVersion{x1, x2}, Current: 2},
		taskY: {ID: taskY},
	}
	w.ledger.OpenItemsFunc = func(context.Context, *gorm.DB, ids.ProjectID) ([]port.ItemInfo, error) { return open, nil }
	w.ledger.UnitsFunc = func(_ context.Context, _ *gorm.DB, us []ids.ItemID) ([]port.UnitValues, error) {
		var out []port.UnitValues
		for _, u := range us {
			out = append(out, units[u])
		}
		return out, nil
	}
	w.ledger.TasksFunc = func(_ context.Context, _ *gorm.DB, ts []ids.ItemID) ([]port.TaskValues, error) {
		var out []port.TaskValues
		for _, k := range ts {
			out = append(out, tasks[k])
		}
		return out, nil
	}

	got, err := planprep.CollationBrief(enterTenant(t), nil, w.ledger, w.files, testProject, 3, nil)
	if err != nil {
		t.Fatal(err)
	}
	if want := []planprep.VersionFile{vf(taskX, x2)}; !slices.Equal(got.InterfaceLists, want) {
		t.Errorf("InterfaceLists = %+v, want %+v", got.InterfaceLists, want)
	}
	if want := []planprep.VersionFile{vf(unitC, c1)}; !slices.Equal(got.Plans, want) {
		t.Errorf("Plans = %+v, want %+v", got.Plans, want)
	}
	if len(got.Versions) != 0 {
		t.Errorf("Versions = %+v, want none", got.Versions)
	}

	t.Run("nothing open", func(t *testing.T) {
		open = nil
		got, err := planprep.CollationBrief(enterTenant(t), nil, w.ledger, w.files, testProject, 3, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(got.InterfaceLists)+len(got.Plans) != 0 {
			t.Errorf("materials = %+v, want none", got)
		}
	})
}

// TestCollationBriefRefusesMismatchedCopy checks that a copy that no longer
// has its digest, in a batch version, an interface list or a plan, makes the
// brief fail with ErrCopyMismatch and hand out nothing.
func TestCollationBriefRefusesMismatchedCopy(t *testing.T) {
	build := func() (*briefWorld, port.PlanVersion, port.PlanVersion, port.PlanVersion) {
		w := newBriefWorld(nil, nil, nil)
		a1 := w.version(1, "a one", "plan.md")
		c1 := w.version(1, "c one", "plan.md")
		x1 := w.version(1, "x one", "interfaces.md")
		units := map[ids.ItemID]port.UnitValues{
			unitA: {ID: unitA, Task: taskX, Versions: []port.PlanVersion{a1}, Current: 1},
			unitC: {ID: unitC, Task: taskY, Versions: []port.PlanVersion{c1}, Current: 1},
		}
		tasks := map[ids.ItemID]port.TaskValues{
			taskX: {ID: taskX, Versions: []port.PlanVersion{x1}, Current: 1},
			taskY: {ID: taskY},
		}
		w2 := newBriefWorld([]port.ItemInfo{openUnit(unitA, taskX), openUnit(unitC, taskY)}, units, tasks)
		w2.files = w.files
		return w2, a1, c1, x1
	}
	batches := []core.Batch{{No: 1, Members: []flow.BatchUnit{{Unit: unitA, Version: 1}}}}
	for name, pick := range map[string]func(a, c, x port.PlanVersion) string{
		"batch version":  func(a, _, _ port.PlanVersion) string { return a.CopyPath },
		"plan":           func(_, c, _ port.PlanVersion) string { return c.CopyPath },
		"interface list": func(_, _, x port.PlanVersion) string { return x.CopyPath },
	} {
		t.Run(name, func(t *testing.T) {
			w, a1, c1, x1 := build()
			if _, err := planprep.CollationBrief(enterTenant(t), nil, w.ledger, w.files, testProject, 1, batches); err != nil {
				t.Fatalf("untouched copies: %v", err)
			}
			w.files.data[pick(a1, c1, x1)] = []byte("edited by a session")
			got, err := planprep.CollationBrief(enterTenant(t), nil, w.ledger, w.files, testProject, 1, batches)
			if !errors.Is(err, planprep.ErrCopyMismatch) {
				t.Fatalf("error = %v, want ErrCopyMismatch", err)
			}
			if got.Entry != 0 || len(got.Versions)+len(got.Plans)+len(got.InterfaceLists) != 0 {
				t.Errorf("materials = %+v, want none", got)
			}
		})
	}
}
