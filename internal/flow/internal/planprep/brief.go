package planprep

import (
	"context"
	"fmt"
	"slices"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Materials are the files a collation reads, every copy already checked
// against its digest.
type Materials struct {
	// Entry is the number of the dispatcher queue entry the collation is for.
	Entry int64
	// Versions are the plan versions of the batches, in the order of the
	// batches and of their members.
	Versions []VersionFile
	// InterfaceLists are the current interface lists of the tasks that have
	// a unit that has not ended.
	InterfaceLists []VersionFile
	// Plans are the current plans of the units that have not ended and whose
	// task has no interface list.
	Plans []VersionFile
}

// VersionFile is the copy of one version of a unit's plan or a task's
// interface list.
type VersionFile struct {
	Item    ids.ItemID
	Version int
	Path    string
	Digest  string
}

// CollationBrief gathers the materials of a collation for the queue entry
// entry: the versions of batches, the current interface list of each task
// with a unit of project that has not ended, and the current plan of each
// such unit whose task has none. Every copy is checked with VerifyCopy, and
// the first that fails ends the brief with VerifyCopy's error: one wrapping
// ErrCopyMismatch for a changed or missing copy, any other read error as it is.
func CollationBrief(ctx context.Context, tx *gorm.DB, ledger port.LedgerReader, files Files, project ids.ProjectID, entry int64, batches []core.Batch) (Materials, error) {
	m := Materials{Entry: entry}
	versions, err := batchVersions(ctx, tx, ledger, batches)
	if err != nil {
		return Materials{}, err
	}
	if m.Versions, err = verified(ctx, files, project, versions); err != nil {
		return Materials{}, err
	}
	lists, plans, err := currentCopies(ctx, tx, ledger, project)
	if err != nil {
		return Materials{}, err
	}
	if m.InterfaceLists, err = verified(ctx, files, project, lists); err != nil {
		return Materials{}, err
	}
	if m.Plans, err = verified(ctx, files, project, plans); err != nil {
		return Materials{}, err
	}
	return m, nil
}

// pending is a version to verify and list.
type pending struct {
	item ids.ItemID
	v    port.PlanVersion
}

func verified(ctx context.Context, files Files, project ids.ProjectID, ps []pending) ([]VersionFile, error) {
	var out []VersionFile
	for _, p := range ps {
		if err := VerifyCopy(ctx, files, project, p.v); err != nil {
			return nil, err
		}
		out = append(out, VersionFile{Item: p.item, Version: p.v.Version, Path: p.v.CopyPath, Digest: p.v.Digest})
	}
	return out, nil
}

func versionOf(versions []port.PlanVersion, n int) (port.PlanVersion, bool) {
	i := slices.IndexFunc(versions, func(v port.PlanVersion) bool { return v.Version == n })
	if i < 0 {
		return port.PlanVersion{}, false
	}
	return versions[i], true
}

// batchVersions resolves the members of batches to their versions, in order.
func batchVersions(ctx context.Context, tx *gorm.DB, ledger port.LedgerReader, batches []core.Batch) ([]pending, error) {
	var units []ids.ItemID
	for _, b := range batches {
		for _, m := range b.Members {
			units = append(units, m.Unit)
		}
	}
	if len(units) == 0 {
		return nil, nil
	}
	want := slices.Clone(units)
	slices.Sort(want)
	want = slices.Compact(want)
	got, err := ledger.Units(ctx, tx, want)
	if err != nil {
		return nil, failure("read the units of the batches", err)
	}
	if len(got) != len(want) {
		return nil, fmt.Errorf("%w: the ledger answered %d of %d units", core.ErrInvalid, len(got), len(want))
	}
	byID := make(map[ids.ItemID]port.UnitValues, len(got))
	for i, u := range got {
		byID[want[i]] = u
	}
	var out []pending
	for _, b := range batches {
		for _, m := range b.Members {
			v, ok := versionOf(byID[m.Unit].Versions, m.Version)
			if !ok {
				return nil, fmt.Errorf("%w: batch %d names version %d of a unit that has none", core.ErrInvalid, b.No, m.Version)
			}
			out = append(out, pending{item: m.Unit, v: v})
		}
	}
	return out, nil
}

// currentCopies lists, for the units of project that have not ended, the
// current interface list of each task once and the current plan of each unit
// whose task has none.
func currentCopies(ctx context.Context, tx *gorm.DB, ledger port.LedgerReader, project ids.ProjectID) (lists, plans []pending, err error) {
	open, err := ledger.OpenItems(ctx, tx, project)
	if err != nil {
		return nil, nil, failure("read the open items", err)
	}
	var items []port.ItemInfo
	var units, tasks []ids.ItemID
	for _, it := range open {
		if it.Kind != port.ItemKindUnit {
			continue
		}
		items = append(items, it)
		units = append(units, it.ID)
		if !slices.Contains(tasks, it.Task) {
			tasks = append(tasks, it.Task)
		}
	}
	if len(units) == 0 {
		return nil, nil, nil
	}
	taskValues, err := ledger.Tasks(ctx, tx, tasks)
	if err != nil {
		return nil, nil, failure("read the tasks", err)
	}
	unitValues, err := ledger.Units(ctx, tx, units)
	if err != nil {
		return nil, nil, failure("read the units", err)
	}
	if len(taskValues) != len(tasks) || len(unitValues) != len(units) {
		return nil, nil, fmt.Errorf("%w: the ledger answered fewer tasks or units than asked", core.ErrInvalid)
	}
	taskList := make(map[ids.ItemID]port.PlanVersion, len(tasks))
	for i, t := range taskValues {
		if v, ok := versionOf(t.Versions, t.Current); ok && t.Current > 0 {
			taskList[tasks[i]] = v
		}
	}
	listed := make(map[ids.ItemID]bool, len(tasks))
	for i, u := range unitValues {
		task, unit := items[i].Task, items[i].ID
		if v, ok := taskList[task]; ok {
			if !listed[task] {
				listed[task] = true
				lists = append(lists, pending{item: task, v: v})
			}
			continue
		}
		if v, ok := versionOf(u.Versions, u.Current); ok && u.Current > 0 {
			plans = append(plans, pending{item: unit, v: v})
		}
	}
	return lists, plans, nil
}
