package store

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

func projectUnit(project ids.ProjectID, unit ids.ItemID) string {
	return string(project) + "/" + string(unit)
}

// TestUnitSideBatchReads checks the filters and orders of the reads of plan
// batches with their members, the dispatcher queue, branch faults and the
// records kept per unit.
func TestUnitSideBatchReads(t *testing.T) {
	tn := openTenants(t)
	ctx, s := tn.first, newStore(t, tn.db)
	member := func(project ids.ProjectID, batch int64, unit ids.ItemID, version int) *batchMemberRow {
		return &batchMemberRow{ProjectID: project, BatchNo: batch, BatchMember: BatchMember{Unit: unit, Version: version}}
	}
	seed(t, tn.db.WithContext(ctx),
		&planBatchRow{PlanBatch: PlanBatch{Project: projectA, No: 2}},
		&planBatchRow{PlanBatch: PlanBatch{Project: projectA, No: 1, SettledAt: ptr(at(5))}},
		&planBatchRow{PlanBatch: PlanBatch{Project: projectB, No: 1}},
		&planBatchRow{PlanBatch: PlanBatch{Project: projectA, No: 3}},
		member(projectA, 2, "unit-c", 1),
		member(projectA, 2, "unit-a", 3),
		member(projectA, 1, "unit-d", 2),
		member(projectB, 1, "unit-b", 1),
		&dispatchEntryRow{DispatchEntry: DispatchEntry{Project: projectA, No: 3}},
		&dispatchEntryRow{DispatchEntry: DispatchEntry{Project: projectA, No: 1, StartedAt: ptr(at(1)), SettledAt: ptr(at(2))}},
		&dispatchEntryRow{DispatchEntry: DispatchEntry{Project: projectA, No: 2, StartedAt: ptr(at(3))}},
		&dispatchEntryRow{DispatchEntry: DispatchEntry{Project: projectB, No: 1}},
		&branchFaultRow{BranchFault: BranchFault{Project: projectB, TargetBranch: "main"}},
		&branchFaultRow{BranchFault: BranchFault{Project: projectA, TargetBranch: "release"}},
		&branchFaultRow{BranchFault: BranchFault{Project: projectA, TargetBranch: "main"}},
	)
	for _, u := range []struct {
		project ids.ProjectID
		unit    ids.ItemID
	}{{projectA, "unit-c"}, {projectB, "unit-b"}, {projectA, "unit-a"}} {
		seed(t, tn.db.WithContext(ctx),
			&trainUnitRow{TrainUnit: TrainUnit{Project: u.project, Unit: u.unit}},
			&worktreeRow{Worktree: Worktree{Project: u.project, Unit: u.unit}},
			&unitRecordRow{UnitRecord: UnitRecord{Project: u.project, Unit: u.unit}},
		)
	}
	seed(t, tn.db.WithContext(ctx),
		&trainReportRow{TrainReport: TrainReport{Project: projectA, No: 2, Unit: "unit-c"}},
		&trainReportRow{TrainReport: TrainReport{Project: projectA, No: 1, Unit: "unit-a"}},
		&trainReportRow{TrainReport: TrainReport{Project: projectB, No: 1, Unit: "unit-b"}},
		&trainReportRow{TrainReport: TrainReport{Project: projectA, No: 3, Unit: "unit-c"}},
		&holdMarkRow{HoldMark: HoldMark{Project: projectA, Unit: "unit-a", Hold: "hold-c"}},
		&holdMarkRow{HoldMark: HoldMark{Project: projectA, Unit: "unit-c", Hold: "hold-a"}},
		&holdMarkRow{HoldMark: HoldMark{Project: projectB, Unit: "unit-b", Hold: "hold-b"}},
		&holdMarkRow{HoldMark: HoldMark{Project: projectA, Unit: "unit-a", Hold: "hold-d"}},
	)

	batch := func(b PlanBatch) string {
		var out strings.Builder
		out.WriteString(projectNo(b.Project, b.No))
		for _, m := range b.Members {
			fmt.Fprintf(&out, " %s:%d", m.Unit, m.Version)
		}
		return out.String()
	}
	checkFilters(t, ctx, s.PlanBatches, batch, []filterCase[BatchFilter]{
		{"every batch", BatchFilter{}, []string{"project-a/1 unit-d:2", "project-a/2 unit-c:1 unit-a:3", "project-a/3", "project-b/1 unit-b:1"}},
		{"one unit", BatchFilter{Units: []ids.ItemID{"unit-a"}}, []string{"project-a/2 unit-c:1 unit-a:3"}},
		{"units", BatchFilter{Units: []ids.ItemID{"unit-d", "unit-b"}}, []string{"project-a/1 unit-d:2", "project-b/1 unit-b:1"}},
		{"empty unit list", BatchFilter{Units: []ids.ItemID{}}, nil},
		{"open", BatchFilter{OpenOnly: true}, []string{"project-a/2 unit-c:1 unit-a:3", "project-a/3", "project-b/1 unit-b:1"}},
		{"one project", BatchFilter{Projects: []ids.ProjectID{projectB}}, []string{"project-b/1 unit-b:1"}},
		{
			"project, units and open",
			BatchFilter{Projects: []ids.ProjectID{projectA}, Units: []ids.ItemID{"unit-a", "unit-d"}, OpenOnly: true},
			[]string{"project-a/2 unit-c:1 unit-a:3"},
		},
	})
	checkFilters(t, ctx, s.DispatchEntries, func(e DispatchEntry) string { return projectNo(e.Project, e.No) }, []filterCase[DispatchFilter]{
		{"every entry", DispatchFilter{}, []string{"project-a/1", "project-a/2", "project-a/3", "project-b/1"}},
		{"open", DispatchFilter{OpenOnly: true}, []string{"project-a/2", "project-a/3", "project-b/1"}},
		{"one project", DispatchFilter{Projects: []ids.ProjectID{projectB}}, []string{"project-b/1"}},
	})
	checkFilters(t, ctx, s.BranchFaults, func(f BranchFault) string { return string(f.Project) + "/" + f.TargetBranch },
		[]filterCase[[]ids.ProjectID]{
			{"every project", nil, []string{"project-a/main", "project-a/release", "project-b/main"}},
			{"one project", []ids.ProjectID{projectA}, []string{"project-a/main", "project-a/release"}},
			{"service level", []ids.ProjectID{""}, nil},
		})

	unitCases := []filterCase[UnitFilter]{
		{"every unit", UnitFilter{}, []string{"project-a/unit-a", "project-a/unit-c", "project-b/unit-b"}},
		{"one project", UnitFilter{Projects: []ids.ProjectID{projectA}}, []string{"project-a/unit-a", "project-a/unit-c"}},
		{"units", UnitFilter{Units: []ids.ItemID{"unit-b", "unit-c"}}, []string{"project-a/unit-c", "project-b/unit-b"}},
		{"project and unit", UnitFilter{Projects: []ids.ProjectID{projectB}, Units: []ids.ItemID{"unit-c"}}, nil},
		{"service level", UnitFilter{Projects: []ids.ProjectID{""}}, nil},
		{"empty unit list", UnitFilter{Units: []ids.ItemID{}}, nil},
	}
	checkFilters(t, ctx, s.TrainUnits, func(u TrainUnit) string { return projectUnit(u.Project, u.Unit) }, unitCases)
	checkFilters(t, ctx, s.Worktrees, func(w Worktree) string { return projectUnit(w.Project, w.Unit) }, unitCases)
	checkFilters(t, ctx, s.UnitRecords, func(r UnitRecord) string { return projectUnit(r.Project, r.Unit) }, unitCases)
	checkFilters(t, ctx, s.TrainReports, func(r TrainReport) string { return projectNo(r.Project, r.No) + " " + string(r.Unit) },
		[]filterCase[UnitFilter]{
			{"every report", UnitFilter{}, []string{"project-a/1 unit-a", "project-a/2 unit-c", "project-a/3 unit-c", "project-b/1 unit-b"}},
			{"one unit", UnitFilter{Units: []ids.ItemID{"unit-c"}}, []string{"project-a/2 unit-c", "project-a/3 unit-c"}},
			{"one project", UnitFilter{Projects: []ids.ProjectID{projectB}}, []string{"project-b/1 unit-b"}},
		})
	checkFilters(t, ctx, s.HoldMarks, func(m HoldMark) string { return projectUnit(m.Project, m.Unit) + "/" + m.Hold },
		[]filterCase[HoldMarkFilter]{
			{"every mark", HoldMarkFilter{}, []string{
				"project-a/unit-a/hold-c", "project-a/unit-a/hold-d", "project-a/unit-c/hold-a", "project-b/unit-b/hold-b",
			}},
			{"one unit", HoldMarkFilter{UnitFilter: UnitFilter{Units: []ids.ItemID{"unit-a"}}}, []string{"project-a/unit-a/hold-c", "project-a/unit-a/hold-d"}},
			{"holds", HoldMarkFilter{Holds: []string{"hold-a", "hold-b"}}, []string{"project-a/unit-c/hold-a", "project-b/unit-b/hold-b"}},
			{"project and hold", HoldMarkFilter{UnitFilter: UnitFilter{Projects: []ids.ProjectID{projectA}}, Holds: []string{"hold-b"}}, nil},
		})
}

// TestBatchReadsOneStatement checks that reading the records of 50 units of two
// projects by their ids returns the records of exactly those units and issues
// one statement per table.
func TestBatchReadsOneStatement(t *testing.T) {
	tn := openTenants(t)
	ctx, s := tn.first, newStore(t, tn.db)
	var (
		units      []ids.ItemID
		objects    []Object
		trainUnits []trainUnitRow
		reports    []trainReportRow
		worktrees  []worktreeRow
		records    []unitRecordRow
		marks      []holdMarkRow
		members    []batchMemberRow
		actions    []actionRow
		items      []queueItemRow
	)
	// 51 units, named in the reverse of their order, alternating between the
	// projects; the last is not read and is in no batch.
	for i := range 51 {
		project := []ids.ProjectID{projectA, projectB}[i%2]
		unit := ids.ItemID(fmt.Sprintf("unit-%02d", 50-i))
		object := unitObject(string(unit))
		no := int64(i/2 + 1)
		if i < 50 {
			units, objects = append(units, unit), append(objects, object)
			members = append(members, batchMemberRow{ProjectID: project, BatchNo: 1, BatchMember: BatchMember{Unit: unit}})
		}
		trainUnits = append(trainUnits, trainUnitRow{TrainUnit: TrainUnit{Project: project, Unit: unit}})
		reports = append(reports, trainReportRow{TrainReport: TrainReport{Project: project, No: no, Unit: unit}})
		worktrees = append(worktrees, worktreeRow{Worktree: Worktree{Project: project, Unit: unit}})
		records = append(records, unitRecordRow{UnitRecord: UnitRecord{Project: project, Unit: unit}})
		marks = append(marks, holdMarkRow{HoldMark: HoldMark{Project: project, Unit: unit, Hold: "hold-" + string(unit)}})
		actions = append(actions, actionRow{Action: Action{
			Key: ids.IdempotencyKey("act-" + unit), Seq: int64(i + 1), Project: project, Kind: "notify", Object: object, Status: "pending",
		}})
		items = append(items, queueItemRow{QueueItem: QueueItem{Project: project, No: no, Owner: object, Box: "queue", Kind: "review"}})
	}
	seed(t, tn.db.WithContext(ctx),
		&planBatchRow{PlanBatch: PlanBatch{Project: projectA, No: 1}}, &planBatchRow{PlanBatch: PlanBatch{Project: projectB, No: 1}},
		&members, &trainUnits, &reports, &worktrees, &records, &marks, &actions, &items)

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

	filter := UnitFilter{Projects: []ids.ProjectID{projectA, projectB}, Units: units}
	for _, c := range []struct {
		name   string
		read   func() ([]ids.ItemID, error)
		tables []string
	}{
		{"TrainUnits", func() ([]ids.ItemID, error) {
			recs, err := s.TrainUnits(ctx, nil, filter)
			return unitsOf(recs, func(r TrainUnit) ids.ItemID { return r.Unit }), err
		}, []string{"flow_train_units"}},
		{"TrainReports", func() ([]ids.ItemID, error) {
			recs, err := s.TrainReports(ctx, nil, filter)
			return unitsOf(recs, func(r TrainReport) ids.ItemID { return r.Unit }), err
		}, []string{"flow_train_reports"}},
		{"Worktrees", func() ([]ids.ItemID, error) {
			recs, err := s.Worktrees(ctx, nil, filter)
			return unitsOf(recs, func(r Worktree) ids.ItemID { return r.Unit }), err
		}, []string{"flow_worktrees"}},
		{"UnitRecords", func() ([]ids.ItemID, error) {
			recs, err := s.UnitRecords(ctx, nil, filter)
			return unitsOf(recs, func(r UnitRecord) ids.ItemID { return r.Unit }), err
		}, []string{"flow_unit_records"}},
		{"HoldMarks", func() ([]ids.ItemID, error) {
			recs, err := s.HoldMarks(ctx, nil, HoldMarkFilter{UnitFilter: filter})
			return unitsOf(recs, func(r HoldMark) ids.ItemID { return r.Unit }), err
		}, []string{"flow_hold_marks"}},
		{"PlanBatches", func() ([]ids.ItemID, error) {
			batches, err := s.PlanBatches(ctx, nil, BatchFilter{Projects: filter.Projects, Units: units})
			var out []ids.ItemID
			for _, b := range batches {
				out = append(out, unitsOf(b.Members, func(m BatchMember) ids.ItemID { return m.Unit })...)
			}
			return out, err
		}, []string{"flow_plan_batch_members", "flow_plan_batches"}},
		{"Actions", func() ([]ids.ItemID, error) {
			recs, err := s.Actions(ctx, nil, ActionFilter{Projects: filter.Projects, Objects: objects})
			return unitsOf(recs, func(a Action) ids.ItemID { return ids.ItemID(a.Object.ID) }), err
		}, []string{"flow_actions"}},
		{"QueueItems", func() ([]ids.ItemID, error) {
			recs, err := s.QueueItems(ctx, nil, QueueFilter{Projects: filter.Projects, Owners: objects})
			return unitsOf(recs, func(q QueueItem) ids.ItemID { return ids.ItemID(q.Owner.ID) }), err
		}, []string{"flow_queue_items"}},
	} {
		clear(statements)
		got, err := c.read()
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		slices.Sort(got)
		if want := slices.Sorted(slices.Values(units)); !slices.Equal(got, want) {
			t.Errorf("%s returned the records of %d units %v, want those of the %d units read", c.name, len(got), got, len(want))
		}
		tables := slices.Sorted(maps.Keys(statements))
		if !slices.Equal(tables, c.tables) || slices.ContainsFunc(tables, func(table string) bool { return statements[table] != 1 }) {
			t.Errorf("%s issued statements %v, want one on each of %v", c.name, statements, c.tables)
		}
	}
}

func unitsOf[Rec any](recs []Rec, unit func(Rec) ids.ItemID) []ids.ItemID {
	out := make([]ids.ItemID, len(recs))
	for i, r := range recs {
		out[i] = unit(r)
	}
	return out
}
