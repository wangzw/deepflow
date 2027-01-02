package store

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// TestTrainUnitAndReports checks that PutTrainUnit and PutTrainReport insert
// and replace by key, that handed dependencies, priority and urgency
// round-trip, and that inapplicable answers accumulate over replacements.
func TestTrainUnitAndReports(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	unit := TrainUnit{
		Project: projectA, Unit: "unit-c", Approval: "approval-a", HandedAt: at(1), HandedPriority: "high", HandedUrgent: true,
		HandedDependencies: []DependencyRef{
			{Kind: "dependency", Waiting: "unit-c", Counterpart: "unit-b", Until: "landed", Blocks: "board"},
			{Kind: "dependency", Waiting: "unit-c", Counterpart: "unit-a", Until: "approved", Blocks: "board"},
		},
		WorktreeOwner: "engine", UpdatedAt: at(1),
	}
	changed := unit
	changed.HandedPriority, changed.HandedUrgent, changed.HandedDependencies = "normal", false, nil
	changed.Hold, changed.Unboard, changed.UnboardFor, changed.Rework, changed.ReworkReport = "asked", "asked", "rework", true, 7
	changed.WorktreeOwner, changed.UpdatedAt = "train", at(2)
	for _, want := range []TrainUnit{unit, changed} {
		if err := putIn(tn.first, s, s.PutTrainUnit, want); err != nil {
			t.Fatalf("PutTrainUnit: %v", err)
		}
		got, err := s.TrainUnits(tn.first, nil, UnitFilter{})
		if err != nil || !sameRecord(got, []TrainUnit{want}) {
			t.Fatalf("TrainUnits: %+v, %v; want %+v", got, err, want)
		}
	}
	report := TrainReport{
		Project: projectA, Unit: "unit-c", No: 7, Kind: "board question", Segment: "seg-a", Step: "received",
		Payload: json.RawMessage(`{"question":"rebase?"}`), Counted: true, ReceivedAt: at(1),
	}
	first := InapplicableAnswer{At: at(2), Reason: "stale", Answer: json.RawMessage(`{"rebase":true}`)}
	second := InapplicableAnswer{At: at(3), Reason: "segment gone"}
	answered := report
	answered.Step, answered.Answer, answered.AnsweredAt = "answered", json.RawMessage(`{"rebase":false}`), ptr(at(4))
	answered.Inapplicable = []InapplicableAnswer{first}
	again := answered
	again.Inapplicable = []InapplicableAnswer{first, second}
	for _, want := range []TrainReport{report, answered, again} {
		if err := putIn(tn.first, s, s.PutTrainReport, want); err != nil {
			t.Fatalf("PutTrainReport %s: %v", want.Step, err)
		}
		got, err := s.TrainReports(tn.first, nil, UnitFilter{Units: []ids.ItemID{"unit-c"}})
		if err != nil || !sameRecord(got, []TrainReport{want}) {
			t.Fatalf("TrainReports: %+v, %v; want %+v", got, err, want)
		}
	}
	checkSeq(t, "after five puts", s, 5)
}

// TestTrainUnitRequestersAndDependencies checks that PutTrainUnit stores every
// party that asked for the unboarding and every part of each handed
// dependency, and that a replacement without them reads back none.
func TestTrainUnitRequestersAndDependencies(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	unit := TrainUnit{
		Project: projectA, Unit: "unit-c", HandedAt: at(1), Unboard: "asked", UnboardFor: "cancel",
		UnboardBy: []string{"user", "architect"},
		HandedDependencies: []DependencyRef{
			{Kind: "dependency", Waiting: "unit-c", Counterpart: "unit-b", Until: "landed", Blocks: "board"},
			{Kind: "wait", Waiting: "unit-c", Counterpart: "unit-a", Until: "approved", Blocks: "start"},
		},
		UpdatedAt: at(1),
	}
	cleared := unit
	cleared.Unboard, cleared.UnboardFor, cleared.UnboardBy, cleared.HandedDependencies = "", "", nil, nil
	for _, want := range []TrainUnit{unit, cleared} {
		if err := putIn(tn.first, s, s.PutTrainUnit, want); err != nil {
			t.Fatalf("PutTrainUnit: %v", err)
		}
		got, err := s.TrainUnits(tn.first, nil, UnitFilter{Units: []ids.ItemID{"unit-c"}})
		if err != nil || !sameRecord(got, []TrainUnit{want}) {
			t.Fatalf("TrainUnits: %+v, %v; want %+v", got, err, want)
		}
	}
}

// TestTrainReportReasonAndRelated checks that PutTrainReport stores train's
// reason for a report and whether the report was found related to the unit.
func TestTrainReportReasonAndRelated(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	report := TrainReport{
		Project: projectA, Unit: "unit-c", No: 7, Kind: "board question", Reason: "rebase-conflict", Step: "received",
		ReceivedAt: at(1),
	}
	related := report
	related.Step, related.Related = "handed", true
	for _, want := range []TrainReport{report, related} {
		if err := putIn(tn.first, s, s.PutTrainReport, want); err != nil {
			t.Fatalf("PutTrainReport %s: %v", want.Step, err)
		}
		got, err := s.TrainReports(tn.first, nil, UnitFilter{Units: []ids.ItemID{"unit-c"}})
		if err != nil || !sameRecord(got, []TrainReport{want}) {
			t.Fatalf("TrainReports: %+v, %v; want %+v", got, err, want)
		}
	}
}

// TestWorktreePut checks that PutWorktree inserts a unit's worktree and
// replaces it.
func TestWorktreePut(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	wt := Worktree{Project: projectA, Unit: "unit-c", Needed: true, ChangesCode: true, RequestedBy: "plan", UpdatedAt: at(1)}
	ready := wt
	ready.Ready, ready.Path, ready.Branch, ready.StartCommit = true, "worktrees/unit-c", "task/unit-c", "abc123"
	ready.StartSource, ready.StartUnit, ready.PreparedAt, ready.UpdatedAt = "unit", "unit-b", ptr(at(2)), at(2)
	rebuilt := ready
	rebuilt.Rebuild, rebuilt.Ready, rebuilt.UpdatedAt = true, false, at(3)
	for _, want := range []Worktree{wt, ready, rebuilt} {
		if err := putIn(tn.first, s, s.PutWorktree, want); err != nil {
			t.Fatalf("PutWorktree: %v", err)
		}
		got, err := s.Worktrees(tn.first, nil, UnitFilter{Projects: []ids.ProjectID{projectA}})
		if err != nil || !sameRecord(got, []Worktree{want}) {
			t.Fatalf("Worktrees: %+v, %v; want %+v", got, err, want)
		}
	}
	checkSeq(t, "after three puts", s, 3)
}

// TestUnitRecordAndHoldMarks checks that PutUnitRecord inserts and replaces a
// unit's engine record with its pending return, engine check and check
// failures, and that PutHoldMark inserts and replaces a mark by hold.
func TestUnitRecordAndHoldMarks(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	rec := UnitRecord{
		Project: projectA, Unit: "unit-c", HandedPlanVersion: 2,
		PendingReturn: &PendingReturn{Kind: "review", Run: "run-a", At: at(1)},
		EngineCheck:   &EngineCheck{Submission: "sub-a", At: at(2)},
		CheckFailures: []CheckFailure{{At: at(3), Reason: "lint"}, {At: at(4), Reason: "tests"}},
		UpdatedAt:     at(4),
	}
	changed := rec
	changed.HandedPlanVersion, changed.PendingReturn, changed.EngineCheck, changed.UpdatedAt = 3, nil, nil, at(5)
	changed.CheckFailures = append(slices.Clone(rec.CheckFailures), CheckFailure{At: at(5), Reason: "build"})
	for _, want := range []UnitRecord{rec, changed} {
		if err := putIn(tn.first, s, s.PutUnitRecord, want); err != nil {
			t.Fatalf("PutUnitRecord: %v", err)
		}
		got, err := s.UnitRecords(tn.first, nil, UnitFilter{Units: []ids.ItemID{"unit-c"}})
		if err != nil || !sameRecord(got, []UnitRecord{want}) {
			t.Fatalf("UnitRecords: %+v, %v; want %+v", got, err, want)
		}
	}
	markB := HoldMark{Project: projectA, Unit: "unit-c", Hold: "hold-b", Report: 7}
	markA := HoldMark{Project: projectA, Unit: "unit-c", Hold: "hold-a", ReReview: true}
	loop := markB
	loop.Report, loop.Loop = 0, "review"
	for _, m := range []HoldMark{markB, markA, loop} {
		if err := putIn(tn.first, s, s.PutHoldMark, m); err != nil {
			t.Fatalf("PutHoldMark %s: %v", m.Hold, err)
		}
	}
	got, err := s.HoldMarks(tn.first, nil, HoldMarkFilter{UnitFilter: UnitFilter{Units: []ids.ItemID{"unit-c"}}})
	if err != nil || !sameRecord(got, []HoldMark{markA, loop}) {
		t.Errorf("HoldMarks: %+v, %v; want hold-a and the replaced hold-b", got, err)
	}
	checkSeq(t, "after five puts", s, 5)
}

// TestUnitRecordRevisitRoundTrip checks that a unit record written with a
// revisit and a concluded review session reads back equal, that one written
// without reads back without, and that replacing the record replaces them.
func TestUnitRecordRevisitRoundTrip(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	plain := UnitRecord{Project: projectA, Unit: "unit-d", HandedPlanVersion: 1, UpdatedAt: at(1)}
	looked := plain
	looked.Revisit = &Revisit{
		Key: "revisit/unit-d", At: at(9), Run: "run-a", Submission: "sub-a",
		Resumes: 2, First: at(5), Pending: "pending-a",
	}
	looked.Concluded = "session-a"
	looked.UpdatedAt = at(2)
	taken := looked
	taken.Revisit = &Revisit{Run: "run-a", Submission: "sub-a", Resumes: 3, First: at(5)}
	taken.Concluded = "session-b"
	taken.UpdatedAt = at(3)
	for _, want := range []UnitRecord{plain, looked, taken, plain} {
		if err := putIn(tn.first, s, s.PutUnitRecord, want); err != nil {
			t.Fatalf("PutUnitRecord: %v", err)
		}
		got, err := s.UnitRecords(tn.first, nil, UnitFilter{Units: []ids.ItemID{"unit-d"}})
		if err != nil || !sameRecord(got, []UnitRecord{want}) {
			t.Fatalf("UnitRecords: %+v, %v; want %+v", got, err, want)
		}
	}
}

// TestDeleteUnitRecords checks that DeleteUnitRecords deletes the train side,
// train reports, worktree, engine record and hold marks of one unit and
// nothing of another unit, and that deleting nothing leaves the change
// sequence alone.
func TestDeleteUnitRecords(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	writeUnit := func(ctx context.Context, tx *gorm.DB, unit ids.ItemID, firstReport int64) error {
		return firstErr(
			s.PutTrainUnit(ctx, tx, TrainUnit{Project: projectA, Unit: unit, HandedAt: at(1), UpdatedAt: at(1)}),
			s.PutTrainReport(ctx, tx, TrainReport{Project: projectA, Unit: unit, No: firstReport, ReceivedAt: at(1)}),
			s.PutTrainReport(ctx, tx, TrainReport{Project: projectA, Unit: unit, No: firstReport + 1, ReceivedAt: at(1)}),
			s.PutWorktree(ctx, tx, Worktree{Project: projectA, Unit: unit, UpdatedAt: at(1)}),
			s.PutUnitRecord(ctx, tx, UnitRecord{Project: projectA, Unit: unit, UpdatedAt: at(1)}),
			s.PutHoldMark(ctx, tx, HoldMark{Project: projectA, Unit: unit, Hold: "hold-1-" + string(unit)}),
			s.PutHoldMark(ctx, tx, HoldMark{Project: projectA, Unit: unit, Hold: "hold-2-" + string(unit)}),
		)
	}
	err := s.Transact(tn.first, func(ctx context.Context, tx *gorm.DB) error {
		if err := firstErr(writeUnit(ctx, tx, "unit-b", 1), writeUnit(ctx, tx, "unit-a", 3)); err != nil {
			return err
		}
		_, err := s.AddPlanBatch(ctx, tx, PlanBatch{Project: projectA, Members: []BatchMember{{Unit: "unit-b"}}, CreatedAt: at(1)})
		return err
	})
	if err != nil {
		t.Fatalf("writing the records of unit-a and unit-b: %v", err)
	}
	deleteIn := func(project ids.ProjectID, unit ids.ItemID) error {
		return s.Transact(tn.first, func(ctx context.Context, tx *gorm.DB) error {
			return s.DeleteUnitRecords(ctx, tx, project, unit)
		})
	}
	for _, c := range []struct {
		project ids.ProjectID
		unit    ids.ItemID
	}{{projectA, "unit-b"}, {projectA, "unit-b"}, {projectB, "unit-a"}} {
		if err := deleteIn(c.project, c.unit); err != nil {
			t.Fatalf("DeleteUnitRecords %s %s: %v", c.project, c.unit, err)
		}
	}
	checkSeq(t, "after the writes, one deletion and two that deleted nothing", s, 2)
	all := UnitFilter{}
	for name, units := range map[string]func() ([]ids.ItemID, error){
		"train units":   func() ([]ids.ItemID, error) { return unitIDs(s.TrainUnits(tn.first, nil, all)) },
		"train reports": func() ([]ids.ItemID, error) { return unitIDs(s.TrainReports(tn.first, nil, all)) },
		"worktrees":     func() ([]ids.ItemID, error) { return unitIDs(s.Worktrees(tn.first, nil, all)) },
		"unit records":  func() ([]ids.ItemID, error) { return unitIDs(s.UnitRecords(tn.first, nil, all)) },
		"hold marks":    func() ([]ids.ItemID, error) { return unitIDs(s.HoldMarks(tn.first, nil, HoldMarkFilter{})) },
	} {
		got, err := units()
		if err != nil || len(got) == 0 || slices.ContainsFunc(got, func(u ids.ItemID) bool { return u != "unit-a" }) {
			t.Errorf("%s after deleting unit-b's: %v, %v; want only unit-a's", name, got, err)
		}
	}
	if got, err := s.PlanBatches(tn.first, nil, BatchFilter{Units: []ids.ItemID{"unit-b"}}); err != nil || len(got) != 1 {
		t.Errorf("plan batches with unit-b after deleting its records: %+v, %v; want the batch kept", got, err)
	}
}

// TestDeleteHoldMarkAndBranchFault checks that DeleteHoldMark and
// DeleteBranchFault delete the named mark or fault of the context's tenant
// and nothing else, and that deleting nothing leaves the change sequence
// alone.
func TestDeleteHoldMarkAndBranchFault(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	err := s.Transact(tn.first, func(ctx context.Context, tx *gorm.DB) error {
		return firstErr(
			s.PutHoldMark(ctx, tx, HoldMark{Project: projectA, Unit: "unit-a", Hold: "hold-b"}),
			s.PutHoldMark(ctx, tx, HoldMark{Project: projectA, Unit: "unit-a", Hold: "hold-a"}),
			s.PutBranchFault(ctx, tx, BranchFault{Project: projectA, TargetBranch: "main", OpenedAt: at(1), UpdatedAt: at(1)}),
			s.PutBranchFault(ctx, tx, BranchFault{Project: projectA, TargetBranch: "release", OpenedAt: at(1), UpdatedAt: at(1)}),
		)
	})
	if err != nil {
		t.Fatalf("writing the marks and faults: %v", err)
	}
	for i, c := range []struct {
		ctx context.Context
		del func(ctx context.Context, tx *gorm.DB) error
	}{
		{tn.first, func(ctx context.Context, tx *gorm.DB) error { return s.DeleteHoldMark(ctx, tx, projectA, "hold-b") }},
		{tn.first, func(ctx context.Context, tx *gorm.DB) error { return s.DeleteBranchFault(ctx, tx, projectA, "main") }},
		{tn.first, func(ctx context.Context, tx *gorm.DB) error { return s.DeleteHoldMark(ctx, tx, projectA, "hold-b") }},
		{tn.first, func(ctx context.Context, tx *gorm.DB) error { return s.DeleteHoldMark(ctx, tx, projectB, "hold-a") }},
		{tn.first, func(ctx context.Context, tx *gorm.DB) error { return s.DeleteBranchFault(ctx, tx, projectB, "release") }},
		{tn.second, func(ctx context.Context, tx *gorm.DB) error { return s.DeleteHoldMark(ctx, tx, projectA, "hold-a") }},
		{tn.second, func(ctx context.Context, tx *gorm.DB) error { return s.DeleteBranchFault(ctx, tx, projectA, "release") }},
	} {
		if err := s.Transact(c.ctx, c.del); err != nil {
			t.Fatalf("deletion %d: %v", i, err)
		}
	}
	checkSeq(t, "after the writes, two deletions and five that deleted nothing", s, 3)
	if got, err := s.HoldMarks(tn.first, nil, HoldMarkFilter{}); err != nil || len(got) != 1 || got[0].Hold != "hold-a" {
		t.Errorf("HoldMarks: %+v, %v; want hold-a only", got, err)
	}
	if got, err := s.BranchFaults(tn.first, nil, nil); err != nil || len(got) != 1 || got[0].TargetBranch != "release" {
		t.Errorf("BranchFaults: %+v, %v; want the fault of release only", got, err)
	}
}

// unitIDs returns the unit of each of recs, records that have a Unit field,
// and err.
func unitIDs[Rec any](recs []Rec, err error) ([]ids.ItemID, error) {
	return unitsOf(recs, func(r Rec) ids.ItemID { return ids.ItemID(reflect.ValueOf(r).FieldByName("Unit").String()) }), err
}

// TestUnitSideWritesValidate checks that every unit-side write refuses a
// record without a required field, with an empty list entry or with a JSON
// field that is not JSON, and every deletion an empty argument, naming the
// field or argument and writing nothing.
func TestUnitSideWritesValidate(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	batch := PlanBatch{Project: projectA, No: 1, Members: []BatchMember{{Unit: "unit-a"}}, CreatedAt: at(1)}
	entry := DispatchEntry{Project: projectA, No: 1, Kind: "compare", CreatedAt: at(1)}
	fault := BranchFault{Project: projectA, TargetBranch: "main", OpenedAt: at(1), UpdatedAt: at(1)}
	unit := TrainUnit{Project: projectA, Unit: "unit-a", HandedAt: at(1), UpdatedAt: at(1)}
	dep := DependencyRef{Kind: "dependency", Waiting: "unit-a", Counterpart: "unit-b", Until: "landed", Blocks: "board"}
	report := TrainReport{Project: projectA, Unit: "unit-a", No: 1, ReceivedAt: at(1)}
	wt := Worktree{Project: projectA, Unit: "unit-a", UpdatedAt: at(1)}
	rec := UnitRecord{Project: projectA, Unit: "unit-a", UpdatedAt: at(1)}
	mark := HoldMark{Project: projectA, Unit: "unit-a", Hold: "hold-a"}
	noUnit, notJSONDetail := batch, batch
	noUnit.Members = []BatchMember{{Unit: "unit-a"}, {Version: 2}}
	notJSONDetail.Members = []BatchMember{{Unit: "unit-a", Detail: json.RawMessage(`{"open":`)}}
	badAnswer := report
	badAnswer.Inapplicable = []InapplicableAnswer{{At: at(1), Answer: json.RawMessage(`{"open":`)}}
	deleteUnit := func(project ids.ProjectID, unit ids.ItemID, field string) invalidCase {
		return invalidCase{field: field, write: func(ctx context.Context, tx *gorm.DB) error {
			return s.DeleteUnitRecords(ctx, tx, project, unit)
		}}
	}
	withUnit := func(field string, change func(u *TrainUnit)) invalidCase {
		u := unit
		change(&u)
		return invalidCase{field: field, write: func(ctx context.Context, tx *gorm.DB) error { return s.PutTrainUnit(ctx, tx, u) }}
	}
	withDependency := func(part string, change func(d *DependencyRef)) invalidCase {
		d := dep
		change(&d)
		return withUnit("TrainUnit.HandedDependencies has an entry without "+part,
			func(u *TrainUnit) { u.HandedDependencies = []DependencyRef{dep, d} })
	}
	cases := slices.Concat(
		missing(withoutRecord(s.AddPlanBatch), batch, "Project"),
		notJSON(withoutRecord(s.AddPlanBatch), batch, "Reasons"),
		missing(s.PutPlanBatch, batch, "Project"),
		notJSON(s.PutPlanBatch, batch, "Reasons"),
		[]invalidCase{
			{"BatchMember.Unit", func(ctx context.Context, tx *gorm.DB) error { _, err := s.AddPlanBatch(ctx, tx, noUnit); return err }},
			{"BatchMember.Detail", func(ctx context.Context, tx *gorm.DB) error { return s.PutPlanBatch(ctx, tx, notJSONDetail) }},
			{"InapplicableAnswer.Answer", func(ctx context.Context, tx *gorm.DB) error { return s.PutTrainReport(ctx, tx, badAnswer) }},
			deleteUnit("", "unit-a", "project is empty"),
			deleteUnit(projectA, "", "unit is empty"),
			withUnit("TrainUnit.UnboardBy", func(u *TrainUnit) { u.UnboardBy = []string{"user", ""} }),
			withDependency("Kind", func(d *DependencyRef) { d.Kind = "" }),
			withDependency("Waiting", func(d *DependencyRef) { d.Waiting = "" }),
			withDependency("Counterpart", func(d *DependencyRef) { d.Counterpart = "" }),
			{"project is empty", func(ctx context.Context, tx *gorm.DB) error { return s.DeleteHoldMark(ctx, tx, "", "hold-a") }},
			{"hold is empty", func(ctx context.Context, tx *gorm.DB) error { return s.DeleteHoldMark(ctx, tx, projectA, "") }},
			{"project is empty", func(ctx context.Context, tx *gorm.DB) error { return s.DeleteBranchFault(ctx, tx, "", "main") }},
			{"branch is empty", func(ctx context.Context, tx *gorm.DB) error { return s.DeleteBranchFault(ctx, tx, projectA, "") }},
		},
		missing(withoutRecord(s.AddDispatchEntry), entry, "Project"),
		missing(s.PutDispatchEntry, entry, "Project"),
		missing(s.PutBranchFault, fault, "Project", "TargetBranch"),
		notJSON(s.PutBranchFault, fault, "Evidence", "Cause"),
		missing(s.PutTrainUnit, unit, "Project", "Unit"),
		missing(s.PutTrainReport, report, "Project", "Unit", "No"),
		notJSON(s.PutTrainReport, report, "Payload", "Answer"),
		missing(s.PutWorktree, wt, "Project", "Unit"),
		missing(s.PutUnitRecord, rec, "Project", "Unit"),
		missing(s.PutHoldMark, mark, "Project", "Unit", "Hold"),
	)
	for _, c := range cases {
		err := s.Transact(tn.first, c.write)
		if !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), c.field) {
			t.Errorf("%s: %v, want ErrInvalid naming it", c.field, err)
		}
	}
	checkSeq(t, "after the refused writes", s, 0)
}

// TestTrainReportKeepsInapplicableAnswers checks that PutTrainReport refuses
// with ErrConflict a report that drops or changes an inapplicable answer the
// stored report has, leaving the row and the change sequence alone, and that
// it accepts the same list again and a longer list.
func TestTrainReportKeepsInapplicableAnswers(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	first := InapplicableAnswer{At: at(2), Reason: "stale", Answer: json.RawMessage(`{"rebase":true}`)}
	second := InapplicableAnswer{At: at(3), Reason: "segment gone"}
	third := InapplicableAnswer{At: at(4), Reason: "unit ended"}
	report := TrainReport{
		Project: projectA, Unit: "unit-c", No: 7, Step: "answered", ReceivedAt: at(1),
		Inapplicable: []InapplicableAnswer{first, second},
	}
	if err := putIn(tn.first, s, s.PutTrainReport, report); err != nil {
		t.Fatalf("PutTrainReport: %v", err)
	}
	with := func(answers ...InapplicableAnswer) TrainReport {
		r := report
		r.Step, r.Inapplicable = "changed", answers
		return r
	}
	reworded := first
	reworded.Reason = "other"
	for name, r := range map[string]TrainReport{
		"none":                  with(),
		"the first only":        with(first),
		"the second only":       with(second),
		"a changed first":       with(reworded, second),
		"a changed answer body": with(first, InapplicableAnswer{At: second.At, Reason: second.Reason, Answer: json.RawMessage(`{}`)}),
	} {
		err := putIn(tn.first, s, s.PutTrainReport, r)
		if !errors.Is(err, ErrConflict) {
			t.Errorf("PutTrainReport with %s: %v, want ErrConflict", name, err)
		}
	}
	got, err := s.TrainReports(tn.first, nil, UnitFilter{})
	if err != nil || !sameRecord(got, []TrainReport{report}) {
		t.Errorf("TrainReports after the refused writes: %+v, %v; want %+v", got, err, report)
	}
	checkSeq(t, "after the refused writes", s, 1)
	again := report
	again.Inapplicable = slices.Clone(report.Inapplicable)
	longer := with(first, second, third)
	for _, want := range []TrainReport{again, longer} {
		if err := putIn(tn.first, s, s.PutTrainReport, want); err != nil {
			t.Fatalf("PutTrainReport with %d answers: %v", len(want.Inapplicable), err)
		}
		got, err := s.TrainReports(tn.first, nil, UnitFilter{})
		if err != nil || !sameRecord(got, []TrainReport{want}) {
			t.Fatalf("TrainReports with %d answers: %+v, %v; want %+v", len(want.Inapplicable), got, err, want)
		}
	}
}
