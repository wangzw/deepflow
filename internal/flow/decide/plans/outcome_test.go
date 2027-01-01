package plans

import (
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/core/tablecheck"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const designFlow = "../../../../docs/design/modules/design-flow.md"

var (
	project   = ids.ProjectID("0190a0b2-0000-7000-8000-0000000000d0")
	unitA     = ids.ItemID("0190a0b2-0000-7000-8000-0000000000d1")
	unitB     = ids.ItemID("0190a0b2-0000-7000-8000-0000000000d2")
	unitC     = ids.ItemID("0190a0b2-0000-7000-8000-0000000000d3")
	unitD     = ids.ItemID("0190a0b2-0000-7000-8000-0000000000d4")
	unitE     = ids.ItemID("0190a0b2-0000-7000-8000-0000000000d5")
	task      = ids.ItemID("0190a0b2-0000-7000-8000-0000000000d6")
	otherTask = ids.ItemID("0190a0b2-0000-7000-8000-0000000000d7")
	session   = ids.SessionID("0190a0b2-0000-7000-8000-0000000000e1")
	run       = ids.RunID("0190a0b2-0000-7000-8000-0000000000e2")
	now       = time.Date(2027, 1, 2, 8, 0, 0, 0, time.UTC)
)

// hour returns n o'clock on the day of now, which is 8 o'clock.
func hour(n int) time.Time { return now.Add(time.Duration(n-8) * time.Hour) }

func version(n int, state port.PlanVersionState, registered time.Time) port.PlanVersion {
	return port.PlanVersion{Version: n, State: state, RegisteredAt: registered}
}

// versions gives the unit the plan versions, Current the current one's.
func versions(vs ...port.PlanVersion) coretest.UnitEdit {
	return func(u *core.UnitView) {
		u.Ledger.Versions, u.Ledger.Current = vs, 0
		for _, v := range vs {
			if v.State == port.PlanVersionStateCurrent {
				u.Ledger.Current = v.Version
			}
		}
	}
}

// held adds an open hold to the unit.
func held(id string, reason flow.HoldReason, change string, placed time.Time, counterpart ids.ItemID) coretest.UnitEdit {
	return func(u *core.UnitView) {
		u.Ledger.Holds = append(u.Ledger.Holds, port.Hold{
			ID: port.HoldID(id), Item: u.Ledger.ID, Reason: string(reason), Counterpart: counterpart,
			Awaiting: port.HoldAwaiting{Change: change}, PlacedAt: placed,
		})
	}
}

func member(unit ids.ItemID, v int) flow.BatchUnit { return flow.BatchUnit{Unit: unit, Version: v} }

func note(unit ids.ItemID, c kinds.PlanConclusion, on ...ids.ItemID) core.MemberNote {
	return core.MemberNote{Unit: unit, Conclusion: c, On: on}
}

func unitRef(unit ids.ItemID) core.ObjectRef {
	return core.ObjectRef{Kind: core.ObjectUnit, ID: string(unit)}
}

func anyInput() core.Input { return coretest.Run(project, now, run, session, "", nil) }

// decide returns the plan of the cell of input for unit on s, from the rules
// Register registers.
func decide(t *testing.T, s *core.Snapshot, input core.TableInput, unit ids.ItemID) core.Plan {
	t.Helper()
	var r core.Rules
	if err := Register(&r); err != nil {
		t.Fatalf("Register: %v", err)
	}
	p, err := r.Register(s, anyInput(), core.Route{Table: core.TableUnits, Input: input, Object: unitRef(unit)})
	if err != nil {
		t.Fatalf("cell %s of %s: %v", input, unit, err)
	}
	return p
}

func wantPlan(t *testing.T, got core.Plan, row string, ledger []port.LedgerWrite, flows []core.FlowWrite) {
	t.Helper()
	if got.Row != row || got.Verdict != core.VerdictApply {
		t.Errorf("plan row %q verdict %s, want %q apply", got.Row, got.Verdict, row)
	}
	wantWrites(t, got.Ledger, got.Flow, ledger, flows)
	if len(got.Actions)+len(got.Bound) > 0 {
		t.Errorf("actions %v, bound %d, want none", got.Actions, len(got.Bound))
	}
}

func wantWrites(t *testing.T, ledger []port.LedgerWrite, flows []core.FlowWrite, wantLedger []port.LedgerWrite, wantFlow []core.FlowWrite) {
	t.Helper()
	if len(ledger)+len(wantLedger) > 0 && !reflect.DeepEqual(ledger, wantLedger) {
		t.Errorf("ledger writes\n got  %#v\n want %#v", ledger, wantLedger)
	}
	if len(flows)+len(wantFlow) > 0 && !reflect.DeepEqual(flows, wantFlow) {
		t.Errorf("flow writes\n got  %#v\n want %#v", flows, wantFlow)
	}
}

func activate(unit ids.ItemID, v int) port.LedgerWrite {
	return port.RecordEvent{Item: unit, Payload: port.PlanActivated{Version: v}, By: engine(reasonActivated)}
}

func release(h string, reason string) port.LedgerWrite {
	return port.ReleaseHold{Hold: port.HoldID(h), By: engine(reason)}
}

// TestRegisterPlanRowsCovered checks that Register registers the rows of
// 新版本成为当前版本, 新版本没有通过 and 收回计划 whole, as design-flow places them.
func TestRegisterPlanRowsCovered(t *testing.T) {
	data, err := os.ReadFile(designFlow)
	if err != nil {
		t.Fatalf("read design-flow: %v", err)
	}
	tables, err := tablecheck.Parse(data)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	var r core.Rules
	if err := Register(&r); err != nil {
		t.Fatalf("Register: %v", err)
	}
	report := tablecheck.Coverage(tables, &r, nil)
	for _, p := range report.Problems {
		t.Errorf("coverage: %+v", p)
	}
	registered := map[string]bool{}
	for _, c := range r.Units.Cells() {
		e, _ := r.Units.Lookup(c.Input, c.State)
		registered[e.Row] = true
	}
	rows := []struct{ table, row string }{
		{"各状态通用的规定", "收回计划"},
		{"各状态通用的规定", "新版本成为当前版本"},
		{"各状态通用的规定", "新版本没有通过"},
		{"计划待生效", "新版本成为当前版本"},
		{"计划待生效", "新版本没有通过"},
		{"迟到或重复的输入", "新版本成为当前版本、新版本没有通过"},
		{"不会出现的输入", "新版本成为当前版本、新版本没有通过"},
	}
	for _, w := range rows {
		if !registered["design-flow#"+w.table+"|"+w.row] {
			t.Errorf("row %s|%s has no rule", w.table, w.row)
		}
		for _, p := range report.Pending {
			if p.Table == w.table && p.Row == w.row {
				t.Errorf("row %s|%s is pending", w.table, w.row)
			}
		}
	}
}

// TestNewVersionCurrentPlanPending checks what a version taking effect
// registers for a unit whose plan is pending.
func TestNewVersionCurrentPlanPending(t *testing.T) {
	afterPlan1 := core.HaltAwaiting{AfterPlan: 1}.Change()
	afterPlan2 := core.HaltAwaiting{AfterPlan: 2}.Change()
	s := coretest.NewSnapshot(project, now,
		coretest.WithUnit(unitB, flow.UnitPlanPending),
		coretest.WithUnit(unitA, flow.UnitPlanPending,
			versions(version(1, port.PlanVersionStateCurrent, hour(1)), version(2, port.PlanVersionStatePending, hour(3))),
			held("h-conflict", flow.HoldDefinitionConflict, "", hour(2), unitC),
			held("h-halt-new", flow.HoldHalted, afterPlan1, hour(2), ""),
			held("h-halt-old", flow.HoldHalted, afterPlan2, hour(2), ""),
			held("h-halt-placed-before", flow.HoldHalted, "", hour(2), ""),
			held("h-halt-placed-after", flow.HoldHalted, "", hour(4), ""),
			held("h-change", flow.HoldAwaitingArchitect, core.PlanChanges([]ids.ItemID{unitA}), hour(2), ""),
			held("h-change-both", flow.HoldAwaitingArchitect, core.PlanChanges([]ids.ItemID{unitA, unitB}), hour(2), ""),
		),
		coretest.WithBatch(core.Batch{
			No: 1, Task: task, Stage: flow.BatchCollating, Members: []flow.BatchUnit{member(unitA, 2)},
			Notes: []core.MemberNote{note(unitA, kinds.PlanConclusionWait, unitB)},
		}),
	)
	got := decide(t, s, inputActivated, unitA)
	wantPlan(t, got, rowPending+string(inputActivated), []port.LedgerWrite{
		activate(unitA, 2),
		port.StartWait{Unit: unitA, On: unitB, By: engine(reasonWait)},
		release("h-conflict", reasonActivated),
		release("h-halt-new", reasonActivated),
		release("h-halt-placed-before", reasonActivated),
		release("h-change", reasonSettled),
	}, nil)

	t.Run("no batch", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now, coretest.WithUnit(unitA, flow.UnitPlanPending))
		if got := decide(t, s, inputActivated, unitA); got.Verdict != core.VerdictDiscard {
			t.Errorf("verdict %s, want discard", got.Verdict)
		}
	})
}

// TestNewVersionCurrentStartedUnits checks a version taking effect in each
// started state, with the awaiting re-review hold of approved units not
// decided for rework.
func TestNewVersionCurrentStartedUnits(t *testing.T) {
	reReview := port.PlaceHold{Item: unitA, Reason: string(flow.HoldAwaitingReReview), By: engine(reasonReReview)}
	for _, c := range []struct {
		name  string
		state flow.UnitState
		edit  coretest.UnitEdit
		want  []port.LedgerWrite
	}{
		{name: "implementing", state: flow.UnitImplementing, want: []port.LedgerWrite{activate(unitA, 2)}},
		{name: "in review", state: flow.UnitInReview, want: []port.LedgerWrite{activate(unitA, 2)}},
		{name: "approved", state: flow.UnitApproved, want: []port.LedgerWrite{activate(unitA, 2), reReview}},
		{name: "on train", state: flow.UnitOnTrain, want: []port.LedgerWrite{activate(unitA, 2), reReview}},
		{name: "handling train report", state: flow.UnitHandlingTrainReport, want: []port.LedgerWrite{activate(unitA, 2), reReview}},
		{
			name: "on train decided for rework", state: flow.UnitOnTrain,
			edit: func(u *core.UnitView) { u.Flow.Train.Rework = true },
			want: []port.LedgerWrite{activate(unitA, 2)},
		},
		{
			name: "approved awaiting re-review already", state: flow.UnitApproved,
			edit: held("h-re-review", flow.HoldAwaitingReReview, "", hour(2), ""),
			want: []port.LedgerWrite{activate(unitA, 2)},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			edits := []coretest.UnitEdit{
				versions(version(1, port.PlanVersionStateCurrent, hour(1)), version(2, port.PlanVersionStatePending, hour(3))),
			}
			if c.edit != nil {
				edits = append(edits, c.edit)
			}
			s := coretest.NewSnapshot(project, now,
				coretest.WithUnit(unitA, c.state, edits...),
				coretest.WithBatch(core.Batch{
					No: 1, Task: task, Stage: flow.BatchCollating, Members: []flow.BatchUnit{member(unitA, 2)},
					Notes: []core.MemberNote{note(unitA, kinds.PlanConclusionStart)},
				}),
			)
			wantPlan(t, decide(t, s, inputActivated, unitA), rowGeneral+string(inputActivated), c.want, nil)
		})
	}
}

// TestNewVersionCurrentKeepsHaltForWait checks that a started unit's halt is
// kept for its waits when the dispatcher concluded it waits.
func TestNewVersionCurrentKeepsHaltForWait(t *testing.T) {
	afterPlan1 := core.HaltAwaiting{AfterPlan: 1}.Change()
	waits := core.HaltAwaiting{Waits: true}.Change()
	snapshot := func(n core.MemberNote) *core.Snapshot {
		return coretest.NewSnapshot(project, now,
			coretest.WithUnit(unitA, flow.UnitImplementing,
				versions(version(1, port.PlanVersionStateCurrent, hour(1)), version(2, port.PlanVersionStatePending, hour(3))),
				held("h-halt", flow.HoldHalted, afterPlan1, hour(2), ""),
				held("h-halt-stale", flow.HoldHalted, core.HaltAwaiting{AfterPlan: 2}.Change(), hour(4), ""),
				held("h-halt-waits", flow.HoldHalted, waits, hour(1), ""),
			),
			coretest.WithBatch(core.Batch{
				No: 1, Task: task, Stage: flow.BatchCollating, Members: []flow.BatchUnit{member(unitA, 2)},
				Notes: []core.MemberNote{n},
			}),
		)
	}
	row := rowGeneral + string(inputActivated)
	wantPlan(t, decide(t, snapshot(note(unitA, kinds.PlanConclusionWait, unitB, unitC)), inputActivated, unitA), row,
		[]port.LedgerWrite{
			activate(unitA, 2),
			port.StartWait{Unit: unitA, On: unitB, By: engine(reasonWait)},
			port.StartWait{Unit: unitA, On: unitC, By: engine(reasonWait)},
			port.UpdateHold{Hold: "h-halt", Awaiting: port.HoldAwaiting{Change: waits}, By: engine(reasonWaitKept)},
		}, nil)

	t.Run("start", func(t *testing.T) {
		wantPlan(t, decide(t, snapshot(note(unitA, kinds.PlanConclusionStart)), inputActivated, unitA), row,
			[]port.LedgerWrite{activate(unitA, 2), release("h-halt", reasonActivated)}, nil)
	})
}

// TestNewVersionFailedQueuesOncePerBatch checks that a failed batch queues one
// entry for its failing units and places one conflict hold on the later unit.
func TestNewVersionFailedQueuesOncePerBatch(t *testing.T) {
	conflictA := note(unitA, kinds.PlanConclusionConflict, unitB)
	conflictA.Explanation = "both define Foo"
	conflictB := note(unitB, kinds.PlanConclusionConflict, unitA)
	conflictB.Explanation = "both define Foo"
	s := coretest.NewSnapshot(project, now,
		coretest.WithUnit(unitA, flow.UnitPlanPending,
			versions(version(1, port.PlanVersionStateCurrent, hour(1)), version(2, port.PlanVersionStatePending, hour(3)))),
		coretest.WithUnit(unitB, flow.UnitPlanPending, versions(version(1, port.PlanVersionStatePending, hour(5)))),
		coretest.WithUnit(unitC, flow.UnitPlanPending),
		coretest.WithBatch(core.Batch{
			No: 3, Task: task, Stage: flow.BatchCollating,
			Members: []flow.BatchUnit{member(unitA, 2), member(unitB, 1), member(unitC, 1)},
			Failed:  []ids.ItemID{unitA, unitB},
			Notes:   []core.MemberNote{conflictA, conflictB, note(unitC, kinds.PlanConclusionStart)},
		}),
	)
	queued := core.QueueWrite{Task: task, Entry: core.QueueEntry{
		Origin: flow.OriginPlanCheckFailed, Units: []ids.ItemID{unitA, unitB}, Since: now,
	}}
	row := rowPending + string(inputFailed)
	wantPlan(t, decide(t, s, inputFailed, unitA), row, []port.LedgerWrite{
		port.RecordEvent{Item: unitA, Payload: port.PlanFailed{
			Version: 2, Failure: port.PlanFailureComparison, Reason: "conflict: both define Foo",
		}, By: engine(reasonFailed)},
		port.PlaceHold{Item: unitB, Reason: string(flow.HoldDefinitionConflict), Counterpart: unitA, By: engine(reasonConflict)},
	}, []core.FlowWrite{queued})
	wantPlan(t, decide(t, s, inputFailed, unitB), row, []port.LedgerWrite{
		port.RecordEvent{Item: unitB, Payload: port.PlanFailed{
			Version: 1, Failure: port.PlanFailureComparison, Reason: "conflict: both define Foo",
		}, By: engine(reasonFailed)},
	}, nil)

	t.Run("validation of a started unit", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now,
			coretest.WithUnit(unitA, flow.UnitImplementing,
				versions(version(1, port.PlanVersionStateCurrent, hour(1)), version(2, port.PlanVersionStatePending, hour(3))),
				held("h-halt", flow.HoldHalted, core.HaltAwaiting{AfterPlan: 1}.Change(), hour(2), "")),
			coretest.WithBatch(core.Batch{
				No: 4, Task: task, Stage: flow.BatchValidating, Members: []flow.BatchUnit{member(unitA, 2)},
				Reasons: []string{"plan.md was not found", "4 open work items, at most 3"},
			}),
		)
		wantPlan(t, decide(t, s, inputFailed, unitA), rowGeneral+string(inputFailed), []port.LedgerWrite{
			port.RecordEvent{Item: unitA, Payload: port.PlanFailed{
				Version: 2, Failure: port.PlanFailureValidation, Reason: "plan.md was not found; 4 open work items, at most 3",
			}, By: engine(reasonFailed)},
		}, []core.FlowWrite{core.QueueWrite{Task: task, Entry: core.QueueEntry{
			Origin: flow.OriginPlanCheckFailed, Units: []ids.ItemID{unitA}, Since: now,
		}}})
	})
}

// TestNewVersionLateAndImpossible checks that the two inputs are discarded for
// an ended unit and cannot occur awaiting a plan or a start.
func TestNewVersionLateAndImpossible(t *testing.T) {
	for _, input := range []core.TableInput{inputActivated, inputFailed} {
		s := coretest.NewSnapshot(project, now, coretest.WithUnit(unitA, flow.UnitEnded))
		if got := decide(t, s, input, unitA); got.Row != rowLate || got.Verdict != core.VerdictDiscard {
			t.Errorf("%s of an ended unit: row %q verdict %s, want %q discard", input, got.Row, got.Verdict, rowLate)
		}
		for _, state := range []flow.UnitState{flow.UnitAwaitingPlan, flow.UnitAwaitingStart} {
			s := coretest.NewSnapshot(project, now, coretest.WithUnit(unitA, state))
			if got := decide(t, s, input, unitA); got.Row != rowImpossible || got.Verdict != core.VerdictStall {
				t.Errorf("%s at %s: row %q verdict %s, want %q stall", input, state, got.Row, got.Verdict, rowImpossible)
			}
		}
	}
}
