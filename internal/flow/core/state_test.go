package core_test

import (
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	stateUnit     = ids.ItemID("0190a0b2-0000-7000-8000-000000000011")
	stateTask     = ids.ItemID("0190a0b2-0000-7000-8000-000000000012")
	stateApproval = ids.ApprovalID("0190a0b2-0000-7000-8000-000000000013")
)

var stateNow = time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)

type unitEdit func(*core.UnitView)

func plans(current int, versions ...port.PlanVersion) unitEdit {
	return func(u *core.UnitView) {
		u.Ledger.Current = current
		u.Ledger.Versions = versions
	}
}

func version(n int, state port.PlanVersionState) port.PlanVersion {
	return port.PlanVersion{Version: n, State: state}
}

func submitted(u *core.UnitView) { u.Ledger.ValidSubmission = testSubmission }

func approved(u *core.UnitView) {
	submitted(u)
	u.Ledger.ValidApproval = &port.Approval{ID: stateApproval, Submission: testSubmission, At: stateNow}
}

func handed(edit func(*core.TrainRecord)) unitEdit {
	return func(u *core.UnitView) {
		r := &core.TrainRecord{
			Approval: stateApproval, Priority: port.PriorityNormal,
			Hold: core.TrainHoldNone, Unboard: core.UnboardNone, Worktree: core.WorktreeWithTrain,
		}
		if edit != nil {
			edit(r)
		}
		u.Flow.Train = r
	}
}

func openReport(r *core.TrainRecord) {
	r.Worktree = core.WorktreeWithEngine
	r.Open = &core.TrainReport{
		No: 7, Kind: port.ReportKindNeedsAuthor, Reason: port.ReportReasonReplayConflict,
		Step: core.ReportStepAwaitingEngineer, Counted: true, At: stateNow,
	}
}

func handOverPending(u *core.UnitView) {
	u.Flow.Advancing = &core.ActionRef{
		Kind: core.ActionHandOver, Key: "hand-over-1",
		Object: core.ObjectRef{Kind: core.ObjectUnit, ID: string(stateUnit)},
	}
}

func onTrainLedger(u *core.UnitView) { u.Ledger.OnTrain = true }

func unitSnapshot(project ids.ProjectID, status port.Status, edits ...unitEdit) *core.Snapshot {
	u := &core.UnitView{Ledger: port.UnitValues{ID: stateUnit, Project: project, Status: status}}
	for _, edit := range edits {
		edit(u)
	}
	return &core.Snapshot{Project: testProject, Now: stateNow, Units: map[ids.ItemID]*core.UnitView{stateUnit: u}}
}

// TestUnitStateOf checks that each of the nine unit states follows from the
// ledger values and flow's records, that a train event read before the
// hand-over's result moves an approved unit on, and that a counterpart of
// another project is judged the same way.
func TestUnitStateOf(t *testing.T) {
	cases := []struct {
		name    string
		project ids.ProjectID
		status  port.Status
		edits   []unitEdit
		want    flow.UnitState
	}{
		{"registered without a plan", testProject, port.StatusRegistered, nil, flow.UnitAwaitingPlan},
		{
			"plan withdrawn", testProject, port.StatusRegistered,
			[]unitEdit{plans(0, version(1, port.PlanVersionStateInvalidated))},
			flow.UnitAwaitingPlan,
		},
		{
			"plan returned", testProject, port.StatusRegistered,
			[]unitEdit{plans(0, version(1, port.PlanVersionStatePending))},
			flow.UnitPlanPending,
		},
		{
			"plan failed", testProject, port.StatusRegistered,
			[]unitEdit{plans(0, version(1, port.PlanVersionStateFailed))},
			flow.UnitPlanPending,
		},
		{
			"new plan before the start", testProject, port.StatusRegistered,
			[]unitEdit{plans(1, version(1, port.PlanVersionStateCurrent), version(2, port.PlanVersionStatePending))},
			flow.UnitPlanPending,
		},
		{
			"current plan", testProject, port.StatusRegistered,
			[]unitEdit{plans(2, version(1, port.PlanVersionStateInvalidated), version(2, port.PlanVersionStateCurrent))},
			flow.UnitAwaitingStart,
		},
		{"started", testProject, port.StatusStarted, nil, flow.UnitImplementing},
		{
			"new plan after the start", testProject, port.StatusStarted,
			[]unitEdit{plans(1, version(1, port.PlanVersionStateCurrent), version(2, port.PlanVersionStatePending))},
			flow.UnitImplementing,
		},
		{"submitted", testProject, port.StatusStarted, []unitEdit{submitted}, flow.UnitInReview},
		{"approved", testProject, port.StatusStarted, []unitEdit{approved}, flow.UnitApproved},
		{"hand-over pending", testProject, port.StatusStarted, []unitEdit{approved, handOverPending}, flow.UnitApproved},
		{"handed over", testProject, port.StatusStarted, []unitEdit{approved, handed(nil)}, flow.UnitOnTrain},
		{
			"boarded event before the hand-over result", testProject, port.StatusStarted,
			[]unitEdit{approved, handOverPending, onTrainLedger},
			flow.UnitOnTrain,
		},
		{
			"report open", testProject, port.StatusStarted,
			[]unitEdit{approved, handed(openReport)},
			flow.UnitHandlingTrainReport,
		},
		{
			"report event before the hand-over result", testProject, port.StatusStarted,
			[]unitEdit{approved, handOverPending, handed(openReport)},
			flow.UnitHandlingTrainReport,
		},
		{"report answered", testProject, port.StatusStarted, []unitEdit{approved, onTrainLedger, handed(func(r *core.TrainRecord) {
			openReport(r)
			answered := *r.Open
			answered.Answer = port.AnswerKindRetry
			r.Open, r.Answered = nil, []core.TrainReport{answered}
		})}, flow.UnitOnTrain},
		{"unboarding asked", testProject, port.StatusStarted, []unitEdit{approved, handed(func(r *core.TrainRecord) {
			r.Unboard, r.UnboardFor = core.UnboardAsked, port.UnboardReasonWait
		})}, flow.UnitOnTrain},
		{
			"unboarded to wait with a report open", testProject, port.StatusStarted,
			[]unitEdit{approved, onTrainLedger, handed(func(r *core.TrainRecord) {
				openReport(r)
				r.Unboard, r.UnboardFor = core.UnboardEffective, port.UnboardReasonWait
				r.UnboardBy = []core.Requester{core.RequesterUser}
			})},
			flow.UnitApproved,
		},
		{"unboarded for rework", testProject, port.StatusStarted, []unitEdit{handed(func(r *core.TrainRecord) {
			r.Rework, r.Unboard, r.UnboardFor = true, core.UnboardEffective, port.UnboardReasonRework
		})}, flow.UnitImplementing},
		{"unboarded to wait, yielded event not read", testProject, port.StatusStarted, []unitEdit{approved, handed(func(r *core.TrainRecord) {
			r.Unboard, r.UnboardFor = core.UnboardEffective, port.UnboardReasonWait
		})}, flow.UnitApproved},
		{"unboarded to wait, yielded event read", testProject, port.StatusStarted, []unitEdit{approved, handed(func(r *core.TrainRecord) {
			r.Unboard, r.UnboardFor = core.UnboardYielded, port.UnboardReasonWait
		})}, flow.UnitApproved},
		{"unboarded for rework, yielded event read", testProject, port.StatusStarted, []unitEdit{handed(func(r *core.TrainRecord) {
			r.Rework, r.Unboard, r.UnboardFor = true, core.UnboardYielded, port.UnboardReasonRework
		})}, flow.UnitImplementing},
		{"landed", testProject, port.StatusLanded, []unitEdit{approved, handed(nil)}, flow.UnitEnded},
		{"completed without commits", testProject, port.StatusCompleted, []unitEdit{approved}, flow.UnitEnded},
		{
			"cancelled", testProject, port.StatusCancelled,
			[]unitEdit{plans(0, version(1, port.PlanVersionStatePending))},
			flow.UnitEnded,
		},
		{
			"counterpart in another project", testOtherProject, port.StatusStarted,
			[]unitEdit{approved, handed(nil)},
			flow.UnitOnTrain,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := unitSnapshot(tc.project, tc.status, tc.edits...)
			got, err := s.UnitState(stateUnit)
			if err != nil || got != tc.want {
				t.Errorf("UnitState = %q, %v; want %q", got, err, tc.want)
			}
		})
	}
	t.Run("every state", func(t *testing.T) {
		reached := map[flow.UnitState]bool{}
		for _, tc := range cases {
			reached[tc.want] = true
		}
		for _, st := range []flow.UnitState{
			flow.UnitAwaitingPlan, flow.UnitPlanPending, flow.UnitAwaitingStart, flow.UnitImplementing,
			flow.UnitInReview, flow.UnitApproved, flow.UnitOnTrain, flow.UnitHandlingTrainReport, flow.UnitEnded,
		} {
			if !reached[st] {
				t.Errorf("no case reaches %s", st)
			}
		}
	})
	t.Run("unboarding effective and yielded apart", func(t *testing.T) {
		// design-flow "现状的构成", row 下车: an unboarding that took effect
		// and whose yielded event was not read yet is a value of its own.
		if core.UnboardEffective == core.UnboardYielded || !core.UnboardEffective.Valid() || !core.UnboardYielded.Valid() {
			t.Errorf("effective %q (valid %v) and yielded %q (valid %v) are not two valid steps",
				core.UnboardEffective, core.UnboardEffective.Valid(), core.UnboardYielded, core.UnboardYielded.Valid())
		}
	})
	t.Run("unknown unit", func(t *testing.T) {
		s := unitSnapshot(testProject, port.StatusStarted)
		s.Units["0190a0b2-0000-7000-8000-000000000019"] = nil
		for _, id := range []ids.ItemID{"0190a0b2-0000-7000-8000-000000000018", "0190a0b2-0000-7000-8000-000000000019"} {
			if _, err := s.UnitState(id); !errors.Is(err, core.ErrUnknownItem) {
				t.Errorf("UnitState(%s): err %v, want ErrUnknownItem", id, err)
			}
		}
	})
	t.Run("invalid status", func(t *testing.T) {
		if _, err := unitSnapshot(testProject, "").UnitState(stateUnit); !errors.Is(err, core.ErrInvalid) {
			t.Errorf("err %v, want ErrInvalid", err)
		}
	})
}

type taskEdit func(*core.TaskView)

func fromRequirement(withdrawn bool) taskEdit {
	return func(tv *core.TaskView) {
		tv.Ledger.Origin = port.Origin{Requirement: "0190a0b2-0000-7000-8000-000000000014"}
		tv.RequirementWithdrawn = withdrawn
	}
}

func fromReport(tv *core.TaskView) { tv.Ledger.Origin = port.Origin{Report: testReport} }

func returned(tv *core.TaskView) { tv.ArchitectReturned = true }

func reopened(tv *core.TaskView) { tv.Ledger.Reopened = true }

func units(statuses ...port.Status) taskEdit {
	return func(tv *core.TaskView) {
		for i, st := range statuses {
			id := ids.ItemID("0190a0b2-0000-7000-8000-00000000002" + string(rune('0'+i)))
			tv.Ledger.Units = append(tv.Ledger.Units,
				port.ItemInfo{ID: id, Kind: port.ItemKindUnit, Project: testProject, Parent: stateTask, Task: stateTask, Unit: id, Status: st})
		}
	}
}

func taskSnapshot(status port.Status, edits ...taskEdit) *core.Snapshot {
	tv := &core.TaskView{Ledger: port.TaskValues{ID: stateTask, Project: testProject, Status: status}}
	for _, edit := range edits {
		edit(tv)
	}
	return &core.Snapshot{Project: testProject, Now: stateNow, Tasks: map[ids.ItemID]*core.TaskView{stateTask: tv}}
}

// TestTaskStateOf checks each row of the task state table in its order,
// including withdrawing over decomposing and ended over withdrawing.
func TestTaskStateOf(t *testing.T) {
	cases := []struct {
		name   string
		status port.Status
		edits  []taskEdit
		want   flow.TaskState
	}{
		{
			"completed from a withdrawn requirement", port.StatusCompleted,
			[]taskEdit{fromRequirement(true), returned},
			flow.TaskEnded,
		},
		{"cancelled before a result", port.StatusCancelled, []taskEdit{fromRequirement(true)}, flow.TaskEnded},
		{"withdrawn before a result", port.StatusRegistered, []taskEdit{fromRequirement(true)}, flow.TaskWithdrawing},
		{
			"withdrawn with open units", port.StatusRegistered,
			[]taskEdit{fromRequirement(true), returned, units(port.StatusStarted)},
			flow.TaskWithdrawing,
		},
		{
			"from a report, never withdrawing", port.StatusRegistered,
			[]taskEdit{fromReport, func(tv *core.TaskView) { tv.RequirementWithdrawn = true }},
			flow.TaskDecomposing,
		},
		{"registered", port.StatusRegistered, []taskEdit{fromRequirement(false)}, flow.TaskDecomposing},
		{
			"no result yet with open units", port.StatusRegistered,
			[]taskEdit{fromRequirement(false), units(port.StatusStarted)},
			flow.TaskDecomposing,
		},
		{
			"reopened", port.StatusRegistered,
			[]taskEdit{fromReport, reopened, units(port.StatusLanded)},
			flow.TaskDecomposing,
		},
		{
			"open units", port.StatusRegistered,
			[]taskEdit{fromRequirement(false), returned, units(port.StatusLanded, port.StatusRegistered)},
			flow.TaskAwaitingUnits,
		},
		{
			"every unit ended", port.StatusRegistered,
			[]taskEdit{fromReport, returned, reopened, units(port.StatusLanded, port.StatusCancelled, port.StatusCompleted)},
			flow.TaskVerifying,
		},
		{"no units", port.StatusRegistered, []taskEdit{fromRequirement(false), returned}, flow.TaskVerifying},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := taskSnapshot(tc.status, tc.edits...).TaskState(stateTask)
			if err != nil || got != tc.want {
				t.Errorf("TaskState = %q, %v; want %q", got, err, tc.want)
			}
		})
	}
	t.Run("unknown task", func(t *testing.T) {
		if _, err := taskSnapshot(port.StatusRegistered).TaskState(stateUnit); !errors.Is(err, core.ErrUnknownItem) {
			t.Errorf("err %v, want ErrUnknownItem", err)
		}
	})
	t.Run("invalid status", func(t *testing.T) {
		if _, err := taskSnapshot("started-ish").TaskState(stateTask); !errors.Is(err, core.ErrInvalid) {
			t.Errorf("err %v, want ErrInvalid", err)
		}
	})
}

// TestReportProgress checks that each progress value of a report's record is
// returned as the report's progress, and that an unknown report or a record
// without a valid progress is refused.
func TestReportProgress(t *testing.T) {
	snapshot := func(p flow.ReportProgress) *core.Snapshot {
		r := &core.ReportView{
			ID: testReport, FromProject: testOtherProject, FromTask: stateTask, Content: "needs an API", Progress: p,
		}
		return &core.Snapshot{Project: testProject, Now: stateNow, Reports: map[ids.ReportID]*core.ReportView{testReport: r}}
	}
	for _, p := range []flow.ReportProgress{
		flow.ReportTriaging, flow.ReportAwaitingUser, flow.ReportAccepted, flow.ReportExistingItem,
		flow.ReportDeclined, flow.ReportWithdrawn, flow.ReportCompleted,
	} {
		if got, err := snapshot(p).ReportProgress(testReport); err != nil || got != p {
			t.Errorf("ReportProgress = %q, %v; want %q", got, err, p)
		}
	}
	if _, err := snapshot(flow.ReportAccepted).ReportProgress("0190a0b2-0000-7000-8000-000000000016"); !errors.Is(err, core.ErrUnknownItem) {
		t.Errorf("unknown report: err %v, want ErrUnknownItem", err)
	}
	if _, err := snapshot("").ReportProgress(testReport); !errors.Is(err, core.ErrInvalid) {
		t.Errorf("empty progress: err %v, want ErrInvalid", err)
	}
}

func checkEnum[T ~string](t *testing.T, typeName string, values []T, parse func(string) (T, error)) {
	t.Helper()
	checkTexts(t, values, parse)
	if declared := declaredConstants(t, "snapshot.go", typeName); !slices.Equal(declared, texts(values)) {
		t.Errorf("%s values %q, declared %q", typeName, values, declared)
	}
	var zero T
	if got := reflect.ValueOf(zero).MethodByName("Valid").Call(nil)[0].Bool(); got {
		t.Errorf("the zero %s is valid", typeName)
	}
}

func kebab(name string) string {
	var b strings.Builder
	for i, r := range name {
		if unicode.IsUpper(r) && i > 0 {
			b.WriteByte('-')
		}
		b.WriteRune(unicode.ToLower(r))
	}
	return b.String()
}

// TestSnapshotEnums checks that each enumeration of the snapshot lists every
// constant it declares with unique kebab-case texts, and that the loops are
// the loop limits of the policy parameters, one to one and in order.
func TestSnapshotEnums(t *testing.T) {
	checkEnum(t, "LoopKind", core.LoopKind("").Values(), core.ParseLoopKind)
	checkEnum(t, "DeliveryKind", core.DeliveryKind("").Values(), core.ParseDeliveryKind)
	checkEnum(t, "TrainHold", core.TrainHold("").Values(), core.ParseTrainHold)
	checkEnum(t, "UnboardStep", core.UnboardStep("").Values(), core.ParseUnboardStep)
	checkEnum(t, "Requester", core.Requester("").Values(), core.ParseRequester)
	checkEnum(t, "WorktreeOwner", core.WorktreeOwner("").Values(), core.ParseWorktreeOwner)
	checkEnum(t, "ReportStep", core.ReportStep("").Values(), core.ParseReportStep)
	checkEnum(t, "FaultStep", core.FaultStep("").Values(), core.ParseFaultStep)

	limits := reflect.TypeFor[flow.LoopLimits]()
	loops := core.LoopKind("").Values()
	if limits.NumField() != len(loops) {
		t.Fatalf("%d loops, %d loop limits", len(loops), limits.NumField())
	}
	for i, loop := range loops {
		if want := kebab(limits.Field(i).Name); string(loop) != want {
			t.Errorf("loop %d is %q, want %q after flow.LoopLimits.%s", i, loop, want, limits.Field(i).Name)
		}
	}
}
