package stop_test

import (
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/stop"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	project ids.ProjectID = "0190a0b2-0000-7000-8000-000000000e01"
	unit    ids.ItemID    = "0190a0b2-0000-7000-8000-000000000e02"
	task    ids.ItemID    = "0190a0b2-0000-7000-8000-000000000e03"
	report  ids.ReportID  = "0190a0b2-0000-7000-8000-000000000e04"
)

var (
	now = time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)

	unitRef    = core.ObjectRef{Kind: core.ObjectUnit, ID: string(unit)}
	taskRef    = core.ObjectRef{Kind: core.ObjectTask, ID: string(task)}
	reportRef  = core.ObjectRef{Kind: core.ObjectReport, ID: string(report)}
	projectRef = core.ObjectRef{Kind: core.ObjectProject}
	reqRef     = core.ObjectRef{Kind: core.ObjectRequirement, ID: string(coretest.Requirement)}

	pausedProject = coretest.PausedProject(now.Add(-time.Hour))
	dispatchStop  = coretest.WithDispatchStop(flow.DispatchStopLoginExpired)
	pausedTask    = coretest.WithTask(task, flow.TaskAwaitingUnits, coretest.TaskHoldOf(flow.HoldUserPause))

	pausedEndedTask = coretest.WithTask(task, flow.TaskEnded, coretest.TaskHoldOf(flow.HoldUserPause))
)

// opts joins option lists.
func opts(lists ...[]coretest.Option) []coretest.Option {
	var all []coretest.Option
	for _, l := range lists {
		all = append(all, l...)
	}
	return all
}

// unitIn returns the options of the unit in state, belonging to the task,
// which awaits its units.
func unitIn(state flow.UnitState, edits ...coretest.UnitEdit) []coretest.Option {
	return []coretest.Option{
		coretest.WithTask(task, flow.TaskAwaitingUnits),
		coretest.WithUnit(unit, state, append([]coretest.UnitEdit{coretest.OfTask(task)}, edits...)...),
	}
}

// running returns the options of a session of role on o with a run in
// progress; edits change the run.
func running(session ids.SessionID, role port.SessionKind, o core.ObjectRef, edits ...func(*core.RunView)) []coretest.Option {
	return []coretest.Option{
		coretest.WithSession(session, role, o),
		coretest.WithSessionRun(session, ids.RunID("run-"+string(session)), edits...),
	}
}

// endedRun returns the options of a session of role on o whose run ended.
func endedRun(session ids.SessionID, role port.SessionKind, o core.ObjectRef) []coretest.Option {
	return running(session, role, o, func(r *core.RunView) { r.Ended = true })
}

func taskRun(state flow.RunState) coretest.TaskEdit { return func(t *core.TaskView) { t.Run = state } }

func reportRun(state flow.RunState) func(*core.ReportView) {
	return func(r *core.ReportView) { r.Run = state }
}

// atLimit returns the options of a session of role on o that reached the
// limit of runs without a valid result.
func atLimit(session ids.SessionID, role port.SessionKind, o core.ObjectRef) []coretest.Option {
	return []coretest.Option{
		coretest.WithSession(session, role, o),
		coretest.WithStall(core.StallView{Kind: flow.StallNoValidResult, Object: o, Session: session, Since: now}),
	}
}

func hold(reason flow.HoldReason) coretest.UnitEdit { return coretest.HoldOf(reason, core.HoldMark{}) }

var (
	rereviewOnly = hold(flow.HoldAwaitingReReview)
	halted       = hold(flow.HoldHalted)
	// returnHold is a hold placed with the re-review return that decided the
	// rework.
	returnHold = coretest.HoldOf(flow.HoldAwaitingArchitect, core.HoldMark{ReReview: true})
	waitsOn    = coretest.WaitsOn(coretest.OtherUnit)
)

func unboarding(reason port.UnboardReason, by ...core.Requester) coretest.UnitEdit {
	return func(u *core.UnitView) {
		u.Flow.Train.Unboard, u.Flow.Train.UnboardFor, u.Flow.Train.UnboardBy = core.UnboardWanted, reason, by
	}
}

func decidedForRework(u *core.UnitView) { u.Flow.Train.Rework = true }

func taskAdvancing(t *core.TaskView) {
	t.Advancing = &core.ActionRef{Kind: core.ActionStartArchitect, Key: "k", Object: taskRef}
}

func reportAdvancing(r *core.ReportView) {
	r.Advancing = &core.ActionRef{Kind: core.ActionStartTriage, Key: "k", Object: reportRef}
}

func projectAdvancing(p *core.ProjectView) {
	p.Advancing = &core.ActionRef{Kind: core.ActionStartDispatcher, Key: "k", Object: projectRef}
}

type preCase struct {
	name   string
	opts   []coretest.Option
	object core.ObjectRef
	kind   core.ActionKind
	want   bool
}

// unitCases are the preconditions of a unit's advancing actions, the
// exceptions of design-flow "单元的下一步" among them.
var unitCases = []preCase{
	{"implementing, start-engineer", unitIn(flow.UnitImplementing), unitRef, core.ActionStartEngineer, true},
	{"ended", unitIn(flow.UnitEnded), unitRef, core.ActionStartEngineer, false},
	{"unit the snapshot lacks", nil, unitRef, core.ActionStartEngineer, false},
	{
		"unfinished advancing action", unitIn(flow.UnitImplementing, coretest.Advancing(core.ActionCheckSubmission)),
		unitRef, core.ActionStartEngineer, false,
	},
	{"own user pause, start-engineer", unitIn(flow.UnitImplementing, hold(flow.HoldUserPause)), unitRef, core.ActionStartEngineer, false},
	{"halted, check-submission", unitIn(flow.UnitImplementing, halted), unitRef, core.ActionCheckSubmission, false},
	{"halted, prepare-worktree", unitIn(flow.UnitAwaitingStart, halted), unitRef, core.ActionPrepareWorktree, false},
	{"halted, open-unit-issue", unitIn(flow.UnitApproved, halted), unitRef, core.ActionOpenUnitIssue, false},
	{"halted, export-and-check-fix", unitIn(flow.UnitHandlingTrainReport, halted), unitRef, core.ActionExportAndCheckFix, false},
	{"awaiting-re-review only, start-engineer", unitIn(flow.UnitApproved, rereviewOnly), unitRef, core.ActionStartEngineer, true},
	{"awaiting-re-review only, start-review", unitIn(flow.UnitOnTrain, rereviewOnly), unitRef, core.ActionStartReview, true},
	{"awaiting-re-review only, check-submission", unitIn(flow.UnitImplementing, rereviewOnly), unitRef, core.ActionCheckSubmission, true},
	{"awaiting-re-review only, hand-over", unitIn(flow.UnitApproved, rereviewOnly), unitRef, core.ActionHandOver, false},
	{"awaiting-re-review only, answer-report", unitIn(flow.UnitHandlingTrainReport, rereviewOnly), unitRef, core.ActionAnswerReport, false},
	{
		"awaiting-re-review only, unboard-for-rework", unitIn(flow.UnitOnTrain, rereviewOnly, decidedForRework),
		unitRef, core.ActionUnboardForRework, true,
	},
	{"halted, unboard-for-rework", unitIn(flow.UnitOnTrain, halted, decidedForRework), unitRef, core.ActionUnboardForRework, false},
	{
		"re-review return's hold, unboard-for-rework", unitIn(flow.UnitOnTrain, rereviewOnly, returnHold, decidedForRework),
		unitRef, core.ActionUnboardForRework, true,
	},
	{"re-review return's hold, start-engineer", unitIn(flow.UnitImplementing, returnHold), unitRef, core.ActionStartEngineer, false},
	{
		"re-review return's hold with the task paused, unboard-for-rework",
		opts(unitIn(flow.UnitOnTrain, returnHold, decidedForRework), []coretest.Option{pausedTask}),
		unitRef, core.ActionUnboardForRework, false,
	},
	{"halted, unboard-to-wait", unitIn(flow.UnitOnTrain, halted, waitsOn), unitRef, core.ActionUnboardToWait, true},
	{
		"task paused, unboard-to-wait", opts(unitIn(flow.UnitOnTrain, waitsOn), []coretest.Option{pausedTask}),
		unitRef, core.ActionUnboardToWait, true,
	},
	{
		"task paused, start-engineer", opts(unitIn(flow.UnitImplementing), []coretest.Option{pausedTask}),
		unitRef, core.ActionStartEngineer, false,
	},
	{"task paused, hand-over", opts(unitIn(flow.UnitApproved), []coretest.Option{pausedTask}), unitRef, core.ActionHandOver, false},
	{
		"halted, rework in place of the architect's unboarding",
		unitIn(flow.UnitOnTrain, halted, decidedForRework, unboarding(port.UnboardReasonWait, core.RequesterArchitect)),
		unitRef, core.ActionUnboardForRework, true,
	},
	{
		"halted, rework in place of the user's unboarding",
		unitIn(flow.UnitOnTrain, halted, decidedForRework, unboarding(port.UnboardReasonWait, core.RequesterUser)),
		unitRef, core.ActionUnboardForRework, true,
	},
	{
		"halted, rework while waiting for others", unitIn(flow.UnitOnTrain, halted, decidedForRework, waitsOn),
		unitRef, core.ActionUnboardForRework, true,
	},
	{
		"task paused, rework while waiting for others",
		opts(unitIn(flow.UnitHandlingTrainReport, decidedForRework, waitsOn), []coretest.Option{pausedTask}),
		unitRef, core.ActionUnboardForRework, true,
	},
	{
		"task paused, rework", opts(unitIn(flow.UnitOnTrain, decidedForRework), []coretest.Option{pausedTask}),
		unitRef, core.ActionUnboardForRework, false,
	},
	{
		"cancel unboarding, unboard-to-wait", unitIn(flow.UnitOnTrain, waitsOn, unboarding(port.UnboardReasonCancel)),
		unitRef, core.ActionUnboardToWait, false,
	},
	{
		"cancel unboarding, answer-report", unitIn(flow.UnitHandlingTrainReport, unboarding(port.UnboardReasonCancel, core.RequesterUser)),
		unitRef, core.ActionAnswerReport, false,
	},
	{
		"project paused, unboard-to-wait", opts(unitIn(flow.UnitOnTrain, waitsOn), []coretest.Option{pausedProject}),
		unitRef, core.ActionUnboardToWait, false,
	},
	{
		"project paused, start-engineer", opts(unitIn(flow.UnitImplementing), []coretest.Option{pausedProject}),
		unitRef, core.ActionStartEngineer, false,
	},
	{
		"dispatch stopped, start-engineer", opts(unitIn(flow.UnitImplementing), []coretest.Option{dispatchStop}),
		unitRef, core.ActionStartEngineer, false,
	},
	{
		"dispatch stopped, start-review", opts(unitIn(flow.UnitInReview), []coretest.Option{dispatchStop}),
		unitRef, core.ActionStartReview, false,
	},
	{
		"dispatch stopped, export-and-check-fix", opts(unitIn(flow.UnitHandlingTrainReport), []coretest.Option{dispatchStop}),
		unitRef, core.ActionExportAndCheckFix, false,
	},
	{
		"dispatch stopped, prepare-worktree awaiting start", opts(unitIn(flow.UnitAwaitingStart), []coretest.Option{dispatchStop}),
		unitRef, core.ActionPrepareWorktree, false,
	},
	{
		"dispatch stopped, prepare-worktree implementing", opts(unitIn(flow.UnitImplementing), []coretest.Option{dispatchStop}),
		unitRef, core.ActionPrepareWorktree, true,
	},
	{
		"dispatch stopped, check-submission", opts(unitIn(flow.UnitImplementing), []coretest.Option{dispatchStop}),
		unitRef, core.ActionCheckSubmission, true,
	},
	{"dispatch stopped, hand-over", opts(unitIn(flow.UnitApproved), []coretest.Option{dispatchStop}), unitRef, core.ActionHandOver, true},
	{
		"dispatch stopped, unboard-for-rework", opts(unitIn(flow.UnitOnTrain, decidedForRework), []coretest.Option{dispatchStop}),
		unitRef, core.ActionUnboardForRework, true,
	},
	{
		"engineer at its limit, start-engineer", opts(unitIn(flow.UnitImplementing), atLimit("s-e", port.SessionKindEngineer, unitRef)),
		unitRef, core.ActionStartEngineer, false,
	},
	{
		"engineer at its limit, start-review", opts(unitIn(flow.UnitInReview), atLimit("s-e", port.SessionKindEngineer, unitRef)),
		unitRef, core.ActionStartReview, true,
	},
	{
		"review at its limit, export-and-check-fix",
		opts(unitIn(flow.UnitHandlingTrainReport), atLimit("s-r", port.SessionKindReviewer, unitRef)),
		unitRef, core.ActionExportAndCheckFix, false,
	},
}

// otherCases are the preconditions of the advancing actions of a task, a
// report, the project and a requirement.
var otherCases = []preCase{
	{"task decomposing", []coretest.Option{coretest.WithTask(task, flow.TaskDecomposing)}, taskRef, core.ActionStartArchitect, true},
	{"architect running", opts([]coretest.Option{coretest.WithTask(task, flow.TaskDecomposing)},
		running("s-a", port.SessionKindArchitect, taskRef)), taskRef, core.ActionStartArchitect, false},
	{
		"architect asked to stop", opts([]coretest.Option{coretest.WithTask(task, flow.TaskVerifying)},
			running("s-a", port.SessionKindArchitect, taskRef, func(r *core.RunView) { r.StopAsked = true })),
		taskRef, core.ActionStartArchitect, false,
	},
	{
		"architect's run ended, outcome not processed",
		opts([]coretest.Option{coretest.WithTask(task, flow.TaskDecomposing, taskRun(flow.RunRunning))},
			endedRun("s-a", port.SessionKindArchitect, taskRef)),
		taskRef, core.ActionStartArchitect, false,
	},
	{
		"architect's run ended, stop not processed",
		opts([]coretest.Option{coretest.WithTask(task, flow.TaskVerifying, taskRun(flow.RunStopRequested))},
			endedRun("s-a", port.SessionKindArchitect, taskRef)),
		taskRef, core.ActionStartArchitect, false,
	},
	{
		"architect's run ended, outcome processed",
		opts([]coretest.Option{coretest.WithTask(task, flow.TaskDecomposing, taskRun(flow.RunNone))},
			endedRun("s-a", port.SessionKindArchitect, taskRef)),
		taskRef, core.ActionStartArchitect, true,
	},
	{"task paused", []coretest.Option{pausedTask}, taskRef, core.ActionStartArchitect, false},
	{
		"task's project paused",
		[]coretest.Option{coretest.WithTask(task, flow.TaskDecomposing), pausedProject},
		taskRef, core.ActionStartArchitect, false,
	},
	{
		"task under a dispatch stop",
		[]coretest.Option{coretest.WithTask(task, flow.TaskDecomposing), dispatchStop},
		taskRef, core.ActionStartArchitect, false,
	},
	{"task ended, reply-only start", endedTask, taskRef, core.ActionStartArchitect, true},
	{"task ended and paused, reply-only start", []coretest.Option{pausedEndedTask}, taskRef, core.ActionStartArchitect, true},
	{"task ended, architect running", opts(endedTask,
		running("s-a", port.SessionKindArchitect, taskRef)), taskRef, core.ActionStartArchitect, false},
	{
		"task ended, unfinished start",
		[]coretest.Option{coretest.WithTask(task, flow.TaskEnded, taskAdvancing)},
		taskRef, core.ActionStartArchitect, false,
	},
	{"task ended, project paused", opts(endedTask, []coretest.Option{pausedProject}), taskRef, core.ActionStartArchitect, false},
	{"task ended, dispatch stopped", opts(endedTask, []coretest.Option{dispatchStop}), taskRef, core.ActionStartArchitect, false},
	{"task ended, architect at its limit", opts(endedTask,
		atLimit("s-a", port.SessionKindArchitect, taskRef)), taskRef, core.ActionStartArchitect, false},
	{"task the snapshot lacks", nil, taskRef, core.ActionStartArchitect, false},
	{
		"task's unfinished start",
		[]coretest.Option{coretest.WithTask(task, flow.TaskDecomposing, taskAdvancing)},
		taskRef, core.ActionStartArchitect, false,
	},
	{"architect at its limit", opts([]coretest.Option{coretest.WithTask(task, flow.TaskDecomposing)},
		atLimit("s-a", port.SessionKindArchitect, taskRef)), taskRef, core.ActionStartArchitect, false},
	{
		"task at the iteration limit",
		[]coretest.Option{coretest.WithTask(task, flow.TaskVerifying, coretest.TaskHoldOf(flow.HoldIterationLimit))},
		taskRef, core.ActionStartArchitect, true,
	},
	{"task's unit held", unitIn(flow.UnitImplementing, hold(flow.HoldUserPause)), taskRef, core.ActionStartArchitect, true},
	{"task withdrawing", opts([]coretest.Option{
		coretest.WithTask(task, flow.TaskWithdrawing, coretest.TaskHoldOf(flow.HoldUserPause)), pausedProject, dispatchStop,
	}, running("s-a", port.SessionKindArchitect, taskRef)), taskRef, core.ActionStartArchitect, true},
	{
		"task withdrawing, unfinished start",
		[]coretest.Option{coretest.WithTask(task, flow.TaskWithdrawing, taskAdvancing)},
		taskRef, core.ActionStartArchitect, false,
	},

	{"report evaluating", []coretest.Option{coretest.WithReport(report, flow.ReportTriaging)}, reportRef, core.ActionStartTriage, true},
	{"triage running", opts([]coretest.Option{coretest.WithReport(report, flow.ReportTriaging)},
		running("s-t", port.SessionKindTriager, reportRef)), reportRef, core.ActionStartTriage, false},
	{"triage running, check", opts([]coretest.Option{coretest.WithReport(report, flow.ReportTriaging)},
		running("s-t", port.SessionKindTriager, reportRef)), reportRef, core.ActionCheckTriageConclusion, false},
	{
		"triage's run ended, outcome not processed",
		opts([]coretest.Option{coretest.WithReport(report, flow.ReportTriaging, reportRun(flow.RunRunning))},
			endedRun("s-t", port.SessionKindTriager, reportRef)),
		reportRef, core.ActionStartTriage, false,
	},
	{
		"triage's run ended, outcome processed",
		opts([]coretest.Option{coretest.WithReport(report, flow.ReportTriaging, reportRun(flow.RunNone))},
			endedRun("s-t", port.SessionKindTriager, reportRef)),
		reportRef, core.ActionStartTriage, true,
	},
	{
		"report's project paused, check",
		[]coretest.Option{coretest.WithReport(report, flow.ReportTriaging), pausedProject},
		reportRef, core.ActionCheckTriageConclusion, false,
	},
	{
		"report under a dispatch stop, start",
		[]coretest.Option{coretest.WithReport(report, flow.ReportTriaging), dispatchStop},
		reportRef, core.ActionStartTriage, false,
	},
	{
		"report under a dispatch stop, check",
		[]coretest.Option{coretest.WithReport(report, flow.ReportTriaging), dispatchStop},
		reportRef, core.ActionCheckTriageConclusion, true,
	},
	{
		"report's unfinished action",
		[]coretest.Option{coretest.WithReport(report, flow.ReportTriaging, reportAdvancing)},
		reportRef, core.ActionCheckTriageConclusion, false,
	},
	{"triage at its limit", opts([]coretest.Option{coretest.WithReport(report, flow.ReportTriaging)},
		atLimit("s-t", port.SessionKindTriager, reportRef)), reportRef, core.ActionStartTriage, false},

	{"dispatcher", nil, projectRef, core.ActionStartDispatcher, true},
	{"dispatcher running", running("s-d", port.SessionKindDispatcher, projectRef), projectRef, core.ActionStartDispatcher, false},
	{"dispatcher, project paused", []coretest.Option{pausedProject}, projectRef, core.ActionStartDispatcher, false},
	{"dispatcher under a dispatch stop", []coretest.Option{dispatchStop}, projectRef, core.ActionStartDispatcher, false},
	{
		"dispatcher's unfinished start",
		[]coretest.Option{coretest.WithProjectView(projectAdvancing)},
		projectRef, core.ActionStartDispatcher, false,
	},
	{"dispatcher at its limit", atLimit("s-d", port.SessionKindDispatcher, projectRef), projectRef, core.ActionStartDispatcher, false},

	{
		"requirement, project paused and dispatch stopped",
		[]coretest.Option{pausedProject, dispatchStop},
		reqRef, core.ActionCheckRequirement, true,
	},
}

// TestPrecondition checks the precondition of every object's advancing
// actions, each exception of design-flow "单元的下一步" and "任务的判定表"
// with a case that fails without it.
func TestPrecondition(t *testing.T) {
	for _, tc := range append(unitCases, otherCases...) {
		t.Run(tc.name, func(t *testing.T) {
			s := coretest.NewSnapshot(project, now, tc.opts...)
			if got := stop.Precondition(s, tc.object, tc.kind); got != tc.want {
				t.Errorf("Precondition(%s %s, %s) = %v, want %v", tc.object.Kind, tc.object.ID, tc.kind, got, tc.want)
			}
		})
	}
}

// TestPreconditionEndedTaskOtherKinds checks that an ended task, paused by
// the user or not, holds back every advancing action but the start of its
// architect (design-flow "任务的判定表").
func TestPreconditionEndedTaskOtherKinds(t *testing.T) {
	for _, k := range core.ActionKind("").Values() {
		if !k.Props().Advancing || k == core.ActionStartArchitect {
			continue
		}
		for i, o := range [][]coretest.Option{endedTask, {pausedEndedTask}} {
			if stop.Precondition(coretest.NewSnapshot(project, now, o...), taskRef, k) {
				t.Errorf("Precondition(ended task %d, %s) = true, want false", i, k)
			}
		}
	}
}

// TestMayAdvance checks the preconditions of a step without an advancing
// action, a task's end among them, which a stop of dispatch does not hold
// back.
func TestMayAdvance(t *testing.T) {
	decomposing := coretest.WithTask(task, flow.TaskDecomposing)
	for _, tc := range []struct {
		name   string
		opts   []coretest.Option
		object core.ObjectRef
		want   bool
	}{
		{"task's end", []coretest.Option{decomposing}, taskRef, true},
		{"task's end, architect running", opts([]coretest.Option{decomposing}, running("s-a", port.SessionKindArchitect, taskRef)), taskRef, false},
		{"task's end, architect's outcome not processed", opts([]coretest.Option{
			coretest.WithTask(task, flow.TaskDecomposing, taskRun(flow.RunRunning)),
		}, endedRun("s-a", port.SessionKindArchitect, taskRef)), taskRef, false},
		{"task's end, task paused", []coretest.Option{pausedTask}, taskRef, false},
		{"task's end, project paused", []coretest.Option{decomposing, pausedProject}, taskRef, false},
		{"task's end, dispatch stopped", []coretest.Option{decomposing, dispatchStop}, taskRef, true},
		{"task's end, architect at its limit", opts([]coretest.Option{decomposing}, atLimit("s-a", port.SessionKindArchitect, taskRef)), taskRef, true},
		{"task's end, unfinished start", []coretest.Option{coretest.WithTask(task, flow.TaskDecomposing, taskAdvancing)}, taskRef, false},
		{"task ended", []coretest.Option{coretest.WithTask(task, flow.TaskEnded)}, taskRef, false},
		{"task withdrawing, architect running and paused", opts([]coretest.Option{
			coretest.WithTask(task, flow.TaskWithdrawing, coretest.TaskHoldOf(flow.HoldUserPause)), pausedProject,
		}, running("s-a", port.SessionKindArchitect, taskRef)), taskRef, true},
		{"unit awaiting re-review only", unitIn(flow.UnitApproved, rereviewOnly), unitRef, true},
		{"unit halted", unitIn(flow.UnitImplementing, halted), unitRef, false},
		{"unit, task paused", opts(unitIn(flow.UnitImplementing), []coretest.Option{pausedTask}), unitRef, false},
		{"unit, cancel unboarding", unitIn(flow.UnitOnTrain, unboarding(port.UnboardReasonCancel)), unitRef, false},
		{"unit, dispatch stopped", opts(unitIn(flow.UnitImplementing), []coretest.Option{dispatchStop}), unitRef, true},
		{"report, triage running", opts([]coretest.Option{coretest.WithReport(report, flow.ReportTriaging)},
			running("s-t", port.SessionKindTriager, reportRef)), reportRef, false},
		{"project, dispatcher running", running("s-d", port.SessionKindDispatcher, projectRef), projectRef, false},
		{"requirement, project paused", []coretest.Option{pausedProject}, reqRef, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := coretest.NewSnapshot(project, now, tc.opts...)
			if got := stop.MayAdvance(s, tc.object); got != tc.want {
				t.Errorf("MayAdvance(%s %s) = %v, want %v", tc.object.Kind, tc.object.ID, got, tc.want)
			}
		})
	}
}

// TestConditions checks each blocker of a unit, a task, a report and the
// project.
func TestConditions(t *testing.T) {
	for _, tc := range []struct {
		name   string
		opts   []coretest.Option
		object core.ObjectRef
		want   stop.Blockers
	}{
		{
			"unit on train", opts(unitIn(flow.UnitOnTrain, rereviewOnly, unboarding(port.UnboardReasonCancel),
				coretest.Advancing(core.ActionUnboardForRework)),
				[]coretest.Option{pausedProject, dispatchStop}, running("s-e", port.SessionKindEngineer, unitRef)),
			unitRef,
			stop.Blockers{
				ReReviewOnly: true, CancelUnboard: true, ProjectPaused: true, Advancing: true, DispatchStopped: true, Running: true,
			},
		},
		{
			"unit halted awaiting re-review, task paused", opts(unitIn(flow.UnitApproved, rereviewOnly, halted), []coretest.Option{pausedTask}),
			unitRef,
			stop.Blockers{Held: true, TaskPaused: true},
		},
		{
			"unit awaiting re-review, task paused", opts(unitIn(flow.UnitApproved, rereviewOnly), []coretest.Option{pausedTask}),
			unitRef,
			stop.Blockers{TaskPaused: true},
		},
		{
			"unit unboarding to wait", unitIn(flow.UnitOnTrain, unboarding(port.UnboardReasonWait, core.RequesterUser)),
			unitRef,
			stop.Blockers{},
		},
		{
			"unit reviewed, run asked to stop", opts(unitIn(flow.UnitInReview),
				running("s-r", port.SessionKindReviewer, unitRef, func(r *core.RunView) { r.StopAsked = true })),
			unitRef,
			stop.Blockers{Running: true},
		},
		{
			"unit, engineer's outcome not processed", opts(unitIn(flow.UnitImplementing, coretest.WithRun(flow.RunRunning)),
				endedRun("s-e", port.SessionKindEngineer, unitRef)),
			unitRef,
			stop.Blockers{Running: true},
		},
		{"unit ended", unitIn(flow.UnitEnded), unitRef, stop.Blockers{Ended: true}},
		{"unit the snapshot lacks", nil, unitRef, stop.Blockers{Ended: true}},
		{
			"task", opts([]coretest.Option{coretest.WithTask(task, flow.TaskVerifying,
				coretest.TaskHoldOf(flow.HoldUserPause), coretest.TaskHoldOf(flow.HoldIterationLimit), taskAdvancing)},
				running("s-a", port.SessionKindArchitect, taskRef)),
			taskRef,
			stop.Blockers{Held: true, TaskPaused: true, Advancing: true, Running: true},
		},
		{"task paused only", []coretest.Option{pausedTask}, taskRef, stop.Blockers{TaskPaused: true}},
		{
			"task, architect's stop not processed", opts([]coretest.Option{coretest.WithTask(task, flow.TaskVerifying,
				taskRun(flow.RunStopRequested))}, endedRun("s-a", port.SessionKindArchitect, taskRef)),
			taskRef,
			stop.Blockers{Running: true},
		},
		{"report, triage's outcome not processed", opts([]coretest.Option{coretest.WithReport(report, flow.ReportTriaging,
			reportRun(flow.RunRunning))}, endedRun("s-t", port.SessionKindTriager, reportRef)), reportRef, stop.Blockers{Running: true}},
		{"task ended", []coretest.Option{coretest.WithTask(task, flow.TaskEnded)}, taskRef, stop.Blockers{Ended: true}},
		{"report", opts([]coretest.Option{coretest.WithReport(report, flow.ReportTriaging, reportAdvancing)},
			running("s-t", port.SessionKindTriager, reportRef)), reportRef, stop.Blockers{Advancing: true, Running: true}},
		{
			"project", opts([]coretest.Option{coretest.WithProjectView(projectAdvancing), dispatchStop},
				running("s-d", port.SessionKindDispatcher, projectRef)),
			projectRef,
			stop.Blockers{Advancing: true, DispatchStopped: true, Running: true},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := coretest.NewSnapshot(project, now, tc.opts...)
			if got := stop.Conditions(s, tc.object); got != tc.want {
				t.Errorf("Conditions(%s %s) = %+v, want %+v", tc.object.Kind, tc.object.ID, got, tc.want)
			}
		})
	}
}
