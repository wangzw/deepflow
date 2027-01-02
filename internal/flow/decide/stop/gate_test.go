package stop_test

import (
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/stop"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	issue    = stop.VerdictIssue
	withhold = stop.VerdictWithhold
	later    = stop.VerdictAfterResume
)

var (
	sessionRef = core.ObjectRef{Kind: core.ObjectSession, ID: "s-a"}
	branchRef  = core.ObjectRef{Kind: core.ObjectTargetBranch, ID: "main"}
	heldUnit   = unitIn(flow.UnitImplementing, halted)
	closeOut   = stop.PurposeCloseOut
	byDefault  = stop.PurposeDefault
)

type gateCase struct {
	name    string
	opts    []coretest.Option
	action  core.Action
	purpose stop.Purpose
	want    stop.Verdict
}

func act(kind core.ActionKind, o core.ObjectRef) core.Action {
	return core.Action{Kind: kind, Project: project, Object: o, Key: "k"}
}

// matrixRow returns the cases of one action in the three columns of
// design-flow "搁置和暂停的判定表": with a hold (held), with the project paused
// and under a stop of dispatch (base, without a hold).
func matrixRow(name string, a core.Action, p stop.Purpose, base, held []coretest.Option, want [3]stop.Verdict) []gateCase {
	return []gateCase{
		{name + "/held", held, a, p, want[0]},
		{name + "/project paused", opts(base, []coretest.Option{pausedProject}), a, p, want[1]},
		{name + "/dispatch stopped", opts(base, []coretest.Option{dispatchStop}), a, p, want[2]},
	}
}

// unitRow is matrixRow for an action about the unit in state, held by a
// halted hold.
func unitRow(name string, kind core.ActionKind, p stop.Purpose, state flow.UnitState, want [3]stop.Verdict, edits ...coretest.UnitEdit) []gateCase {
	held := unitIn(state, slices.Concat(edits, []coretest.UnitEdit{halted})...)
	return matrixRow(name, act(kind, unitRef), p, unitIn(state, edits...), held, want)
}

// otherRow is matrixRow for an action about another object, beside a held
// unit of the task.
func otherRow(name string, a core.Action, p stop.Purpose, base []coretest.Option, want [3]stop.Verdict) []gateCase {
	return matrixRow(name, a, p, base, opts(heldUnit, base), want)
}

var (
	decomposingTask = []coretest.Option{coretest.WithTask(task, flow.TaskDecomposing)}
	endedTask       = []coretest.Option{coretest.WithTask(task, flow.TaskEnded)}
	triagedReport   = []coretest.Option{coretest.WithReport(report, flow.ReportTriaging)}
)

// gateCases are the rows of design-flow "搁置和暂停的判定表" in its three
// columns, in the order of the table, then the sentence on a task's user
// pause.
var gateCases = slices.Concat(
	unitRow("start-engineer", core.ActionStartEngineer, byDefault, flow.UnitImplementing, [3]stop.Verdict{withhold, withhold, withhold}),
	unitRow("start-review", core.ActionStartReview, byDefault, flow.UnitInReview, [3]stop.Verdict{withhold, withhold, withhold}),
	[]gateCase{
		{"start-engineer awaiting re-review only", unitIn(flow.UnitApproved, rereviewOnly), act(core.ActionStartEngineer, unitRef), byDefault, issue},
		{"start-review awaiting re-review only", unitIn(flow.UnitOnTrain, rereviewOnly), act(core.ActionStartReview, unitRef), byDefault, issue},
		{"start-engineer after the approval's deletion", unitIn(flow.UnitImplementing, rereviewOnly), act(core.ActionStartEngineer, unitRef), byDefault, issue},
	},
	otherRow("start-architect", act(core.ActionStartArchitect, taskRef), byDefault, decomposingTask, [3]stop.Verdict{issue, withhold, withhold}),
	otherRow("start-dispatcher", act(core.ActionStartDispatcher, projectRef), byDefault, nil, [3]stop.Verdict{issue, withhold, withhold}),
	otherRow("start-triage", act(core.ActionStartTriage, reportRef), byDefault, triagedReport, [3]stop.Verdict{issue, withhold, withhold}),
	unitRow("prepare-worktree", core.ActionPrepareWorktree, byDefault, flow.UnitImplementing, [3]stop.Verdict{withhold, withhold, issue}),
	unitRow("prepare-worktree awaiting start", core.ActionPrepareWorktree, byDefault, flow.UnitAwaitingStart, [3]stop.Verdict{withhold, withhold, withhold}),
	unitRow("open-unit-issue", core.ActionOpenUnitIssue, byDefault, flow.UnitApproved, [3]stop.Verdict{withhold, withhold, issue}),
	unitRow("check-submission", core.ActionCheckSubmission, byDefault, flow.UnitImplementing, [3]stop.Verdict{withhold, withhold, issue}),
	unitRow("export-and-check-fix", core.ActionExportAndCheckFix, byDefault, flow.UnitHandlingTrainReport, [3]stop.Verdict{withhold, withhold, withhold}),
	unitRow("hand-over", core.ActionHandOver, byDefault, flow.UnitApproved, [3]stop.Verdict{withhold, withhold, issue}),
	unitRow("answer-report", core.ActionAnswerReport, byDefault, flow.UnitHandlingTrainReport, [3]stop.Verdict{withhold, withhold, issue}),
	unitRow("unboard-for-rework", core.ActionUnboardForRework, byDefault, flow.UnitOnTrain, [3]stop.Verdict{withhold, withhold, issue}, decidedForRework),
	[]gateCase{
		{
			"unboard-for-rework after a re-review return", unitIn(flow.UnitOnTrain, rereviewOnly, returnHold, decidedForRework),
			act(core.ActionUnboardForRework, unitRef), byDefault, issue,
		},
	},
	unitRow("unboard-to-wait", core.ActionUnboardToWait, byDefault, flow.UnitOnTrain, [3]stop.Verdict{issue, withhold, issue}, waitsOn),
	unitRow("unboard-to-wait asked by the user", core.ActionUnboardToWait, byDefault, flow.UnitOnTrain, [3]stop.Verdict{issue, withhold, issue},
		unboarding(port.UnboardReasonWait, core.RequesterUser)),
	unitRow("rework in place of the architect's unboarding", core.ActionUnboardForRework, byDefault, flow.UnitOnTrain,
		[3]stop.Verdict{issue, withhold, issue}, decidedForRework, unboarding(port.UnboardReasonWait, core.RequesterArchitect)),
	unitRow("unboard-for-cancel", core.ActionUnboardForCancel, byDefault, flow.UnitOnTrain, [3]stop.Verdict{issue, issue, issue},
		unboarding(port.UnboardReasonCancel, core.RequesterUser)),
	otherRow("stop-run", act(core.ActionStopRun, sessionRef), byDefault, nil, [3]stop.Verdict{issue, issue, issue}),
	unitRow("hold-on-train", core.ActionHoldOnTrain, byDefault, flow.UnitOnTrain, [3]stop.Verdict{issue, issue, issue}),
	otherRow("pause-project-on-train", act(core.ActionPauseProjectOnTrain, projectRef), byDefault, nil, [3]stop.Verdict{issue, issue, issue}),
	otherRow("deliver-user-message", act(core.ActionDeliverUserMessage, sessionRef), byDefault, nil, [3]stop.Verdict{issue, issue, issue}),
	otherRow("open-task-issue", act(core.ActionOpenTaskIssue, taskRef), byDefault, decomposingTask, [3]stop.Verdict{issue, later, issue}),
	unitRow("reopen-unit-issue", core.ActionReopenUnitIssue, byDefault, flow.UnitImplementing, [3]stop.Verdict{issue, later, issue}),
	otherRow("reopen-task-issue", act(core.ActionReopenTaskIssue, taskRef), byDefault, decomposingTask, [3]stop.Verdict{issue, later, issue}),
	unitRow("link-unit-issue", core.ActionLinkUnitIssue, byDefault, flow.UnitImplementing, [3]stop.Verdict{issue, later, issue}),
	unitRow("unlink-unit-issue", core.ActionUnlinkUnitIssue, byDefault, flow.UnitImplementing, [3]stop.Verdict{issue, later, issue}),
	unitRow("update-handed-unit", core.ActionUpdateHandedUnit, byDefault, flow.UnitOnTrain, [3]stop.Verdict{issue, later, issue}),
	otherRow("deliver-to-project", act(core.ActionDeliverToProject, reportRef), byDefault, triagedReport, [3]stop.Verdict{issue, issue, issue}),
	otherRow("close-out update-remote-refs", act(core.ActionUpdateRemoteRefs, branchRef), closeOut, nil, [3]stop.Verdict{issue, later, issue}),
	unitRow("close-out compute-change-size", core.ActionComputeChangeSize, closeOut, flow.UnitEnded, [3]stop.Verdict{issue, later, issue}),
	unitRow("close-out close-unit-issue", core.ActionCloseUnitIssue, closeOut, flow.UnitEnded, [3]stop.Verdict{issue, later, issue}),
	otherRow("close-out close-task-issue", act(core.ActionCloseTaskIssue, taskRef), closeOut, endedTask, [3]stop.Verdict{issue, later, issue}),
	unitRow("close-out clean-up-branch-and-worktree", core.ActionCleanUpBranchAndWorktree, closeOut, flow.UnitEnded,
		[3]stop.Verdict{issue, later, issue}),
	otherRow("close-out end-session", act(core.ActionEndSession, sessionRef), closeOut, endedTask, [3]stop.Verdict{issue, later, issue}),
	[]gateCase{
		{"end-session outside a close-out", []coretest.Option{pausedProject}, act(core.ActionEndSession, sessionRef), byDefault, issue},
		{"stop-run in a close-out", []coretest.Option{pausedProject}, act(core.ActionStopRun, sessionRef), closeOut, issue},
	},
	otherRow("interrupt-run", act(core.ActionInterruptRun, sessionRef), byDefault, nil, [3]stop.Verdict{issue, issue, issue}),
	otherRow("terminate-run", act(core.ActionTerminateRun, sessionRef), byDefault, nil, [3]stop.Verdict{issue, issue, issue}),
	otherRow("suspend-project-sandbox", act(core.ActionSuspendProjectSandbox, projectRef), byDefault, nil, [3]stop.Verdict{issue, issue, issue}),
	otherRow("fetch-target-branch", act(core.ActionFetchTargetBranch, projectRef), byDefault, nil, [3]stop.Verdict{issue, issue, issue}),
	otherRow("rebuild-project-sandbox", act(core.ActionRebuildProjectSandbox, projectRef), byDefault, nil, [3]stop.Verdict{issue, later, issue}),
	[]gateCase{
		{
			"task paused, its unit's start-engineer", opts(unitIn(flow.UnitImplementing), []coretest.Option{pausedTask}),
			act(core.ActionStartEngineer, unitRef), byDefault, withhold,
		},
		{
			"task paused, its unit's unboard-to-wait", opts(unitIn(flow.UnitOnTrain, waitsOn), []coretest.Option{pausedTask}),
			act(core.ActionUnboardToWait, unitRef), byDefault, issue,
		},
		{
			"task paused, its unit's link-unit-issue", opts(unitIn(flow.UnitImplementing), []coretest.Option{pausedTask}),
			act(core.ActionLinkUnitIssue, unitRef), byDefault, issue,
		},
		{"task paused, start-architect", []coretest.Option{pausedTask}, act(core.ActionStartArchitect, taskRef), byDefault, withhold},
		{"task paused, the architect's user words", []coretest.Option{pausedTask}, act(core.ActionDeliverUserMessage, sessionRef), byDefault, issue},
	},
)

// TestGate checks every row of design-flow "搁置和暂停的判定表" in each of its
// three columns, and a task's user pause acting on its units as a hold and on
// its architect as a pause of the project.
func TestGate(t *testing.T) {
	for _, tc := range gateCases {
		t.Run(tc.name, func(t *testing.T) {
			s := coretest.NewSnapshot(project, now, tc.opts...)
			if got := stop.Gate(s, tc.action, tc.purpose); got != tc.want {
				t.Errorf("Gate(%s, %s) = %s, want %s", tc.action.Kind, tc.purpose, got, tc.want)
			}
		})
	}
}
