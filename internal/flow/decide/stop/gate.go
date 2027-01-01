package stop

import (
	"slices"

	"github.com/wangzw/deepflow/internal/flow/core"
)

// Verdict is what a rule does with an action it would record, under the holds,
// pauses and stops of dispatch in force (design-flow "搁置和暂停的判定表").
type Verdict string

// The verdicts.
const (
	// VerdictIssue: record the action.
	VerdictIssue Verdict = "issue"
	// VerdictWithhold: record nothing; the action's owner derives it again
	// from the state once nothing holds it back.
	VerdictWithhold Verdict = "withhold"
	// VerdictAfterResume: record nothing while the project is paused; the
	// action's owner derives it again from the state once the project
	// resumes.
	VerdictAfterResume Verdict = "after-resume"
)

// Purpose is what a rule records an action for, where the table treats one
// kind differently by what it is for.
type Purpose string

// The purposes.
const (
	// PurposeDefault: anything but a close-out.
	PurposeDefault Purpose = "default"
	// PurposeCloseOut: the close-out of an ended unit or task.
	PurposeCloseOut Purpose = "close-out"
)

// Gate returns the verdict for a rule recording a for p on s, by the rows of
// design-flow "搁置和暂停的判定表": an advancing action is issued when
// Precondition lets it go ahead and withheld otherwise; while the project is
// paused, the kinds the table leaves until it resumes and every action of a
// close-out get VerdictAfterResume; everything else is issued.
func Gate(s *core.Snapshot, a core.Action, p Purpose) Verdict {
	switch {
	case a.Kind.Props().Advancing:
		if Precondition(s, a.Object, a.Kind) {
			return VerdictIssue
		}
		return VerdictWithhold
	case s.ProjectView.PausedSince == nil || slices.Contains(alwaysIssued, a.Kind):
		return VerdictIssue
	case p == PurposeCloseOut || slices.Contains(afterResume, a.Kind):
		return VerdictAfterResume
	}
	return VerdictIssue
}

// alwaysIssued are the kinds Gate issues whatever the purpose and the state.
// A delivery to another project is not left until the sending project
// resumes.
var alwaysIssued = []core.ActionKind{
	core.ActionStopRun, core.ActionInterruptRun, core.ActionTerminateRun, core.ActionDeliverUserMessage,
	core.ActionUnboardForCancel, core.ActionHoldOnTrain, core.ActionPauseProjectOnTrain,
	core.ActionDeliverToProject, core.ActionSuspendProjectSandbox, core.ActionFetchTargetBranch,
}

// afterResume are the kinds left until the project resumes whatever the
// purpose.
var afterResume = []core.ActionKind{
	core.ActionOpenTaskIssue, core.ActionReopenUnitIssue, core.ActionReopenTaskIssue,
	core.ActionLinkUnitIssue, core.ActionUnlinkUnitIssue, core.ActionUpdateHandedUnit,
	core.ActionRebuildProjectSandbox,
}
