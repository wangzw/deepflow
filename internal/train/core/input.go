package core

// Input is one operation of the caller or the result of one action. Each kind is its own type in this package;
// a result carries the ActionKey of the action it answers.
type Input interface {
	input()
}

// Submit hands one approved unit to the train. It is an operation.
type Submit struct {
	Unit         UnitRef
	Approval     ApprovalRef
	Urgent       bool
	Priority     Priority
	Commits      CommitRange
	Dependencies []Dependency
	Location     BuildLocationRef
}

// Update sets the urgent flag, priority and dependencies of the unit's latest boarding entry. It is an operation.
type Update struct {
	Unit         UnitRef
	Urgent       bool
	Priority     Priority
	Dependencies []Dependency
}

// FetchDone is the success of a Fetch action.
type FetchDone struct {
	Key ActionKey
}

// ReplayDone is the success of a Replay action; Tip is the tip the replay produced.
type ReplayDone struct {
	Key ActionKey
	Tip CommitRef
}

// BasicCheckDone is the success of a RunBasicCheck action. NotSwitchedBack tells that the step did not switch the
// build location back to where it began.
type BasicCheckDone struct {
	Key             ActionKey
	NotSwitchedBack bool
}

// StepFailed is the result of a script step that ended without a result: lost, terminated at its timeout, or
// exited in error. NeverStarted tells that the step was never confirmed to have started.
type StepFailed struct {
	Key          ActionKey
	NeverStarted bool
}

// RestoreDone is the result of a Restore action; Restored is false when the build location could not be restored.
type RestoreDone struct {
	Key      ActionKey
	Restored bool
}

// PushDone is the success of a Push action; Branch is the branch that was pushed.
type PushDone struct {
	Key    ActionKey
	Branch BranchRef
}

// CheckStartDone is the success of a StartCheck action.
type CheckStartDone struct {
	Key     ActionKey
	Request CheckRequestRef
	Link    string
}

// Conclusion is what a ReadConclusion action found.
type Conclusion string

// Conclusions a result of ReadConclusion carries.
const (
	ConclusionPending Conclusion = "pending"
	ConclusionPassed  Conclusion = "passed"
)

// CheckConcluded is the result of a ReadConclusion action. Checks are the checks of the check request, taken
// over when the conclusion is passed.
type CheckConcluded struct {
	Key        ActionKey
	Conclusion Conclusion
	Checks     []Check
}

// FastForwardOutcome is the outcome of a FastForward action this package handles.
type FastForwardOutcome string

// Fast-forward outcomes.
const (
	FastForwardSucceeded FastForwardOutcome = "succeeded"
	FastForwardUnknown   FastForwardOutcome = "unknown"
)

// FastForwardDone is the result of a FastForward action.
type FastForwardDone struct {
	Key     ActionKey
	Outcome FastForwardOutcome
}

// TipReadDone is the result of a ReadTip action.
type TipReadDone struct {
	Key ActionKey
	Tip CommitRef
}

// ReplayConflict is the result of a Replay action that met a conflict; Commits and Files name what conflicted.
type ReplayConflict struct {
	Key     ActionKey
	Commits []CommitRef
	Files   []string
}

// CheckFailed is the result of a ReadConclusion action that found the check failed. Failures are the failed
// items with their files; ChangedFiles are the files the segment changes.
type CheckFailed struct {
	Key          ActionKey
	Failures     []CheckFailure
	ChangedFiles []string
}

// Alight makes the unit's boarding entry leave the train. It is an operation.
type Alight struct {
	Unit UnitRef
}

// FixAnswer answers a report with a fixed segment to board again. It is an operation.
type FixAnswer struct {
	Report ReportNumber
	Fix    FixedSegment
}

// RebuildAnswer answers a report by building the segment again. It is an operation.
type RebuildAnswer struct {
	Report ReportNumber
}

// Hold puts the unit's boarding entry on hold. It is an operation.
type Hold struct {
	Unit UnitRef
}

// Release lifts the hold of the unit's boarding entry. It is an operation.
type Release struct {
	Unit UnitRef
}

func (Submit) input()          {}
func (Update) input()          {}
func (Hold) input()            {}
func (Release) input()         {}
func (ReplayConflict) input()  {}
func (CheckFailed) input()     {}
func (Alight) input()          {}
func (FixAnswer) input()       {}
func (RebuildAnswer) input()   {}
func (FetchDone) input()       {}
func (ReplayDone) input()      {}
func (BasicCheckDone) input()  {}
func (StepFailed) input()      {}
func (RestoreDone) input()     {}
func (PushDone) input()        {}
func (CheckStartDone) input()  {}
func (CheckConcluded) input()  {}
func (FastForwardDone) input() {}
func (TipReadDone) input()     {}
