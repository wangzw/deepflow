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

// FetchDone is the success of a Fetch action; Tip is the commit the remote-tracking reference of the target branch
// points to after the fetch.
type FetchDone struct {
	Key ActionKey
	Tip CommitRef
}

// ReplayDone is the success of a Replay action; Tip is the tip the replay produced and ChangedFiles are the files
// it changed.
type ReplayDone struct {
	Key          ActionKey
	Tip          CommitRef
	ChangedFiles []string
}

// NoChange is the result of a Replay action that changed nothing: the content is already on the base.
type NoChange struct {
	Key ActionKey
}

// BasicCheckDone is the success of a RunBasicCheck action. NotSwitchedBack tells that the step did not switch the
// build location back to where it began.
type BasicCheckDone struct {
	Key             ActionKey
	NotSwitchedBack bool
}

// BasicCheckFailed is the result of a RunBasicCheck action whose command failed; Output is the command's output.
// NotSwitchedBack is as in BasicCheckDone.
type BasicCheckFailed struct {
	Key             ActionKey
	Output          string
	NotSwitchedBack bool
}

// ContainsChecked is the result of a CheckContains action; On are the commits of the action the target branch
// contains, and Tip is the tip of the target branch the check ran against.
type ContainsChecked struct {
	Key ActionKey
	On  []CommitRef
	Tip CommitRef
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

// SandboxResumed is the success of a ResumeSandbox action.
type SandboxResumed struct {
	Key ActionKey
}

// CredentialsPresent is the result of a CheckCredentials action that found every build credential it names.
type CredentialsPresent struct {
	Key ActionKey
}

// BlockCause is why an action could not run in the project sandbox.
type BlockCause string

// Block causes.
const (
	// BlockBackend means the sandbox backend is unreachable or has no capacity.
	BlockBackend BlockCause = "backend"
	// BlockMountRefused means the project sandbox refused a mount when it was resumed.
	BlockMountRefused BlockCause = "mount_refused"
	// BlockCredentialsMissing means build credentials could not be obtained, at the check or at the launch of the
	// basic check.
	BlockCredentialsMissing BlockCause = "credentials_missing"
)

// ActionBlocked is the result of a script step, ResumeSandbox or CheckCredentials action that did not run. Directory
// is the refused mount of BlockMountRefused; Credentials are the names of the credentials BlockCredentialsMissing
// could not obtain.
type ActionBlocked struct {
	Key         ActionKey
	Cause       BlockCause
	Directory   string
	Credentials []string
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

// Fast-forward outcomes. FastForwardTipMoved is a refusal because the target branch is no longer at From;
// FastForwardProtected is a refusal by the target branch's protection rules.
const (
	FastForwardSucceeded FastForwardOutcome = "succeeded"
	FastForwardUnknown   FastForwardOutcome = "unknown"
	FastForwardTipMoved  FastForwardOutcome = "tip_moved"
	FastForwardProtected FastForwardOutcome = "protected"
)

// FastForwardDone is the result of a FastForward action.
type FastForwardDone struct {
	Key     ActionKey
	Outcome FastForwardOutcome
}

// TipReadDone is the result of a ReadTip action: one observation of the target branch.
type TipReadDone struct {
	Key ActionKey
	// Tip is the tip of the target branch; empty when it does not exist.
	Tip CommitRef
	// Exists tells whether the target branch exists.
	Exists bool
	// Commits are the candidates the observation looked for, each with whether it is on the target branch.
	Commits []CommitOnBranch
	// Branches are the segment branches found missing or at another tip than the one the observation expected.
	Branches []BranchTip
	// TipPassed tells that the checks of the commit the observation read them for passed.
	TipPassed bool
	// TipFailures are the failed items of those checks when they failed; empty when they passed or have no conclusion
	// yet.
	TipFailures []CheckFailure
}

// CommitOnBranch tells whether a commit is on the target branch.
type CommitOnBranch struct {
	Commit CommitRef
	On     bool
}

// LandedPageChecked is the result of a CheckLandedPage action: the landed boarding entries of the page.
type LandedPageChecked struct {
	Key     ActionKey
	Entries []LandedCheck
}

// LandedCheck is one landed boarding entry of a page of the rollback walk.
type LandedCheck struct {
	GoneUnit
	// Update is the update of the recorded tip at which the entry was recorded landed.
	Update TipUpdate
	// FromTrain tells that the entry landed with a segment that was on the train when it landed; false for a voided
	// segment found on the target branch and for an entry that ended as landed without a segment.
	FromTrain bool
	// Reported tells that the entry was already reported as no longer on the target branch.
	Reported bool
	// On tells whether the landed tip is on the tip the walk checks against.
	On bool
}

// ReplayConflict is the result of a Replay action that met a conflict; Commits and Files name what conflicted.
type ReplayConflict struct {
	Key     ActionKey
	Commits []CommitRef
	Files   []string
}

// CheckFailed is the result of a ReadConclusion action that found the check failed, or the check request closed by
// someone other than the train. Failures are the failed items with their files; ChangedFiles are the files the
// segment changes; Checks are the checks of the check request. RequestClosed tells that the request was closed
// outside the train; the failure is then not classified.
type CheckFailed struct {
	Key           ActionKey
	Failures      []CheckFailure
	ChangedFiles  []string
	Checks        []Check
	RequestClosed bool
}

// CheckRetried is the success of a RetryCheck action.
type CheckRetried struct {
	Key ActionKey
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

// RetryAnswer answers a report by retrying the failed check once, or by landing again after a refused landing. It is
// an operation.
type RetryAnswer struct {
	Report ReportNumber
}

// WaiveAnswer answers a report by letting the failed segment pass; Reason and By, the run that made the judgement,
// are both required. It is an operation.
type WaiveAnswer struct {
	Report ReportNumber
	Reason string
	By     RunRef
}

// WaitForAheadAnswer answers a report by retrying once when the segments ahead have landed and the target branch is
// not broken. It is an operation.
type WaitForAheadAnswer struct {
	Report ReportNumber
}

// LandAsLandedAnswer answers a report that the content is already on the base by ending the boarding entry as
// landed. It is an operation.
type LandAsLandedAnswer struct {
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

// Pause pauses the project the state belongs to. It is an operation.
type Pause struct{}

// Resume lifts the project's pause. It is an operation.
type Resume struct{}

func (Submit) input()             {}
func (Update) input()             {}
func (Hold) input()               {}
func (Release) input()            {}
func (Pause) input()              {}
func (Resume) input()             {}
func (ReplayConflict) input()     {}
func (CheckFailed) input()        {}
func (Alight) input()             {}
func (FixAnswer) input()          {}
func (RebuildAnswer) input()      {}
func (RetryAnswer) input()        {}
func (WaiveAnswer) input()        {}
func (WaitForAheadAnswer) input() {}
func (LandAsLandedAnswer) input() {}
func (FetchDone) input()          {}
func (ReplayDone) input()         {}
func (NoChange) input()           {}
func (BasicCheckDone) input()     {}
func (BasicCheckFailed) input()   {}
func (ContainsChecked) input()    {}
func (StepFailed) input()         {}
func (RestoreDone) input()        {}
func (PushDone) input()           {}
func (CheckStartDone) input()     {}
func (CheckConcluded) input()     {}
func (CheckRetried) input()       {}
func (FastForwardDone) input()    {}
func (TipReadDone) input()        {}
func (LandedPageChecked) input()  {}

func (SandboxResumed) input()     {}
func (CredentialsPresent) input() {}
func (ActionBlocked) input()      {}
