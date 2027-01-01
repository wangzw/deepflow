package core

import "errors"

// Decision is the outcome of Apply or Round.
type Decision struct {
	// State is the complete next state.
	State State
	// Events are the events to append, in order.
	Events []Event
	// Actions are the actions to execute after the decision is committed.
	Actions []Action
	// Reply answers an operation; nil for an action result and for Round.
	Reply *Reply
}

// Event is a change record the train appends for its caller. Each kind is its own type in this package.
type Event interface {
	event()
}

// Action is an operation on the code hosting platform or a sandbox, executed after commit. Each kind is its own
// type in this package.
type Action interface {
	action()
	// Key returns the action's key.
	Key() ActionKey
}

// Boarded is appended when a segment is built and put on the train. BasicCheckFailure is the output of the basic
// check on the segment when it failed on the base too, without naming a file the segment changes; empty otherwise.
type Boarded struct {
	Unit              UnitRef
	Approval          ApprovalRef
	Segment           SegmentID
	Base              CommitRef
	Tip               CommitRef
	Branch            BranchRef
	BasicCheckFailure string
}

// Landed is appended when a segment enters the target branch.
type Landed struct {
	Unit             UnitRef
	Approval         ApprovalRef
	Segment          SegmentID
	Base             CommitRef
	Tip              CommitRef
	CheckRequest     CheckRequestRef
	CheckRequestLink string
	Checks           []Check
}

// ReportDetail is what a train report event carries.
type ReportDetail struct {
	Unit     UnitRef
	Approval ApprovalRef
	Number   ReportNumber
	Reason   ReportReason
	Evidence Evidence
}

// AuthorNeeded is appended when a report needs the author's work.
type AuthorNeeded struct{ ReportDetail }

// JudgementNeeded is appended when a report needs a judgement the train cannot make.
type JudgementNeeded struct{ ReportDetail }

// Voided is appended when a segment is voided; Next is what its boarding entry does now.
type Voided struct {
	Unit     UnitRef
	Approval ApprovalRef
	Segment  SegmentID
	Reason   VoidReason
	Next     VoidNext
}

// YieldCause is why the train yields a build location.
type YieldCause string

// Yield causes.
const (
	YieldAlight YieldCause = "alight"
	YieldHold   YieldCause = "hold"
)

// Yielded is appended when no script step of the train runs on the build location any more after a
// boarding entry alighted or was put on hold; after an alight it is the entry's last event. NotRestored tells that
// the location is handed over without the restore it needs.
type Yielded struct {
	Unit        UnitRef
	Approval    ApprovalRef
	Cause       YieldCause
	NotRestored bool
}

// SandboxUnusable is appended when the project sandbox refused a mount or build credentials could not be obtained,
// once for each condition until it clears. It belongs to the project: Directory is set for BlockMountRefused,
// Credentials, names only, for BlockCredentialsMissing.
type SandboxUnusable struct {
	Cause       BlockCause
	Directory   string
	Credentials []string
}

func (Boarded) event()         {}
func (AuthorNeeded) event()    {}
func (JudgementNeeded) event() {}
func (Voided) event()          {}
func (Yielded) event()         {}
func (Landed) event()          {}
func (SandboxUnusable) event() {}

type keyed struct{ key ActionKey }

func (k keyed) Key() ActionKey { return k.key }
func (keyed) action()          {}

// Fetch fetches the target branch into the main clone.
type Fetch struct {
	keyed
	Location BuildLocationRef
	Target   BranchRef
}

// Replay replays the approved commits onto Base.
type Replay struct {
	keyed
	Location BuildLocationRef
	Base     CommitRef
	Commits  CommitRange
	// Fix is the fixed segment of the last answer with a fix; nil when none.
	Fix *FixedSegment
}

// CancelCheck cancels the running checks of a check request.
type CancelCheck struct {
	keyed
	CheckRequest CheckRequestRef
}

// RunBasicCheck runs the basic check on Tip. Base tells that Tip is the build's base, checked after the basic check
// failed on the segment.
type RunBasicCheck struct {
	keyed
	Location    BuildLocationRef
	Tip         CommitRef
	Command     string
	Credentials []string
	Base        bool
}

// CheckContains reads which of Commits the target branch Target contains.
type CheckContains struct {
	keyed
	Target  BranchRef
	Commits []CommitRef
}

// Restore returns the build location to where the interrupted script step on it began.
type Restore struct {
	keyed
	Location BuildLocationRef
}

// ResumeSandbox resumes the project sandbox.
type ResumeSandbox struct {
	keyed
}

// CheckCredentials checks that the build credentials Names can be obtained.
type CheckCredentials struct {
	keyed
	Names []string
}

// Push pushes Tip to Branch.
type Push struct {
	keyed
	Location BuildLocationRef
	Tip      CommitRef
	Branch   BranchRef
}

// StartCheck starts a check request for Branch.
type StartCheck struct {
	keyed
	Branch BranchRef
	Tip    CommitRef
}

// ReadConclusion reads the conclusion of a check request.
type ReadConclusion struct {
	keyed
	Request CheckRequestRef
}

// RetryCheck reruns the failed checks of a check request.
type RetryCheck struct {
	keyed
	CheckRequest CheckRequestRef
}

// FastForward moves Target from From to To.
type FastForward struct {
	keyed
	Target BranchRef
	From   CommitRef
	To     CommitRef
}

// ReadTip reads the tip of Target.
type ReadTip struct {
	keyed
	Target BranchRef
}

// Cleanup closes a check request and deletes a branch; either may be empty.
type Cleanup struct {
	keyed
	CheckRequest CheckRequestRef
	Branch       BranchRef
}

// ActionKey is derived from the state that emits an action. It is the base of the action's idempotency key, and
// the result of the action carries it back so the core can tell whether the state still waits for that result.
type ActionKey string

// Reply is the answer to an operation.
type Reply struct {
	// Err is nil when the operation is accepted, a repeat that changes nothing included, and one of the rejection
	// errors of this package otherwise; a rejected operation leaves the state unchanged.
	Err error
	// Outcome is EntryLanded or EntryAlighted when the operation met a boarding entry that had already ended; empty
	// otherwise.
	Outcome EntryStatus
	// Unchanged tells that an accepted submit, update or alight changed nothing, an Outcome included.
	Unchanged bool
	// Sequence is, for an accepted submit without an Outcome, the sequence number of the boarding entry it met or
	// created; zero otherwise.
	Sequence SequenceNumber
}

// Rejection errors, matched with errors.Is.
var (
	// ErrEmptyCommitRange rejects a submit with an empty commit range.
	ErrEmptyCommitRange = errors.New("train: empty commit range")
	// ErrUnitNotSubmitted rejects an operation on a unit that was never submitted.
	ErrUnitNotSubmitted = errors.New("train: unit never submitted")
	// ErrOtherUnfinishedEntry rejects a submit of a unit that has an unfinished boarding entry of another approval.
	ErrOtherUnfinishedEntry = errors.New("train: unit has another unfinished boarding entry")
	// ErrLocationNotYielded rejects an operation that needs the build location before the train has yielded it.
	ErrLocationNotYielded = errors.New("train: build location not yet yielded")
	// ErrReportMismatch rejects an answer to an unknown report number, or one that differs from the answer the
	// report already has.
	ErrReportMismatch = errors.New("train: unknown report or a different answer")
	// ErrAnswerNotApplicable rejects an answer the report does not accept.
	ErrAnswerNotApplicable = errors.New("train: answer not applicable to the report")
	// ErrLandingInProgress rejects an operation that would void a segment whose landing is in progress.
	ErrLandingInProgress = errors.New("train: landing in progress")
)
