package store

import (
	"encoding/json"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
)

// ProjectRecord is a project's row: its params, pause, sandbox condition and
// counters.
type ProjectRecord struct {
	Project ids.ProjectID
	// Known is false for a project that has no row yet.
	Known bool
	// Params are the project's train params, train.DefaultParams until they
	// are first set.
	Params train.Params
	// PausedSince is zero when the project is not paused.
	PausedSince time.Time
	// Sandbox is nil while the project sandbox has no reported condition.
	Sandbox  *SandboxRecord
	Counters Counters
}

// Counters are a project's next numbers, shared by all its target branches.
// Each is at least 1 and never decreases.
type Counters struct {
	NextEntrySeq      int64
	NextReportNumber  train.ReportNumber
	NextSegmentNumber int64
	NextEventSeq      int64
}

// SandboxRecord is the reported condition of a project's sandbox.
type SandboxRecord struct {
	Cause train.SandboxCause
	// Directory is the directory whose mount was refused, empty when none.
	Directory string
	// Credentials are the names of the build credentials that could not be
	// taken, never their values.
	Credentials []string
}

// TargetRecord is a target branch's row.
type TargetRecord struct {
	Project ids.ProjectID
	Target  string
	// Tip is the tip the train last recorded.
	Tip               train.Commit
	TargetExists      bool
	Broken            bool
	FailingCommit     train.Commit
	LastPassingCommit train.Commit
	// TipCheckRetries counts the retries of the tip's current check.
	TipCheckRetries int
	// WaiveRefused says a landing after a waive was refused, so no waive is
	// accepted any more.
	WaiveRefused bool
	// TipReadKey is the key of the tip read in flight, empty when none.
	TipReadKey ids.IdempotencyKey
	// TipUpdates counts the updates of Tip.
	TipUpdates int64
	// RollbackWalk is the rollback walk in progress, nil when none.
	RollbackWalk *RollbackWalk
	// CheckUsage is the number of checks in the latest check request whose
	// conclusion was taken over, 0 before any.
	CheckUsage int
	// TipFailedChecks names the checks failing on Tip by its latest
	// conclusion.
	TipFailedChecks []string
	// LandedSincePass are the units landed since LastPassingCommit, in
	// landing order.
	LandedSincePass []ids.ItemID
	// LandedWhileBroken is how many of the last units of LandedSincePass
	// landed while the branch was broken.
	LandedWhileBroken int
	// FetchedTip is the tip a fetch found that differed from the recorded tip
	// FetchedAgainst; both are empty when none differs.
	FetchedTip     train.Commit
	FetchedAgainst train.Commit
	// YieldPreparation is the preparation under way for voiding held segments
	// for a priority entry, nil when none.
	YieldPreparation *YieldPreparation
}

// YieldPreparation resumes the project sandbox and checks the build
// credentials before the segments from the first held one on the train are
// voided for a priority entry.
type YieldPreparation struct {
	// Entry is the sequence number of the priority entry; Segment is the
	// number of the first held segment, where the void starts.
	Entry, Segment int64
	// ResumeKey is the key of the sandbox resume in flight, empty when none.
	ResumeKey ids.IdempotencyKey
	Resumed   bool
	// CredentialsKey is the key of the credentials check in flight, empty
	// when none.
	CredentialsKey     ids.IdempotencyKey
	CredentialsChecked bool
}

// RollbackWalk is the check, after the recorded tip was found no longer on
// the target branch, of which landed boarding entries lost their landed tips
// (design-train "目标分支被外部改动"). Start, Below and First are numbers of
// updates of the recorded tip.
type RollbackWalk struct {
	// From is the recorded tip before the rollback was read.
	From train.Commit
	// Tip is the tip read, which the landed tips are checked against.
	Tip train.Commit
	// Start is the update at which the walk started.
	Start int64
	// Below is where the next page starts: the entries recorded landed at
	// updates below it are not checked yet.
	Below int64
	// First is the update at which the first walk of a chain of restarted
	// walks started.
	First int64
	// Gone are the entries found no longer on Tip and not reported before, in
	// the order found.
	Gone []GoneUnit
}

// GoneUnit is a landed boarding entry a rollback walk found no longer on the
// tip it read.
type GoneUnit struct {
	// Entry is the entry's sequence number.
	Entry    int64
	Unit     ids.ItemID
	Approval ids.ApprovalID
	// LandedTip is the tip of the entry's landed segment, or the base it
	// ended as landed on.
	LandedTip train.Commit
	// AsLanded says the entry ended as landed without a segment.
	AsLanded bool
}

// EntryRecord is a boarding entry's row with its dependencies.
type EntryRecord struct {
	Project ids.ProjectID
	// Seq is the entry's sequence number, unique within the project.
	Seq      int64
	Unit     ids.ItemID
	Approval ids.ApprovalID
	Target   string
	Urgent   bool
	Priority train.Priority
	Range    train.CommitRange
	// Location is the unit's build location.
	Location   string
	State      train.EntryState
	StateSince time.Time
	Held       bool
	// HeldAt is zero when the entry is not held.
	HeldAt time.Time
	// HoldYieldPending says the hold waits for the script step on the build
	// location to end.
	HoldYieldPending bool
	// BlockingSince is zero when the entry does not block the train.
	BlockingSince time.Time
	// Fix is the fixed segment of the last answer with a fix, nil when none.
	Fix *FixedSegment
	// Report is the entry's current report, 0 when none.
	Report train.ReportNumber
	// LandAsLandedBase is the base whose landing ends the entry as landed,
	// empty when none.
	LandAsLandedBase train.Commit
	// Build is the build in progress, nil when none.
	Build *Build
	// LocalFailures counts the consecutive failed local script steps.
	LocalFailures int
	// GoneReported says a landed entry's content was reported gone from the
	// target branch.
	GoneReported bool
	SubmittedAt  time.Time
	// EndedAt is zero while the entry is unfinished.
	EndedAt time.Time
	// LandedTipUpdate is the update of the target branch's recorded tip at
	// which the entry was recorded landed, 0 unless it landed.
	LandedTipUpdate int64
	// RestorePending says the build location may be left mid-way and is
	// restored before the next step on it.
	RestorePending bool
	// Dependencies is a set: no two have the same unit and their order is
	// not kept.
	Dependencies []train.Dependency
}

// FixedSegment is the segment an answer with a fix hands back.
type FixedSegment struct {
	Base, Tip train.Commit
	// Fixes are the commits of the segment added as fixes, in order.
	Fixes []train.Commit
}

// Build is a build in progress.
type Build struct {
	// Segment is the number the segment gets if the build boards.
	Segment int64
	Base    train.Commit
	// Step is the script step reached.
	Step train.ActionKind
	// StepKey is the key of the script step in flight, empty when none runs.
	StepKey ids.IdempotencyKey
	// Tip is empty before the build has one.
	Tip train.Commit
	// Branch is empty before the push.
	Branch string
	// CompareFetchedTip says the tip the fetch finds is compared with the
	// target branch's recorded tip.
	CompareFetchedTip bool
	// Redo says the step named by Step is issued as it is: the fetch a new
	// build starts with, or a step that failed or was blocked and is redone.
	Redo bool
	// ChangedFiles are the files the replay changed.
	ChangedFiles []string
	// BasicCheckOutput is the output of the basic check that failed on Tip.
	BasicCheckOutput string
	// ContainsKey is the key of the read in flight of whether the entry's
	// voided segments are on the target branch, empty when none.
	ContainsKey ids.IdempotencyKey
	// CredentialsKey is the key of the build credentials check in flight,
	// empty when none.
	CredentialsKey ids.IdempotencyKey
	// Urgent says the build was started as urgent during a breakage.
	Urgent bool
	// OnBase says Step, the basic check, runs on Base rather than on Tip.
	OnBase bool
	// BaseCheckDigest is the digest of the command of the basic check on
	// Base in flight, empty when none.
	BaseCheckDigest string
}

// SegmentRecord is a segment's row with its check runs.
type SegmentRecord struct {
	Project ids.ProjectID
	// Number is the segment's project-wide number; SegmentIDOf gives its id.
	Number int64
	// Entry is the sequence number of the segment's boarding entry.
	Entry    int64
	Target   string
	Position int
	Base     train.Commit
	Tip      train.Commit
	Branch   string
	// BranchLink is the platform's link to Branch.
	BranchLink       string
	State            train.SegmentState
	Urgent           bool
	CheckRequestRef  string
	CheckRequestLink string
	Retries          int
	// WaiverReason, WaiverBy and WaiverReport are set when the segment was
	// waived; WaiverReport is 0 otherwise.
	WaiverReason    string
	WaiverBy        ids.RunID
	WaiverReport    train.ReportNumber
	WaitingForAhead bool
	// LandingKey is the key of the landing intent, empty when none.
	LandingKey ids.IdempotencyKey
	// LandingUnknown says the fast-forward of the landing intent came back
	// without a known outcome.
	LandingUnknown bool
	// CheckKey is the key of the check action in flight, empty when none.
	CheckKey ids.IdempotencyKey
	// VoidReason is why the segment was voided, empty unless it is voided:
	// a voided segment later found landed has none.
	VoidReason train.VoidReason
	StateTimes StateTimes
	// BuildStartedAt is when the segment's build started.
	BuildStartedAt time.Time
	// Checks are the check runs of the check request, in order. A run's
	// EndedAt is zero while it runs.
	Checks []train.CheckRun
	// ChangedFiles are the files the segment changes.
	ChangedFiles []string
	// PolledAt is when a read of the conclusion last found it pending, zero
	// when none has.
	PolledAt time.Time
	// FailedChecks names the checks failing by the latest conclusion.
	FailedChecks []string
	// RetryDue says the failed segment's check is retried when capacity
	// allows.
	RetryDue bool
}

// StateTimes holds when a segment last entered each state.
type StateTimes map[train.SegmentState]time.Time

// ReportRecord is a train report's row.
type ReportRecord struct {
	Project ids.ProjectID
	Number  train.ReportNumber
	// Entry is the sequence number of the reported boarding entry.
	Entry int64
	// Segment is the number of the reported segment, 0 when none.
	Segment  int64
	Kind     train.ReportKind
	Reason   train.ReportReason
	Evidence train.Evidence
	CanRetry bool
	CanWaive bool
	IssuedAt time.Time
	// Stopped is how long the failure deadline has stopped counting, up to
	// StoppedSince.
	Stopped time.Duration
	// StoppedSince is when the failure deadline stopped counting, zero while
	// it counts.
	StoppedSince time.Time
	// AnswerKind is empty while the report is unanswered.
	AnswerKind train.AnswerKind
	Answer     ReportAnswer
	// AnsweredAt is zero while the report is unanswered.
	AnsweredAt time.Time
}

// ReportAnswer is what an answer carries beyond its kind: the fixed segment of
// a fix, the waiver of a waive, or nothing.
type ReportAnswer struct {
	Fix    *FixedSegment
	Waiver *train.Waiver
}

// ActionRecord is an action record's row.
type ActionRecord struct {
	Project ids.ProjectID
	// Key is the action's idempotency key, unique within the project.
	Key ids.IdempotencyKey
	// Seq orders the project's actions by recording.
	Seq  int64
	Kind train.ActionKind
	// Target is the action's target branch, empty when none.
	Target string
	// Entry is the sequence number of the action's boarding entry, 0 when
	// none.
	Entry int64
	// Segment is the number of the action's segment, 0 when none.
	Segment int64
	// CommandID is the command the action started, empty when none.
	CommandID ids.CommandID
	// Step is the action's own progress text.
	Step    string
	Payload json.RawMessage
	Result  json.RawMessage
	// Attempts counts the tries so far.
	Attempts int
	// NextTryAt is zero when the action is due at once.
	NextTryAt time.Time
	// FirstFailedAt is zero unless the action fails consecutively.
	FirstFailedAt time.Time
	// BlockedClass is empty unless the action fails consecutively.
	BlockedClass     train.BlockedClass
	BlockedDirectory string
	// BlockedCredentials are credential names, never values.
	BlockedCredentials []string
	LastError          string
	CreatedAt          time.Time
	// FinishedAt is zero while the action is unfinished.
	FinishedAt time.Time
}

// PeriodRecord is an unavailable period's row.
type PeriodRecord struct {
	Project ids.ProjectID
	// No numbers the project's periods.
	No int64
	// Target is empty for a period of the whole project.
	Target    string
	Reason    train.UnavailableReason
	StartedAt time.Time
	// EndedAt is zero while the period is open.
	EndedAt time.Time
}

// BaseCheckRecord is the result of the basic check on a base.
type BaseCheckRecord struct {
	Project ids.ProjectID
	Base    train.Commit
	// CommandDigest identifies the basic check command that ran.
	CommandDigest  string
	Passed         bool
	FailureSummary string
	RecordedAt     time.Time
}
