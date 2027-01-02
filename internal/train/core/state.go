package core

import (
	"maps"
	"slices"
	"time"
)

// UnitRef identifies a unit; opaque to the core.
type UnitRef string

// ApprovalRef identifies an approval of a unit; opaque to the core.
type ApprovalRef string

// BuildLocationRef identifies a unit's build location; opaque to the core.
type BuildLocationRef string

// CommitRef identifies a commit; opaque to the core.
type CommitRef string

// BranchRef names a branch on the code hosting platform; opaque to the core.
type BranchRef string

// CheckRequestRef identifies a check request on the code hosting platform; opaque to the core.
type CheckRequestRef string

// CheckRef identifies one check of a check request; opaque to the core.
type CheckRef string

// RunRef identifies the run that made a waive judgement; opaque to the core.
type RunRef string

// SequenceNumber is the project-wide number a boarding entry gets when it is created. It also identifies the
// entry within its project.
type SequenceNumber int64

// SegmentID identifies a segment within its target branch. The core allocates it when a build starts, so a build
// that never boards leaves its identifier unused.
type SegmentID int64

// ReportNumber identifies a train report within its project.
type ReportNumber int64

// TipUpdate numbers the updates of a target branch's recorded tip. A decision that records a new tip makes one
// update, and the boarding entries it records landed carry its number.
type TipUpdate int64

// EntryStatus is the status of a boarding entry.
type EntryStatus string

// Boarding entry statuses.
const (
	EntryQueued         EntryStatus = "queued"
	EntryBuilding       EntryStatus = "building"
	EntryOnTrain        EntryStatus = "on_train"
	EntryAwaitingAnswer EntryStatus = "awaiting_answer"
	EntryLanded         EntryStatus = "landed"
	EntryAlighted       EntryStatus = "alighted"
)

// SegmentStatus is the status of a segment.
type SegmentStatus string

// Segment statuses.
const (
	SegmentAwaitingCheck SegmentStatus = "awaiting_check"
	SegmentChecking      SegmentStatus = "checking"
	SegmentPassed        SegmentStatus = "passed"
	SegmentFailed        SegmentStatus = "failed"
	SegmentLanded        SegmentStatus = "landed"
	SegmentVoided        SegmentStatus = "voided"
)

// VoidReason is why a segment was voided.
type VoidReason string

// Void reasons.
const (
	VoidCascaded             VoidReason = "cascaded"
	VoidDisplacedByUrgent    VoidReason = "displaced_by_urgent"
	VoidYieldedToPriority    VoidReason = "yielded_to_priority"
	VoidExternalChange       VoidReason = "external_change"
	VoidBranchChanged        VoidReason = "branch_changed"
	VoidWaivedLandingRefused VoidReason = "waived_landing_refused"
	VoidDependencyUnmet      VoidReason = "dependency_unmet"
	VoidRebuildAsUrgent      VoidReason = "rebuild_as_urgent"
	VoidAnswer               VoidReason = "answer"
	VoidDeadline             VoidReason = "deadline"
	VoidCheckRequestClosed   VoidReason = "check_request_closed"
	VoidTargetMissing        VoidReason = "target_missing"
	VoidAlight               VoidReason = "alight"
)

// ReportKind is the kind of a train report.
type ReportKind string

// Train report kinds.
const (
	ReportAuthorNeeded    ReportKind = "author_needed"
	ReportJudgementNeeded ReportKind = "judgement_needed"
)

// ReportReason is why a train report was issued.
type ReportReason string

// Train report reasons.
const (
	ReasonReplayConflict      ReportReason = "replay_conflict"
	ReasonBasicCheckFailed    ReportReason = "basic_check_failed"
	ReasonCheckFailedInChange ReportReason = "check_failed_in_change"
	ReasonCheckFailedUnclear  ReportReason = "check_failed_unclear"
	ReasonCheckNotRetryable   ReportReason = "check_not_retryable"
	ReasonRetriesExhausted    ReportReason = "retries_exhausted"
	ReasonLandingRefused      ReportReason = "landing_refused"
	ReasonContentOnBase       ReportReason = "content_on_base"
	ReasonStepsKeepFailing    ReportReason = "steps_keep_failing"
	ReasonCheckRequestClosed  ReportReason = "check_request_closed"
	ReasonTargetMissing       ReportReason = "target_missing"
)

// AnswerKind is the kind of an answer to a train report.
type AnswerKind string

// Answer kinds.
const (
	AnswerFix          AnswerKind = "fix"
	AnswerRetry        AnswerKind = "retry"
	AnswerWaive        AnswerKind = "waive"
	AnswerWaitForAhead AnswerKind = "wait_for_ahead"
	AnswerRebuild      AnswerKind = "rebuild"
	AnswerLandAsLanded AnswerKind = "land_as_landed"
)

// FailureClass is the class of a failed item of a check; an item of no class is one the evidence does not classify.
type FailureClass string

// Failure classes.
const (
	FailureTestOrCode FailureClass = "test_or_code"
	FailureCancelled  FailureClass = "cancelled"
	FailureTimeout    FailureClass = "timeout"
	FailureNotStarted FailureClass = "not_started"
)

// Priority is the priority of a unit.
type Priority string

// Priorities.
const (
	PriorityRegular Priority = "regular"
	PriorityHigh    Priority = "priority"
)

// DependencyStep is the step of the dependency target that a dependency waits for.
type DependencyStep string

// Dependency steps.
const (
	DependencyBoarded DependencyStep = "boarded"
	DependencyLanded  DependencyStep = "landed"
)

// BuildStep is a step of a build.
type BuildStep string

// Build steps.
const (
	StepFetch  BuildStep = "fetch"
	StepReplay BuildStep = "replay"
	// StepCredentials checks the build credentials before the basic check; it is not a script step on the build
	// location.
	StepCredentials BuildStep = "credentials"
	StepBasicCheck  BuildStep = "basic_check"
	// StepBaseCheck is the basic check on the build's base, after the basic check failed on the tip.
	StepBaseCheck BuildStep = "base_check"
	StepPush      BuildStep = "push"
)

// State is what the rules read of one target branch of one project. Entries are ordered by sequence number,
// segments by identifier and reports by number; Apply and Round keep these orders.
type State struct {
	// Branch is the target branch record.
	Branch TargetBranch
	// Entries are the branch's boarding entries, the unfinished ones and the finished ones the rules read.
	Entries []BoardingEntry
	// Segments are the segments of Entries, on the train or ended.
	Segments []Segment
	// Reports are the train reports of Entries.
	Reports []TrainReport
	// Params are the project's train params.
	Params TrainParams
	// Paused tells whether the project is paused.
	Paused bool
	// PausedAt is when the current pause began; zero when not paused.
	PausedAt time.Time
	// Sandbox is the condition of the project sandbox as last reported.
	Sandbox SandboxCondition
	// BaseChecks are the results of the basic check on bases, at most one per base.
	BaseChecks []BaseCheck
	// YieldPreparation is the preparation under way for voiding held segments for a priority entry; nil when none.
	YieldPreparation *YieldPreparation
	// Capacity is the check capacity the runtime grants the branch for this round.
	Capacity CapacityGrant
	// NextSequence is the project-wide sequence number the next boarding entry gets.
	NextSequence SequenceNumber
	// NextReport is the project-wide number the next train report gets.
	NextReport ReportNumber
	// NextSegment is the identifier the next build on this branch allocates.
	NextSegment SegmentID
	// ForeignLanded tells, for dependency targets on other target branches, whether each has landed; a target
	// missing from it has not.
	ForeignLanded map[UnitRef]bool
}

// TargetBranch is the record of a target branch.
type TargetBranch struct {
	// Name is the target branch.
	Name BranchRef
	// RecordedTip is the tip the train last recorded.
	RecordedTip CommitRef
	// Broken tells whether the branch has a breakage.
	Broken bool
	// FailingCommit is the commit whose check failed; empty when not broken.
	FailingCommit CommitRef
	// LastPassingCommit is the last commit whose check passed.
	LastPassingCommit CommitRef
	// WaiveRefused tells that protection rules refused a landing after a waive, so waives are no longer accepted.
	WaiveRefused bool
	// CheckUsage is the number of checks in the latest check request of the branch whose conclusion was taken over;
	// zero before any.
	CheckUsage int
	// TipFailedChecks names the checks failing on the recorded tip by the latest conclusion read for it.
	TipFailedChecks []string
	// TipRetries counts the retries of the checks of the recorded tip after failures of infrastructure alone.
	TipRetries int
	// LandedSincePass are the units landed since LastPassingCommit, in landing order.
	LandedSincePass []UnitRef
	// LandedWhileBroken is how many of the last units of LandedSincePass landed while the branch was broken.
	LandedWhileBroken int
	// TipRead is the key of the observation of the branch in flight; empty when none.
	TipRead ActionKey
	// FetchedTip is the tip a fetch found for the branch when it differed from the recorded tip, then
	// FetchedAgainst; empty after a fetch that found the recorded tip or an observation that read it.
	FetchedTip CommitRef
	// FetchedAgainst is the recorded tip FetchedTip differed from.
	FetchedAgainst CommitRef
	// Missing tells that the last observation found the branch missing.
	Missing bool
	// Updates counts the updates of RecordedTip.
	Updates TipUpdate
	// Walk is the rollback walk in progress; nil when none.
	Walk *RollbackWalk
}

// RollbackWalk checks, after the recorded tip was found no longer on the target branch, which landed boarding
// entries lost their landed tips, one page of recorded-tip updates at a time, the newest first.
type RollbackWalk struct {
	// From is the recorded tip before the rollback was read.
	From CommitRef
	// Tip is the tip read, which the landed tips are checked against.
	Tip CommitRef
	// First is the update at which the first walk of this chain of restarts started. The entries recorded landed at
	// it or later were recorded on top of the rollback, so none of them stops the walk.
	First TipUpdate
	// Start is the update at which the walk started; it tells walks apart.
	Start TipUpdate
	// Below is where the next page starts: the entries recorded landed at updates below it are not checked yet.
	Below TipUpdate
	// Gone are the entries found not on Tip that were not reported before, in the order found.
	Gone []GoneUnit
}

// BoardingEntry is one approval of one unit handed to the train.
type BoardingEntry struct {
	// Sequence is the entry's sequence number.
	Sequence SequenceNumber
	// Unit is the unit.
	Unit UnitRef
	// Approval is the approval, unchanged for the entry's life.
	Approval ApprovalRef
	// Urgent tells whether the unit is marked urgent.
	Urgent bool
	// Priority is the unit's priority.
	Priority Priority
	// Commits is the approved commit range, unchanged for the entry's life.
	Commits CommitRange
	// Dependencies are the dependencies that gate boarding.
	Dependencies []Dependency
	// Location is the build location.
	Location BuildLocationRef
	// Status is the entry's status.
	Status EntryStatus
	// Since is when the entry entered Status.
	Since time.Time
	// Held tells whether the entry is on hold.
	Held bool
	// HeldAt is when the current hold began; zero when not held.
	HeldAt time.Time
	// HoldYieldPending tells that the hold waits for the script step on the build location to end before its
	// yield is appended.
	HoldYieldPending bool
	// BlockingSince is when the held entry began blocking the train; zero when it does not block.
	BlockingSince time.Time
	// Fix is the fixed segment from the last answer with a fix; nil when none.
	Fix *FixedSegment
	// Report is the number of the entry's current report, unanswered or answered with an effect not yet carried
	// out; zero when none.
	Report ReportNumber
	// LandAsLandedBase is the base whose landing ends the entry as landed after an answer to end as landed; empty
	// otherwise.
	LandAsLandedBase CommitRef
	// Build is the build in progress; nil when none.
	Build *Build
	// StepFailures counts the consecutive local script step failures of the entry's build: a replay or basic
	// check that ended without a result, and a restore that failed where the build was to go on. It starts from
	// zero when a build starts from the queue or boards, not when a step succeeds.
	StepFailures int
	// RestorePending tells that the build location may be mid-way, left by a lost step or by a basic check that
	// did not switch it back, and no restore has succeeded since.
	RestorePending bool
	// GoneReported tells, for a landed entry, that its content was reported as no longer on the target branch.
	GoneReported bool
	// LandedAt is the update of the recorded tip at which the entry was recorded landed; zero for an entry not landed
	// and for one recorded landed before the first update.
	LandedAt TipUpdate
}

// CommitRange is the approved commits From..To: those reachable from To and not from From.
type CommitRange struct {
	From CommitRef
	To   CommitRef
}

// Dependency is one dependency that gates boarding.
type Dependency struct {
	// Unit is the dependency target.
	Unit UnitRef
	// Step is the target's step the dependency waits for.
	Step DependencyStep
}

// FixedSegment is the segment an answer with a fix hands back.
type FixedSegment struct {
	// Base is the base the fixed segment was built on.
	Base CommitRef
	// Tip is the fixed segment's tip.
	Tip CommitRef
	// Fixes are the commits of the segment that were added as fixes, in order.
	Fixes []CommitRef
}

// Build is a build in progress.
type Build struct {
	// Segment is the identifier the segment gets if this build boards.
	Segment SegmentID
	// Base is the base of the build.
	Base CommitRef
	// CompareFetchedTip tells that the tip the fetch finds and Base are to be compared with the recorded tip: Base
	// was the recorded tip when the build started, taken for an urgent build or while no segment was on the train,
	// and no fetch of the build has succeeded yet.
	CompareFetchedTip bool
	// Step is the step reached, or with Redo the step to issue next; a new build is at StepFetch with Redo. It is
	// StepBaseCheck once the basic check failed on Tip.
	Step BuildStep
	// StepKey is the key of the script step in flight, a restore of the build location included; empty when no step
	// runs on the build location.
	StepKey ActionKey
	// Redo tells that the step named by Step is to be issued as it is, not followed by the next one: the fetch a new
	// build starts with, a fetch or push that failed, or a step the sandbox blocked.
	Redo bool
	// Tip is the tip the build produced; empty before it has one.
	Tip CommitRef
	// ChangedFiles are the files the replay changed.
	ChangedFiles []string
	// BasicCheckOutput is the output of the basic check that failed on Tip.
	BasicCheckOutput string
	// ContainsKey is the key of the read in flight of whether the entry's voided segments are on the target branch,
	// after the replay found the content already on the base; empty when none.
	ContainsKey ActionKey
	// CredentialsKey is the key of the check in flight of the build credentials, before the basic check; empty when
	// none.
	CredentialsKey ActionKey
	// Branch is the branch the build pushed to; empty before the push.
	Branch BranchRef
	// Urgent tells that the build was started as urgent during a breakage: its base is the recorded tip, and it
	// boards as an urgent segment.
	Urgent bool
}

// BaseCheck is the result of the basic check on a base.
type BaseCheck struct {
	// Base is the base checked.
	Base CommitRef
	// Passed tells whether the basic check passed on Base.
	Passed bool
}

// YieldPreparation resumes the project sandbox and checks the build credentials before the segments from the first
// held one on the train are voided for a priority entry.
type YieldPreparation struct {
	// Entry is the sequence number of the priority entry the segments are to be voided for.
	Entry SequenceNumber
	// Segment is the first held segment on the train, where the void starts.
	Segment SegmentID
	// ResumeKey is the key of the ResumeSandbox in flight; empty when none.
	ResumeKey ActionKey
	// Resumed tells that the project sandbox was resumed.
	Resumed bool
	// CredentialsKey is the key of the CheckCredentials in flight; empty when none.
	CredentialsKey ActionKey
	// CredentialsChecked tells that every build credential was present.
	CredentialsChecked bool
}

// Segment is one attempt of a boarding entry on one base.
type Segment struct {
	// ID is the segment's identifier.
	ID SegmentID
	// Entry is the sequence number of the segment's boarding entry.
	Entry SequenceNumber
	// Position orders the segments on the train: a segment boarded later has a larger position.
	Position int
	// Base is the segment's base.
	Base CommitRef
	// Tip is the segment's tip.
	Tip CommitRef
	// Branch is the segment's branch.
	Branch BranchRef
	// ChangedFiles are the files the segment changes, kept from its build at boarding.
	ChangedFiles []string
	// Status is the segment's status.
	Status SegmentStatus
	// Urgent tells whether this is an urgent segment.
	Urgent bool
	// CheckRequest is the segment's check request; empty before one is started.
	CheckRequest CheckRequestRef
	// CheckRequestLink is the link to the check request.
	CheckRequestLink string
	// Checks are the checks of the check request.
	Checks []Check
	// PolledAt is when a read of the conclusion last found it pending; zero when none has.
	PolledAt time.Time
	// FailedChecks names the checks failing on the segment by its latest conclusion, sorted; empty when that
	// conclusion passed or none has been taken over.
	FailedChecks []string
	// Retries counts the check retries of this segment that started.
	Retries int
	// RetryDue tells that the failed segment's check is to be retried when capacity allows.
	RetryDue bool
	// Waiver is the waive of this segment; nil when not waived.
	Waiver *Waiver
	// WaitingForAhead tells whether the segment waits for the segments ahead before it retries.
	WaitingForAhead bool
	// VoidReason is why the segment was voided; empty unless voided, so a voided segment that lands loses it.
	VoidReason VoidReason
	// StatusTimes holds when the segment last entered each status.
	StatusTimes map[SegmentStatus]time.Time
	// CheckKey is the key of the check action in flight; empty when none.
	CheckKey ActionKey
	// Landing is the key of the landing intent, set until the landing's outcome is known; empty when none.
	Landing ActionKey
	// LandingUnknown tells that the fast-forward of the landing intent came back without a known outcome, so the
	// next observation of the target branch settles it.
	LandingUnknown bool
}

// Check is one check of a check request.
type Check struct {
	// Ref identifies the check.
	Ref CheckRef
	// Link is the link to the check.
	Link string
	// Started is when the check started.
	Started time.Time
	// Finished is when the check finished; zero while it runs.
	Finished time.Time
}

// Waiver records a waive.
type Waiver struct {
	// Reason is the reason given for the waive.
	Reason string
	// By is the run that made the waive judgement.
	By RunRef
	// Report is the number of the report the waive answered.
	Report ReportNumber
}

// TrainReport is a report that waits for an answer.
type TrainReport struct {
	// Number is the report number.
	Number ReportNumber
	// Entry is the sequence number of the reported boarding entry.
	Entry SequenceNumber
	// Reason is why the report was issued.
	Reason ReportReason
	// Evidence is the evidence the report carries.
	Evidence Evidence
	// Answer is the answer; nil while unanswered.
	Answer *Answer
	// IssuedAt is when the report was issued.
	IssuedAt time.Time
	// Stopped is how long the failure deadline has stopped counting, up to StoppedSince.
	Stopped time.Duration
	// StoppedSince is when the failure deadline stopped counting; zero while it counts.
	StoppedSince time.Time
}

// Evidence is what a train report carries to explain it.
type Evidence struct {
	// Base is the base used.
	Base CommitRef
	// ConflictCommits are the commits that conflicted in a replay.
	ConflictCommits []CommitRef
	// ConflictFiles are the files that conflicted in a replay.
	ConflictFiles []string
	// Output is the output of the basic check.
	Output string
	// Failures are the failed checks and tests.
	Failures []CheckFailure
	// ChangedFiles are the files the segment changes.
	ChangedFiles []string
	// Basis is the basis of the train's classification of the failure.
	Basis string
	// Retryable tells whether no failed item is one that cannot be retried.
	Retryable bool
	// Waivable tells whether the segment can be waived: it has a failed conclusion and the branch still accepts
	// waives.
	Waivable bool
	// UnlandedInBase tells, for content already on the base, whether the base holds segments not yet landed.
	UnlandedInBase bool
	// NotRestored tells that the build location is handed over without the restore it needs.
	NotRestored bool
}

// CheckFailure is one failed item of a check.
type CheckFailure struct {
	// Check names the failed check.
	Check string
	// Test names the failed test; empty when the failure names none.
	Test string
	// Link is the link to the log.
	Link string
	// Class is the class of the failure.
	Class FailureClass
	// Retryable tells whether the platform can retry the failed check.
	Retryable bool
	// Files are the files the failure points at.
	Files []string
	// FilesKnown tells whether the platform could tell the files of a failed test or code.
	FilesKnown bool
}

// Answer is the answer to a train report.
type Answer struct {
	// Kind is the kind of answer.
	Kind AnswerKind
	// Fix is the fixed segment of an answer with a fix; nil otherwise.
	Fix *FixedSegment
	// Waiver is the waive of a waive answer; nil otherwise.
	Waiver *Waiver
}

// TrainParams are a project's train params.
type TrainParams struct {
	// BasicCheckCommand is the command of the basic check.
	BasicCheckCommand string
	// BuildCredentials are the names of the build credentials the basic check uses.
	BuildCredentials []string
	// MaxSegments is how many segments the train of one target branch holds at most.
	MaxSegments int
	// PollInterval is how often a check conclusion is read.
	PollInterval time.Duration
	// MaxCheckRetries is how many times a segment's check is retried at most.
	MaxCheckRetries int
	// MaxStepFailures is how many consecutive local script step failures are tolerated.
	MaxStepFailures int
	// StepTimeout is how long one script step runs at most.
	StepTimeout time.Duration
	// FailureDeadline is how long a report on a segment on the train waits for an answer before the segment is
	// voided.
	FailureDeadline time.Duration
}

// SandboxCondition is what the train has reported about the project sandbox.
type SandboxCondition struct {
	// RefusedMount is the directory whose mount the project sandbox refused; empty when none is reported.
	RefusedMount string
	// MissingCredentials are the names of the build credentials reported as unavailable.
	MissingCredentials []string
}

// Clone returns a deep copy of s: no slice, map or pointer of the copy is shared with s.
func (s State) Clone() State {
	c := s
	c.Branch.TipFailedChecks = slices.Clone(s.Branch.TipFailedChecks)
	c.Branch.LandedSincePass = slices.Clone(s.Branch.LandedSincePass)
	c.Branch.Walk = clonePtr(s.Branch.Walk, RollbackWalk.clone)
	c.Entries = cloneEach(s.Entries, BoardingEntry.clone)
	c.Segments = cloneEach(s.Segments, Segment.clone)
	c.Reports = cloneEach(s.Reports, TrainReport.clone)
	c.Params.BuildCredentials = slices.Clone(s.Params.BuildCredentials)
	c.Sandbox.MissingCredentials = slices.Clone(s.Sandbox.MissingCredentials)
	c.BaseChecks = slices.Clone(s.BaseChecks)
	c.YieldPreparation = clonePtr(s.YieldPreparation, identity[YieldPreparation])
	c.ForeignLanded = maps.Clone(s.ForeignLanded)
	return c
}

func (w RollbackWalk) clone() RollbackWalk {
	w.Gone = slices.Clone(w.Gone)
	return w
}

func (e BoardingEntry) clone() BoardingEntry {
	e.Dependencies = slices.Clone(e.Dependencies)
	e.Fix = clonePtr(e.Fix, FixedSegment.clone)
	e.Build = clonePtr(e.Build, Build.clone)
	return e
}

func (b Build) clone() Build {
	b.ChangedFiles = slices.Clone(b.ChangedFiles)
	return b
}

func (f FixedSegment) clone() FixedSegment {
	f.Fixes = slices.Clone(f.Fixes)
	return f
}

func (g Segment) clone() Segment {
	g.ChangedFiles = slices.Clone(g.ChangedFiles)
	g.Checks = slices.Clone(g.Checks)
	g.FailedChecks = slices.Clone(g.FailedChecks)
	g.Waiver = clonePtr(g.Waiver, identity[Waiver])
	g.StatusTimes = maps.Clone(g.StatusTimes)
	return g
}

func (r TrainReport) clone() TrainReport {
	r.Evidence = r.Evidence.clone()
	r.Answer = clonePtr(r.Answer, Answer.clone)
	return r
}

func (e Evidence) clone() Evidence {
	e.ConflictCommits = slices.Clone(e.ConflictCommits)
	e.ConflictFiles = slices.Clone(e.ConflictFiles)
	e.Failures = cloneEach(e.Failures, CheckFailure.clone)
	e.ChangedFiles = slices.Clone(e.ChangedFiles)
	return e
}

func (f CheckFailure) clone() CheckFailure {
	f.Files = slices.Clone(f.Files)
	return f
}

func (a Answer) clone() Answer {
	a.Fix = clonePtr(a.Fix, FixedSegment.clone)
	a.Waiver = clonePtr(a.Waiver, identity[Waiver])
	return a
}

func cloneEach[T any](s []T, clone func(T) T) []T {
	if s == nil {
		return nil
	}
	c := make([]T, len(s))
	for i, v := range s {
		c[i] = clone(v)
	}
	return c
}

func clonePtr[T any](p *T, clone func(T) T) *T {
	if p == nil {
		return nil
	}
	v := clone(*p)
	return &v
}

func identity[T any](v T) T { return v }
