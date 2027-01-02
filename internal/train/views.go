package train

import (
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// Filter selects rows of the duration and period queries. Project is
// required, an empty Target means every target, and a zero Since or Until is
// an open end. The window is half-open, [Since, Until): a duration ending at
// Since is kept and one ending at Until is not; a period is kept when it
// overlaps the window. Since after Until is an invalid request.
type Filter struct {
	Project ids.ProjectID
	Target  string
	Since   time.Time
	Until   time.Time
}

// TrainView is the state of a project's trains.
type TrainView struct {
	Project     ids.ProjectID
	Paused      bool
	PausedSince time.Time
	// Sandbox is set while the project sandbox cannot be used.
	Sandbox  *SandboxCondition
	Branches []BranchView
}

// SandboxCondition says why the project sandbox cannot be used.
type SandboxCondition struct {
	Cause       SandboxCause
	Directory   string
	Credentials []string
}

// BranchView is the state of one target branch.
type BranchView struct {
	Target       string
	Tip          Commit
	Exists       bool
	Broken       bool
	FailedCommit Commit
	LastPassed   Commit
	BrokenSince  time.Time
	NextBase     Commit
	// Train holds the unfinished segments in train order.
	Train []SegmentView
	// Entries holds every unfinished boarding entry of the target: on the
	// train by position, then building, then queued in queue order, then
	// awaiting an answer by sequence number.
	Entries     []EntryView
	Blockers    []Blocker
	UrgentWaits []UrgentWait
	// LastLanded is the entry that landed last on the target, nil when none
	// has.
	LastLanded *Landing
}

// Landing is how a boarding entry landed. Segment is empty when AsLanded
// is set: the entry ended as landed without a segment.
type Landing struct {
	Unit     ids.ItemID
	Approval ids.ApprovalID
	Segment  SegmentID
	At       time.Time
	AsLanded bool
}

// EntryID identifies a boarding entry. Train generates it, unique within the
// project; callers treat it as opaque and use it together with the project.
type EntryID string

// EntryView is the state of one boarding entry.
type EntryView struct {
	ID       EntryID
	Unit     ids.ItemID
	Approval ids.ApprovalID
	Target   string
	State    EntryState
	// StateSince is when the entry entered State.
	StateSince time.Time
	Urgent     bool
	Priority   Priority
	Seq        int64
	Range      CommitRange
	// BuildLocation is the unit's worktree on the host.
	BuildLocation string
	// QueuePosition counts from 1 among queued entries and is 0 otherwise.
	QueuePosition int
	Waiting       *Waiting
	// Waits holds each thing the entry directly waits for. It is filled for
	// an unfinished entry, and for an ended one only while a script step of
	// the train still runs on its build location; it is empty when the entry
	// waits for nothing.
	Waits         []Wait
	Held          bool
	HeldSince     time.Time
	BlockingSince time.Time
	// UnmetDependencies are the dependencies not yet satisfied.
	UnmetDependencies []Dependency
	OpenReport        *ReportView
	// BaseWait is set while a land-as-landed answer waits for its base.
	BaseWait *BaseWait
	// Segment is the segment on the train, empty when none.
	Segment     SegmentID
	SubmittedAt time.Time
	EndedAt     time.Time
}

// BaseWait describes a land-as-landed answer waiting for its base.
type BaseWait struct {
	Base      Commit
	HeldUnits []ids.ItemID
}

// EntryDetail is an entry with its segments, oldest first.
type EntryDetail struct {
	EntryView
	Segments []SegmentView
}

// WaitingKind says why a boarding entry is not progressing. The set is open:
// a consumer treats an unknown kind as opaque text.
type WaitingKind string

// The waiting kinds.
const (
	// WaitingHead means the entry is behind the entry named in Waiting.Behind.
	WaitingHead           WaitingKind = "head"
	WaitingTrainFull      WaitingKind = "train-full"
	WaitingFailedSegment  WaitingKind = "failed-segment"
	WaitingTargetBroken   WaitingKind = "target-broken"
	WaitingTargetMissing  WaitingKind = "target-missing"
	WaitingHeld           WaitingKind = "held"
	WaitingPaused         WaitingKind = "paused"
	WaitingDependency     WaitingKind = "dependency"
	WaitingAnswer         WaitingKind = "answer"
	WaitingBaseLanding    WaitingKind = "base-landing"
	WaitingProjectSandbox WaitingKind = "project-sandbox"
)

// Waiting is the reason an entry waits and since when, summarised from the
// entry's Waits for display. Kind follows the first of these that applies,
// and Since is the Since of the wait it names:
//
//   - own-unit while the entry is held: WaitingHeld;
//   - paused: WaitingPaused;
//   - own-unit while the entry awaits an answer: WaitingTargetMissing when
//     the open report's reason is ReasonTargetMissing, else WaitingAnswer;
//   - segment or held-in-base while BaseWait is set: WaitingBaseLanding;
//   - dependency: WaitingDependency;
//   - unit-ahead: WaitingHead, with Behind set to the wait's Unit;
//   - target-broken: WaitingTargetBroken;
//   - target-missing: WaitingTargetMissing;
//   - segment of a queued entry: WaitingFailedSegment when that segment has
//     failed, else WaitingTrainFull;
//   - project-sandbox: WaitingProjectSandbox.
//
// An entry none of these applies to, such as one building or on the train
// without a hold or pause, has no Waiting.
type Waiting struct {
	Kind   WaitingKind
	Behind ids.ItemID
	Since  time.Time
}

// WaitOn names what a boarding entry or an unfinished segment directly waits
// for. The set is open: a consumer treats an unknown value as opaque text.
type WaitOn string

// The things waited for. Each names the Wait fields it sets besides On and
// Since.
const (
	// WaitOnUnitAhead sets Unit, the unit of the entry taken just before in
	// the queue; the building entry counts, and an urgent entry waits for the
	// previous urgent one.
	WaitOnUnitAhead WaitOn = "unit-ahead"
	// WaitOnDependency sets Unit and Until of a boarding dependency not yet
	// satisfied.
	WaitOnDependency WaitOn = "dependency"
	// WaitOnHeldInBase sets Unit, a held unit whose segment is in the base a
	// land-as-landed answer waits for.
	WaitOnHeldInBase WaitOn = "held-in-base"
	// WaitOnOwnUnit sets Unit, the entry's or segment's own unit, while the
	// entry is held or awaits an answer.
	WaitOnOwnUnit WaitOn = "own-unit"
	// WaitOnSegment sets Segment, a segment on the train.
	WaitOnSegment WaitOn = "segment"
	// WaitOnAction sets Action and ActionKind of an action recorded and not
	// done, retried ones included.
	WaitOnAction WaitOn = "action"
	// WaitOnBuild is the entry's own build.
	WaitOnBuild WaitOn = "build"
	// WaitOnCheck is the segment's own check.
	WaitOnCheck WaitOn = "check"
	// WaitOnCheckCapacity is the platform's check capacity.
	WaitOnCheckCapacity WaitOn = "check-capacity"
	// WaitOnTargetBroken is the target branch's breakage.
	WaitOnTargetBroken WaitOn = "target-broken"
	// WaitOnTargetMissing is the target branch that does not exist, for the
	// queued entry whose turn to build has come.
	WaitOnTargetMissing WaitOn = "target-missing"
	// WaitOnPaused is the project's pause.
	WaitOnPaused WaitOn = "paused"
	// WaitOnProjectSandbox is the project sandbox that cannot be used. It
	// always comes with a WaitOnAction wait of the same entry, on the action
	// that restores the project sandbox or checks the build credentials.
	WaitOnProjectSandbox WaitOn = "project-sandbox"
)

// Wait is one thing a boarding entry or an unfinished segment directly waits
// for. Which fields are set follows On. Action equals BlockedAction.ID of the
// same action. Since is when the wait began, zero when unknown.
type Wait struct {
	On         WaitOn
	Unit       ids.ItemID
	Until      Step
	Segment    SegmentID
	Action     string
	ActionKind ActionKind
	Since      time.Time
}

// Blocker is a boarding entry that holds up the train.
type Blocker struct {
	Unit           ids.ItemID
	Place          BlockerPlace
	Since          time.Time
	SegmentsBehind int
	EntriesBehind  int
}

// BlockerPlace is where a blocking entry stands.
type BlockerPlace string

// The blocker places.
const (
	BlockerQueueHead BlockerPlace = "queue-head"
	BlockerBuildSlot BlockerPlace = "build-slot"
	BlockerOnTrain   BlockerPlace = "on-train"
)

// UrgentWait is an urgent entry whose dependencies have not landed during a
// breakage, with the units it waits for.
type UrgentWait struct {
	Unit     ids.ItemID
	WaitsFor []ids.ItemID
}

// SegmentView is the state of one segment.
type SegmentView struct {
	ID SegmentID
	// Entry is the boarding entry the segment belongs to.
	Entry    EntryID
	Unit     ids.ItemID
	Approval ids.ApprovalID
	Target   string
	// Position counts from 1 on the train and is 0 once the segment ended.
	Position        int
	Base, Tip       Commit
	Branch          string
	BranchLink      string
	State           SegmentState
	Urgent          bool
	CheckRequest    *CheckRequestRef
	Checks          []CheckRun
	Retries         int
	Waiver          *Waiver
	WaitingForAhead bool
	LandingIntent   bool
	VoidReason      VoidReason
	States          []StateTime
	BuildStartedAt  time.Time
	// Waits holds each thing an unfinished segment directly waits for; it is
	// empty for an ended one.
	Waits []Wait
	// CheckQueuePosition counts from 1 among the project's segments that may
	// start or retry a check and wait for check capacity, and is 0 otherwise.
	CheckQueuePosition int
}

// StateTime is when a segment entered a state.
type StateTime struct {
	State SegmentState
	At    time.Time
}

// ReportView is a train report with its answer.
type ReportView struct {
	Number   ReportNumber
	Kind     ReportKind
	Reason   ReportReason
	IssuedAt time.Time
	Evidence Evidence
	CanRetry bool
	CanWaive bool
	// Answer is empty while the report is unanswered.
	Answer     AnswerKind
	AnsweredAt time.Time
}

// BuildDuration is the build time of a segment that boarded.
type BuildDuration struct {
	Project ids.ProjectID
	Target  string
	Unit    ids.ItemID
	Segment SegmentID
	Start   time.Time
	End     time.Time
}

// CheckDuration is the time of a segment's first check, from the earliest
// start to the latest end. No run in it was cancelled.
type CheckDuration struct {
	Project ids.ProjectID
	Target  string
	Unit    ids.ItemID
	Segment SegmentID
	Start   time.Time
	End     time.Time
}

// UnavailableReason says why a target or project could not take units.
type UnavailableReason string

// The unavailable reasons.
const (
	UnavailableBroken  UnavailableReason = "broken"
	UnavailableFull    UnavailableReason = "full"
	UnavailablePaused  UnavailableReason = "paused"
	UnavailableMissing UnavailableReason = "missing"
)

// UnavailablePeriod is a period in which a target, or the whole project when
// Target is empty, could not take units. End is zero while it is open.
type UnavailablePeriod struct {
	Project ids.ProjectID
	Target  string
	Reason  UnavailableReason
	Start   time.Time
	End     time.Time
}

// ActionKind names an action the train carries out on the platform or in a
// sandbox. The set is open: a consumer treats an unknown kind as opaque text.
type ActionKind string

// The action kinds.
const (
	ActionFetch             ActionKind = "fetch"
	ActionReplay            ActionKind = "replay"
	ActionBasicCheck        ActionKind = "basic-check"
	ActionPush              ActionKind = "push"
	ActionRestore           ActionKind = "restore"
	ActionResumeSandbox     ActionKind = "resume-sandbox"
	ActionCheckCredentials  ActionKind = "check-credentials" //nolint:gosec // G101: an action kind name, not a credential
	ActionStartCheck        ActionKind = "start-check"
	ActionReadConclusion    ActionKind = "read-conclusion"
	ActionRetryCheck        ActionKind = "retry-check"
	ActionCancelCheck       ActionKind = "cancel-check"
	ActionCloseCheckRequest ActionKind = "close-check-request"
	ActionReadTip           ActionKind = "read-tip"
	ActionReadTipConclusion ActionKind = "read-tip-conclusion"
	ActionCheckContains     ActionKind = "check-contains"
	ActionReadCapacity      ActionKind = "read-capacity"
	ActionFastForward       ActionKind = "fast-forward"
	ActionDeleteBranch      ActionKind = "delete-branch"
	// ActionHoldRef keeps the commits of a fixed segment in the main clone.
	ActionHoldRef ActionKind = "hold-ref"
	// ActionDropRefs deletes the refs of an ended segment or boarding entry.
	ActionDropRefs ActionKind = "drop-refs"
	// ActionSweepRefs deletes the project's refs that no segment, build or
	// boarding entry needs any more.
	ActionSweepRefs ActionKind = "sweep-refs"
	// ActionCheckLanded checks one page of landed boarding entries against the
	// target branch's tip.
	ActionCheckLanded ActionKind = "check-landed"
	// ActionRetryTipCheck reruns the failed checks of the target branch's tip.
	ActionRetryTipCheck ActionKind = "retry-tip-check"
)

// ActionStage says which part of the train's work an action kind belongs to.
type ActionStage string

// The action stages.
const (
	StageBuild ActionStage = "build"
	StageLand  ActionStage = "land"
	StageOther ActionStage = "other"
)

type actionClass struct {
	kind     ActionKind
	stage    ActionStage
	platform bool
	sandbox  bool
}

var actionClasses = []actionClass{
	{ActionFetch, StageBuild, true, true},
	{ActionReplay, StageBuild, false, true},
	{ActionBasicCheck, StageBuild, false, true},
	{ActionPush, StageBuild, true, true},
	{ActionRestore, StageBuild, false, true},
	{ActionResumeSandbox, StageBuild, false, true},
	{ActionCheckCredentials, StageBuild, false, false},
	{ActionStartCheck, StageOther, true, false},
	{ActionReadConclusion, StageOther, true, false},
	{ActionRetryCheck, StageOther, true, false},
	{ActionCancelCheck, StageOther, true, false},
	{ActionCloseCheckRequest, StageOther, true, false},
	{ActionReadTip, StageOther, true, false},
	{ActionReadTipConclusion, StageOther, true, false},
	{ActionCheckContains, StageOther, true, false},
	{ActionReadCapacity, StageOther, true, false},
	{ActionFastForward, StageLand, true, false},
	{ActionDeleteBranch, StageOther, true, false},
	{ActionHoldRef, StageOther, false, true},
	{ActionDropRefs, StageOther, false, true},
	{ActionSweepRefs, StageOther, false, true},
	{ActionCheckLanded, StageOther, true, false},
	{ActionRetryTipCheck, StageOther, true, false},
}

// ActionKinds returns every declared action kind in declaration order, in a
// new slice on each call.
func ActionKinds() []ActionKind {
	kinds := make([]ActionKind, len(actionClasses))
	for i, c := range actionClasses {
		kinds[i] = c.kind
	}
	return kinds
}

func (k ActionKind) class() actionClass {
	for _, c := range actionClasses {
		if c.kind == k {
			return c
		}
	}
	return actionClass{kind: k, stage: StageOther}
}

// Stage returns the stage the kind belongs to, StageOther for an unknown
// kind.
func (k ActionKind) Stage() ActionStage { return k.class().stage }

// UsesPlatform reports whether an action of the kind calls the code hosting
// platform; false for an unknown kind.
func (k ActionKind) UsesPlatform() bool { return k.class().platform }

// UsesSandbox reports whether an action of the kind runs in a sandbox; false
// for an unknown kind.
func (k ActionKind) UsesSandbox() bool { return k.class().sandbox }

// BlockedClass classifies why an action keeps failing. The values are the
// markers reconcile shares.
type BlockedClass string

// The blocked classes.
const (
	BlockedPlatformToken      BlockedClass = "platform-token"
	BlockedPlatformRateLimit  BlockedClass = "platform-rate-limit"
	BlockedPlatformUnreadable BlockedClass = "platform-unreadable"
	BlockedSandboxBackend     BlockedClass = "sandbox-backend"
	BlockedSandboxCapacity    BlockedClass = "sandbox-capacity"
	// BlockedProjectSandbox comes with BlockedAction.Directory.
	BlockedProjectSandbox BlockedClass = "project-sandbox"
	// BlockedCredential comes with BlockedAction.Credentials.
	BlockedCredential BlockedClass = "credential"
	BlockedOther      BlockedClass = "other"
)

// BlockedAction is an action that fails consecutively and is still retried.
type BlockedAction struct {
	// ID is opaque and stays the same while the action is retried; a Wait on
	// the same action carries it as Action.
	ID string
	// Kind is the failing action's kind; for an observation of a tip
	// (ActionReadTip), the kind of the call within it that fails when known.
	Kind    ActionKind
	Project ids.ProjectID
	Target  string
	// Unit is the affected entry's unit and Entry the entry, both empty when
	// none.
	Unit          ids.ItemID
	Entry         EntryID
	Segment       SegmentID
	FirstFailedAt time.Time
	Attempts      int
	Class         BlockedClass
	Directory     string
	Credentials   []string
	// LastError is a classified one-line text of the latest failure. It holds
	// no host path, no raw error text of speed or a database driver and no
	// credential value.
	LastError string
}
