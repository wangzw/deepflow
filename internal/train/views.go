package train

import (
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// Filter selects rows of the duration and period queries. Project is
// required, an empty Target means every target, and a zero Since or Until is
// an open end. Since after Until is an invalid request.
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
}

// EntryView is the state of one boarding entry.
type EntryView struct {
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

// Waiting is the reason an entry waits and since when.
type Waiting struct {
	Kind   WaitingKind
	Behind ids.ItemID
	Since  time.Time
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
	ID       SegmentID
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
)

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
	// ID is opaque and stays the same while the action is retried.
	ID      string
	Kind    ActionKind
	Project ids.ProjectID
	Target  string
	// Unit is the affected entry's unit, empty when none.
	Unit          ids.ItemID
	Segment       SegmentID
	FirstFailedAt time.Time
	Attempts      int
	Class         BlockedClass
	Directory     string
	Credentials   []string
	LastError     string
}
