package reconcile

import (
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// PeriodKind names a kind of excluded period, a stretch of time in which a
// wait cannot make progress and that is not counted as waiting. The zero
// value is PeriodKindUnknown, which nothing produces.
type PeriodKind int

// The kinds of excluded period.
const (
	PeriodKindUnknown PeriodKind = iota
	// PeriodServiceNotRunning is a time in which the service did not run. Its scope is the whole service.
	PeriodServiceNotRunning
	// PeriodSandboxBackendUnreachable is a time in which the sandbox backend could not be reached. Its scope is the whole service.
	PeriodSandboxBackendUnreachable
	// PeriodPlatformUnreadable is a time in which the platform could not be read. Its scope is one project.
	PeriodPlatformUnreadable
	// PeriodTargetBranchFault is a time in which a target branch was unavailable. Its scope is one target branch.
	PeriodTargetBranchFault
	// PeriodDispatchStopped is a time in which dispatch was stopped. Its scope is one project.
	PeriodDispatchStopped
	// PeriodProjectPaused is a time in which a project was paused. Its scope is one project.
	PeriodProjectPaused
	// PeriodHold is a time in which an item was on hold. Its scope is one item.
	PeriodHold
	// PeriodPlatformTokenInvalid is a time in which the platform's token was invalid. Its scope is one project.
	PeriodPlatformTokenInvalid
)

var periodKindNames = [...]string{
	PeriodKindUnknown:               "unknown",
	PeriodServiceNotRunning:         "service-not-running",
	PeriodSandboxBackendUnreachable: "sandbox-backend-unreachable",
	PeriodPlatformUnreadable:        "platform-unreadable",
	PeriodTargetBranchFault:         "target-branch-fault",
	PeriodDispatchStopped:           "dispatch-stopped",
	PeriodProjectPaused:             "project-paused",
	PeriodHold:                      "hold",
	PeriodPlatformTokenInvalid:      "platform-token-invalid",
}

// String returns the stable text of the kind.
func (k PeriodKind) String() string { return enumName(periodKindNames[:], int(k)) }

// Valid reports whether k is a kind other than the zero value.
func (k PeriodKind) Valid() bool { return k > PeriodKindUnknown && int(k) < len(periodKindNames) }

// Period is one excluded period.
//
// Scope says what the period belongs to:
//   - the zero Object: the whole service;
//   - Kind ObjectProject with an empty ID: the project Scope.Project;
//   - Kind ObjectProject with a non-empty ID: the target branch named by ID
//     (an opaque string) of the project Scope.Project;
//   - Kind ObjectItem: the item Scope.ID of the project Scope.Project.
//
// End is nil while the period is open; an open period lasts until now.
type Period struct {
	Kind  PeriodKind
	Scope Object
	Start time.Time
	End   *time.Time
}

// Exclusion states which periods a judgement subtracts: a period matches
// when its Kind is one of Kinds and its scope is the whole service or equals
// one of Project, Branch (of Project) and Item (of Project) that is set.
// A period whose scope names something the Exclusion leaves unset does not
// match. An Exclusion with no Kinds matches nothing.
type Exclusion struct {
	Kinds   []PeriodKind
	Project ids.ProjectID
	// Branch is the opaque name of the target branch of Project; empty when no branch applies.
	Branch string
	// Item is the item concerned; the zero value when no item applies.
	Item ids.ItemID
}

// Elapsed computes waiting time over the excluded periods of one tenant at
// one instant, the Now of the Snapshot it was built from. A matching period
// that is open lasts until that instant. The constructor belongs to the
// implementation of the periods; this package declares only the contract.
type Elapsed interface {
	// Waited returns now minus start minus the overlap of [start, now] with
	// the periods that match ex, counted once where periods overlap each
	// other. It is never negative, and zero when start is after now.
	Waited(start time.Time, ex Exclusion) time.Duration

	// SilentSince returns the instant from which a run's silence is counted:
	// last when no matching period ended after last and none is open;
	// otherwise the end of the latest matching period that ended after last,
	// or now while a matching period is open.
	SilentSince(last time.Time, ex Exclusion) time.Time
}

// LimitSpec is one time limit, in one of two forms. Fixed form: Fixed is
// positive, Multiple and Floor are zero, and the limit is Fixed. Multiple
// form: Multiple is positive and finite, Floor is positive, Fixed is zero,
// and the limit is the longer of Multiple times the usual duration and Floor;
// with too little history to tell the usual duration it is Floor. The usual
// duration is not a field: the Snapshot carries the history.
type LimitSpec struct {
	Fixed    time.Duration
	Multiple float64
	Floor    time.Duration
}

// Limits holds the time limits of one project, or the service default.
// Each named limit is a LimitSpec; Resolved holds the same limits as
// durations, filled by the implementation and zero until then.
type Limits struct {
	// SilentFor is how long a run may have no output.
	SilentFor LimitSpec
	// StopGrace is how long a run may take to exit after it was told to stop.
	StopGrace LimitSpec
	// SegmentBuild is how long a merge segment may build.
	SegmentBuild LimitSpec
	// SegmentCheck is how long a merge segment may be checked.
	SegmentCheck LimitSpec
	// ActionBlocked is how long an action may be blocked or left undone.
	ActionBlocked LimitSpec
	// Retrying is how long an action may retry without counting the retries.
	Retrying LimitSpec
	// Mismatch is how long a unit and its train entry may disagree.
	Mismatch LimitSpec
	// PlatformUnreadable is how long the platform may stay unreadable.
	PlatformUnreadable LimitSpec

	Resolved ResolvedLimits
}

// ResolvedLimits holds the limits of Limits as durations.
type ResolvedLimits struct {
	SilentFor          time.Duration
	StopGrace          time.Duration
	SegmentBuild       time.Duration
	SegmentCheck       time.Duration
	ActionBlocked      time.Duration
	Retrying           time.Duration
	Mismatch           time.Duration
	PlatformUnreadable time.Duration
}
