package reconcile

import (
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// ObjectKind names what an Object is. The zero value is ObjectKindUnknown,
// which nothing produces.
type ObjectKind int

// The kinds of Object.
const (
	ObjectKindUnknown ObjectKind = iota
	ObjectItem
	ObjectRun
	ObjectSession
	ObjectAction
	ObjectTrainEntry
	ObjectMergeSegment
	ObjectSandbox
	ObjectProject
	ObjectQueueEntry
	ObjectReport
	ObjectRequirement
	ObjectTargetBranch
	ObjectService
)

var objectKindNames = [...]string{
	ObjectKindUnknown:  "unknown",
	ObjectItem:         "item",
	ObjectRun:          "run",
	ObjectSession:      "session",
	ObjectAction:       "action",
	ObjectTrainEntry:   "train-entry",
	ObjectMergeSegment: "merge-segment",
	ObjectSandbox:      "sandbox",
	ObjectProject:      "project",
	ObjectQueueEntry:   "queue-entry",
	ObjectReport:       "report",
	ObjectRequirement:  "requirement",
	ObjectTargetBranch: "target-branch",
	ObjectService:      "service",
}

// String returns the stable text of the kind.
func (k ObjectKind) String() string { return enumName(objectKindNames[:], int(k)) }

// Valid reports whether k is a kind other than the zero value.
func (k ObjectKind) Valid() bool { return k > ObjectKindUnknown && int(k) < len(objectKindNames) }

// Object refers to a thing that reconcile reports on. Objects of the
// platform are carried only as opaque references in ID.
type Object struct {
	Project ids.ProjectID
	Kind    ObjectKind
	ID      string
}

// WaitTargetKind names what a WaitFact waits for. The zero value is
// WaitTargetUnknown, which nothing produces. Every other kind is either an
// edge, which a chain of waits follows (IsEdge), or an end (End).
type WaitTargetKind int

// The kinds of wait target.
const (
	WaitTargetUnknown WaitTargetKind = iota
	// WaitDependency is an unmet dependency or wait; Object is the item waited for.
	WaitDependency
	// WaitHoldCounterpart is a hold that names a counterpart; Object is the counterpart item.
	WaitHoldCounterpart
	// WaitTrainOrder is the order of the merge train; Object is the item ahead in the queue or the unit held in the base.
	WaitTrainOrder
	// WaitSessionQueue is the queue of a session; Object is the session.
	WaitSessionQueue
	// WaitUserAnswer is the user's answer to a pending item; Pending is set.
	WaitUserAnswer
	// WaitHoldOpen is a hold without a named counterpart.
	WaitHoldOpen
	// WaitUserPause is a pause of the project by the user.
	WaitUserPause
	// WaitDispatchStopped is a stop of dispatch.
	WaitDispatchStopped
	// WaitTimedResume is a timed resume; Until is the instant.
	WaitTimedResume
	// WaitEngineerQuota is the quota of an engineer session.
	WaitEngineerQuota
	// WaitTargetBranchFault is a fault of the target branch.
	WaitTargetBranchFault
	// WaitRun is a run in progress; Object is the run.
	WaitRun
	// WaitAction is an engine action in progress; Object is the action.
	WaitAction
	// WaitMergeSegment is a merge segment being checked; Object is the segment.
	WaitMergeSegment
	// WaitChildItem is a task waiting for a unit under it; Object is the unit.
	WaitChildItem
	// WaitOwnEntry is a unit waiting for its own train entry; Object is the entry.
	WaitOwnEntry
	// WaitOwnerUnit is a train entry or merge segment pointing back to the
	// unit it belongs to; Object is the unit.
	WaitOwnerUnit
	// WaitTrainSegment is a train entry waiting for a merge segment on the
	// train, or a merge segment waiting for the one ahead; Object is the segment.
	WaitTrainSegment
	// WaitSegmentBuild is a train entry being built; Object is the entry.
	WaitSegmentBuild
	// WaitCheckCapacity is the check capacity of the platform being used up.
	WaitCheckCapacity
	// WaitStallRecord is a stall record of the engine, already an anomaly.
	WaitStallRecord
)

var waitTargetKindNames = [...]string{
	WaitTargetUnknown:     "unknown",
	WaitDependency:        "dependency",
	WaitHoldCounterpart:   "hold-counterpart",
	WaitTrainOrder:        "train-order",
	WaitSessionQueue:      "session-queue",
	WaitUserAnswer:        "user-answer",
	WaitHoldOpen:          "hold-open",
	WaitUserPause:         "user-pause",
	WaitDispatchStopped:   "dispatch-stopped",
	WaitTimedResume:       "timed-resume",
	WaitEngineerQuota:     "engineer-quota",
	WaitTargetBranchFault: "target-branch-fault",
	WaitRun:               "run",
	WaitAction:            "action",
	WaitMergeSegment:      "merge-segment",
	WaitChildItem:         "child-item",
	WaitOwnEntry:          "own-entry",
	WaitOwnerUnit:         "owner-unit",
	WaitTrainSegment:      "train-segment",
	WaitSegmentBuild:      "segment-build",
	WaitCheckCapacity:     "check-capacity",
	WaitStallRecord:       "stall-record",
}

// String returns the stable text of the kind.
func (k WaitTargetKind) String() string { return enumName(waitTargetKindNames[:], int(k)) }

// Valid reports whether k is a kind other than the zero value.
func (k WaitTargetKind) Valid() bool {
	return k > WaitTargetUnknown && int(k) < len(waitTargetKindNames)
}

// IsEdge reports whether the kind points to another item, a session or an
// object of the merge train, so that a chain of waits continues through it.
func (k WaitTargetKind) IsEdge() bool {
	switch k {
	case WaitDependency, WaitHoldCounterpart, WaitTrainOrder, WaitSessionQueue,
		WaitChildItem, WaitOwnEntry, WaitOwnerUnit, WaitTrainSegment:
		return true
	}
	return false
}

var waitTargetEnds = [...]EndKind{
	WaitUserAnswer:        EndUserAnswer,
	WaitHoldOpen:          EndHoldOpen,
	WaitUserPause:         EndUserPause,
	WaitDispatchStopped:   EndDispatchStopped,
	WaitTimedResume:       EndTimedResume,
	WaitEngineerQuota:     EndEngineerQuota,
	WaitTargetBranchFault: EndTargetBranchFault,
	WaitRun:               EndRun,
	WaitAction:            EndAction,
	WaitMergeSegment:      EndSegmentCheck,
	WaitSegmentBuild:      EndSegmentBuild,
	WaitCheckCapacity:     EndCheckCapacity,
	WaitStallRecord:       EndStallRecord,
}

// End returns the kind of end that a wait of this kind is, EndKindUnknown
// for an edge or an invalid kind.
func (k WaitTargetKind) End() EndKind {
	if k < 0 || int(k) >= len(waitTargetEnds) {
		return EndKindUnknown
	}
	return waitTargetEnds[k]
}

// WaitTarget is what a WaitFact waits for. Which of the fields is set
// follows Kind, as its constants state.
type WaitTarget struct {
	Kind    WaitTargetKind
	Object  Object
	Pending ids.PendingID
	Until   time.Time
}

// WaitFact is one thing that an item, session, train entry or merge segment
// directly waits for. FlowItem.Waits, SessionWaitFact.Waits,
// TrainEntryFact.Waits and SegmentFact.Waits carry the waits that flow and
// train record. The direct waits of an item are derived from these and from
// other facts by DirectWaits and passed to Chase as direct; Chase reads no
// field itself.
type WaitFact struct {
	Target WaitTarget
	// Since is when the wait began, zero when that is not known.
	Since time.Time
	// Detail is short text for display and may be empty.
	Detail string
}

// EndClass is the class of the end of a chain of waits. The zero value is
// EndClassUnknown, which nothing produces.
type EndClass int

// The classes of the end of a chain of waits.
const (
	EndClassUnknown EndClass = iota
	// Indefinite ends can last without anyone handling them.
	Indefinite
	// Progressing ends are work in progress.
	Progressing
	// AlreadyAnomaly ends are already anomalies and are listed as they are.
	AlreadyAnomaly
)

var endClassNames = [...]string{
	EndClassUnknown: "unknown",
	Indefinite:      "indefinite",
	Progressing:     "progressing",
	AlreadyAnomaly:  "anomaly",
}

// String returns the stable text of the class.
func (c EndClass) String() string { return enumName(endClassNames[:], int(c)) }

// Valid reports whether c is a class other than the zero value.
func (c EndClass) Valid() bool { return c > EndClassUnknown && int(c) < len(endClassNames) }

// EndKind is the kind of the end of a chain of waits. The zero value is
// EndKindUnknown, which nothing produces.
type EndKind int

// The kinds of the end of a chain of waits.
const (
	EndKindUnknown EndKind = iota
	// EndUserAnswer waits for the user's answer to a pending item;
	// End.Pending is set and End.Object is empty.
	EndUserAnswer
	EndHoldOpen
	EndUserPause
	EndDispatchStopped
	// EndTimedResume waits for a timed resume; End.Until is the instant.
	EndTimedResume
	EndEngineerQuota
	EndTargetBranchFault
	EndRun
	EndAction
	// EndSegmentBuild is a train entry being built; End.Object is the entry.
	EndSegmentBuild
	// EndSegmentCheck is a merge segment being checked; End.Object is the segment.
	EndSegmentCheck
	// EndCheckCapacity waits for check capacity of the platform.
	EndCheckCapacity
	// EndStallRecord is a stall record of the engine.
	EndStallRecord
)

var endKindNames = [...]string{
	EndKindUnknown:       "unknown",
	EndUserAnswer:        "user-answer",
	EndHoldOpen:          "hold-open",
	EndUserPause:         "user-pause",
	EndDispatchStopped:   "dispatch-stopped",
	EndTimedResume:       "timed-resume",
	EndEngineerQuota:     "engineer-quota",
	EndTargetBranchFault: "target-branch-fault",
	EndRun:               "run",
	EndAction:            "action",
	EndSegmentBuild:      "segment-build",
	EndSegmentCheck:      "segment-check",
	EndCheckCapacity:     "check-capacity",
	EndStallRecord:       "stall-record",
}

// String returns the stable text of the kind.
func (k EndKind) String() string { return enumName(endKindNames[:], int(k)) }

// Valid reports whether k is a kind other than the zero value.
func (k EndKind) Valid() bool { return k > EndKindUnknown && int(k) < len(endKindNames) }

// Class returns the class the kind belongs to, EndClassUnknown for an
// invalid kind.
func (k EndKind) Class() EndClass {
	switch k {
	case EndUserAnswer, EndHoldOpen, EndUserPause, EndDispatchStopped,
		EndTimedResume, EndEngineerQuota, EndCheckCapacity, EndTargetBranchFault:
		return Indefinite
	case EndRun, EndAction, EndSegmentBuild, EndSegmentCheck:
		return Progressing
	case EndStallRecord:
		return AlreadyAnomaly
	}
	return EndClassUnknown
}

func enumName(names []string, i int) string {
	if i < 0 || i >= len(names) {
		return "unknown"
	}
	return names[i]
}
