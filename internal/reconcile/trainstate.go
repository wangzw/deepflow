package reconcile

// EntryState is the state of a merge train entry (design-train "状态一览").
// The zero value is EntryStateUnknown, which nothing produces.
type EntryState int

// The states of a merge train entry.
const (
	EntryStateUnknown EntryState = iota
	EntryQueued
	EntryBuilding
	EntryOnTrain
	EntryAwaitingAnswer
	EntryLanded
	EntryAlighted
)

var entryStateNames = [...]string{
	EntryStateUnknown:   "unknown",
	EntryQueued:         "queued",
	EntryBuilding:       "building",
	EntryOnTrain:        "on-train",
	EntryAwaitingAnswer: "awaiting-answer",
	EntryLanded:         "landed",
	EntryAlighted:       "alighted",
}

// String returns the stable text of the state.
func (s EntryState) String() string { return enumName(entryStateNames[:], int(s)) }

// Valid reports whether s is a state other than the zero value.
func (s EntryState) Valid() bool { return s > EntryStateUnknown && int(s) < len(entryStateNames) }

// Ended reports whether the entry has ended, that is landed or alighted.
func (s EntryState) Ended() bool { return s == EntryLanded || s == EntryAlighted }

// SegmentState is the state of a merge segment (design-train "状态一览").
// The zero value is SegmentStateUnknown, which nothing produces.
type SegmentState int

// The states of a merge segment.
const (
	SegmentStateUnknown SegmentState = iota
	SegmentAwaitingCheck
	SegmentChecking
	SegmentPassed
	SegmentFailed
	SegmentLanded
	SegmentVoided
)

var segmentStateNames = [...]string{
	SegmentStateUnknown:  "unknown",
	SegmentAwaitingCheck: "awaiting-check",
	SegmentChecking:      "checking",
	SegmentPassed:        "passed",
	SegmentFailed:        "failed",
	SegmentLanded:        "landed",
	SegmentVoided:        "voided",
}

// String returns the stable text of the state.
func (s SegmentState) String() string { return enumName(segmentStateNames[:], int(s)) }

// Valid reports whether s is a state other than the zero value.
func (s SegmentState) Valid() bool {
	return s > SegmentStateUnknown && int(s) < len(segmentStateNames)
}

// BlockedStep is the step of train's work a blocked action belongs to. The
// zero value is BlockedStepUnknown, which nothing produces.
type BlockedStep int

// The steps a blocked action of the train belongs to.
const (
	BlockedStepUnknown BlockedStep = iota
	// BlockedStepBuild is the build of a segment.
	BlockedStepBuild
	// BlockedStepLand is the landing of a segment.
	BlockedStepLand
	// BlockedStepOther is any other action of the train.
	BlockedStepOther
)

var blockedStepNames = [...]string{
	BlockedStepUnknown: "unknown",
	BlockedStepBuild:   "build",
	BlockedStepLand:    "land",
	BlockedStepOther:   "other",
}

// String returns the stable text of the step.
func (s BlockedStep) String() string { return enumName(blockedStepNames[:], int(s)) }

// Valid reports whether s is a step other than the zero value.
func (s BlockedStep) Valid() bool { return s > BlockedStepUnknown && int(s) < len(blockedStepNames) }
