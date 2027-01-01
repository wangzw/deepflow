package dashboard

// UnitStatus is the status of a unit, with the values of design-flow
// "状态一览".
type UnitStatus string

const (
	StatusPlanning        UnitStatus = "planning"
	StatusPlanPending     UnitStatus = "plan-pending"
	StatusToStart         UnitStatus = "to-start"
	StatusImplementing    UnitStatus = "implementing"
	StatusInReview        UnitStatus = "in-review"
	StatusApproved        UnitStatus = "approved"
	StatusOnTrain         UnitStatus = "on-train"
	StatusBoardingProblem UnitStatus = "boarding-problem"
	StatusEnded           UnitStatus = "ended"
)

// EndKind is how an ended unit ended: landed, completed without a commit, or
// cancelled.
type EndKind string

const (
	EndLanded    EndKind = "landed"
	EndCompleted EndKind = "completed"
	EndCancelled EndKind = "cancelled"
)

// Stage is the column of the page a unit is shown in (design-dashboard
// "阶段"). The server sets it; the page never maps statuses.
type Stage string

const (
	StageQueued     Stage = "queued"
	StageInProgress Stage = "in-progress"
	StageInReview   Stage = "in-review"
	StageReady      Stage = "ready"
	StageDone       Stage = "done"
)

// StageOf returns the stage of a unit in status s. It returns false for a
// value outside the UnitStatus constants.
func StageOf(s UnitStatus) (Stage, bool) {
	switch s {
	case StatusPlanning, StatusPlanPending, StatusToStart:
		return StageQueued, true
	case StatusImplementing:
		return StageInProgress, true
	case StatusInReview:
		return StageInReview, true
	case StatusApproved, StatusOnTrain, StatusBoardingProblem:
		return StageReady, true
	case StatusEnded:
		return StageDone, true
	}
	return "", false
}

// Attention is a warning mark a reader sets on a unit: held, rework, a
// boarding problem, or a unit whose iterations reached the limit.
type Attention string

const (
	AttentionHeld            Attention = "held"
	AttentionRework          Attention = "rework"
	AttentionBoardingProblem Attention = "boarding-problem"
	AttentionIterationLimit  Attention = "iteration-limit"
)
