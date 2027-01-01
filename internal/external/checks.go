package external

import "time"

// ConclusionState is the conclusion of the checks on a commit.
type ConclusionState string

// The conclusions.
const (
	ConclusionPending ConclusionState = "pending"
	ConclusionPassed  ConclusionState = "passed"
	ConclusionFailed  ConclusionState = "failed"
)

// Valid reports whether s is one of the listed conclusions.
func (s ConclusionState) Valid() bool {
	switch s {
	case ConclusionPending, ConclusionPassed, ConclusionFailed:
		return true
	}
	return false
}

// Conclusion is the conclusion of the checks that count on a commit, with
// their runs and the evidence of failures.
type Conclusion struct {
	// State is the conclusion.
	State ConclusionState
	// Runs are the runs of those checks.
	Runs []Run
	// Evidence has one entry per failed check.
	Evidence []Evidence
}

// Run is one run of a check.
type Run struct {
	// Name is the check's name and URL the run's web link.
	Name, URL string
	// Started is when the run started; Ended when it ended, zero while it
	// runs.
	Started, Ended time.Time
}

// Evidence describes a failed check.
type Evidence struct {
	// Check is the check's name and LogURL the link to its log.
	Check, LogURL string
	// Retryable is whether the failed check can be re-run.
	Retryable bool
	// Class is the kind of failure.
	Class FailureClass
	// Locations are the files and positions the forge gives for a
	// FailureCode failure.
	Locations []Location
	// LocationsUnreadable is true when the forge gives none for a FailureCode
	// failure.
	LocationsUnreadable bool
}

// FailureClass is the kind of a check failure.
type FailureClass string

// The kinds of check failure.
const (
	// FailureCode means tests or code did not pass.
	FailureCode FailureClass = "code"
	// FailureCancelled means the check was cancelled.
	FailureCancelled FailureClass = "cancelled"
	// FailureTimedOut means the check ran out of time.
	FailureTimedOut FailureClass = "timed-out"
	// FailureNotStarted means the check could not start.
	FailureNotStarted FailureClass = "not-started"
)

// Valid reports whether c is one of the listed kinds.
func (c FailureClass) Valid() bool {
	switch c {
	case FailureCode, FailureCancelled, FailureTimedOut, FailureNotStarted:
		return true
	}
	return false
}

// Location is a position the forge reports for a failure.
type Location struct {
	// Path is the file.
	Path string
	// Line is the line number, 0 when unknown.
	Line int
	// Message is the forge's text for the position.
	Message string
}

// SegmentConclusion is the conclusion of a check request.
type SegmentConclusion struct {
	Conclusion
	// RequestOpen is whether the check request is open.
	RequestOpen bool
	// ClosedByService is true only when the request is closed and the close
	// went through CloseCheckRequest.
	ClosedByService bool
}

// BranchConclusion is the conclusion of the checks on a branch head.
type BranchConclusion struct {
	// Head is the commit the conclusion belongs to.
	Head string
	Conclusion
}

// Capacity is how many checks the forge can still run at the same time.
type Capacity struct {
	// Provided is false when the forge implementation does not report
	// capacity; Available is then meaningless.
	Provided bool
	// Available is the number of checks that can still start.
	Available int
}

// BranchHead is the head of a branch on the forge.
type BranchHead struct {
	// Head is the head commit.
	Head string
	// Exists is false when the branch is not on the forge.
	Exists bool
}

// FastForwardOutcome is a definite outcome of a fast-forward.
type FastForwardOutcome string

// The outcomes of a fast-forward.
const (
	// FastForwardSucceeded means the branch head is the new head.
	FastForwardSucceeded FastForwardOutcome = "succeeded"
	// FastForwardHeadMoved means the branch head was not the expected one;
	// nothing moved.
	FastForwardHeadMoved FastForwardOutcome = "head-moved"
	// FastForwardProtectionRejected means the forge's branch protection
	// refused the move; nothing moved.
	FastForwardProtectionRejected FastForwardOutcome = "protection-rejected"
)

// Valid reports whether o is one of the listed outcomes.
func (o FastForwardOutcome) Valid() bool {
	switch o {
	case FastForwardSucceeded, FastForwardHeadMoved, FastForwardProtectionRejected:
		return true
	}
	return false
}

// FastForwardResult is the result of a fast-forward.
type FastForwardResult struct {
	// Outcome is what happened.
	Outcome FastForwardOutcome
	// Text is the forge's own words for FastForwardProtectionRejected and
	// contains no token.
	Text string
}
