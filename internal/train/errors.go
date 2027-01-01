package train

import "errors"

// Rejections. A rejected operation changes nothing.
var (
	ErrProjectUnknown            = errors.New("train: project is not registered")
	ErrEmptyRange                = errors.New("train: commit range is empty")
	ErrUnitNotSubmitted          = errors.New("train: unit has no boarding entry in the project")
	ErrOtherActiveEntry          = errors.New("train: unit has another unfinished boarding entry")
	ErrNotYielded                = errors.New("train: the alighting entry has not yielded its build location yet")
	ErrReportUnknown             = errors.New("train: no such train report")
	ErrReportAnsweredDifferently = errors.New("train: train report was answered differently")
	ErrAnswerNotApplicable       = errors.New("train: answer does not apply to the train report")
	ErrLanding                   = errors.New("train: the entry is being landed")
)

// NotApplicableReason says why an answer does not apply.
type NotApplicableReason string

// Reasons an answer does not apply.
const (
	// NotAcceptedForReason means the report's reason does not accept this answer.
	NotAcceptedForReason NotApplicableReason = "not-accepted-for-reason"
	// NotRetryable means a retry or wait-for-ahead answer names a check that cannot be retried.
	NotRetryable NotApplicableReason = "not-retryable"
	// WaiveIncomplete means a waive answer lacks its reason or who waived.
	WaiveIncomplete NotApplicableReason = "waive-incomplete"
	// WaiveRefused means the target branch no longer accepts waivers after a protection-rule rejection.
	WaiveRefused NotApplicableReason = "waive-refused"
)

// NotApplicableError is the form every ErrAnswerNotApplicable takes.
type NotApplicableError struct {
	Reason NotApplicableReason
}

// Error names the reason.
func (e *NotApplicableError) Error() string {
	return ErrAnswerNotApplicable.Error() + ": " + string(e.Reason)
}

// Unwrap returns ErrAnswerNotApplicable.
func (e *NotApplicableError) Unwrap() error { return ErrAnswerNotApplicable }

// IsRejection reports whether err matches one of the nine rejections.
func IsRejection(err error) bool {
	for _, r := range []error{
		ErrProjectUnknown, ErrEmptyRange, ErrUnitNotSubmitted, ErrOtherActiveEntry,
		ErrNotYielded, ErrReportUnknown, ErrReportAnsweredDifferently,
		ErrAnswerNotApplicable, ErrLanding,
	} {
		if errors.Is(err, r) {
			return true
		}
	}
	return false
}
