package mapping

import (
	"errors"
	"fmt"
	"reflect"

	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
)

// Outcome returns the reply of d, the decision of applying an operation to
// before, in the contract's terms: the contract's rejection as the error, or
// the outcome. An accepted reply carried out as a rebuild is
// OutcomeAsRebuild; one marked unchanged, or whose decision leaves the state
// equal to before with no event and no action, is OutcomeUnchanged. A decision
// without a reply, a core error that is no rejection, an unknown
// not-applicable reason and an unknown outcome are errors that are no
// rejection.
func Outcome(before core.State, d core.Decision) (train.Outcome, error) {
	switch r := d.Reply; {
	case r == nil:
		return "", errors.New("mapping: the decision has no reply")
	case r.Err != nil:
		return "", rejection(r.Err)
	case r.Outcome == core.EntryLanded:
		return train.OutcomeLanded, nil
	case r.Outcome == core.EntryAlighted:
		return train.OutcomeAlighted, nil
	case r.Outcome != "":
		return "", fmt.Errorf("mapping: unknown reply outcome %q", r.Outcome)
	case r.AsRebuild:
		return train.OutcomeAsRebuild, nil
	case r.Unchanged, len(d.Events) == 0 && len(d.Actions) == 0 && reflect.DeepEqual(before, d.State):
		return train.OutcomeUnchanged, nil
	}
	return train.OutcomeApplied, nil
}

var notApplicableReasons = newEnum("not-applicable reason", map[core.NotApplicableReason]train.NotApplicableReason{
	core.NotAcceptedForReason: train.NotAcceptedForReason,
	core.NotRetryable:         train.NotRetryable,
	core.WaiveIncomplete:      train.WaiveIncomplete,
	core.WaiveRefused:         train.WaiveRefused,
})

func rejection(err error) error {
	var na core.NotApplicableError
	if errors.As(err, &na) {
		reason, reasonErr := notApplicableReasons.toContract(na.Reason)
		if reasonErr != nil {
			return fmt.Errorf("mapping: %w", reasonErr)
		}
		return &train.NotApplicableError{Reason: reason}
	}
	switch {
	case errors.Is(err, core.ErrEmptyCommitRange):
		return train.ErrEmptyRange
	case errors.Is(err, core.ErrUnitNotSubmitted):
		return train.ErrUnitNotSubmitted
	case errors.Is(err, core.ErrOtherUnfinishedEntry):
		return train.ErrOtherActiveEntry
	case errors.Is(err, core.ErrLocationNotYielded):
		return train.ErrNotYielded
	case errors.Is(err, core.ErrReportMismatch):
		return train.ErrReportAnsweredDifferently
	case errors.Is(err, core.ErrAnswerNotApplicable):
		return &train.NotApplicableError{Reason: train.NotAcceptedForReason}
	case errors.Is(err, core.ErrLandingInProgress):
		return train.ErrLanding
	}
	return fmt.Errorf("mapping: the core's error is no rejection: %w", err)
}
