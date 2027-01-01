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
// the outcome. An accepted operation whose decision leaves the state equal to
// before, with no event and no action, is OutcomeUnchanged. A decision without
// a reply, a core error that is no rejection and an unknown outcome are errors
// that are no rejection.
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
	case len(d.Events) == 0 && len(d.Actions) == 0 && reflect.DeepEqual(before, d.State):
		return train.OutcomeUnchanged, nil
	}
	return train.OutcomeApplied, nil
}

func rejection(err error) error {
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
