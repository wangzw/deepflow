package mapping

import (
	"errors"
	"testing"

	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
)

// TestReplyMapping checks that every core rejection becomes the contract's
// rejection, that every reply outcome becomes the contract's outcome, and that
// a reply the mapping cannot map is an error that is no rejection.
func TestReplyMapping(t *testing.T) {
	var s core.State
	rejected := func(err error) core.Decision { return core.Decision{State: s, Reply: &core.Reply{Err: err}} }
	for _, tc := range []struct{ core, want error }{
		{core.ErrEmptyCommitRange, train.ErrEmptyRange},
		{core.ErrUnitNotSubmitted, train.ErrUnitNotSubmitted},
		{core.ErrOtherUnfinishedEntry, train.ErrOtherActiveEntry},
		{core.ErrLocationNotYielded, train.ErrNotYielded},
		{core.ErrReportMismatch, train.ErrReportAnsweredDifferently},
		{core.ErrAnswerNotApplicable, train.ErrAnswerNotApplicable},
		{core.ErrLandingInProgress, train.ErrLanding},
	} {
		got, err := Outcome(s, rejected(tc.core))
		if got != "" || !errors.Is(err, tc.want) || !train.IsRejection(err) {
			t.Errorf("Outcome of %v = %q, %v; want the rejection %v", tc.core, got, err, tc.want)
		}
	}
	var notApplicable *train.NotApplicableError
	if _, err := Outcome(s, rejected(core.ErrAnswerNotApplicable)); !errors.As(err, &notApplicable) || notApplicable.Reason != train.NotAcceptedForReason {
		t.Errorf("Outcome of %v = %v; want a NotApplicableError with %s", core.ErrAnswerNotApplicable, err, train.NotAcceptedForReason)
	}

	for status, want := range map[core.EntryStatus]train.Outcome{core.EntryLanded: train.OutcomeLanded, core.EntryAlighted: train.OutcomeAlighted} {
		if got, err := Outcome(s, core.Decision{State: s, Reply: &core.Reply{Outcome: status}}); got != want || err != nil {
			t.Errorf("Outcome of a reply with %s = %q, %v; want %q", status, got, err, want)
		}
	}

	state := core.State{
		Branch: core.TargetBranch{Name: "main", RecordedTip: "tip"}, Params: core.TrainParams{MaxSegments: 3},
		NextSequence: 1, NextReport: 1, NextSegment: 1,
	}
	submit := core.Submit{Unit: "u1", Approval: "a1", Priority: core.PriorityRegular, Commits: core.CommitRange{From: "from", To: "to"}, Location: "loc"}
	for i, step := range []struct {
		name string
		in   core.Input
		want train.Outcome
	}{
		{"submit", submit, train.OutcomeApplied},
		{"repeated submit", submit, train.OutcomeUnchanged},
		{"hold", core.Hold{Unit: "u1"}, train.OutcomeApplied},
		{"repeated hold", core.Hold{Unit: "u1"}, train.OutcomeUnchanged},
		{"release", core.Release{Unit: "u1"}, train.OutcomeApplied},
		{"repeated release", core.Release{Unit: "u1"}, train.OutcomeUnchanged},
	} {
		d := core.Apply(state, step.in, at(i+1))
		if got, err := Outcome(state, d); got != step.want || err != nil {
			t.Errorf("%s: Outcome = %q, %v; want %q", step.name, got, err, step.want)
		}
		state = d.State
	}

	accepted := &core.Reply{}
	for name, d := range map[string]core.Decision{
		"an event":  {State: s, Events: []core.Event{core.Yielded{Unit: "u1", Approval: "a1", Cause: core.YieldHold}}, Reply: accepted},
		"an action": {State: s, Actions: []core.Action{core.Fetch{Target: "main"}}, Reply: accepted},
	} {
		if got, err := Outcome(s, d); got != train.OutcomeApplied || err != nil {
			t.Errorf("Outcome of an unchanged state with %s = %q, %v; want %q", name, got, err, train.OutcomeApplied)
		}
	}

	for name, d := range map[string]core.Decision{
		"no reply":           {State: s},
		"unknown core error": rejected(errors.New("boom")),
		"unknown outcome":    {State: s, Reply: &core.Reply{Outcome: core.EntryQueued}},
	} {
		if got, err := Outcome(s, d); got != "" || err == nil || train.IsRejection(err) {
			t.Errorf("Outcome with %s = %q, %v; want an error that is no rejection", name, got, err)
		}
	}
}
