package mapping

import (
	"errors"
	"testing"

	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
)

// TestReplyMapping checks that every core rejection becomes the contract's
// rejection, a not-applicable answer with its reason, that every reply
// outcome, a reply marked unchanged or carried out as a rebuild and a repeated
// answer become the contract's outcome, and that a reply the mapping cannot
// map is an error that is no rejection.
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
	reasons := []pair[core.NotApplicableReason, train.NotApplicableReason]{
		{core.NotAcceptedForReason, train.NotAcceptedForReason},
		{core.NotRetryable, train.NotRetryable},
		{core.WaiveIncomplete, train.WaiveIncomplete},
		{core.WaiveRefused, train.WaiveRefused},
	}
	checkEnum(t, notApplicableReasons, reasons)
	for _, r := range reasons {
		var notApplicable *train.NotApplicableError
		_, err := Outcome(s, rejected(core.NotApplicableError{Reason: r.core}))
		if !errors.As(err, &notApplicable) || notApplicable.Reason != r.contract || !train.IsRejection(err) {
			t.Errorf("Outcome of the reason %s = %v; want a NotApplicableError with %s", r.core, err, r.contract)
		}
	}

	changed := core.State{NextSequence: 2}
	for _, c := range []struct {
		reply core.Reply
		want  train.Outcome
	}{
		{core.Reply{Unchanged: true, Sequence: 1}, train.OutcomeUnchanged},
		{core.Reply{AsRebuild: true}, train.OutcomeAsRebuild},
	} {
		if got, err := Outcome(s, core.Decision{State: changed, Reply: &c.reply}); got != c.want || err != nil {
			t.Errorf("Outcome of %+v = %q, %v; want %q", c.reply, got, err, c.want)
		}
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
	state.Entries = []core.BoardingEntry{{Sequence: 1, Unit: "u1", Approval: "a1", Status: core.EntryAwaitingAnswer, Report: 1}}
	state.Reports = []core.TrainReport{{Number: 1, Entry: 1, Reason: core.ReasonCheckFailedUnclear, Evidence: core.Evidence{Retryable: true}}}
	for i, want := range []train.Outcome{train.OutcomeAsRebuild, train.OutcomeUnchanged} {
		d := core.Apply(state, core.RetryAnswer{Report: 1}, at(10+i))
		if got, err := Outcome(state, d); got != want || err != nil {
			t.Errorf("retry %d of a report without a segment: Outcome = %q, %v; want %q", i+1, got, err, want)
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
		"unknown reason":     rejected(core.NotApplicableError{Reason: "vague"}),
	} {
		if got, err := Outcome(s, d); got != "" || err == nil || train.IsRejection(err) {
			t.Errorf("Outcome with %s = %q, %v; want an error that is no rejection", name, got, err)
		}
	}
}
