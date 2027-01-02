package review_test

import (
	"reflect"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// stoppedWith returns in, the end of a run with a valid result, as the end
// of a run that was stopped after it wrote that result.
func stoppedWith(t *testing.T, in core.Input) core.Input {
	t.Helper()
	run, ok := in.Payload.(core.RunInput)
	if !ok || run.Outcome.Result == nil || run.Result == nil {
		t.Fatalf("input %+v is not the end of a run with a result", in)
	}
	run.Outcome.Kind = port.OutcomeStopped
	in.Payload = run
	return in
}

// TestStoppedRunWithResult checks that the rows of a review's conclusion, a
// re-review's conclusion and a scheduled look take the valid result of a
// run that was stopped as they take it from a run that ended with it
// (design-flow "启动、恢复和结束会话", the outcome table).
func TestStoppedRunWithResult(t *testing.T) {
	type decide func(t *testing.T, in core.Input) core.Plan
	review := func(t *testing.T, in core.Input) core.Plan { return decideAt(t, inReview(3), in, rowOwn) }
	reReview := func(t *testing.T, in core.Input) core.Plan {
		return decideIn(t, onApproval(flow.UnitApproved, 3), rereviewInput, in, rowReReview)
	}
	look := func(t *testing.T, in core.Input) core.Plan {
		return decideRow(t, implementing(3, nil), "到点再看", in, rowLook, core.VerdictApply)
	}
	for _, tc := range []struct {
		name   string
		decide decide
		in     core.Input
	}{
		{"review approves", review, approval()},
		{"review returns", review, returnOf(kinds.IssueOwnerImplementation, kinds.IssueOwnerPlan)},
		{"re-review passes", reReview, rereviewPass()},
		{"re-review returns", reReview, rereviewReturn(kinds.IssueOwnerImplementation)},
		{"look ahead", look, lookResult(now.Add(time.Hour))},
		{"look passed", look, lookResult(now.Add(-time.Minute))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ended := tc.decide(t, tc.in)
			stopped := tc.decide(t, stoppedWith(t, tc.in))
			wantLedger, wantFlow := resolve(t, ended)
			ledger, flows := resolve(t, stopped)
			if len(wantLedger)+len(wantFlow) == 0 {
				t.Fatal("the run that ended with the result registers nothing")
			}
			if !reflect.DeepEqual(ledger, wantLedger) || !reflect.DeepEqual(flows, wantFlow) || !reflect.DeepEqual(stopped.Actions, ended.Actions) {
				t.Errorf("the stopped run registers %+v and %+v with actions %+v, want %+v and %+v with %+v",
					ledger, flows, stopped.Actions, wantLedger, wantFlow, ended.Actions)
			}
		})
	}
}
