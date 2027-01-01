package modelcheck_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
)

// failures is a testing.TB that keeps the errors reported to it.
type failures struct {
	testing.TB
	errs []string
}

func (f *failures) Errorf(format string, args ...any) {
	f.errs = append(f.errs, fmt.Sprintf(format, args...))
}

// planted runs sc, whose rows are not checked, and requires one failure
// containing want and a shortest trace of steps steps.
func planted(t *testing.T, sc modelcheck.Scenario, want string, steps int) {
	t.Helper()
	sc.Rows = nil
	f := &failures{TB: t}
	modelcheck.Run(f, sc)
	trace := fmt.Sprintf("shortest trace, %d steps:", steps)
	if len(f.errs) != 1 || !strings.Contains(f.errs[0], want) || !strings.Contains(f.errs[0], trace) {
		t.Fatalf("reported %q, want one failure with %q and %q", f.errs, want, trace)
	}
	t.Log(f.errs[0])
}

// TestPropertiesCatchPlantedViolations runs the toy flow with one planted
// defect per built-in property and checks that the run reports it with its
// shortest trace.
func TestPropertiesCatchPlantedViolations(t *testing.T) {
	for _, tc := range []struct {
		name  string
		flow  toyFlow
		want  string
		steps int
	}{
		{"1 impossible", toyFlow{n: 1, impossible: true}, "property 1: input train-landed 1 met a cell that cannot occur", 15},
		{"1 unregistered", toyFlow{n: 1, unregistered: true}, "property 1: input action-result review-u1#1 met a cell with no rule", 10},
		{"2", toyFlow{n: 1, anyAdvancing: true}, "processing input run-outcome " + string(toyUnits[0].engineerRun) + ": next step of unit " + string(toyUnits[0].id) + ": property 2: ", 2},
		{"3", toyFlow{n: 1, resume: true}, "property 3: begin start-engineer resume-u1 began", 4},
		{"7 stuck", toyFlow{n: 1, noTrainRow: true}, "property 7: unit " + string(toyUnits[0].id) + " is open", 15},
		{"7 stuck, named in a notice", toyFlow{n: 1, noTrainRow: true, notice: true}, "property 7: unit " + string(toyUnits[0].id) + " is open", 15},
		{
			"7 not waiting, named in a notice",
			toyFlow{n: 2, short: true, notice: true, decided: skipWaiting, noAgreement: true},
			"property 7: unit " + string(toyUnits[1].id) + " is open with no unfinished action, run or queue entry and its next step of row " + startRow + " does more than wait", 4,
		},
		{"7 unreachable goal", toyFlow{n: 1, noLanding: true}, "property 7: reaching the end: configuration 0 cannot reach the goal", 0},
		{"7 unreachable goal, open report", toyFlow{n: 1, short: true, openReport: true}, "property 7: reaching the end: configuration 0 cannot reach the goal", 0},
		{"13", toyFlow{n: 1, endEarly: true}, "property 13: task " + string(task), 3},
		{"19", toyFlow{n: 1, noWorktree: true}, "property 19: unit " + string(toyUnits[0].id) + " has a train record without a ready worktree", 13},
	} {
		t.Run(tc.name, func(t *testing.T) { planted(t, tc.flow.scenario(t), tc.want, tc.steps) })
	}
}
