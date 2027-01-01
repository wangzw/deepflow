package decide_test

import (
	"os"
	"testing"

	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core/tablecheck"
	"github.com/wangzw/deepflow/internal/flow/decide"
)

const designFlow = "../../../docs/design/modules/design-flow.md"

// complete lists the headings of the decision tables of design-flow whose
// every cell and row has a rule in decide.Rules.
var complete = []string{}

// TestRulesEmptyAndValid checks that the assembled rule set is built without
// error and holds no rule, no next-step row and no precondition while no
// decision unit registers any.
func TestRulesEmptyAndValid(t *testing.T) {
	r, err := decide.Rules()
	if err != nil {
		t.Fatalf("Rules: %v", err)
	}
	if r == nil {
		t.Fatal("Rules returned nil")
	}
	for _, c := range []struct {
		name string
		n    int
	}{
		{"unit cells", len(r.Units.Cells())},
		{"task cells", len(r.Tasks.Cells())},
		{"report cells", len(r.Reports.Cells())},
		{"dispatcher rows", len(r.Dispatcher.Cells())},
		{"fault cells", len(r.Faults.Cells())},
		{"other inputs", len(r.Other.Cells())},
	} {
		if c.n != 0 {
			t.Errorf("%s: %d registered, want none", c.name, c.n)
		}
	}
	for _, s := range []flow.UnitState{
		flow.UnitAwaitingPlan, flow.UnitPlanPending, flow.UnitAwaitingStart,
		flow.UnitImplementing, flow.UnitInReview, flow.UnitApproved,
		flow.UnitOnTrain, flow.UnitHandlingTrainReport, flow.UnitEnded,
	} {
		if rows := r.UnitNext.Rows(s); len(rows) != 0 {
			t.Errorf("unit next-step rows of %s: %d, want none", s, len(rows))
		}
	}
	for _, s := range []flow.TaskState{
		flow.TaskDecomposing, flow.TaskAwaitingUnits, flow.TaskVerifying,
		flow.TaskWithdrawing, flow.TaskEnded,
	} {
		if rows := r.TaskNext.Rows(s); len(rows) != 0 {
			t.Errorf("task next-step rows of %s: %d, want none", s, len(rows))
		}
	}
	if _, ok := r.Precondition(); ok {
		t.Error("a precondition is registered")
	}
}

// TestDecisionTablesCovered checks design-flow's decision tables against
// themselves and the assembled rules against them, and logs the design rows
// that have no rule yet.
func TestDecisionTablesCovered(t *testing.T) {
	data, err := os.ReadFile(designFlow)
	if err != nil {
		t.Fatalf("read design-flow: %v", err)
	}
	tables, err := tablecheck.Parse(data)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	for _, p := range tables.Consistent() {
		t.Errorf("design-flow: %+v", p)
	}
	r, err := decide.Rules()
	if err != nil {
		t.Fatalf("Rules: %v", err)
	}
	report := tablecheck.Coverage(tables, r, complete)
	for _, p := range report.Problems {
		t.Errorf("coverage: %+v", p)
	}
	t.Logf("%d design rows have no rule", len(report.Pending))
	for _, p := range report.Pending {
		t.Logf("pending: %s | %s (line %d)", p.Table, p.Row, p.Line)
	}
}
