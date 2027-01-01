package decide_test

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/core/tablecheck"
	"github.com/wangzw/deepflow/internal/flow/decide"
	"github.com/wangzw/deepflow/internal/flow/decide/plans"
	"github.com/wangzw/deepflow/internal/flow/decide/projects"
	"github.com/wangzw/deepflow/internal/flow/decide/review"
	"github.com/wangzw/deepflow/internal/flow/decide/sessions"
	"github.com/wangzw/deepflow/internal/flow/decide/stop"
	taskrules "github.com/wangzw/deepflow/internal/flow/decide/task"
	"github.com/wangzw/deepflow/internal/flow/decide/unitwork"
)

const designFlow = "../../../docs/design/modules/design-flow.md"

// complete lists the headings of the decision tables of design-flow whose
// every cell and row has a rule in decide.Rules.
var complete = []string{"评审中", "待开工"}

// registers are the functions of the decision units that decide.Rules calls.
var registers = map[string]func(*core.Rules) error{
	"stop":     stop.Register,
	"review":   review.Register,
	"projects": projects.Register,
	"plans":    plans.Register,
	"sessions": sessions.Register,
	"unitwork": unitwork.Register,
	"task":     taskrules.Register,
}

// entries maps every cell of every registry of r, and every next-step row, to
// the design row its entry names.
func entries(r *core.Rules) map[string]string {
	out := map[string]string{}
	for _, c := range r.Units.Cells() {
		e, _ := r.Units.Lookup(c.Input, c.State)
		out[fmt.Sprintf("unit %s/%s", c.Input, c.State)] = e.Row
	}
	for _, c := range r.Tasks.Cells() {
		e, _ := r.Tasks.Lookup(c.Input, c.State)
		out[fmt.Sprintf("task %s/%s", c.Input, c.State)] = e.Row
	}
	for _, c := range r.Reports.Cells() {
		e, _ := r.Reports.Lookup(c.Input, c.Progress)
		out[fmt.Sprintf("report %s/%s", c.Input, c.Progress)] = e.Row
	}
	for _, c := range r.Faults.Cells() {
		e, _ := r.Faults.Lookup(c.Input, c.Step)
		out[fmt.Sprintf("fault %s/%s", c.Input, c.Step)] = e.Row
	}
	for _, c := range r.Dispatcher.Cells() {
		e, _ := r.Dispatcher.Lookup(c)
		out["dispatcher "+string(c)] = e.Row
	}
	for _, c := range r.Other.Cells() {
		e, _ := r.Other.Lookup(c)
		out["other "+string(c)] = e.Row
	}
	for _, s := range []flow.UnitState{
		flow.UnitAwaitingPlan, flow.UnitPlanPending, flow.UnitAwaitingStart,
		flow.UnitImplementing, flow.UnitInReview, flow.UnitApproved,
		flow.UnitOnTrain, flow.UnitHandlingTrainReport, flow.UnitEnded,
	} {
		for _, n := range r.UnitNext.Rows(s) {
			out[fmt.Sprintf("unit next %s/%d", s, n.Position)] = n.Row
		}
	}
	for _, s := range []flow.TaskState{
		flow.TaskDecomposing, flow.TaskAwaitingUnits, flow.TaskVerifying,
		flow.TaskWithdrawing, flow.TaskEnded,
	} {
		for _, n := range r.TaskNext.Rows(s) {
			out[fmt.Sprintf("task next %s/%d", s, n.Position)] = n.Row
		}
	}
	return out
}

// TestRulesValid checks that the assembled rule set is built without error,
// that every entry names a row written design-flow#<heading>|<row>, that it
// holds every entry each decision unit's register function adds, and that it
// holds the precondition of the stop rules: it lets the dispatcher's session
// start when nothing holds it back, and not while the project is paused.
func TestRulesValid(t *testing.T) {
	r, err := decide.Rules()
	if err != nil {
		t.Fatalf("Rules: %v", err)
	}
	if r == nil {
		t.Fatal("Rules returned nil")
	}
	assembled := entries(r)
	for cell, row := range assembled {
		heading, name, ok := strings.Cut(strings.TrimPrefix(row, "design-flow#"), "|")
		if !strings.HasPrefix(row, "design-flow#") || !ok || heading == "" || name == "" {
			t.Errorf("%s: row %q is not design-flow#<heading>|<row>", cell, row)
		}
	}
	for unit, register := range registers {
		var own core.Rules
		if err := register(&own); err != nil {
			t.Fatalf("%s: %v", unit, err)
		}
		for cell, row := range entries(&own) {
			if got, ok := assembled[cell]; !ok || got != row {
				t.Errorf("%s's entry %s (row %q) is not in the assembled rules", unit, cell, row)
			}
		}
	}
	pre, ok := r.Precondition()
	if !ok {
		t.Fatal("no precondition is registered")
	}
	const project = "0190a0b2-0000-7000-8000-000000000d01"
	now := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	dispatcher := core.ObjectRef{Kind: core.ObjectProject}
	if !pre(coretest.NewSnapshot(project, now), dispatcher, core.ActionStartDispatcher) {
		t.Error("the precondition holds back the dispatcher's start on a project nothing holds back")
	}
	if pre(coretest.NewSnapshot(project, now, coretest.PausedProject(now)), dispatcher, core.ActionStartDispatcher) {
		t.Error("the precondition lets a paused project start a dispatcher session")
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
