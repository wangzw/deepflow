package decide_test

import (
	"os"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/core/tablecheck"
	"github.com/wangzw/deepflow/internal/flow/decide"
)

const designFlow = "../../../docs/design/modules/design-flow.md"

// complete lists the headings of the decision tables of design-flow whose
// every cell and row has a rule in decide.Rules.
var complete = []string{"评审中"}

// TestRulesValid checks that the assembled rule set is built without error
// and holds the precondition of the stop rules: it lets the dispatcher's
// session start when nothing holds it back, and not while the project is
// paused.
func TestRulesValid(t *testing.T) {
	r, err := decide.Rules()
	if err != nil {
		t.Fatalf("Rules: %v", err)
	}
	if r == nil {
		t.Fatal("Rules returned nil")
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
