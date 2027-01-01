package task_test

import (
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const designFlow = "../../../../docs/design/modules/design-flow.md"

// TestTaskMatterRows checks that the four matters are registered and that
// each row names a row under "交给 architect 的事和它的结论" in the design.
func TestTaskMatterRows(t *testing.T) {
	data, err := os.ReadFile(designFlow)
	if err != nil {
		t.Fatal(err)
	}
	_, section, _ := strings.Cut(string(data), "\n### 交给 architect 的事和它的结论\n")
	section, _, _ = strings.Cut(section, "\n### ")
	cells := map[string]bool{}
	for _, m := range regexp.MustCompile(`(?m)^\| ([^|]+?) \|`).FindAllStringSubmatch(section, -1) {
		cells[m[1]] = true
	}
	r := rules(t, true)
	got := r.Matters.Origins()
	want := []flow.QueueOrigin{flow.OriginWritePlan, flow.OriginDecompose, flow.OriginVerify, flow.OriginReopenReason}
	if len(got) != len(want) {
		t.Fatalf("origins %v, want %v", got, want)
	}
	for i, o := range want {
		if got[i] != o {
			t.Errorf("origin %d is %s, want %s", i, got[i], o)
		}
		e, _ := r.Matters.Lookup(o)
		cell, ok := strings.CutPrefix(e.Row, "design-flow#交给 architect 的事和它的结论|")
		if !ok || !cells[cell] {
			t.Errorf("%s: row %q is not a row of the design", o, e.Row)
		}
	}
}

// TestTaskMatters checks what each matter accepts and does.
func TestTaskMatters(t *testing.T) {
	r := rules(t, true)
	accepts := map[flow.QueueOrigin][]kinds.Outcome{
		flow.OriginWritePlan:    {kinds.OutcomeChangePlan, kinds.OutcomeWaitFor, kinds.OutcomeCancel, kinds.OutcomeResplit},
		flow.OriginDecompose:    {kinds.OutcomeBreakdown, kinds.OutcomeNoUnits},
		flow.OriginVerify:       {kinds.OutcomeVerify, kinds.OutcomeAddUnits},
		flow.OriginReopenReason: {kinds.OutcomeAddUnits, kinds.OutcomeNotNeeded},
	}
	for o, want := range accepts {
		e, _ := r.Matters.Lookup(o)
		if len(e.Outcomes) != len(want) {
			t.Errorf("%s accepts %v, want %v", o, e.Outcomes, want)
			continue
		}
		for i := range want {
			if e.Outcomes[i] != want[i] {
				t.Errorf("%s accepts %v, want %v", o, e.Outcomes, want)
			}
		}
	}

	reopened := func(tv *core.TaskView) { tv.Ledger.Reopened = true }
	entryOf := core.QueueEntry{No: 5, Origin: flow.OriginReportConclusion, Since: at(1)}
	reopen := core.QueueEntry{No: 6, Origin: flow.OriginReopenReason, Since: at(2), Taken: archRun}
	s := taskSnap(flow.TaskVerifying, []coretest.TaskEdit{reopened, withQueue(reopen)}, withSession())
	_ = entryOf
	e, _ := r.Matters.Lookup(flow.OriginReopenReason)
	p := e.Rule(s, core.Input{At: at(5)}, theTask, reopen, kinds.Conclusion{Outcome: kinds.OutcomeNotNeeded, Reason: "nothing to change"})
	if len(p.Ledger) != 2 {
		t.Fatalf("not_needed of the reopen reason wrote %+v, want verified and done", p.Ledger)
	}
	if v, ok := p.Ledger[0].(port.RecordEvent); !ok || v.Payload != (port.VerificationPassed{Grounds: "nothing to change"}) {
		t.Errorf("first write %+v", p.Ledger[0])
	}
	if n, ok := p.Ledger[1].(port.RecordEvent); !ok || n.Payload != (port.NoMoreUnits{}) {
		t.Errorf("second write %+v", p.Ledger[1])
	}
	p = e.Rule(s, core.Input{At: at(5)}, theTask, reopen, kinds.Conclusion{Outcome: kinds.OutcomeAddUnits})
	if len(p.Ledger) != 0 {
		t.Errorf("add_units wrote %+v", p.Ledger)
	}
	p = e.Rule(taskSnap(flow.TaskVerifying, []coretest.TaskEdit{withQueue(reopen)}), core.Input{At: at(5)}, theTask, reopen, kinds.Conclusion{Outcome: kinds.OutcomeNotNeeded})
	if len(p.Ledger) != 0 {
		t.Errorf("not_needed of a task not reopened for it wrote %+v", p.Ledger)
	}
}
