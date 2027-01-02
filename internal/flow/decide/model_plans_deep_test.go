//go:build deepcheck

package decide_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
	"github.com/wangzw/deepflow/internal/flow/decide/decidetest"
)

// The deep tier's scenarios besides the round trip: the round trip with the
// architect also withdrawing a plan; two batches that wait for collation,
// merged into one collation, with the run stopped once and a missing
// conclusion resuming the session; and the round trip with the same stop
// and missing conclusion. The first two have ceilings of 1.2 times the
// states measured. The last does not complete within the tier's time: its
// search stops at its ceiling, 12,000 states, at the depth measured.
var (
	withdrawnRoundTrip = planScenario{
		name:    "a batch and the dispatcher session, with a withdrawn plan",
		fixture: planFixture{units: []ids.ItemID{unitA, unitB}, batches: [][]ids.ItemID{{unitA, unitB}}, architectRunning: true},
		results: []*kinds.ArchitectResult{
			architectResult(func(a *kinds.ArchitectResult) { a.WithdrawPlans = []ids.ItemID{unitA} }),
			newPlanA,
		},
		verdicts: decidetest.Verdicts{Conclusions: []kinds.PlanConclusion{kinds.PlanConclusionStart, kinds.PlanConclusionConflict}},
		rows:     []string{rowSubmitted, rowWithdrawn, rowTaskPlans, rowCollated, rowDuring, rowQueue, rowQueued, rowFailed},
		ceiling:  105_796,
		states:   88_164,
	}
	mergedBatches = planScenario{
		name:     "two batches in one collation",
		fixture:  planFixture{units: []ids.ItemID{unitA, unitB}, batches: [][]ids.ItemID{{unitA}, {unitB}}, collating: true},
		verdicts: decidetest.Verdicts{Conclusions: []kinds.PlanConclusion{kinds.PlanConclusionStart, kinds.PlanConclusionWait, kinds.PlanConclusionConflict}, Partial: true},
		budgets:  map[string]int{decidetest.ClassRunStopped: 1},
		rows:     []string{rowCollated, rowStopped, rowQueue, rowFailed},
		ceiling:  14_067,
		states:   11_723,
	}
	stoppedRoundTrip = planScenario{
		name:     "a batch and the dispatcher session, with a stopped run and a missing conclusion",
		fixture:  planFixture{units: []ids.ItemID{unitA, unitB}, batches: [][]ids.ItemID{{unitA, unitB}}, architectRunning: true},
		results:  []*kinds.ArchitectResult{newPlanA},
		verdicts: decidetest.Verdicts{Conclusions: []kinds.PlanConclusion{kinds.PlanConclusionStart, kinds.PlanConclusionConflict}, Partial: true},
		budgets:  map[string]int{decidetest.ClassRunStopped: 1},
		rows:     []string{rowSubmitted, rowTaskPlans, rowCollated, rowStopped, rowQueue, rowQueued, rowFailed},
		ceiling:  12_000,
		depth:    17,
	}
)

// TestModelPlansDeep runs the plan scenarios of the deep tier, the round
// trips and two batches in one collation, through the rules of
// decide.Rules (design-flow "计划的生效", "算法保持的性质和验证").
func TestModelPlansDeep(t *testing.T) {
	runPlans(t, roundTrip, withdrawnRoundTrip, mergedBatches)
	runTruncated(t, stoppedRoundTrip)
}

// runTruncated runs plan scenario p, whose search stops at its ceiling
// before it is complete, and logs its states and wall time. Passing the
// ceiling is expected, and the checks that need the complete search,
// property 7 and the rows named, are not made; every other failure is
// reported, as is a search that completes, since p is then not truncated.
// The search is breadth first, so stopping while it adds a state p.depth
// steps from the start, with states that deep already added, means it
// reached every state within p.depth-1 steps and some at p.depth.
func runTruncated(t *testing.T, p planScenario) {
	t.Helper()
	t.Run(p.name, func(t *testing.T) {
		start := time.Now()
		c := &ceilingPassed{TB: t}
		st := modelcheck.Run(c, p.scenario(t))
		if !c.passed {
			t.Errorf("%s: the search completed within %d states, so it is not truncated", p.name, p.ceiling)
		}
		t.Logf("%s: truncated at %d states in %s", p.name, st.States, time.Since(start))
		if st.Depth != p.depth || !strings.Contains(c.msg, fmt.Sprintf("at depth %d", p.depth)) {
			t.Errorf("%s: truncated at depth %d (%q), want within depth %d as measured", p.name, st.Depth, c.msg, p.depth)
		}
	})
}

// ceilingPassed is a testing.TB that logs the failure of a search that
// passed its state ceiling instead of reporting it, keeping its message, and
// reports every other failure.
type ceilingPassed struct {
	testing.TB
	passed bool
	msg    string
}

func (c *ceilingPassed) Errorf(format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	if !c.passed && strings.Contains(msg, modelcheck.ErrCeiling.Error()) {
		c.passed, c.msg = true, msg
		c.Logf("%s", msg)
		return
	}
	c.TB.Errorf("%s", msg)
}
