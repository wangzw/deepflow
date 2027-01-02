package modelcheck_test

import (
	"fmt"
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
)

// counts are the worlds, moves and depth of an exploration: how worlds are
// copied and keyed does not change them.
type counts struct{ states, edges, depth int }

// pinned reports an exploration whose statistics differ from want.
func pinned(t testing.TB, st modelcheck.Stats, want counts) {
	t.Helper()
	if got := (counts{st.States, st.Edges, st.Depth}); got != want {
		t.Errorf("explored %+v, want %+v", got, want)
	}
}

// tierFlow is a toy flow of a tier with its restarts, its ceiling, at most
// 1.2 times the worlds measured, and the size of its exploration.
type tierFlow struct {
	flow     toyFlow
	restarts int
	ceiling  int
	size     counts
}

// quickFlows are the toy flows of the gate.
var quickFlows = []tierFlow{
	{toyFlow{n: 1}, 1, 156, counts{130, 275, 20}},
	{toyFlow{n: 2, short: true}, 1, 473, counts{394, 1179, 15}},
}

// tierScenario is the scenario of f with every check, property 5 included.
// A flow of one unit names no start row: its unit starts implementing.
func tierScenario(t testing.TB, f tierFlow) modelcheck.Scenario {
	t.Helper()
	sc := f.flow.scenario(t)
	sc.Name += fmt.Sprintf(", %d restarts, order checked", f.restarts)
	sc.Budgets = map[string]int{modelcheck.ClassRestart: f.restarts}
	sc.Ceiling = f.ceiling
	sc.Order = &modelcheck.Order{}
	if f.flow.n == 1 {
		sc.Rows = slices.DeleteFunc(sc.Rows, func(r string) bool { return r == startRow })
	}
	return sc
}

// runTier explores each flow and requires the size measured.
func runTier(t *testing.T, flows []tierFlow) {
	t.Helper()
	for _, f := range flows {
		sc := tierScenario(t, f)
		t.Run(sc.Name, func(t *testing.T) { pinned(t, modelcheck.Run(t, sc), f.size) })
	}
}

// TestModelToyQuick explores the toy flows of the gate, each with a restart
// and the order check: one unit's full flow, 130 worlds, and two units'
// short flow, 394 worlds.
func TestModelToyQuick(t *testing.T) {
	runTier(t, quickFlows)
}

// BenchmarkModelGate explores the toy scenarios of the gate: the flows of
// TestModelToyQuick, TestToyFlowReachesEnd's and the one of
// TestAdvanceKeyRedoesStartNotExecuted that reaches its end.
func BenchmarkModelGate(b *testing.B) {
	scs := []modelcheck.Scenario{endScenario(b), advanceScenario(b, nextAdvanceKey)}
	for _, f := range quickFlows {
		scs = append(scs, tierScenario(b, f))
	}
	modelcheck.Benchmark(b, scs...)
}
