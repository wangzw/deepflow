package modelcheck_test

import (
	"fmt"
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
)

// tierFlow is a toy flow of a tier with its restarts and its ceiling, at most
// 1.2 times the worlds measured.
type tierFlow struct {
	flow     toyFlow
	restarts int
	ceiling  int
}

// runTier explores each flow with every check, property 5 included, and
// logs its statistics. A flow of one unit names no start row: its unit
// starts implementing.
func runTier(t *testing.T, flows []tierFlow) {
	t.Helper()
	for _, f := range flows {
		sc := f.flow.scenario(t)
		sc.Name += fmt.Sprintf(", %d restarts, order checked", f.restarts)
		sc.Budgets = map[string]int{modelcheck.ClassRestart: f.restarts}
		sc.Ceiling = f.ceiling
		sc.Order = &modelcheck.Order{}
		if f.flow.n == 1 {
			sc.Rows = slices.DeleteFunc(sc.Rows, func(r string) bool { return r == startRow })
		}
		t.Run(sc.Name, func(t *testing.T) { modelcheck.Run(t, sc) })
	}
}

// TestModelToyQuick explores the toy flows of the gate, each with a restart
// and the order check: one unit's full flow, 116 worlds, and two units'
// short flow, 312 worlds.
func TestModelToyQuick(t *testing.T) {
	runTier(t, []tierFlow{{toyFlow{n: 1}, 1, 139}, {toyFlow{n: 2, short: true}, 1, 374}})
}
