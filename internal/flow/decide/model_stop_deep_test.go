//go:build deepcheck

package decide_test

import (
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
	"github.com/wangzw/deepflow/internal/flow/decide/decidetest"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	stopOtherUnit    ids.ItemID    = "0190a0b2-0000-7000-8000-000000000f03"
	stopArchitect    ids.SessionID = "0190a0b2-0000-7000-8000-000000000f09"
	stopArchitectRun ids.RunID     = "0190a0b2-0000-7000-8000-000000000f0a"
)

var (
	stopOtherUnitRef = core.ObjectRef{Kind: core.ObjectUnit, ID: string(stopOtherUnit)}
	stopTaskRef      = core.ObjectRef{Kind: core.ObjectTask, ID: string(stopTask)}
)

// TestModelStopDeep runs the stop scenarios with wider bounds than the gate,
// each with its ceiling, at most 1.2 times the worlds measured: two units of
// a task, one implementing with its engineer running and one in review with
// its reviewer running, through the user's halt, once, and holds, twice, of
// either unit or the task, given on a quiet world, with the order check; the
// task's pause while its architect and its unit's engineer run, the user's
// controls at any time, with the order check; and the engineer's recorded
// start meeting the user's halt and hold, once each, at any time, and a
// restart of the service.
func TestModelStopDeep(t *testing.T) {
	all := []string{rowHalt, rowHold, rowHoldReleased, rowReleaseUnit, rowHoldTask, rowReleaseTask, rowTaskHold}
	t.Run("two units", func(t *testing.T) {
		opts := stopUnits(map[ids.ItemID]flow.UnitState{stopUnit: flow.UnitImplementing, stopOtherUnit: flow.UnitInReview})
		opts = append(opts, running(stopEngineer, stopEngineerRun, port.SessionKindEngineer, stopUnitRef)...)
		opts = append(opts, running(stopReviewer, stopReviewerRun, port.SessionKindReviewer, stopOtherUnitRef)...)
		sc := stopScenario("stop two units", stopRules(t), stopWorld(t, opts...),
			decidetest.StopControls{Halt: []ids.ItemID{stopUnit, stopOtherUnit}, Hold: []ids.ItemID{stopUnit, stopOtherUnit, stopTask}, When: quiet},
			map[string]int{decidetest.ClassHalt: 1, decidetest.ClassHold: 2}, 6446, all, engineerOf(stopUnit), reviewerOf(stopOtherUnit))
		sc.Order = &modelcheck.Order{}
		modelcheck.Run(t, sc)
	})
	t.Run("task pause with the architect", func(t *testing.T) {
		opts := stopUnits(map[ids.ItemID]flow.UnitState{stopUnit: flow.UnitImplementing})
		opts = append(opts, running(stopEngineer, stopEngineerRun, port.SessionKindEngineer, stopUnitRef)...)
		opts = append(opts, running(stopArchitect, stopArchitectRun, port.SessionKindArchitect, stopTaskRef)...)
		sc := stopScenario("pause a task whose architect runs", stopRules(t), stopWorld(t, opts...),
			decidetest.StopControls{Hold: []ids.ItemID{stopTask}}, map[string]int{decidetest.ClassHold: 1}, 712,
			[]string{rowHoldTask, rowReleaseTask, rowTaskHold}, engineerOf(stopUnit))
		sc.Order = &modelcheck.Order{}
		modelcheck.Run(t, sc)
	})
	t.Run("start with a halt and a restart", func(t *testing.T) {
		sc := stopScenario("halt and hold during a start, with a restart", stopRules(t), startRecorded(t),
			decidetest.StopControls{Halt: []ids.ItemID{stopUnit}, Hold: []ids.ItemID{stopUnit}, When: releaseSettled},
			map[string]int{decidetest.ClassHalt: 1, decidetest.ClassHold: 1, modelcheck.ClassRestart: 1}, 1803,
			[]string{rowHalt, rowHold, rowHoldReleased, rowReleaseUnit}, engineerOf(stopUnit))
		modelcheck.Run(t, sc)
	})
}
