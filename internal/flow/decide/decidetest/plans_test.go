package decidetest_test

import (
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/decidetest"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// TestPlansSettledFailedBatches checks the end of the plan scenarios on a
// failed batch (design-flow "计划的生效"): the batch waits for the
// architect while a unit in its Failed has not ended, has no handled note
// and is named by an entry of origin plan-check-failed; a failed batch
// without such a unit is formed again at the queue's next step, so a world
// that holds it has not settled.
func TestPlansSettledFailedBatches(t *testing.T) {
	entry := core.QueueEntry{No: 1, Origin: flow.OriginPlanCheckFailed, Since: t0, Units: []ids.ItemID{unit}}
	for _, tc := range []struct {
		name    string
		failed  []ids.ItemID
		handled bool
		queued  bool
		want    bool
	}{
		{"waiting for the architect", []ids.ItemID{unit}, false, true, true},
		{"not queued", []ids.ItemID{unit}, false, false, false},
		{"no failed member", nil, false, true, false},
		{"reason handled", []ids.ItemID{unit}, true, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newWorld(t,
				coretest.WithTask(task, flow.TaskAwaitingUnits, func(v *core.TaskView) {
					if tc.queued {
						v.Queue = []core.QueueEntry{entry}
					}
				}),
				coretest.WithUnit(unit, flow.UnitPlanPending, coretest.OfTask(task), func(v *core.UnitView) {
					v.Ledger.Versions = []port.PlanVersion{{
						Version: 1, CopyPath: ".workflow/versions/a", Digest: "a", State: port.PlanVersionStateFailed, RegisteredAt: t0,
					}}
				}),
				coretest.WithBatch(core.Batch{
					No: 1, Task: task, Stage: flow.BatchFailed, Since: t0, Failed: tc.failed,
					Members: []flow.BatchUnit{{Unit: unit, Version: 1}},
					Notes:   []core.MemberNote{{Unit: unit, Handled: tc.handled}},
				}))
			equal(t, "settled", decidetest.PlansSettled(w), tc.want)
		})
	}
}
