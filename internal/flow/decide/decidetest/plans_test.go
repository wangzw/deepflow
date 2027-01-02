package decidetest_test

import (
	"testing"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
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

// TestVerdictsOnHandedMembers checks the conclusions of a dispatcher session
// whose collation has no adopted member left, its unit's version having
// taken effect after the start (design-flow "计划的生效"): the session
// concludes on the members its start handed it, with the versions handed,
// and gives no valid result when its start handed it none, never a result
// without units. The world keeps the handed members until the run ends.
func TestVerdictsOnHandedMembers(t *testing.T) {
	for _, tc := range []struct {
		name    string
		members []flow.BatchUnit
		want    [][]kinds.UnitConclusion
	}{
		{
			"handed a member",
			[]flow.BatchUnit{{Unit: unit, Version: 1}},
			[][]kinds.UnitConclusion{{{Unit: unit, Version: 1, Conclusion: kinds.PlanConclusionStart}}},
		},
		{"handed none", nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newWorld(t,
				coretest.WithTask(task, flow.TaskAwaitingUnits),
				coretest.WithUnit(unit, flow.UnitPlanPending, coretest.OfTask(task), func(v *core.UnitView) {
					v.Ledger.Versions = []port.PlanVersion{{
						Version: 1, CopyPath: ".workflow/versions/a", Digest: "a", State: port.PlanVersionStatePending, RegisteredAt: t0,
					}}
				}),
				coretest.WithBatch(core.Batch{No: 1, Task: task, Stage: flow.BatchCollating, Since: t0, Members: tc.members, Interfaces: 1}),
				coretest.WithDispatcherEntry(core.DispatcherEntry{No: 1, Kind: flow.DispatcherCollation, Batches: []int64{1}, Since: t0}))
			payload, err := core.EncodeSessionBrief(core.SessionBrief{
				Purpose: core.PurposeDispatcherCollate, DispatcherKind: flow.DispatcherCollation, Batches: []int64{1},
				Carried: []core.CarriedItem{{Kind: core.CarriedDispatcherEntry, No: 1}},
			})
			must(t, err)
			w, begin, _ := recorded(t, w, core.Action{
				Kind: core.ActionStartDispatcher, Project: project, Object: projectRef, Key: "start-dispatcher/1", Payload: payload,
			})
			w = take(t, w, begin)
			session, run := runOf(t, w, port.SessionKindDispatcher, projectRef)
			handed := "decidetest.handed " + string(run)
			if _, kept := w.Env[handed]; !kept {
				t.Errorf("the begun run keeps no handed members in %v", w.Env)
			}
			e := &w.Snapshot.ProjectView.DispatcherQueue[0]
			e.Session, e.Running = session, true
			w.Snapshot.Units[unit].Ledger.Versions[0].State = port.PlanVersionStateCurrent
			var got [][]kinds.UnitConclusion
			src := decidetest.PlanRuns(nil, decidetest.Verdicts{Conclusions: []kinds.PlanConclusion{kinds.PlanConclusionStart}})
			for _, ev := range src.Events(w) {
				if ev.Class != "" {
					continue
				}
				c := w.Clone()
				ins, err := ev.Apply(c)
				must(t, err)
				if _, kept := c.Env[handed]; kept {
					t.Errorf("event %s left the handed members in %v", ev.Label, c.Env)
				}
				p, ok := ins[0].Payload.(core.RunInput)
				check, isCheck := p.Result.(*kinds.DispatcherPlanCheck)
				if !ok || !isCheck {
					t.Fatalf("event %s gave %+v", ev.Label, ins[0].Payload)
				}
				got = append(got, check.Units)
			}
			equal(t, "units of the valid results", got, tc.want)
		})
	}
}
