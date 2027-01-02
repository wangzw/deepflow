package plans

import (
	"testing"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// decideWith returns the plan of the cell of input for unit on s for in.
func decideWith(t *testing.T, s *core.Snapshot, input core.TableInput, in core.Input, unit ids.ItemID) core.Plan {
	t.Helper()
	p, err := rules(t).Register(s, in, core.Route{Table: core.TableUnits, Input: input, Object: unitRef(unit)})
	if err != nil {
		t.Fatalf("cell %s of %s: %v", input, unit, err)
	}
	return p
}

// TestConflictCounterpartEnded checks what the end of a definition
// conflict's counterpart does: cancelled or completed without commits, the
// conflict entry is withdrawn and the conflict counts as handled; landed,
// the entry stays.
func TestConflictCounterpartEnded(t *testing.T) {
	conflictEntry := core.QueueEntry{No: 7, Origin: flow.OriginDefinitionConflict, Units: []ids.ItemID{unitE, unitA}, Since: hour(1)}
	queue := coretest.WithTask(task, flow.TaskAwaitingUnits, func(v *core.TaskView) {
		v.Queue = []core.QueueEntry{
			conflictEntry,
			{No: 8, Origin: flow.OriginPlanCheckFailed, Units: []ids.ItemID{unitE}, Since: hour(1)},
		}
	})
	b := core.Batch{
		No: 2, Task: task, Stage: flow.BatchFailed, Members: []flow.BatchUnit{member(unitE, 1)}, Failed: []ids.ItemID{unitE},
		Notes: []core.MemberNote{{Unit: unitE, Depth: 1, Conclusion: kinds.PlanConclusionConflict, On: []ids.ItemID{unitA}}},
	}
	snapshot := func(status port.Status, releasedHold bool) *core.Snapshot {
		return coretest.NewSnapshot(project, now, queue, coretest.WithBatch(b),
			coretest.WithUnit(unitA, flow.UnitEnded, func(u *core.UnitView) { u.Ledger.Status = status }),
			coretest.WithUnit(unitE, flow.UnitPlanPending, coretest.OfTask(task),
				versions(version(1, port.PlanVersionStateFailed, hour(1))),
				held("h-conflict", flow.HoldDefinitionConflict, "", hour(1), unitA),
				func(u *core.UnitView) {
					if releasedHold {
						at := hour(2)
						u.Ledger.Holds[0].ReleasedAt = &at
					}
				}))
	}
	handled := b
	handled.Notes = []core.MemberNote{{Unit: unitE, Depth: 1, Conclusion: kinds.PlanConclusionConflict, On: []ids.ItemID{unitA}, Handled: true}}
	for _, status := range []port.Status{port.StatusCancelled, port.StatusCompleted} {
		t.Run(string(status), func(t *testing.T) {
			got := decideWith(t, snapshot(status, false), inputEnded, anyInput(), unitE)
			wantPlan(t, got, rowGeneral+string(inputEnded), nil, []core.FlowWrite{
				core.QueueWrite{Task: task, Entry: conflictEntry, Removed: true},
				core.BatchWrite{Batch: handled},
			})
		})
	}
	for _, c := range []struct {
		name     string
		status   port.Status
		released bool
	}{{"landed", port.StatusLanded, false}, {"settled", port.StatusCancelled, true}} {
		t.Run(c.name, func(t *testing.T) {
			got := decideWith(t, snapshot(c.status, c.released), inputEnded, anyInput(), unitE)
			if got.Verdict != core.VerdictApply || len(got.Ledger)+len(got.Flow) > 0 {
				t.Errorf("plan %+v, want an apply plan with nothing", got)
			}
		})
	}
}

// TestLateChangeNotAdopted checks the changes that reach an ended unit: a
// user's is refused, an architect's goes back to its queue.
func TestLateChangeNotAdopted(t *testing.T) {
	s := coretest.NewSnapshot(project, now,
		coretest.WithUnit(unitA, flow.UnitEnded, coretest.OfTask(otherTask)),
		coretest.WithSession(session, port.SessionKindArchitect, core.ObjectRef{Kind: core.ObjectTask, ID: string(task)}))
	t.Run("from the user", func(t *testing.T) {
		in := coretest.Control(project, now, "conversation:1", flow.SetPriority{Unit: unitA, Priority: flow.PriorityHigh})
		got := decideWith(t, s, "改优先级", in, unitA)
		wantPlan(t, got, rowLateChanges, nil, []core.FlowWrite{core.ControlResultWrite{
			Control: "conversation:1", Reply: flow.ControlReply{Outcome: flow.OutcomeNotApplied, Reason: "the unit has ended"},
		}})
	})
	for _, input := range []core.TableInput{"修改单元", inputSubmitted, inputWithdrawn} {
		t.Run(string(input), func(t *testing.T) {
			in := coretest.Run(project, now, run, session, "", &kinds.ArchitectResult{WithdrawPlans: []ids.ItemID{unitA}})
			got := decideWith(t, s, input, in, unitA)
			wantPlan(t, got, rowLateChanges, nil, []core.FlowWrite{planCheckFailed(task, unitA)})
		})
	}
}
