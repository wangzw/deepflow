package review_test

import (
	"testing"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	rowCollation      = "design-flow#各状态通用的规定|对照新计划的结论"
	rowCollationEnded = "design-flow#已结束|对照新计划的结论"
	collationInput    = core.TableInput("对照新计划的结论")
)

func noRework() core.Input { return conclusion(&kinds.EngineerNoRework{}) }

func rework() core.Input {
	return conclusion(&kinds.EngineerRework{Reason: "the new plan changes the interface"})
}

// newPlanIn returns a snapshot with the unit in state, version 2 current and
// not compared yet, the hold for the re-review a unit with an approval has,
// and the engineer session whose done start handed its run version 2.
func newPlanIn(state flow.UnitState, edits ...coretest.UnitEdit) *core.Snapshot {
	return comparedIn(state, func(v *core.SessionView) { v.PlanVersion = planVersion }, edits...)
}

// comparedIn is newPlanIn with the engineer session as edit makes it.
func comparedIn(state flow.UnitState, edit func(*core.SessionView), edits ...coretest.UnitEdit) *core.Snapshot {
	all := []coretest.UnitEdit{coretest.OfTask(task), newPlan(0)}
	if state != flow.UnitInReview {
		all = append(all, awaitingReReview)
	}
	all = append(all, edits...)
	return coretest.NewSnapshot(project, now,
		coretest.WithTask(task, flow.TaskAwaitingUnits),
		coretest.WithUnit(unit, state, all...),
		coretest.WithSession(session, port.SessionKindEngineer, unitRef, edit),
	)
}

func handedWrite(t *testing.T, w core.FlowWrite) {
	t.Helper()
	r, ok := w.(core.EngineRecordWrite)
	if !ok || r.Unit != unit || r.Record.HandedPlanVersion != planVersion {
		t.Errorf("flow write %+v, want the engine record with version %d handed", w, planVersion)
	}
}

// TestCollationNoRework checks that a conclusion of no rework records the
// version as handed, points the submission of a unit in review at it, and
// leaves an approved unit held for the re-review.
func TestCollationNoRework(t *testing.T) {
	t.Run("in review", func(t *testing.T) {
		p := decideIn(t, newPlanIn(flow.UnitInReview), collationInput, noRework(), rowCollation)
		ledger, flows := resolve(t, p)
		if len(ledger) != 1 || len(flows) != 1 || len(p.Actions) != 0 {
			t.Fatalf("writes %+v, %+v and actions %+v, want the repoint and the record", ledger, flows, p.Actions)
		}
		if r, ok := ledger[0].(port.RepointSubmission); !ok || r.Submission != coretest.Submission || r.PlanVersion != planVersion {
			t.Errorf("ledger write %+v, want the submission pointed at version %d", ledger[0], planVersion)
		}
		handedWrite(t, flows[0])
	})
	for _, state := range statesOnApproval {
		t.Run(string(state), func(t *testing.T) {
			p := decideIn(t, newPlanIn(state), collationInput, noRework(), rowCollation)
			ledger, flows := resolve(t, p)
			if len(ledger) != 0 || len(flows) != 1 {
				t.Fatalf("writes %+v and %+v, want the record only", ledger, flows)
			}
			handedWrite(t, flows[0])
		})
	}
	t.Run("approval without hold", func(t *testing.T) {
		s := newPlanIn(flow.UnitApproved, func(u *core.UnitView) { u.Ledger.Holds = nil })
		ledger, _ := resolve(t, decideIn(t, s, collationInput, noRework(), rowCollation))
		if len(ledger) != 1 {
			t.Fatalf("ledger writes %+v, want the hold for the re-review", ledger)
		}
		checkHold(t, ledger[0], flow.HoldAwaitingReReview)
	})
}

// TestCollationRework checks that a conclusion of rework releases the hold
// and makes the rework the way the unit's place calls for.
func TestCollationRework(t *testing.T) {
	t.Run("in review", func(t *testing.T) {
		ledger, flows := resolve(t, decideIn(t, newPlanIn(flow.UnitInReview), collationInput, rework(), rowCollation))
		if len(ledger) != 1 || len(flows) != 2 {
			t.Fatalf("writes %+v and %+v, want the rework, the record and the reason", ledger, flows)
		}
		event[port.Reworked](t, ledger[0])
		handedWrite(t, flows[0])
		checkEngineerItem(t, flows[1], flow.EngineerItemReworkReason)
	})
	t.Run("approved", func(t *testing.T) {
		ledger, flows := resolve(t, decideIn(t, newPlanIn(flow.UnitApproved), collationInput, rework(), rowCollation))
		if len(ledger) != 2 || len(flows) != 2 {
			t.Fatalf("writes %+v and %+v, want the rework, the release, the record and the reason", ledger, flows)
		}
		event[port.Reworked](t, ledger[0])
		checkRelease(t, ledger[1])
	})
	for _, state := range []flow.UnitState{flow.UnitOnTrain, flow.UnitHandlingTrainReport} {
		t.Run(string(state), func(t *testing.T) {
			ledger, flows := resolve(t, decideIn(t, newPlanIn(state), collationInput, rework(), rowCollation))
			if len(ledger) != 1 || len(flows) != 3 {
				t.Fatalf("writes %+v and %+v, want the release, the record, the train record and the reason", ledger, flows)
			}
			checkRelease(t, ledger[0])
			var marked bool
			for _, w := range flows {
				if r, ok := w.(core.TrainRecordWrite); ok {
					marked = r.Record.Rework
				}
			}
			if !marked {
				t.Errorf("flow writes %+v, want the train record marked for rework", flows)
			}
		})
	}
}

// TestCollationUnanswered checks that a conclusion is not adopted while the
// unit has a question or an answer the engineer has not got.
func TestCollationUnanswered(t *testing.T) {
	cases := map[string]coretest.UnitEdit{
		"question": func(u *core.UnitView) {
			u.Flow.Deliveries = []core.Delivery{{Kind: core.DeliveryQuestion, Ref: "q1", Delivered: true}}
		},
		"answer not delivered": func(u *core.UnitView) {
			u.Flow.Deliveries = []core.Delivery{
				{Kind: core.DeliveryQuestion, Ref: "q1", Delivered: true},
				{Kind: core.DeliveryAnswer, Ref: "q1"},
			}
		},
		"pending item": func(u *core.UnitView) {
			u.Ledger.Pendings = []port.PendingValue{{ID: "p1", Raiser: runID}}
		},
	}
	for name, edit := range cases {
		t.Run(name, func(t *testing.T) {
			for _, in := range []core.Input{noRework(), rework()} {
				p := decideIn(t, newPlanIn(flow.UnitApproved, edit), collationInput, in, rowCollation)
				if len(p.Ledger)+len(p.Flow)+len(p.Bound)+len(p.Actions) != 0 {
					t.Errorf("plan %+v, want nothing written", p)
				}
			}
		})
	}
	t.Run("answered", func(t *testing.T) {
		s := newPlanIn(flow.UnitApproved, func(u *core.UnitView) {
			u.Flow.Deliveries = []core.Delivery{
				{Kind: core.DeliveryQuestion, Ref: "q1", Delivered: true},
				{Kind: core.DeliveryAnswer, Ref: "q1", Delivered: true},
			}
			u.Ledger.Pendings = []port.PendingValue{{ID: "p1", Raiser: runID, Answered: true}, {ID: "p2", Raiser: runID, Withdrawn: true}}
		})
		if p := decideIn(t, s, collationInput, noRework(), rowCollation); len(p.Flow) == 0 {
			t.Errorf("plan %+v, want the conclusion adopted", p)
		}
	})
}

// TestCollationVersion checks that a conclusion is adopted only when its run
// compared the current version: the one the session's done start recorded
// or, while the unit's start of the engineer is unfinished, the one that
// start's brief hands over, as the run may end before the start's result is
// processed. A conclusion not adopted writes nothing, so the next step hands
// the current version again.
func TestCollationVersion(t *testing.T) {
	starting := coretest.Advancing(core.ActionStartEngineer)
	cases := []struct {
		name    string
		session func(*core.SessionView)
		unit    coretest.UnitEdit
		adopted bool
	}{
		{"superseded", func(v *core.SessionView) { v.PlanVersion = staleVersion }, nil, false},
		{"before the start's result", func(v *core.SessionView) { v.StartingPlanVersion = planVersion }, starting, true},
		{
			"resumed before the start's result",
			func(v *core.SessionView) { v.PlanVersion, v.StartingPlanVersion = staleVersion, planVersion }, starting, true,
		},
		{"superseded before the start's result", func(v *core.SessionView) { v.StartingPlanVersion = staleVersion }, starting, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var edits []coretest.UnitEdit
			if c.unit != nil {
				edits = append(edits, c.unit)
			}
			for _, in := range []core.Input{noRework(), rework()} {
				p := decideIn(t, comparedIn(flow.UnitApproved, c.session, edits...), collationInput, in, rowCollation)
				if wrote := len(p.Ledger)+len(p.Flow)+len(p.Bound)+len(p.Actions) != 0; wrote != c.adopted {
					t.Errorf("%T: plan %+v, want the conclusion adopted %v", in.Payload.(core.RunInput).Result, p, c.adopted)
				}
			}
		})
	}
}

// TestCollationEnded checks that a conclusion arriving after the unit ended
// queues the rework of a landed unit for the architect and ignores the rest.
func TestCollationEnded(t *testing.T) {
	landed := func(u *core.UnitView) { u.Ledger.Status = port.StatusLanded }
	cancelled := func(u *core.UnitView) { u.Ledger.Status = port.StatusCancelled }
	build := func(edit coretest.UnitEdit) *core.Snapshot {
		return coretest.NewSnapshot(project, now,
			coretest.WithTask(task, flow.TaskAwaitingUnits),
			coretest.WithUnit(unit, flow.UnitEnded, coretest.OfTask(task), edit))
	}
	p := decideIn(t, build(landed), collationInput, rework(), rowCollationEnded)
	if len(p.Ledger) != 0 || len(p.Flow) != 1 {
		t.Fatalf("plan %+v, want one queue entry", p)
	}
	checkQueue(t, p.Flow[0], flow.OriginEndedWithOpenPlan)
	for name, s := range map[string]*core.Snapshot{"landed, no rework": build(landed), "cancelled": build(cancelled)} {
		in := noRework()
		if name == "cancelled" {
			in = rework()
		}
		if p := decideIn(t, s, collationInput, in, rowCollationEnded); len(p.Ledger)+len(p.Flow)+len(p.Actions) != 0 {
			t.Errorf("%s: plan %+v, want nothing written", name, p)
		}
	}
}

// TestCollationRegistered checks the cells of the row.
func TestCollationRegistered(t *testing.T) {
	r := rules(t)
	for _, s := range allStates {
		e, ok := r.Units.Lookup(collationInput, s)
		want := core.WhereImpossible
		switch s {
		case flow.UnitInReview, flow.UnitApproved, flow.UnitOnTrain, flow.UnitHandlingTrainReport:
			want = core.WhereGeneral
		case flow.UnitEnded:
			want = core.WhereOwn
		}
		if !ok || e.Where != want || (want == core.WhereImpossible) != (e.Rule == nil) {
			t.Errorf("%s: %+v, want a %s cell", s, e, want)
		}
	}
}
