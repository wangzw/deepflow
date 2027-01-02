package decide_test

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/core/ledgermodel"
	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
	"github.com/wangzw/deepflow/internal/flow/decide"
	"github.com/wangzw/deepflow/internal/flow/decide/decidetest"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// The session, run and submission of the run whose end the trial cases
// process.
const (
	trialSession    ids.SessionID    = "0190a0b2-0000-7000-8000-0000000000f1"
	trialRun        ids.RunID        = "0190a0b2-0000-7000-8000-0000000000f2"
	trialSubmission ids.SubmissionID = "0190a0b2-0000-7000-8000-0000000000f3"
)

var (
	trialTask    = core.ObjectRef{Kind: core.ObjectTask, ID: string(modelTask)}
	trialProject = core.ObjectRef{Kind: core.ObjectProject}
	trialReasons = []flow.DispatchStopReason{flow.DispatchStopSandboxBackend, flow.DispatchStopLoginExpired}
)

// trialRules returns the assembled rules with decidetest's stand-ins and,
// where no rule is registered, one that discards the user's words to a
// unit's sessions (用户的话和对它的答复), which the replies of every valid
// result of an engineer or a review reach.
func trialRules(t *testing.T) *core.Rules {
	t.Helper()
	r, err := decide.Rules()
	noError(t, err)
	noError(t, decidetest.StandIns(r))
	discard := func(*core.Snapshot, core.Input, core.ObjectRef) core.Plan {
		return core.Plan{Row: standIn(string(replyRow)), Verdict: core.VerdictDiscard}
	}
	for _, st := range []flow.UnitState{flow.UnitImplementing, flow.UnitInReview, flow.UnitApproved} {
		if _, ok := r.Units.Lookup(replyRow, st); !ok {
			noError(t, r.Units.Add(replyRow, st, core.WhereOwn, standIn(string(replyRow)), discard))
		}
	}
	return r
}

// trialWorld returns the world at modelStart of firstUnit in state, of
// modelTask awaiting its units, while dispatch stops for the sandbox backend
// and for a login that expired, a retry of each having dispatched trial, and
// with the run trialRun of role on owner begun; opts edit the snapshot.
func trialWorld(t *testing.T, state flow.UnitState, role modelcheck.Role, owner, trial core.ObjectRef, opts ...coretest.Option) *modelcheck.World {
	t.Helper()
	since, retry := modelStart.Add(-time.Hour), modelStart.Add(10*time.Minute)
	s := coretest.NewSnapshot(modelProject, modelStart, append([]coretest.Option{
		coretest.WithTask(modelTask, flow.TaskAwaitingUnits, func(v *core.TaskView) {
			v.Ledger.Units = []port.ItemInfo{{ID: firstUnit, Kind: port.ItemKindUnit, Project: modelProject, Task: modelTask, Status: port.StatusStarted}}
		}),
		coretest.WithUnit(firstUnit, state, coretest.OfTask(modelTask)),
		coretest.WithProjectView(func(v *core.ProjectView) {
			for _, reason := range trialReasons {
				v.DispatchStops = append(v.DispatchStops, core.DispatchStop{
					Reason: reason, Since: since, RetryAt: &retry, Trial: &trial, TrialAt: &since,
				})
			}
		}),
	}, opts...)...)
	w, err := modelcheck.NewWorld(s, ledgermodel.New())
	noError(t, err)
	var submission ids.SubmissionID
	if role == modelcheck.RoleReview {
		submission = trialSubmission
	}
	noError(t, w.BeginRun(trialSession, modelcheck.Session{Role: role, Object: owner}, trialRun, submission))
	return w
}

// trialStep ends trialRun on w with kind and result, nil for none, and
// returns the step of processing that end on r's rules and the world it
// leads to.
func trialStep(t *testing.T, r *core.Rules, w *modelcheck.World, kind port.OutcomeKind, result kinds.Result) (*modelcheck.Step, *modelcheck.World) {
	t.Helper()
	o := port.Outcome{Kind: kind}
	if result != nil {
		raw, err := json.Marshal(result)
		noError(t, err)
		o.Result = &port.Result{Kind: string(result.ResultKind()), Raw: raw}
	}
	in, err := w.EndRun(trialRun, o)
	noError(t, err)
	w.Pending = append(w.Pending, in)
	m := &modelcheck.Model{Stages: decidetest.Stages(r, nil)}
	var step *modelcheck.Step
	var to *modelcheck.World
	noError(t, m.Moves(w, func(mv modelcheck.Move) {
		if mv.Step != nil && mv.Step.Before != nil && mv.Step.Input.Identity == in.Identity {
			step, to = mv.Step, mv.To
		}
	}))
	if step == nil {
		t.Fatalf("no move processes the end of run %s", trialRun)
	}
	return step, to
}

// liftCounts returns how many times the plans of step end the dispatch stop
// of each reason.
func liftCounts(step *modelcheck.Step) map[flow.DispatchStopReason]int {
	out := map[flow.DispatchStopReason]int{}
	for _, p := range step.Plans {
		for _, x := range p.Flow {
			if d, ok := x.(core.DispatchStopWrite); ok && d.End != nil {
				out[d.Stop.Reason]++
			}
		}
	}
	return out
}

// TestTrialRunLiftsStops checks, over the whole processing of a run's end
// on the assembled rules, that a valid result of the run of the object a
// retry dispatched lifts every stop whose trial it is exactly once, whether
// an engineer, a review, the task's architect or the project's dispatcher
// returned it (design-flow "停下来的办法"); that the same end of a run of
// another object lifts none, an architect's conclusion that reaches a unit
// included; and that a run that stopped, with or without a result, or ended
// without a valid result still lifts them exactly once.
func TestTrialRunLiftsStops(t *testing.T) {
	r := trialRules(t)
	unit := unitRef(firstUnit)
	valid := port.OutcomeValidResult
	for _, c := range []struct {
		name   string
		state  flow.UnitState
		role   modelcheck.Role
		owner  core.ObjectRef
		kind   port.OutcomeKind
		result kinds.Result
		row    string
	}{
		{"engineer unable to go on", flow.UnitImplementing, modelcheck.RoleEngineer, unit, valid, blockedRun, "design-flow#实施中|做不下去"},
		{"engineer submission", flow.UnitImplementing, modelcheck.RoleEngineer, unit, valid, decidetest.Submit(), "design-flow#实施中|可以送审或报告"},
		{
			"engineer asks for a worktree", flow.UnitImplementing, modelcheck.RoleEngineer, unit, valid,
			decidetest.NeedWorktree(kinds.WorktreeModeCode), "design-flow#实施中|需要 worktree",
		},
		{"engineer look", flow.UnitImplementing, modelcheck.RoleEngineer, unit, valid, &kinds.EngineerRevisit{
			Envelope: kinds.Envelope{Kind: kinds.KindEngineerRevisit}, At: modelStart.Add(time.Hour), Observed: "the build",
		}, "design-flow#实施中|到点再看"},
		{
			"engineer compared a new plan", flow.UnitInReview, modelcheck.RoleEngineer, unit, valid,
			&kinds.EngineerNoRework{Envelope: kinds.Envelope{Kind: kinds.KindEngineerNoRework}}, "design-flow#各状态通用的规定|对照新计划的结论",
		},
		{"review conclusion", flow.UnitInReview, modelcheck.RoleReview, unit, valid, &kinds.ReviewerApprove{
			Envelope: kinds.Envelope{Kind: kinds.KindReviewerApprove}, Submission: trialSubmission,
		}, "design-flow#评审中|评审的结论"},
		{"re-review conclusion", flow.UnitApproved, modelcheck.RoleReview, unit, valid, &kinds.ReviewerRereviewPass{
			Envelope: kinds.Envelope{Kind: kinds.KindReviewerRereviewPass}, Submission: trialSubmission,
		}, "design-flow#各状态通用的规定|重审的结论"},
		{"architect withdraws a plan", flow.UnitImplementing, modelcheck.RoleArchitect, trialTask, valid, &kinds.ArchitectResult{
			Envelope:      kinds.Envelope{Kind: kinds.KindArchitectResult},
			Conclusion:    kinds.Conclusion{Matter: "plans", Outcome: kinds.OutcomeChangePlan},
			WithdrawPlans: []ids.ItemID{firstUnit},
		}, "design-flow#任务的判定表|新增、修改或撤销单元，交回计划"},
		{"architect registers a task", flow.UnitImplementing, modelcheck.RoleArchitect, trialTask, valid, &kinds.ArchitectResult{
			Envelope:   kinds.Envelope{Kind: kinds.KindArchitectResult},
			Conclusion: kinds.Conclusion{Matter: "plans", Outcome: kinds.OutcomeChangePlan},
			AddTasks:   []kinds.NewTask{{Title: "a follow-up", Scope: "the follow-up", DoneCriteria: "it is done"}},
		}, "design-flow#任务的判定表|登记任务"},
		{"dispatcher collation", flow.UnitImplementing, modelcheck.RoleDispatcher, trialProject, valid, &kinds.DispatcherPlanCheck{
			Envelope: kinds.Envelope{Kind: kinds.KindDispatcherPlanCheck},
			Units:    []kinds.UnitConclusion{{Unit: firstUnit, Version: 1, Conclusion: kinds.PlanConclusionStart}},
		}, "design-flow#任务的判定表|对照计划的结论"},
		{
			"engineer stopped with a result", flow.UnitImplementing, modelcheck.RoleEngineer, unit, port.OutcomeStopped, blockedRun,
			"design-flow#各状态通用的规定|已经停下",
		},
		{"engineer stopped", flow.UnitImplementing, modelcheck.RoleEngineer, unit, port.OutcomeStopped, nil, "design-flow#各状态通用的规定|已经停下"},
		{
			"engineer without a result", flow.UnitImplementing, modelcheck.RoleEngineer, unit, port.OutcomeNoResult, nil,
			"design-flow#各状态通用的规定|没有合法的结果",
		},
	} {
		for _, trial := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/trial=%t", c.name, trial), func(t *testing.T) {
				tried, want, left := unitRef(secondUnit), map[flow.DispatchStopReason]int{}, len(trialReasons)
				if trial {
					tried, left = c.owner, 0
					for _, reason := range trialReasons {
						want[reason] = 1
					}
				}
				step, to := trialStep(t, r, trialWorld(t, c.state, c.role, c.owner, tried), c.kind, c.result)
				if len(step.Unregistered)+len(step.Stalls) > 0 {
					t.Fatalf("cells without a rule %v, impossible cells %+v", step.Unregistered, step.Stalls)
				}
				if !slices.ContainsFunc(step.Plans, func(p core.Plan) bool { return p.Row == c.row && p.Verdict == core.VerdictApply }) {
					t.Fatalf("no plan of row %s applies among %+v", c.row, step.Routes)
				}
				if got := liftCounts(step); !maps.Equal(got, want) {
					t.Errorf("stops lifted %v times, want %v", got, want)
				}
				if got := len(to.Snapshot.ProjectView.DispatchStops); got != left {
					t.Errorf("%d stops left, want %d", got, left)
				}
			})
		}
	}
	// The architect's conclusion on the matter of firstUnit that its run took
	// reaches the unit's row, which lifts the stops its task's trial set and
	// leaves those of a trial of the unit.
	taken := func(s *core.Snapshot) {
		s.Tasks[modelTask].Queue = []core.QueueEntry{{No: 1, Origin: flow.OriginWritePlan, Units: []ids.ItemID{firstUnit}, Since: modelStart.Add(-time.Minute), Taken: trialRun}}
	}
	concluded := &kinds.ArchitectResult{
		Envelope:   kinds.Envelope{Kind: kinds.KindArchitectResult},
		Conclusion: kinds.Conclusion{Matter: "1", Outcome: kinds.OutcomeChangePlan},
	}
	for _, c := range []struct {
		name   string
		trial  core.ObjectRef
		lifted bool
	}{{"task", trialTask, true}, {"unit", unit, false}} {
		t.Run("architect concludes a unit's matter/trial="+c.name, func(t *testing.T) {
			w := trialWorld(t, flow.UnitImplementing, modelcheck.RoleArchitect, trialTask, c.trial, taken)
			step, _ := trialStep(t, r, w, valid, concluded)
			row := "design-flow#交给 architect 的事和它的结论|写计划"
			if !slices.ContainsFunc(step.Plans, func(p core.Plan) bool { return p.Row == row && p.Verdict == core.VerdictApply }) {
				t.Fatalf("no plan of row %s applies among %+v", row, step.Routes)
			}
			want := map[flow.DispatchStopReason]int{}
			for _, reason := range trialReasons {
				if c.lifted {
					want[reason] = 1
				}
			}
			if got := liftCounts(step); !maps.Equal(got, want) {
				t.Errorf("stops lifted %v times, want %v", got, want)
			}
		})
	}
}
