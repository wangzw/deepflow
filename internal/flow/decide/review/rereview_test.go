package review_test

import (
	"strconv"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	rowReReview   = "design-flow#各状态通用的规定|重审的结论"
	hold1         = port.HoldID("hold-rr")
	planVersion   = 2
	staleVersion  = 1
	rereviewInput = core.TableInput("重审的结论")
)

// awaitingReReview gives the unit an open hold for the re-review.
func awaitingReReview(u *core.UnitView) {
	u.Ledger.Holds = append(u.Ledger.Holds, port.Hold{ID: hold1, Item: unit, Reason: string(flow.HoldAwaitingReReview)})
}

// newPlan makes version 2 current, so the approved submission, made for
// version 1, waits for a re-review; handed says which version the engineer
// compared.
func newPlan(handed int) coretest.UnitEdit {
	return func(u *core.UnitView) {
		u.Ledger.Current = planVersion
		u.Ledger.Versions = []port.PlanVersion{
			{Version: staleVersion, State: port.PlanVersionStateInvalidated},
			{Version: planVersion, State: port.PlanVersionStateCurrent},
		}
		u.Ledger.Submissions = []port.Submission{{ID: coretest.Submission, PlanVersion: staleVersion, Commits: &port.CommitRange{Base: "a", Tip: "b"}}}
		u.Flow.Engine.HandedPlanVersion = handed
	}
}

// onApproval returns a snapshot with the unit in state, its plan changed and
// handed, and a hold for the re-review.
func onApproval(state flow.UnitState, limit int, edits ...coretest.UnitEdit) *core.Snapshot {
	all := append([]coretest.UnitEdit{coretest.OfTask(task), newPlan(planVersion), awaitingReReview}, edits...)
	return coretest.NewSnapshot(project, now,
		coretest.WithProjectView(func(p *core.ProjectView) { p.Policy.Loops.ReviewReturns = limit }),
		coretest.WithTask(task, flow.TaskAwaitingUnits),
		coretest.WithUnit(unit, state, all...),
	)
}

// decideIn runs the rule of the input in the unit's state, checks the plan
// and returns it.
func decideIn(t *testing.T, s *core.Snapshot, table core.TableInput, in core.Input, row string) core.Plan {
	t.Helper()
	state, err := s.UnitState(unit)
	if err != nil {
		t.Fatalf("UnitState: %v", err)
	}
	e, ok := rules(t).Units.Lookup(table, state)
	if !ok || e.Rule == nil {
		t.Fatalf("no rule for %s in %s", table, state)
	}
	p := e.Rule(s, in, core.ObjectRef{Kind: core.ObjectUnit, ID: string(unit)})
	if err := p.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if p.Row != row || p.Verdict != core.VerdictApply {
		t.Fatalf("plan is %s of %q (%+v), want an application of %q", p.Verdict, p.Row, p.Stall, row)
	}
	return p
}

func rereviewPass() core.Input {
	return conclusion(&kinds.ReviewerRereviewPass{Submission: coretest.Submission})
}

func rereviewReturn(owners ...kinds.IssueOwner) core.Input {
	var issues []kinds.Issue
	for i, o := range owners {
		issues = append(issues, kinds.Issue{ID: string(rune('a' + i)), Owner: o, Text: "text " + string(rune('a'+i))})
	}
	return conclusion(&kinds.ReviewerRereviewReturn{Submission: coretest.Submission, Issues: issues})
}

func checkRelease(t *testing.T, w port.LedgerWrite) {
	t.Helper()
	if r, ok := w.(port.ReleaseHold); !ok || r.Hold != hold1 {
		t.Errorf("ledger write %+v, want the release of hold %s", w, hold1)
	}
}

func checkReReturned(t *testing.T, w port.LedgerWrite, issues int) {
	t.Helper()
	r := event[port.Returned](t, w)
	if r.Submission != coretest.Submission || r.ReturnKind != port.ReturnKindReReview || len(r.Issues) != issues {
		t.Errorf("returned %+v, want a re-review return of the submission with %d issues", r, issues)
	}
}

func checkEngineerItem(t *testing.T, w core.FlowWrite, kind flow.EngineerItemKind) {
	t.Helper()
	i, ok := w.(core.EngineerItemWrite)
	if !ok || i.Unit != unit || i.Removed || i.Item.Kind != kind || !i.Item.Since.Equal(now) {
		t.Errorf("flow write %+v, want a %s item for the unit's engineer", w, kind)
	}
}

// TestReReviewPass checks that a pass keeps the approval for the current
// version, releases the hold and ends the session.
func TestReReviewPass(t *testing.T) {
	for _, state := range statesOnApproval {
		t.Run(string(state), func(t *testing.T) {
			p := decideIn(t, onApproval(state, 3), rereviewInput, rereviewPass(), rowReReview)
			ledger, flows := resolve(t, p)
			if len(ledger) != 2 || len(flows) != 1 {
				t.Fatalf("writes %+v and %+v, want the repoint and the release, and the engine record", ledger, flows)
			}
			if r, ok := ledger[0].(port.RepointSubmission); !ok || r.Submission != coretest.Submission || r.PlanVersion != planVersion {
				t.Errorf("first write %+v, want the submission pointed at version %d", ledger[0], planVersion)
			}
			checkRelease(t, ledger[1])
			checkEnds(t, p)
		})
	}
}

var statesOnApproval = []flow.UnitState{flow.UnitApproved, flow.UnitOnTrain, flow.UnitHandlingTrainReport}

var allStates = []flow.UnitState{
	flow.UnitAwaitingPlan, flow.UnitPlanPending, flow.UnitAwaitingStart, flow.UnitImplementing,
	flow.UnitInReview, flow.UnitApproved, flow.UnitOnTrain, flow.UnitHandlingTrainReport, flow.UnitEnded,
}

// TestReReviewReturnNotHanded checks a return with implementation issues of a
// unit that is not with train: the return, the rework, the release, and the
// reason for the engineer.
func TestReReviewReturnNotHanded(t *testing.T) {
	p := decideIn(t, onApproval(flow.UnitApproved, 3), rereviewInput, rereviewReturn(kinds.IssueOwnerImplementation), rowReReview)
	ledger, flows := resolve(t, p)
	if len(ledger) != 3 {
		t.Fatalf("ledger writes %+v, want the return, the rework and the release", ledger)
	}
	checkReReturned(t, ledger[0], 1)
	event[port.Reworked](t, ledger[1])
	checkRelease(t, ledger[2])
	if len(flows) != 3 {
		t.Fatalf("flow writes %+v, want the reason, the mailbox entry and the engine record", flows)
	}
	checkEngineerItem(t, flows[0], flow.EngineerItemReworkReason)
	checkMailbox(t, flows[1], flow.MailboxReturned)
	checkEnds(t, p)
}

// TestReReviewReturnNotHandedAfterUnboarding checks that a unit whose
// unboarding took effect counts as not handed to train.
func TestReReviewReturnNotHandedAfterUnboarding(t *testing.T) {
	unboarded := func(u *core.UnitView) {
		u.Ledger.OnTrain = false
		u.Flow.Train = &core.TrainRecord{Unboard: core.UnboardEffective, Worktree: core.WorktreeWithEngine}
	}
	s := onApproval(flow.UnitApproved, 3, unboarded)
	ledger, _ := resolve(t, decideIn(t, s, rereviewInput, rereviewReturn(kinds.IssueOwnerImplementation), rowReReview))
	if len(ledger) != 3 {
		t.Fatalf("ledger writes %+v, want the return, the rework and the release", ledger)
	}
	event[port.Reworked](t, ledger[1])
}

// TestReReviewReturnHanded checks that a return of a unit handed to train
// marks its train record for rework and records no rework itself.
func TestReReviewReturnHanded(t *testing.T) {
	for _, state := range []flow.UnitState{flow.UnitOnTrain, flow.UnitHandlingTrainReport} {
		t.Run(string(state), func(t *testing.T) {
			s := onApproval(state, 3)
			p := decideIn(t, s, rereviewInput, rereviewReturn(kinds.IssueOwnerImplementation), rowReReview)
			ledger, flows := resolve(t, p)
			if len(ledger) != 2 {
				t.Fatalf("ledger writes %+v, want the return and the release", ledger)
			}
			checkReReturned(t, ledger[0], 1)
			checkRelease(t, ledger[1])
			if len(flows) != 4 {
				t.Fatalf("flow writes %+v, want the train record, the reason, the mailbox entry and the engine record", flows)
			}
			rec, ok := flows[0].(core.TrainRecordWrite)
			want := s.Units[unit].Flow.Train
			if !ok || rec.Unit != unit || !rec.Record.Rework || rec.Record.Approval != want.Approval || rec.Record.Worktree != want.Worktree {
				t.Errorf("flow write %+v, want the unit's train record with Rework set", flows[0])
			}
			if s.Units[unit].Flow.Train.Rework {
				t.Error("the rule changed the snapshot's train record")
			}
			checkEngineerItem(t, flows[1], flow.EngineerItemReworkReason)
			checkMailbox(t, flows[2], flow.MailboxReturned)
			checkEnds(t, p)
		})
	}
}

// TestReReviewReturnPlanIssues checks that issues of the plan hold the unit
// for the architect with the mark of a re-review return, and queue them.
func TestReReviewReturnPlanIssues(t *testing.T) {
	p := decideIn(t, onApproval(flow.UnitApproved, 3), rereviewInput,
		rereviewReturn(kinds.IssueOwnerImplementation, kinds.IssueOwnerPlan), rowReReview)
	ledger, flows := resolve(t, p)
	if len(ledger) != 4 {
		t.Fatalf("ledger writes %+v, want the return, the rework, the release and the hold", ledger)
	}
	checkReReturned(t, ledger[0], 2)
	checkRelease(t, ledger[2])
	checkHold(t, ledger[3], flow.HoldAwaitingArchitect)
	var marked, queued, mailed bool
	for _, w := range flows {
		switch w := w.(type) {
		case core.EngineRecordWrite:
			marked = sameHoldMark(w.Record.Holds["hold-3"], core.HoldMark{ReReview: true})
		case core.QueueWrite:
			queued = true
			checkQueue(t, w, flow.OriginReviewPlanIssues)
		case core.MailboxWrite:
			mailed = true
		}
	}
	if !marked || !queued || mailed {
		t.Errorf("flow writes %+v: marked %v, queued %v, mailed %v, want the mark and the queue entry only", flows, marked, queued, mailed)
	}
	checkEnds(t, p)
}

// TestReReviewReturnAtLimit checks that the return that reaches the limit
// places the iteration-limit hold with the re-review mark instead of the
// hold for the architect.
func TestReReviewReturnAtLimit(t *testing.T) {
	earlier := func(u *core.UnitView) {
		u.Ledger.Returns = []port.Return{{Submission: coretest.Submission, At: now.Add(-time.Hour), Kind: port.ReturnKindReview}}
	}
	s := onApproval(flow.UnitApproved, 2, earlier)
	p := decideIn(t, s, rereviewInput, rereviewReturn(kinds.IssueOwnerPlan), rowReReview)
	ledger, flows := resolve(t, p)
	if len(ledger) != 4 {
		t.Fatalf("ledger writes %+v, want the return, the rework, the release and the limit hold", ledger)
	}
	checkHold(t, ledger[3], flow.HoldIterationLimit)
	var marked, queued bool
	for _, w := range flows {
		switch w := w.(type) {
		case core.EngineRecordWrite:
			marked = sameHoldMark(w.Record.Holds["hold-3"], core.HoldMark{ReReview: true, Loop: core.LoopReviewReturns})
		case core.QueueWrite:
			queued = w.Entry.Origin == flow.OriginIterationLimit
		}
	}
	if !marked || !queued {
		t.Errorf("flow writes %+v: marked %v, queued %v, want the limit mark with ReReview and an iteration-limit entry", flows, marked, queued)
	}
	checkEnds(t, p)
}

// TestReReviewReturnLetsReworkUnboard checks that after a re-review return
// of a unit handed to train no hold left open on the unit holds back the
// unboarding for rework the return marks: the hold for the re-review is
// released, and the hold for the architect, the limit's hold and the hold
// of the limit reached again carry the mark of a re-review return.
func TestReReviewReturnLetsReworkUnboard(t *testing.T) {
	earlier := func(u *core.UnitView) {
		u.Ledger.Returns = []port.Return{{Submission: coretest.Submission, At: now.Add(-time.Hour), Kind: port.ReturnKindReview}}
	}
	limitedBefore := func(u *core.UnitView) {
		released := now.Add(-2 * time.Hour)
		u.Ledger.Holds = append(u.Ledger.Holds, port.Hold{
			ID: "hold-limit", Item: unit, Reason: string(flow.HoldIterationLimit), PlacedAt: now.Add(-4 * time.Hour), ReleasedAt: &released,
		})
		u.Flow.Engine.Holds = map[port.HoldID]core.HoldMark{"hold-limit": {Loop: core.LoopReviewReturns}}
	}
	for _, state := range []flow.UnitState{flow.UnitOnTrain, flow.UnitHandlingTrainReport} {
		for _, tc := range []struct {
			name string
			s    *core.Snapshot
		}{
			{"plan issues", onApproval(state, 3)},
			{"at the limit", onApproval(state, 2, earlier)},
			{"at the limit again", onApproval(state, 2, earlier, limitedBefore)},
		} {
			t.Run(string(state)+", "+tc.name, func(t *testing.T) {
				ledger, flows := resolve(t, decideIn(t, tc.s, rereviewInput, rereviewReturn(kinds.IssueOwnerPlan), rowReReview))
				marks, rework := tc.s.Units[unit].Flow.Engine.Holds, false
				for _, w := range flows {
					switch w := w.(type) {
					case core.EngineRecordWrite:
						marks = w.Record.Holds
					case core.TrainRecordWrite:
						rework = w.Record.Rework
					}
				}
				open := make(map[port.HoldID]string)
				for _, h := range tc.s.Units[unit].Ledger.Holds {
					if h.ReleasedAt == nil {
						open[h.ID] = h.Reason
					}
				}
				for i, w := range ledger {
					switch w := w.(type) {
					case port.PlaceHold:
						open[port.HoldID("hold-"+strconv.Itoa(i))] = w.Reason
					case port.ReleaseHold:
						delete(open, w.Hold)
					}
				}
				if !rework || len(open) != 1 {
					t.Fatalf("rework %v, open holds %v, want the rework marked and the one hold the return placed", rework, open)
				}
				for id, reason := range open {
					if e := core.HoldEffectOf(flow.HoldReason(reason), marks[id]); e.HoldsReworkUnboard {
						t.Errorf("hold %s of reason %s with mark %+v holds back the unboarding for rework", id, reason, marks[id])
					}
				}
			})
		}
	}
}

// TestReReviewStaleVersion checks that a conclusion is dropped, with only the
// end of the session and the record of it as concluded, when the engineer did
// not compare the current version, when the unit holds no re-review, or when
// it judged another submission.
func TestReReviewStaleVersion(t *testing.T) {
	cases := map[string]*core.Snapshot{
		"not compared":   onApproval(flow.UnitApproved, 3, newPlan(staleVersion)),
		"no hold":        onApproval(flow.UnitApproved, 3, func(u *core.UnitView) { u.Ledger.Holds = nil }),
		"released hold":  onApproval(flow.UnitApproved, 3, func(u *core.UnitView) { u.Ledger.Holds[0].ReleasedAt = &now }),
		"other approval": onApproval(flow.UnitApproved, 3, func(u *core.UnitView) { u.Ledger.ValidSubmission = other }),
	}
	for name, s := range cases {
		t.Run(name, func(t *testing.T) {
			for _, in := range []core.Input{rereviewPass(), rereviewReturn(kinds.IssueOwnerPlan)} {
				p := decideIn(t, s, rereviewInput, in, rowReReview)
				if len(p.Ledger)+len(p.Bound) != 0 || len(p.Flow) != 1 {
					t.Errorf("plan %+v writes, want the engine record only", p)
				}
				checkEnds(t, p)
			}
		})
	}
}

// TestReReviewRegistered checks the cells of the row: general in the three
// states with an approval, impossible in the five without.
func TestReReviewRegistered(t *testing.T) {
	r := rules(t)
	for _, s := range allStates {
		e, ok := r.Units.Lookup(rereviewInput, s)
		switch s {
		case flow.UnitApproved, flow.UnitOnTrain, flow.UnitHandlingTrainReport:
			if !ok || e.Where != core.WhereGeneral || e.Rule == nil {
				t.Errorf("%s: %+v, want a general rule", s, e)
			}
		case flow.UnitAwaitingPlan, flow.UnitPlanPending, flow.UnitAwaitingStart, flow.UnitImplementing, flow.UnitInReview:
			if !ok || e.Where != core.WhereImpossible {
				t.Errorf("%s: %+v, want an impossible cell", s, e)
			}
		default:
			if ok {
				t.Errorf("%s: %+v registered, the late row is not this unit's", s, e)
			}
		}
	}
}
