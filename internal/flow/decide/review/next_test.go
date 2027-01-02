package review_test

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/review"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	rowNextCollate  = "design-flow#单元的下一步|评审中、已批准、在合并列车上、处理上车问题/新计划还没有对照"
	rowNextReReview = "design-flow#单元的下一步|已批准、在合并列车上、处理上车问题/有“等重审”的搁置"
	rowNextReview   = "design-flow#单元的下一步|评审中/其余"

	reviewer ids.SessionID = "0190a0b2-0000-7000-8000-000000000e07"
	engineer ids.SessionID = "0190a0b2-0000-7000-8000-000000000e08"
)

var unitRef = core.ObjectRef{Kind: core.ObjectUnit, ID: string(unit)}

// nextStep returns the next step of the unit under a precondition that lets
// every action go ahead.
func nextStep(t *testing.T, s *core.Snapshot) (core.Next, bool) {
	t.Helper()
	r := rules(t)
	if err := r.SetPrecondition(func(*core.Snapshot, core.ObjectRef, core.ActionKind) bool { return true }); err != nil {
		t.Fatalf("SetPrecondition: %v", err)
	}
	n, ok, err := r.NextStep(s, unitRef)
	if err != nil {
		t.Fatalf("NextStep: %v", err)
	}
	return n, ok
}

// checkStart checks that the step starts a session of purpose with the
// brief's plan version, and returns the brief.
func checkStart(t *testing.T, s *core.Snapshot, n core.Next, kind core.ActionKind, row string, purpose core.RunPurpose, version int) core.SessionBrief {
	t.Helper()
	if n.Row != row || n.Action == nil || n.Action.Kind != kind || n.Wait != "" {
		t.Fatalf("step %+v, want action %s of row %q", n, kind, row)
	}
	if want := s.NextAdvanceKey(kind, unitRef); n.Action.Key != want || want == "" {
		t.Errorf("key %q, want %q", n.Action.Key, want)
	}
	if n.Action.Object != unitRef || n.Action.Project != project {
		t.Errorf("action about %+v of %s, want the unit of the project", n.Action.Object, n.Action.Project)
	}
	b, err := core.DecodeSessionBrief(*n.Action)
	if err != nil {
		t.Fatalf("DecodeSessionBrief: %v", err)
	}
	if b.Purpose != purpose || b.PlanVersion != version {
		t.Errorf("brief %+v, want purpose %s for version %d", b, purpose, version)
	}
	return b
}

func running(u *core.UnitView) { u.Flow.Run = flow.RunRunning }

// TestNextReReview checks row 20: a unit with the hold for the re-review
// starts it against the current version, and waits while the worktree is
// with train.
func TestNextReReview(t *testing.T) {
	s := onApproval(flow.UnitApproved, 3)
	n, ok := nextStep(t, s)
	if !ok {
		t.Fatal("no step")
	}
	b := checkStart(t, s, n, core.ActionStartReview, rowNextReReview, core.PurposeReReview, planVersion)
	if n.Action.For != string(coretest.Submission) || b.Submission != coretest.Submission || !b.Worktree || b.Checkout {
		t.Errorf("action %+v brief %+v, want the valid submission and the unit's worktree", n.Action, b)
	}
	t.Run("handling a report", func(t *testing.T) {
		s := onApproval(flow.UnitHandlingTrainReport, 3)
		report, _ := nextStep(t, s)
		checkStart(t, s, report, core.ActionStartReview, rowNextReReview, core.PurposeReReview, planVersion)
	})
	t.Run("worktree with train", func(t *testing.T) {
		waiting, ok := nextStep(t, onApproval(flow.UnitOnTrain, 3))
		if !ok || waiting.Action != nil || waiting.Wait == "" || waiting.Row != rowNextReReview {
			t.Errorf("step %+v, want to wait for the worktree at row %q", waiting, rowNextReReview)
		}
	})
	t.Run("no hold", func(t *testing.T) {
		if got, ok := nextStep(t, onApproval(flow.UnitApproved, 3, func(u *core.UnitView) { u.Ledger.Holds = nil })); ok {
			t.Errorf("step %+v, want none for a unit without the hold", got)
		}
	})
	t.Run("keys differ by the count of advancing actions", func(t *testing.T) {
		s2 := onApproval(flow.UnitApproved, 3, func(u *core.UnitView) { u.Flow.Advanced = 4 })
		n2, _ := nextStep(t, s2)
		if n2.Action == nil || n2.Action.Key == n.Action.Key || n2.Action.Key != core.AdvanceKey(core.ActionStartReview, project, unitRef, 5) {
			t.Errorf("keys %q and %+v, want the second from the count 4", n.Action.Key, n2.Action)
		}
		if len(n2.Action.Key) > 232 {
			t.Errorf("key of %d bytes", len(n2.Action.Key))
		}
	})
}

// TestNextStartReview checks row 21: a unit in review whose plan was handed
// starts the review against the plan version of its submission, resuming the
// reviewer session that has not ended.
func TestNextStartReview(t *testing.T) {
	s := inReview(3, newPlan(planVersion))
	n, ok := nextStep(t, s)
	if !ok {
		t.Fatal("no step")
	}
	b := checkStart(t, s, n, core.ActionStartReview, rowNextReview, core.PurposeReview, staleVersion)
	if n.Action.For != string(coretest.Submission) || b.Submission != coretest.Submission || b.Session != "" {
		t.Errorf("action %+v brief %+v, want a new session for the valid submission", n.Action, b)
	}
	s = withReviewer(inReview(3, newPlan(planVersion)), reviewer, "0190a0b2-0000-7000-8000-000000000e10", -time.Hour, port.OutcomeNoResult)
	coretest.WithSession("0190a0b2-0000-7000-8000-000000000e09", port.SessionKindReviewer, unitRef, func(v *core.SessionView) { v.Ended = true })(s)
	n, _ = nextStep(t, s)
	if b := checkStart(t, s, n, core.ActionStartReview, rowNextReview, core.PurposeReview, staleVersion); b.Session != reviewer {
		t.Errorf("session %q, want the reviewer session that has not ended", b.Session)
	}
}

// withReviewer adds to s the reviewer session id, not ended, whose run ended
// at now plus ago with outcome kind.
func withReviewer(s *core.Snapshot, id ids.SessionID, run ids.RunID, ago time.Duration, kind port.OutcomeKind) *core.Snapshot {
	coretest.WithSession(id, port.SessionKindReviewer, unitRef)(s)
	coretest.WithSessionRun(id, run, func(r *core.RunView) {
		r.StartedAt, r.Ended = now.Add(ago), true
		r.Outcome = &port.Outcome{Kind: kind}
	})(s)
	return s
}

// judged adds to s the reviewer session of the conclusions, not ended, whose
// run ended with a valid result.
func judged(s *core.Snapshot) *core.Snapshot {
	return withReviewer(s, session, runID, -time.Hour, port.OutcomeValidResult)
}

// applyRecord puts into s the unit's engine record as the plan leaves it.
func applyRecord(t *testing.T, s *core.Snapshot, p core.Plan) {
	t.Helper()
	_, flows := resolve(t, p)
	for _, w := range flows {
		if e, ok := w.(core.EngineRecordWrite); ok && e.Unit == unit {
			s.Units[unit].Flow.Engine = e.Record
		}
	}
}

// TestNextReviewAfterConclusion checks that once the engine processed a
// review's conclusion, adopted or discarded, the next review starts a new
// session instead of resuming the one that judged, whose end may not have
// been done yet.
func TestNextReviewAfterConclusion(t *testing.T) {
	resubmitted := func(u *core.UnitView) {
		u.Ledger.Submissions = append(u.Ledger.Submissions, port.Submission{
			ID: other, PlanVersion: planVersion, Commits: &port.CommitRange{Base: "a", Tip: "c"},
		})
		u.Ledger.ValidSubmission = other
	}
	for _, tc := range []struct {
		name    string
		before  *core.Snapshot
		table   core.TableInput
		in      core.Input
		row     string
		after   func() *core.Snapshot
		next    string
		purpose core.RunPurpose
		version int
	}{
		{
			name:   "discarded for another submission",
			before: judged(inReview(3, newPlan(planVersion))), table: "评审的结论", row: rowOwn,
			in:   coretest.Run(project, now, runID, session, other, &kinds.ReviewerApprove{Submission: other}),
			next: rowNextReview, purpose: core.PurposeReview, version: staleVersion,
		},
		{
			name:   "late",
			before: judged(onApproval(flow.UnitApproved, 3)), table: "评审的结论", in: approval(), row: rowLate,
			next: rowNextReReview, purpose: core.PurposeReReview, version: planVersion,
		},
		{
			name:   "re-review of another submission",
			before: judged(onApproval(flow.UnitApproved, 3, func(u *core.UnitView) { u.Ledger.ValidSubmission = other })),
			table:  rereviewInput, in: rereviewPass(), row: rowReReview,
			next: rowNextReReview, purpose: core.PurposeReReview, version: planVersion,
		},
		{
			name:   "approved, then the new plan compared",
			before: judged(inReview(3, newPlan(staleVersion))), table: "评审的结论", in: approval(), row: rowOwn,
			after: func() *core.Snapshot { return judged(onApproval(flow.UnitApproved, 3)) },
			next:  rowNextReReview, purpose: core.PurposeReReview, version: planVersion,
		},
		{
			name:   "returned, then submitted again",
			before: judged(inReview(3, newPlan(planVersion))), table: "评审的结论", in: returnOf(kinds.IssueOwnerImplementation), row: rowOwn,
			after: func() *core.Snapshot { return judged(inReview(3, newPlan(planVersion), resubmitted)) },
			next:  rowNextReview, purpose: core.PurposeReview, version: planVersion,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := decideIn(t, tc.before, tc.table, tc.in, tc.row)
			s := tc.before
			if tc.after != nil {
				s = tc.after()
			}
			applyRecord(t, s, p)
			// The engineer has compared the current plan, after the
			// conclusion where it had not.
			s.Units[unit].Flow.Engine.HandedPlanVersion = planVersion
			n, ok := nextStep(t, s)
			if !ok {
				t.Fatal("no step")
			}
			if b := checkStart(t, s, n, core.ActionStartReview, tc.next, tc.purpose, tc.version); b.Session != "" {
				t.Errorf("the review resumes session %q, whose conclusion was processed; want a new session", b.Session)
			}
		})
	}
}

// TestNextReviewResumesUnconcluded checks that a review resumes the reviewer
// session while no conclusion of it was processed: its run ended without a
// valid result, and the conclusion processed was another session's; and
// that a re-review resumes the session whose run after the hold was lost.
func TestNextReviewResumesUnconcluded(t *testing.T) {
	const (
		earlier    ids.SessionID = "0190a0b2-0000-7000-8000-000000000e0a"
		earlierRun ids.RunID     = "0190a0b2-0000-7000-8000-000000000e0b"
	)
	check := func(t *testing.T, s *core.Snapshot) {
		t.Helper()
		n, ok := nextStep(t, s)
		if !ok {
			t.Fatal("no step")
		}
		if b := checkStart(t, s, n, core.ActionStartReview, rowNextReview, core.PurposeReview, staleVersion); b.Session != session {
			t.Errorf("session %q, want the reviewer session %s whose run gave no conclusion", b.Session, session)
		}
	}
	t.Run("no valid result", func(t *testing.T) {
		check(t, withReviewer(inReview(3, newPlan(planVersion)), session, runID, -time.Hour, port.OutcomeNoResult))
	})
	t.Run("another session concluded", func(t *testing.T) {
		s := withReviewer(inReview(3, newPlan(planVersion)), earlier, earlierRun, -3*time.Hour, port.OutcomeValidResult)
		in := coretest.Run(project, now, earlierRun, earlier, other, &kinds.ReviewerApprove{Submission: other})
		applyRecord(t, s, decideIn(t, s, "评审的结论", in, rowOwn))
		check(t, withReviewer(s, session, runID, -time.Hour, port.OutcomeNoResult))
	})
	t.Run("re-review lost after the hold", func(t *testing.T) {
		s := onApproval(flow.UnitApproved, 3, func(u *core.UnitView) { u.Ledger.Holds[0].PlacedAt = now.Add(-2 * time.Hour) })
		withReviewer(s, session, runID, -time.Hour, port.OutcomeLost)
		n, _ := nextStep(t, s)
		if b := checkStart(t, s, n, core.ActionStartReview, rowNextReReview, core.PurposeReReview, planVersion); b.Session != session {
			t.Errorf("session %q, want the reviewer session %s started for the re-review", b.Session, session)
		}
	})
}

// TestNextReviewOnlyForThisReview checks that a review does not resume a
// reviewer session that was not opened for it, though the session has not
// ended and its conclusion is not the one processed last: (a) the session
// of an earlier review, concluded before another session's conclusion was
// processed; (b) a session whose run judged a submission no longer valid;
// (c) a session whose run stopped without a conclusion.
func TestNextReviewOnlyForThisReview(t *testing.T) {
	const (
		s1    ids.SessionID = "0190a0b2-0000-7000-8000-000000000e0c"
		s1Run ids.RunID     = "0190a0b2-0000-7000-8000-000000000e0d"
		s2    ids.SessionID = "0190a0b2-0000-7000-8000-000000000e0e"
		s2Run ids.RunID     = "0190a0b2-0000-7000-8000-000000000e0f"
	)
	// reReviewAgain is an approval of two hours ago whose plan changed
	// again ten minutes ago; s2, ended, was the last re-review concluded.
	reReviewAgain := func(s1Ago time.Duration) *core.Snapshot {
		s := onApproval(flow.UnitApproved, 3, func(u *core.UnitView) {
			u.Ledger.ValidApproval.At = now.Add(-2 * time.Hour)
			u.Ledger.Holds[0].PlacedAt = now.Add(-10 * time.Minute)
			u.Flow.Engine.Concluded = s2
		})
		withReviewer(s, s1, s1Run, s1Ago, port.OutcomeValidResult)
		withReviewer(s, s2, s2Run, -30*time.Minute, port.OutcomeValidResult)
		s.Sessions[s2].Ended = true
		return s
	}
	resubmitted := func(u *core.UnitView) {
		u.Ledger.Submissions[0].RegisteredAt = now.Add(-3 * time.Hour)
		u.Ledger.Submissions = append(u.Ledger.Submissions, port.Submission{
			ID: other, PlanVersion: planVersion, Commits: &port.CommitRange{Base: "a", Tip: "c"}, RegisteredAt: now.Add(-30 * time.Minute),
		})
		u.Ledger.ValidSubmission = other
	}
	stoppedHold := func(u *core.UnitView) { u.Ledger.Holds[0].PlacedAt = now.Add(-2 * time.Hour) }
	for _, tc := range []struct {
		name    string
		s       *core.Snapshot
		row     string
		purpose core.RunPurpose
		version int
	}{
		{
			name: "(a) the approving review's session",
			s:    reReviewAgain(-3 * time.Hour), row: rowNextReReview, purpose: core.PurposeReReview, version: planVersion,
		},
		{
			name: "(a) an earlier re-review's session",
			s:    reReviewAgain(-time.Hour), row: rowNextReReview, purpose: core.PurposeReReview, version: planVersion,
		},
		{
			name: "(b) the session of a submission no longer valid",
			s:    withReviewer(inReview(3, newPlan(planVersion), resubmitted), s1, s1Run, -2*time.Hour, port.OutcomeNoResult),
			row:  rowNextReview, purpose: core.PurposeReview, version: planVersion,
		},
		{
			name: "(c) review stopped without a conclusion",
			s:    withReviewer(inReview(3, newPlan(planVersion)), s1, s1Run, -time.Hour, port.OutcomeStopped),
			row:  rowNextReview, purpose: core.PurposeReview, version: staleVersion,
		},
		{
			name: "(c) re-review stopped without a conclusion",
			s:    withReviewer(onApproval(flow.UnitApproved, 3, stoppedHold), s1, s1Run, -time.Hour, port.OutcomeStopped),
			row:  rowNextReReview, purpose: core.PurposeReReview, version: planVersion,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n, ok := nextStep(t, tc.s)
			if !ok {
				t.Fatal("no step")
			}
			if b := checkStart(t, tc.s, n, core.ActionStartReview, tc.row, tc.purpose, tc.version); b.Session != "" {
				t.Errorf("the review resumes session %q, which was not opened for it; want a new session", b.Session)
			}
		})
	}
}

// TestNextNoReviewWithoutHandedPlan checks that no review starts before the
// engineer compared the current version, whether or not the row that sends
// the engineer is there.
func TestNextNoReviewWithoutHandedPlan(t *testing.T) {
	s := inReview(3, newPlan(staleVersion))
	n, ok := nextStep(t, s)
	if !ok || n.Action == nil || n.Action.Kind == core.ActionStartReview {
		t.Fatalf("step %+v, want the engineer to compare, not a review", n)
	}
	rows := rules(t).UnitNext.Rows(flow.UnitInReview)
	for _, row := range rows {
		if row.Row != rowNextReview {
			continue
		}
		if n, holds := row.Rule(s, unitRef); holds {
			t.Errorf("row %q holds with %+v while the current version was not handed", row.Row, n)
		}
		return
	}
	t.Fatal("row 21 is not registered for a unit in review")
}

// TestNextCollate checks row 18: the engineer compares the new plan, waiting
// for a run, for the hold of train to be yielded and for answers.
func TestNextCollate(t *testing.T) {
	collate := func(state flow.UnitState, edits ...coretest.UnitEdit) *core.Snapshot {
		return onApproval(state, 3, append([]coretest.UnitEdit{newPlan(staleVersion)}, edits...)...)
	}
	yielded := func(u *core.UnitView) { u.Flow.Train.Hold = core.TrainHoldYielded }
	for _, tc := range []struct {
		name  string
		s     *core.Snapshot
		wait  bool
		state string
	}{
		{"approved", collate(flow.UnitApproved), false, ""},
		{"in review", inReview(3, newPlan(0)), false, ""},
		{"on train yielded", collate(flow.UnitOnTrain, yielded), false, ""},
		{"handling a report yielded", collate(flow.UnitHandlingTrainReport, yielded), false, ""},
		{"on train not yielded", collate(flow.UnitOnTrain), true, ""},
		{"run", collate(flow.UnitApproved, running), true, ""},
		{"question", collate(flow.UnitApproved, func(u *core.UnitView) {
			u.Flow.Deliveries = []core.Delivery{{Kind: core.DeliveryQuestion, Ref: "q"}}
		}), true, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n, ok := nextStep(t, tc.s)
			if !ok {
				t.Fatal("no step")
			}
			if tc.wait {
				if n.Action != nil || n.Wait == "" || n.Row != rowNextCollate {
					t.Errorf("step %+v, want a wait at row %q", n, rowNextCollate)
				}
				return
			}
			b := checkStart(t, tc.s, n, core.ActionStartEngineer, rowNextCollate, core.PurposeEngineerCollate, planVersion)
			if n.Action.For != "" || b.Submission != "" {
				t.Errorf("action %+v brief %+v, want no submission", n.Action, b)
			}
		})
	}
	t.Run("resumes the engineer", func(t *testing.T) {
		s := collate(flow.UnitApproved)
		coretest.WithSession(engineer, port.SessionKindEngineer, unitRef)(s)
		n, _ := nextStep(t, s)
		if b := checkStart(t, s, n, core.ActionStartEngineer, rowNextCollate, core.PurposeEngineerCollate, planVersion); b.Session != engineer {
			t.Errorf("session %q, want the engineer's", b.Session)
		}
	})
}

// TestNextWaitsForRun checks that neither review starts while the unit has a
// run.
func TestNextWaitsForRun(t *testing.T) {
	cases := map[string]struct {
		s   *core.Snapshot
		row string
	}{
		"review":    {inReview(3, newPlan(planVersion), running), rowNextReview},
		"re-review": {onApproval(flow.UnitApproved, 3, running), rowNextReReview},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			n, ok := nextStep(t, tc.s)
			if !ok || n.Action != nil || n.Wait == "" || n.Row != tc.row {
				t.Errorf("step %+v, want a wait at row %q", n, tc.row)
			}
		})
	}
}

// TestStartPayloadRoundTrip checks that the payload of a start-review action
// reads back as the re-review flag and the plan version, and that an action
// of another kind or payload does not.
func TestStartPayloadRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		name string
		s    *core.Snapshot
		want review.StartPayload
	}{
		{"review", inReview(3, newPlan(planVersion)), review.StartPayload{PlanVersion: staleVersion}},
		{"re-review", onApproval(flow.UnitApproved, 3), review.StartPayload{ReReview: true, PlanVersion: planVersion}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n, _ := nextStep(t, tc.s)
			got, err := review.DecodeStart(*n.Action)
			if err != nil || got != tc.want {
				t.Errorf("DecodeStart = %+v, %v, want %+v", got, err, tc.want)
			}
			raw, err := json.Marshal(got)
			if err != nil {
				t.Fatal(err)
			}
			var back review.StartPayload
			if err := json.Unmarshal(raw, &back); err != nil || back != got {
				t.Errorf("JSON round trip %s = %+v, %v, want %+v", raw, back, err, got)
			}
		})
	}
	n, _ := nextStep(t, onApproval(flow.UnitApproved, 3))
	other := *n.Action
	other.Kind = core.ActionStartEngineer
	if _, err := review.DecodeStart(other); !errors.Is(err, core.ErrInvalid) {
		t.Errorf("another kind: %v, want ErrInvalid", err)
	}
	other = *n.Action
	other.Payload = json.RawMessage(`{"Purpose":"engineer-implement"}`)
	if _, err := review.DecodeStart(other); !errors.Is(err, core.ErrInvalid) {
		t.Errorf("another purpose: %v, want ErrInvalid", err)
	}
	other.Payload = nil
	if _, err := review.DecodeStart(other); !errors.Is(err, core.ErrInvalid) {
		t.Errorf("no payload: %v, want ErrInvalid", err)
	}
}
