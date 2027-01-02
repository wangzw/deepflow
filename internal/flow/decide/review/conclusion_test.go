package review_test

import (
	"errors"
	"slices"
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
	project ids.ProjectID    = "0190a0b2-0000-7000-8000-000000000e01"
	unit    ids.ItemID       = "0190a0b2-0000-7000-8000-000000000e02"
	task    ids.ItemID       = "0190a0b2-0000-7000-8000-000000000e03"
	session ids.SessionID    = "0190a0b2-0000-7000-8000-000000000e04"
	runID   ids.RunID        = "0190a0b2-0000-7000-8000-000000000e05"
	other   ids.SubmissionID = "0190a0b2-0000-7000-8000-000000000e06"
)

var now = time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)

const (
	rowOwn  = "design-flow#评审中|评审的结论"
	rowLate = "design-flow#迟到或重复的输入|评审的结论"
)

func rules(t *testing.T) *core.Rules {
	t.Helper()
	r := &core.Rules{}
	if err := review.Register(r); err != nil {
		t.Fatalf("Register: %v", err)
	}
	return r
}

// inReview returns a snapshot with a unit in review whose valid submission
// has commits and whose plan was handed; edits change the unit.
func inReview(limit int, edits ...coretest.UnitEdit) *core.Snapshot {
	edit := func(u *core.UnitView) {
		u.Ledger.Submissions = []port.Submission{{ID: coretest.Submission, PlanVersion: 1, Commits: &port.CommitRange{Base: "a", Tip: "b"}}}
	}
	return coretest.NewSnapshot(project, now,
		coretest.WithProjectView(func(p *core.ProjectView) { p.Policy.Loops.ReviewReturns = limit }),
		coretest.WithTask(task, flow.TaskAwaitingUnits),
		coretest.WithUnit(unit, flow.UnitInReview, append([]coretest.UnitEdit{coretest.OfTask(task), edit}, edits...)...),
	)
}

func withoutCommits(u *core.UnitView) { u.Ledger.Submissions[0].Commits = nil }

func conclusion(r kinds.Result) core.Input {
	return coretest.Run(project, now, runID, session, coretest.Submission, r)
}

func approval() core.Input {
	return conclusion(&kinds.ReviewerApprove{Submission: coretest.Submission})
}

func returnOf(owners ...kinds.IssueOwner) core.Input {
	var issues []kinds.Issue
	for i, o := range owners {
		issues = append(issues, kinds.Issue{ID: string(rune('a' + i)), Owner: o, Text: "text " + string(rune('a'+i))})
	}
	return conclusion(&kinds.ReviewerReturn{Submission: coretest.Submission, Issues: issues})
}

// decideAt runs the rule of the conclusion in the unit's state and checks
// that the plan is valid and is an application of the row.
func decideAt(t *testing.T, s *core.Snapshot, in core.Input, row string) core.Plan {
	t.Helper()
	state, err := s.UnitState(unit)
	if err != nil {
		t.Fatalf("UnitState: %v", err)
	}
	e, ok := rules(t).Units.Lookup("评审的结论", state)
	if !ok || e.Rule == nil {
		t.Fatalf("no rule for the conclusion in %s", state)
	}
	p := e.Rule(s, in, core.ObjectRef{Kind: core.ObjectUnit, ID: string(unit)})
	if err := p.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if p.Row != row || p.Verdict != core.VerdictApply {
		t.Fatalf("plan is %s of %q, want an application of %q", p.Verdict, p.Row, row)
	}
	return p
}

// resolve applies the plan's bound writes with fake results, ledger write i
// giving hold-i and pending-i, and returns the ledger writes in the order
// the line applies them and the flow writes, the bound ones first.
func resolve(t *testing.T, p core.Plan) (ledger []port.LedgerWrite, flows []core.FlowWrite) {
	t.Helper()
	var results []port.WriteResult
	write := func(w port.LedgerWrite) {
		n := string(rune('0' + len(results)))
		results = append(results, port.WriteResult{Hold: port.HoldID("hold-" + n), Pending: ids.PendingID("pending-" + n)})
		ledger = append(ledger, w)
	}
	next := 0
	for i, w := range p.Ledger {
		write(w)
		for ; next < len(p.Bound) && p.Bound[next].After == i; next++ {
			b := p.Bound[next]
			if b.Ledger != nil {
				w, err := b.Ledger(results)
				if err != nil {
					t.Fatalf("bound ledger write: %v", err)
				}
				write(w)
				continue
			}
			w, err := b.Flow(results)
			if err != nil {
				t.Fatalf("bound flow write: %v", err)
			}
			flows = append(flows, w)
		}
	}
	return ledger, append(flows, p.Flow...)
}

// checkEndAction checks that the plan's one action ends the review session.
func checkEndAction(t *testing.T, p core.Plan) {
	t.Helper()
	want := core.EndSessionAction(project, session)
	if len(p.Actions) != 1 || p.Actions[0].Kind != core.ActionEndSession || p.Actions[0].Key != want.Key || p.Actions[0].Object != want.Object {
		t.Errorf("actions = %+v, want the end of session %s", p.Actions, session)
	}
}

// checkEnds checks that the plan's one action ends the review session, and
// that the plan writes the unit's engine record once, naming the session as
// the one whose conclusion was processed.
func checkEnds(t *testing.T, p core.Plan) {
	t.Helper()
	checkEndAction(t, p)
	_, flows := resolve(t, p)
	var records []core.EngineRecordWrite
	for _, w := range flows {
		if e, ok := w.(core.EngineRecordWrite); ok && e.Unit == unit {
			records = append(records, e)
		}
	}
	if len(records) != 1 || records[0].Record.Concluded != session || records[0].Ended {
		t.Errorf("engine record writes %+v, want one naming session %s as concluded", records, session)
	}
}

func event[T port.EventPayload](t *testing.T, w port.LedgerWrite) T {
	t.Helper()
	e, ok := w.(port.RecordEvent)
	if !ok {
		t.Fatalf("write %+v is not an event", w)
	}
	v, ok := e.Payload.(T)
	if !ok || e.Item != unit {
		t.Fatalf("event %+v is not the wanted kind on the unit", e)
	}
	return v
}

func mailbox(w core.FlowWrite) (core.MailboxWrite, bool) {
	m, ok := w.(core.MailboxWrite)
	return m, ok
}

func checkMailbox(t *testing.T, w core.FlowWrite, kind flow.MailboxKind) {
	t.Helper()
	m, ok := mailbox(w)
	if !ok || m.Task != task || m.Removed || m.Entry.Kind != kind || len(m.Entry.Units) != 1 || m.Entry.Units[0] != unit || !m.Entry.Since.Equal(now) {
		t.Errorf("flow write %+v, want a %s entry of the task's mailbox naming the unit", w, kind)
	}
}

func checkQueue(t *testing.T, w core.FlowWrite, origin flow.QueueOrigin) {
	t.Helper()
	q, ok := w.(core.QueueWrite)
	if !ok || q.Task != task || q.Removed || q.Entry.Origin != origin || len(q.Entry.Units) != 1 || q.Entry.Units[0] != unit || !q.Entry.Since.Equal(now) {
		t.Errorf("flow write %+v, want a %s entry of the task's queue naming the unit", w, origin)
	}
}

func checkHold(t *testing.T, w port.LedgerWrite, reason flow.HoldReason) {
	t.Helper()
	h, ok := w.(port.PlaceHold)
	if !ok || h.Item != unit || h.Reason != string(reason) {
		t.Errorf("ledger write %+v, want a %s hold on the unit", w, reason)
	}
}

// sameHoldMark reports whether a and b have the same fields, the credential
// lists compared by their elements.
func sameHoldMark(a, b core.HoldMark) bool {
	return a.Report == b.Report && a.ReReview == b.ReReview && a.Loop == b.Loop && slices.Equal(a.Credentials, b.Credentials)
}

// TestReviewApprove checks an approval of a submission with commits whose
// plan was handed: the approval and a mailbox entry, no hold.
func TestReviewApprove(t *testing.T) {
	p := decideAt(t, inReview(3), approval(), rowOwn)
	ledger, flows := resolve(t, p)
	if len(ledger) != 1 {
		t.Fatalf("%d ledger writes, want the approval only: %+v", len(ledger), ledger)
	}
	if a := event[port.Approved](t, ledger[0]); a.Submission != coretest.Submission {
		t.Errorf("approved %s, want %s", a.Submission, coretest.Submission)
	}
	if len(flows) != 2 {
		t.Fatalf("%d flow writes, want the mailbox entry and the engine record: %+v", len(flows), flows)
	}
	checkMailbox(t, flows[0], flow.MailboxApproved)
	checkEnds(t, p)
}

// TestReviewApproveUncomparedPlan checks that an approval while the current
// plan version was not handed to the engineer also holds the unit for the
// re-review, and that the hold carries no re-review mark.
func TestReviewApproveUncomparedPlan(t *testing.T) {
	newVersion := func(u *core.UnitView) {
		u.Ledger.Current = 2
		u.Ledger.Versions = append(u.Ledger.Versions, port.PlanVersion{Version: 2, State: port.PlanVersionStateCurrent})
	}
	p := decideAt(t, inReview(3, newVersion), approval(), rowOwn)
	ledger, flows := resolve(t, p)
	if len(ledger) != 2 {
		t.Fatalf("%d ledger writes, want the approval and the hold: %+v", len(ledger), ledger)
	}
	event[port.Approved](t, ledger[0])
	checkHold(t, ledger[1], flow.HoldAwaitingReReview)
	if len(flows) != 2 {
		t.Fatalf("%d flow writes, want the mailbox entry and the engine record: %+v", len(flows), flows)
	}
	checkMailbox(t, flows[0], flow.MailboxApproved)
	checkEnds(t, p)
}

// TestReviewApproveWithoutCommits checks that a unit without commits ends
// with its approval, and that a plan version not yet handed, not yet
// current, or failed and newer than the current one is put in the
// architect's queue, while a failed version the current one replaced is
// not.
func TestReviewApproveWithoutCommits(t *testing.T) {
	for _, tc := range []struct {
		name  string
		edits []coretest.UnitEdit
		queue bool
	}{
		{"plan compared", []coretest.UnitEdit{withoutCommits}, false},
		{"current version not handed", []coretest.UnitEdit{withoutCommits, func(u *core.UnitView) {
			u.Ledger.Current = 2
			u.Ledger.Versions = append(u.Ledger.Versions, port.PlanVersion{Version: 2, State: port.PlanVersionStateCurrent})
		}}, true},
		{"version not yet current", []coretest.UnitEdit{withoutCommits, func(u *core.UnitView) {
			u.Ledger.Versions = append(u.Ledger.Versions, port.PlanVersion{Version: 2, State: port.PlanVersionStatePending})
		}}, true},
		{"newer version failed", []coretest.UnitEdit{withoutCommits, func(u *core.UnitView) {
			u.Ledger.Versions = append(u.Ledger.Versions, port.PlanVersion{Version: 2, State: port.PlanVersionStateFailed})
		}}, true},
		{"failed version replaced", []coretest.UnitEdit{withoutCommits, func(u *core.UnitView) {
			u.Ledger.Current, u.Flow.Engine.HandedPlanVersion = 2, 2
			u.Ledger.Versions = []port.PlanVersion{{Version: 1, State: port.PlanVersionStateFailed}, {Version: 2, State: port.PlanVersionStateCurrent}}
		}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := decideAt(t, inReview(3, tc.edits...), approval(), rowOwn)
			ledger, flows := resolve(t, p)
			if len(ledger) != 2 {
				t.Fatalf("%d ledger writes, want the approval and the completion: %+v", len(ledger), ledger)
			}
			event[port.Approved](t, ledger[0])
			event[port.Completed](t, ledger[1])
			want := 2
			if tc.queue {
				want = 3
			}
			if len(flows) != want {
				t.Fatalf("%d flow writes, want %d: %+v", len(flows), want, flows)
			}
			checkMailbox(t, flows[0], flow.MailboxApproved)
			if tc.queue {
				checkQueue(t, flows[1], flow.OriginEndedWithOpenPlan)
			}
			checkEnds(t, p)
		})
	}
}

func checkReturned(t *testing.T, w port.LedgerWrite, owners []port.IssueOwner) {
	t.Helper()
	r := event[port.Returned](t, w)
	if r.Submission != coretest.Submission || r.ReturnKind != port.ReturnKindReview || len(r.Issues) != len(owners) {
		t.Fatalf("returned = %+v, want a review return of the submission with %d issues", r, len(owners))
	}
	for i, is := range r.Issues {
		if is.Owner != owners[i] || is.ID != string(rune('a'+i)) || is.Text == "" {
			t.Errorf("issue %d = %+v, want owner %s", i, is, owners[i])
		}
	}
}

// TestReviewReturnImplementation checks that a return whose issues are all
// implementation issues goes to the engineer and to the mailbox, with no
// hold and no queue entry.
func TestReviewReturnImplementation(t *testing.T) {
	p := decideAt(t, inReview(3), returnOf(kinds.IssueOwnerImplementation, kinds.IssueOwnerImplementation), rowOwn)
	ledger, flows := resolve(t, p)
	if len(ledger) != 1 {
		t.Fatalf("%d ledger writes, want the return only: %+v", len(ledger), ledger)
	}
	checkReturned(t, ledger[0], []port.IssueOwner{port.IssueOwnerImplementation, port.IssueOwnerImplementation})
	if len(flows) != 3 {
		t.Fatalf("%d flow writes, want the mailbox entry, the issue list and the engine record: %+v", len(flows), flows)
	}
	checkMailbox(t, flows[0], flow.MailboxReturned)
	it, ok := flows[1].(core.EngineerItemWrite)
	if !ok || it.Unit != unit || it.Removed || it.Item.Kind != flow.EngineerItemIssueList || !it.Item.Since.Equal(now) {
		t.Errorf("flow write %+v, want the issue list for the engineer", flows[1])
	}
	checkEnds(t, p)
}

// TestReviewReturnPlanIssues checks that a return with an issue of the plan
// or of other units holds the unit for the architect and queues it, and
// that nothing goes to the engineer or the mailbox.
func TestReviewReturnPlanIssues(t *testing.T) {
	for _, tc := range []struct {
		name   string
		owners []kinds.IssueOwner
		want   []port.IssueOwner
	}{
		{"mixed", []kinds.IssueOwner{kinds.IssueOwnerImplementation, kinds.IssueOwnerPlan}, []port.IssueOwner{port.IssueOwnerImplementation, port.IssueOwnerPlan}},
		{"other units", []kinds.IssueOwner{kinds.IssueOwnerOtherUnits}, []port.IssueOwner{port.IssueOwnerOtherUnits}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := decideAt(t, inReview(3), returnOf(tc.owners...), rowOwn)
			ledger, flows := resolve(t, p)
			if len(ledger) != 2 {
				t.Fatalf("%d ledger writes, want the return and the hold: %+v", len(ledger), ledger)
			}
			checkReturned(t, ledger[0], tc.want)
			checkHold(t, ledger[1], flow.HoldAwaitingArchitect)
			if h := ledger[1].(port.PlaceHold); h.Awaiting != (port.HoldAwaiting{}) {
				t.Errorf("hold awaits %+v, want nothing yet", h.Awaiting)
			}
			if len(flows) != 2 {
				t.Fatalf("%d flow writes, want the queue entry and the engine record: %+v", len(flows), flows)
			}
			checkQueue(t, flows[0], flow.OriginReviewPlanIssues)
			checkEnds(t, p)
		})
	}
}

func returned(at time.Duration) port.Return {
	return port.Return{Submission: coretest.Submission, At: now.Add(at), Kind: port.ReturnKindReview}
}

func limitHold(id string, released time.Duration) port.Hold {
	at := now.Add(released)
	return port.Hold{ID: port.HoldID(id), Reason: string(flow.HoldIterationLimit), ReleasedAt: &at}
}

// TestReviewReturnAtLimit checks the return that brings the returns since
// the loop last reached its limit to the policy's limit: only the limit's
// writes replace the hold and the queue entry; returns before the last
// release of the limit do not count; the second limit goes to the user.
func TestReviewReturnAtLimit(t *testing.T) {
	twoReturns := func(u *core.UnitView) {
		u.Ledger.Returns = []port.Return{returned(-2 * time.Hour), returned(-time.Hour)}
	}
	t.Run("first limit", func(t *testing.T) {
		p := decideAt(t, inReview(3, twoReturns), returnOf(kinds.IssueOwnerPlan), rowOwn)
		ledger, flows := resolve(t, p)
		if len(ledger) != 2 {
			t.Fatalf("%d ledger writes, want the return and the limit hold: %+v", len(ledger), ledger)
		}
		checkReturned(t, ledger[0], []port.IssueOwner{port.IssueOwnerPlan})
		checkHold(t, ledger[1], flow.HoldIterationLimit)
		if len(flows) != 2 {
			t.Fatalf("%d flow writes, want the mark and the limit's queue entry: %+v", len(flows), flows)
		}
		rec, ok := flows[0].(core.EngineRecordWrite)
		if !ok || !sameHoldMark(rec.Record.Holds["hold-1"], core.HoldMark{Loop: core.LoopReviewReturns}) {
			t.Errorf("flow write %+v, want the mark of the review-return loop on the limit hold", flows[0])
		}
		checkQueue(t, flows[1], flow.OriginIterationLimit)
		checkEnds(t, p)
	})
	t.Run("implementation issues", func(t *testing.T) {
		p := decideAt(t, inReview(3, twoReturns), returnOf(kinds.IssueOwnerImplementation), rowOwn)
		ledger, flows := resolve(t, p)
		if len(ledger) != 2 || len(flows) != 4 {
			t.Fatalf("%d ledger and %d flow writes, want the return and the limit hold, the issues for the engineer and the limit's writes", len(ledger), len(flows))
		}
		checkHold(t, ledger[1], flow.HoldIterationLimit)
		checkMailbox(t, flows[1], flow.MailboxReturned)
	})
	t.Run("below the limit", func(t *testing.T) {
		p := decideAt(t, inReview(4, twoReturns), returnOf(kinds.IssueOwnerPlan), rowOwn)
		ledger, _ := resolve(t, p)
		checkHold(t, ledger[1], flow.HoldAwaitingArchitect)
	})
	t.Run("returns before the last release do not count", func(t *testing.T) {
		released := func(u *core.UnitView) {
			twoReturns(u)
			u.Ledger.Holds = []port.Hold{limitHold("old", -30*time.Minute)}
			u.Flow.Engine.Holds = map[port.HoldID]core.HoldMark{"old": {Loop: core.LoopReviewReturns}}
		}
		p := decideAt(t, inReview(3, released), returnOf(kinds.IssueOwnerPlan), rowOwn)
		ledger, _ := resolve(t, p)
		checkHold(t, ledger[1], flow.HoldAwaitingArchitect)
	})
	t.Run("second limit", func(t *testing.T) {
		again := func(u *core.UnitView) {
			u.Ledger.Returns = []port.Return{returned(-3 * time.Hour), returned(-2 * time.Hour), returned(-time.Hour)}
			u.Ledger.Holds = []port.Hold{limitHold("old", -150*time.Minute)}
			u.Flow.Engine.Holds = map[port.HoldID]core.HoldMark{"old": {Loop: core.LoopReviewReturns}}
		}
		p := decideAt(t, inReview(3, again), returnOf(kinds.IssueOwnerPlan), rowOwn)
		ledger, flows := resolve(t, p)
		if len(ledger) != 3 {
			t.Fatalf("%d ledger writes, want the return, the pending item and the hold: %+v", len(ledger), ledger)
		}
		if pd, ok := ledger[1].(port.RaisePending); !ok || pd.Subject.Item != unit {
			t.Errorf("ledger write %+v, want a pending item about the unit", ledger[1])
		}
		h, ok := ledger[2].(port.PlaceHold)
		if !ok || h.Reason != string(flow.HoldIterationLimit) || h.Awaiting.Pending != "pending-1" {
			t.Errorf("ledger write %+v, want a limit hold awaiting the pending item", ledger[2])
		}
		if len(flows) != 1 {
			t.Errorf("%d flow writes, want the mark only: %+v", len(flows), flows)
		}
	})
}

// TestReviewVoidSubmission checks that a conclusion about a submission that
// is no longer the unit's valid one registers nothing, ends the session and
// records it as concluded.
func TestReviewVoidSubmission(t *testing.T) {
	in := coretest.Run(project, now, runID, session, other, &kinds.ReviewerApprove{Submission: other})
	p := decideAt(t, inReview(3), in, rowOwn)
	if len(p.Ledger)+len(p.Bound) != 0 || len(p.Flow) != 1 {
		t.Errorf("plan writes %+v, want the engine record only", p)
	}
	checkEnds(t, p)
}

// TestReviewLateEndsSession checks that a conclusion reaching a unit that is
// not in review ends the session and changes nothing but the record of the
// concluded session, not even that for a unit that has ended, and that one
// reaching a unit that was never submitted is a cell that cannot occur.
func TestReviewLateEndsSession(t *testing.T) {
	for _, state := range []flow.UnitState{
		flow.UnitImplementing, flow.UnitApproved, flow.UnitOnTrain, flow.UnitHandlingTrainReport, flow.UnitEnded,
	} {
		t.Run(string(state), func(t *testing.T) {
			s := coretest.NewSnapshot(project, now, coretest.WithTask(task, flow.TaskAwaitingUnits), coretest.WithUnit(unit, state, coretest.OfTask(task)))
			p := decideAt(t, s, approval(), rowLate)
			if state == flow.UnitEnded {
				if len(p.Ledger)+len(p.Flow)+len(p.Bound) != 0 {
					t.Errorf("plan writes %+v, want none", p)
				}
				checkEndAction(t, p)
			} else {
				if len(p.Ledger)+len(p.Bound) != 0 || len(p.Flow) != 1 {
					t.Errorf("plan writes %+v, want the engine record only", p)
				}
				checkEnds(t, p)
			}
			e, _ := rules(t).Units.Lookup("评审的结论", state)
			if e.Where != core.WhereLate {
				t.Errorf("designation %s, want late", e.Where)
			}
		})
	}
	for _, state := range []flow.UnitState{flow.UnitAwaitingPlan, flow.UnitPlanPending, flow.UnitAwaitingStart} {
		e, ok := rules(t).Units.Lookup("评审的结论", state)
		if !ok || e.Where != core.WhereImpossible || e.Rule != nil || e.Row != "design-flow#不会出现的输入|评审的结论" {
			t.Errorf("%s: entry %+v, want an impossible cell of the row that cannot occur", state, e)
		}
	}
}

// TestRegisterTwice checks that the rows register once.
func TestRegisterTwice(t *testing.T) {
	r := rules(t)
	if err := review.Register(r); !errors.Is(err, core.ErrDuplicate) {
		t.Errorf("second Register = %v, want ErrDuplicate", err)
	}
	// 9 of the review's conclusion, 8 of the re-review's, 9 of the
	// collation's and 19 of the look and its timer.
	if n := len(r.Units.Cells()); n != 45 {
		t.Errorf("%d cells registered, want 45", n)
	}
}
