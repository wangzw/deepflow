package review_test

import (
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/review"
	taskrules "github.com/wangzw/deepflow/internal/flow/decide/task"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	rowIssues   = "design-flow#交给 architect 的事和它的结论|评审或重审指出的计划或设计问题"
	holdArch    = port.HoldID("hold-arch")
	archRun     = ids.RunID("0190a0b2-0000-7000-8000-000000000e11")
	archSession = ids.SessionID("0190a0b2-0000-7000-8000-000000000e12")
	engSession  = ids.SessionID("0190a0b2-0000-7000-8000-000000000e13")
	engRun      = ids.RunID("0190a0b2-0000-7000-8000-000000000e14")
)

var (
	issuePlan  = port.ReviewIssue{ID: "p1", Owner: port.IssueOwnerPlan, Text: "the plan is short"}
	issueOther = port.ReviewIssue{ID: "o1", Owner: port.IssueOwnerOtherUnits, Text: "another unit owns it"}
	issueImpl  = port.ReviewIssue{ID: "i1", Owner: port.IssueOwnerImplementation, Text: "a bug"}
	submitted  = now.Add(-2 * time.Hour)
	// issuesEntry is the entry of the return in the architect's queue, taken
	// by the run whose conclusion the tests dispatch.
	issuesEntry = core.QueueEntry{No: 4, Origin: flow.OriginReviewPlanIssues, Units: []ids.ItemID{unit}, Since: now.Add(-time.Hour), Taken: archRun}
)

// returnedIssues is a unit that a review returned with issues, holding for
// the architect; open says which issues are still in force after the
// decisions of the conclusion were registered.
func returnedIssues(all, open []port.ReviewIssue, edits ...coretest.UnitEdit) *core.Snapshot {
	edit := func(u *core.UnitView) {
		u.Ledger.Submissions = []port.Submission{{
			ID: coretest.Submission, PlanVersion: 1, RegisteredAt: submitted,
			Commits: &port.CommitRange{Base: "a", Tip: "b"},
		}}
		u.Ledger.Returns = []port.Return{{
			Submission: coretest.Submission, At: now.Add(-time.Hour), Kind: port.ReturnKindReview, Issues: all,
		}}
		u.Ledger.OpenIssues = open
		u.Ledger.Holds = []port.Hold{{ID: holdArch, Item: unit, Reason: string(flow.HoldAwaitingArchitect)}}
	}
	return coretest.NewSnapshot(project, now,
		coretest.WithTask(task, flow.TaskAwaitingUnits, withIssuesEntry),
		coretest.WithUnit(unit, flow.UnitImplementing, append([]coretest.UnitEdit{coretest.OfTask(task), edit}, edits...)...),
	)
}

func withIssuesEntry(tv *core.TaskView) { tv.Queue = []core.QueueEntry{issuesEntry} }

func noCommits(u *core.UnitView) { u.Ledger.Submissions[0].Commits = nil }

func pendingVersion(u *core.UnitView) {
	u.Ledger.Versions = append(u.Ledger.Versions, port.PlanVersion{Version: 2, State: port.PlanVersionStatePending})
}

// engineerRan adds an engineer session of the unit whose latest run started
// at the given time.
func engineerRan(at time.Time) coretest.Option {
	return func(s *core.Snapshot) {
		obj := core.ObjectRef{Kind: core.ObjectUnit, ID: string(unit)}
		coretest.WithSession(engSession, port.SessionKindEngineer, obj)(s)
		coretest.WithSessionRun(engSession, engRun, func(r *core.RunView) { r.StartedAt = at; r.Ended = true })(s)
	}
}

// conclusionOn is the end of the architect's run that took issuesEntry,
// with its conclusion on it; edit changes the rest of the result.
func conclusionOn(edit func(*kinds.ArchitectResult), outcome kinds.Outcome, issues ...kinds.IssueDisposition) (core.Input, kinds.Conclusion) {
	a := &kinds.ArchitectResult{Conclusion: kinds.Conclusion{Matter: taskrules.MatterID(issuesEntry), Outcome: outcome, Issues: issues}}
	if edit != nil {
		edit(a)
	}
	return coretest.Run(project, now, archRun, archSession, "", a), a.Conclusion
}

// issuesRules returns the rules of this package and of the task, whose
// dispatcher takes the conclusion on a matter to the matter's rule.
func issuesRules(t *testing.T) *core.Rules {
	t.Helper()
	r := &core.Rules{}
	if err := review.Register(r); err != nil {
		t.Fatal(err)
	}
	if err := taskrules.Register(r); err != nil {
		t.Fatal(err)
	}
	return r
}

// dispatch runs in on the unit's cell of 对交办的事的结论 and checks that the
// plan is valid.
func dispatch(t *testing.T, s *core.Snapshot, in core.Input) core.Plan {
	t.Helper()
	state, err := s.UnitState(unit)
	if err != nil {
		t.Fatal(err)
	}
	e, ok := issuesRules(t).Units.Lookup("对交办的事的结论", state)
	if !ok {
		t.Fatalf("no rule for the conclusion in %s", state)
	}
	p := e.Rule(s, in, core.ObjectRef{Kind: core.ObjectUnit, ID: string(unit)})
	if err := p.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	return p
}

// entryWrites returns the plan's writes of issuesEntry.
func entryWrites(p core.Plan) []core.QueueWrite {
	var out []core.QueueWrite
	for _, w := range p.Flow {
		if q, ok := w.(core.QueueWrite); ok && q.Entry.No == issuesEntry.No {
			out = append(out, q)
		}
	}
	return out
}

// marked returns the runs the plan's task record marks as not concluding.
func marked(p core.Plan) []ids.RunID {
	for _, w := range p.Flow {
		if r, ok := w.(core.TaskRecordWrite); ok {
			return r.Unconcluded
		}
	}
	return nil
}

func reject(id string) kinds.IssueDisposition {
	return kinds.IssueDisposition{Issue: id, Disposition: kinds.DispositionReject}
}

func changePlan(id string) kinds.IssueDisposition {
	return kinds.IssueDisposition{Issue: id, Disposition: kinds.DispositionPlan}
}

// concluded dispatches the conclusion and checks that it is an application
// of the row that takes the entry out and marks no run.
func concluded(t *testing.T, s *core.Snapshot, outcome kinds.Outcome, issues ...kinds.IssueDisposition) core.Plan {
	t.Helper()
	return concludedWith(t, s, nil, outcome, issues...)
}

func concludedWith(t *testing.T, s *core.Snapshot, edit func(*kinds.ArchitectResult), outcome kinds.Outcome, issues ...kinds.IssueDisposition) core.Plan {
	t.Helper()
	in, _ := conclusionOn(edit, outcome, issues...)
	p := dispatch(t, s, in)
	if p.Row != rowIssues || p.Verdict != core.VerdictApply {
		t.Fatalf("plan is %s of %q (%+v), want an application of %q", p.Verdict, p.Row, p.Stall, rowIssues)
	}
	if w := entryWrites(p); len(w) != 1 || !w[0].Removed || len(marked(p)) != 0 {
		t.Fatalf("entry writes %+v, marked %v, want the entry taken out and no run marked", w, marked(p))
	}
	return p
}

// notConcluded checks that the dispatched conclusion hands the entry back to
// the run, marks the run and writes nothing else, the hold included, and
// returns what the matter's check says is missing.
func notConcluded(t *testing.T, s *core.Snapshot, outcome kinds.Outcome, issues ...kinds.IssueDisposition) string {
	t.Helper()
	in, c := conclusionOn(nil, outcome, issues...)
	p := dispatch(t, s, in)
	w := entryWrites(p)
	if len(w) != 1 || w[0].Removed || w[0].Entry.Taken != archRun || len(marked(p)) != 1 || marked(p)[0] != archRun {
		t.Errorf("entry writes %+v, marked %v, want the entry handed back to the run and the run marked", w, marked(p))
	}
	if len(p.Ledger)+len(p.Bound)+len(p.Actions) != 0 || len(engineerItems(p)) != 0 || engineCheck(p) != nil {
		t.Errorf("a conclusion that does not conclude writes %+v", p)
	}
	m, ok := issuesRules(t).Matters.Lookup(flow.OriginReviewPlanIssues)
	if !ok || m.Check == nil {
		t.Fatal("review-plan-issues has no check")
	}
	_, missing := m.Check(s, in, task, issuesEntry, c)
	if missing == "" {
		t.Errorf("the check finds nothing missing in %+v", c)
	}
	return missing
}

// others returns the plan's flow writes besides those of issuesEntry and
// the task record.
func others(p core.Plan) []core.FlowWrite {
	var out []core.FlowWrite
	for _, w := range p.Flow {
		switch w := w.(type) {
		case core.QueueWrite:
			if w.Entry.No == issuesEntry.No {
				continue
			}
		case core.TaskRecordWrite:
			continue
		}
		out = append(out, w)
	}
	return out
}

func holdWrites(p core.Plan) (updates []port.UpdateHold, releases []port.ReleaseHold) {
	for _, w := range p.Ledger {
		switch w := w.(type) {
		case port.UpdateHold:
			updates = append(updates, w)
		case port.ReleaseHold:
			releases = append(releases, w)
		}
	}
	return updates, releases
}

func releases(p core.Plan) bool {
	for _, w := range p.Ledger {
		if r, ok := w.(port.ReleaseHold); ok && r.Hold == holdArch {
			return true
		}
	}
	return false
}

func engineCheck(p core.Plan) *core.EngineCheck {
	for _, w := range p.Flow {
		if r, ok := w.(core.EngineRecordWrite); ok {
			return r.Record.EngineCheck
		}
	}
	return nil
}

func engineerItems(p core.Plan) []flow.EngineerItemKind {
	var kinds []flow.EngineerItemKind
	for _, w := range p.Flow {
		if i, ok := w.(core.EngineerItemWrite); ok && i.Unit == unit && !i.Removed {
			kinds = append(kinds, i.Item.Kind)
		}
	}
	return kinds
}

func events(p core.Plan) (approved *port.Approved, completed bool) {
	for _, w := range p.Ledger {
		e, ok := w.(port.RecordEvent)
		if !ok {
			continue
		}
		switch x := e.Payload.(type) {
		case port.Approved:
			approved = &x
		case port.Completed:
			completed = true
		}
	}
	return approved, completed
}

func checkItems(t *testing.T, p core.Plan, want ...flow.EngineerItemKind) {
	t.Helper()
	got := engineerItems(p)
	if len(got) != len(want) {
		t.Fatalf("engineer items = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("engineer items = %v, want %v", got, want)
		}
	}
}

// TestIssuesConcludedAllRejected checks the architect rejecting every issue
// of the return: the hold is released now and, the list being empty, the
// unit with commits gets the check of the engine.
func TestIssuesConcludedAllRejected(t *testing.T) {
	all := []port.ReviewIssue{issuePlan, issueOther}
	t.Run("with commits", func(t *testing.T) {
		p := concluded(t, returnedIssues(all, nil), kinds.OutcomeDisposeIssues, reject("p1"), reject("o1"))
		if !releases(p) {
			t.Errorf("ledger writes %+v do not release the hold for the architect", p.Ledger)
		}
		ec := engineCheck(p)
		if ec == nil || ec.Submission != coretest.Submission || !ec.At.Equal(now) {
			t.Errorf("engine check = %+v, want one of the submission at %v", ec, now)
		}
		if a, done := events(p); a != nil || done {
			t.Errorf("approved %+v or completed %v: the check registers the approval", a, done)
		}
		checkItems(t, p)
	})
	t.Run("implementation issue left", func(t *testing.T) {
		p := concluded(t, returnedIssues(append(all, issueImpl), []port.ReviewIssue{issueImpl}),
			kinds.OutcomeDisposeIssues, reject("p1"), reject("o1"))
		if !releases(p) || engineCheck(p) != nil {
			t.Errorf("plan %+v: want the hold released and no check while an issue is left", p)
		}
		checkItems(t, p, flow.EngineerItemIssueList, flow.EngineerItemArchitectConclusion)
	})
	t.Run("re-review return handed to train", func(t *testing.T) {
		mark := func(u *core.UnitView) {
			u.Flow.Engine.Holds = map[port.HoldID]core.HoldMark{holdArch: {ReReview: true}}
			u.Flow.Train = &core.TrainRecord{Rework: true, Worktree: core.WorktreeWithTrain}
			u.Ledger.OnTrain = true
		}
		p := concluded(t, returnedIssues(all, nil, mark), kinds.OutcomeDisposeIssues, reject("p1"), reject("o1"))
		if !releases(p) || engineCheck(p) == nil {
			t.Errorf("plan %+v: want the hold released and the check recorded for #95's row to run after the unboarding", p)
		}
		if a, done := events(p); a != nil || done {
			t.Errorf("approved %+v or completed %v", a, done)
		}
	})
	t.Run("re-review return, new version not handed", func(t *testing.T) {
		mark := func(u *core.UnitView) {
			u.Flow.Engine.Holds = map[port.HoldID]core.HoldMark{holdArch: {ReReview: true}}
			u.Ledger.Current = 2
			u.Ledger.Versions = append(u.Ledger.Versions, port.PlanVersion{Version: 2, State: port.PlanVersionStateCurrent})
		}
		p := concluded(t, returnedIssues(all, nil, mark), kinds.OutcomeDisposeIssues, reject("p1"), reject("o1"))
		if engineCheck(p) != nil {
			t.Errorf("engine check %+v: a new version is current, so no check", engineCheck(p))
		}
		checkItems(t, p, flow.EngineerItemArchitectConclusion)
	})
	t.Run("rejected earlier", func(t *testing.T) {
		p := concluded(t, returnedIssues(all, nil), kinds.OutcomeDisposeIssues, reject("p1"))
		if !releases(p) || engineCheck(p) == nil {
			t.Errorf("plan %+v: an issue no longer open needs no disposition", p)
		}
	})
}

// TestIssuesConcludedPlanChange checks a plan disposition: the hold waits
// for the change instead of being released and the engineer gets the issues
// and the conclusion.
func TestIssuesConcludedPlanChange(t *testing.T) {
	all := []port.ReviewIssue{issuePlan, issueOther}
	s := returnedIssues(all, []port.ReviewIssue{issuePlan}, pendingVersion)
	p := concluded(t, s, kinds.OutcomeDisposeIssues, changePlan("p1"), reject("o1"))
	if releases(p) {
		t.Errorf("ledger writes %+v release the hold that waits for the plan change", p.Ledger)
	}
	var update *port.UpdateHold
	for _, w := range p.Ledger {
		if u, ok := w.(port.UpdateHold); ok {
			update = &u
		}
	}
	if update == nil || update.Hold != holdArch || update.Awaiting.Change != core.PlanChanges([]ids.ItemID{unit}) {
		t.Errorf("update = %+v, want the hold waiting for the unit's plan change", update)
	}
	if engineCheck(p) != nil {
		t.Errorf("engine check %+v while an issue is left", engineCheck(p))
	}
	checkItems(t, p, flow.EngineerItemIssueList, flow.EngineerItemArchitectConclusion)
}

// TestIssuesConcludedPlanChangeFailed checks that a new version answers a
// plan disposition though the check of the same result marked it failed:
// the change has not settled, so the hold waits for it; a failed version
// that the current one replaced answers nothing.
func TestIssuesConcludedPlanChangeFailed(t *testing.T) {
	all := []port.ReviewIssue{issuePlan, issueOther}
	failed := func(u *core.UnitView) {
		u.Ledger.Versions = append(u.Ledger.Versions, port.PlanVersion{Version: 2, State: port.PlanVersionStateFailed})
	}
	p := concluded(t, returnedIssues(all, []port.ReviewIssue{issuePlan}, failed), kinds.OutcomeDisposeIssues, changePlan("p1"), reject("o1"))
	var updates []port.UpdateHold
	for _, w := range p.Ledger {
		if u, ok := w.(port.UpdateHold); ok {
			updates = append(updates, u)
		}
	}
	if releases(p) || len(updates) != 1 || updates[0].Hold != holdArch || updates[0].Awaiting.Change != core.PlanChanges([]ids.ItemID{unit}) {
		t.Errorf("ledger writes %+v, want the hold waiting for the unit's plan change", p.Ledger)
	}
	checkItems(t, p, flow.EngineerItemIssueList, flow.EngineerItemArchitectConclusion)
	replaced := func(u *core.UnitView) {
		u.Ledger.Current = 2
		u.Ledger.Versions = []port.PlanVersion{{Version: 1, State: port.PlanVersionStateFailed}, {Version: 2, State: port.PlanVersionStateCurrent}}
	}
	if m := notConcluded(t, returnedIssues(all, []port.ReviewIssue{issuePlan}, replaced), kinds.OutcomeDisposeIssues, changePlan("p1"), reject("o1")); !strings.Contains(m, "p1") {
		t.Errorf("text %q does not name the issue", m)
	}
}

// TestIssuesConcludedWithoutCommits checks a unit without commits whose
// engineer has not run since the submission: the approval and the end.
func TestIssuesConcludedWithoutCommits(t *testing.T) {
	all := []port.ReviewIssue{issuePlan}
	s := returnedIssues(all, nil, noCommits)
	p := concluded(t, s, kinds.OutcomeDisposeIssues, reject("p1"))
	a, done := events(p)
	if a == nil || a.Submission != coretest.Submission || !done {
		t.Errorf("approved %+v, completed %v, want the approval of the submission and the end", a, done)
	}
	if !releases(p) || engineCheck(p) != nil {
		t.Errorf("plan %+v: want the hold released and no check", p)
	}
	checkItems(t, p)

	s = returnedIssues(all, nil, noCommits)
	engineerRan(submitted.Add(-time.Minute))(s)
	p = concluded(t, s, kinds.OutcomeDisposeIssues, reject("p1"))
	if a, done := events(p); a == nil || !done {
		t.Errorf("a run before the submission must not count: approved %+v, completed %v", a, done)
	}
}

// TestIssuesConcludedWithoutCommitsEnd checks what the end of an approved
// unit without commits puts before the architect: a unit ending while a
// plan is pending, failed and newer than the current one, or current but
// never handed is queued as ended with an open plan, as the review's
// approval does, and no mailbox entry is added because the architect
// concluded the matter itself.
func TestIssuesConcludedWithoutCommitsEnd(t *testing.T) {
	all := []port.ReviewIssue{issuePlan}
	for _, tc := range []struct {
		name  string
		edits []coretest.UnitEdit
		queue bool
	}{
		{"plan compared", []coretest.UnitEdit{noCommits}, false},
		{"current version not handed", []coretest.UnitEdit{noCommits, func(u *core.UnitView) {
			u.Ledger.Current = 2
			u.Ledger.Versions = append(u.Ledger.Versions, port.PlanVersion{Version: 2, State: port.PlanVersionStateCurrent})
		}}, true},
		{"version not yet current", []coretest.UnitEdit{noCommits, pendingVersion}, true},
		{"newer version failed", []coretest.UnitEdit{noCommits, func(u *core.UnitView) {
			u.Ledger.Versions = append(u.Ledger.Versions, port.PlanVersion{Version: 2, State: port.PlanVersionStateFailed})
		}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := concluded(t, returnedIssues(all, nil, tc.edits...), kinds.OutcomeDisposeIssues, reject("p1"))
			if _, done := events(p); !done {
				t.Fatalf("plan %+v does not end the unit", p)
			}
			want := 0
			if tc.queue {
				want = 1
			}
			if o := others(p); len(o) != want {
				t.Fatalf("%d flow writes, want %d: %+v", len(o), want, o)
			}
			if tc.queue {
				checkQueue(t, others(p)[0], flow.OriginEndedWithOpenPlan)
			}
		})
	}
}

// TestIssuesConcludedEngineerRan checks a unit without commits whose
// engineer ran after the submission: no approval, the conclusion goes to it.
func TestIssuesConcludedEngineerRan(t *testing.T) {
	s := returnedIssues([]port.ReviewIssue{issuePlan}, nil, noCommits)
	engineerRan(submitted.Add(time.Minute))(s)
	p := concluded(t, s, kinds.OutcomeDisposeIssues, reject("p1"))
	if a, done := events(p); a != nil || done {
		t.Errorf("approved %+v or completed %v although the engineer ran", a, done)
	}
	if !releases(p) {
		t.Errorf("ledger writes %+v do not release the hold", p.Ledger)
	}
	checkItems(t, p, flow.EngineerItemArchitectConclusion)

	// A run in progress that started after the submission counts too.
	s = returnedIssues([]port.ReviewIssue{issuePlan}, nil, noCommits)
	obj := core.ObjectRef{Kind: core.ObjectUnit, ID: string(unit)}
	coretest.WithSession(engSession, port.SessionKindEngineer, obj)(s)
	coretest.WithSessionRun(engSession, engRun, func(r *core.RunView) { r.StartedAt = submitted.Add(time.Minute) })(s)
	p = concluded(t, s, kinds.OutcomeDisposeIssues, reject("p1"))
	checkItems(t, p, flow.EngineerItemArchitectConclusion)

	// A run of another role does not.
	s = returnedIssues([]port.ReviewIssue{issuePlan}, nil, noCommits)
	coretest.WithSession(engSession, port.SessionKindReviewer, obj)(s)
	coretest.WithSessionRun(engSession, engRun, func(r *core.RunView) { r.StartedAt = submitted.Add(time.Minute) })(s)
	p = concluded(t, s, kinds.OutcomeDisposeIssues, reject("p1"))
	if a, _ := events(p); a == nil {
		t.Errorf("a review run must not stop the approval: %+v", p)
	}
}

// TestIssuesConcludedMissing checks the conclusions that do not conclude the
// entry and the cases that write nothing or only release the hold.
func TestIssuesConcludedMissing(t *testing.T) {
	all := []port.ReviewIssue{issuePlan, issueOther}
	open := all
	t.Run("no disposition for an open issue", func(t *testing.T) {
		if m := notConcluded(t, returnedIssues(all, []port.ReviewIssue{issueOther}), kinds.OutcomeDisposeIssues, reject("p1")); !strings.Contains(m, "o1") {
			t.Errorf("text %q does not name the issue", m)
		}
	})
	t.Run("rejected issue still open", func(t *testing.T) {
		if m := notConcluded(t, returnedIssues(all, []port.ReviewIssue{issueOther}), kinds.OutcomeDisposeIssues, reject("p1"), reject("o1")); !strings.Contains(m, "o1") {
			t.Errorf("text %q does not name the issue", m)
		}
	})
	t.Run("plan change without a new version", func(t *testing.T) {
		if m := notConcluded(t, returnedIssues(all, open), kinds.OutcomeDisposeIssues, changePlan("p1"), reject("o1")); !strings.Contains(m, "p1") {
			t.Errorf("text %q does not name the issue", m)
		}
	})
	t.Run("outcome that does not dispose", func(t *testing.T) {
		notConcluded(t, returnedIssues(all, open), kinds.OutcomeReply)
	})
	t.Run("cancel and resplit release the hold only", func(t *testing.T) {
		for _, o := range []kinds.Outcome{kinds.OutcomeCancel, kinds.OutcomeResplit} {
			p := concluded(t, returnedIssues(all, open), o)
			if !releases(p) || len(p.Ledger) != 1 || len(others(p)) != 0 || len(p.Actions) != 0 {
				t.Errorf("%s: plan %+v, want only the release of the hold", o, p)
			}
		}
	})
	t.Run("ended unit", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now,
			coretest.WithTask(task, flow.TaskAwaitingUnits, withIssuesEntry),
			coretest.WithUnit(unit, flow.UnitEnded, coretest.OfTask(task), func(u *core.UnitView) {
				u.Ledger.Holds = []port.Hold{{ID: holdArch, Item: unit, Reason: string(flow.HoldAwaitingArchitect)}}
			}),
		)
		in, _ := conclusionOn(nil, kinds.OutcomeDisposeIssues, reject("p1"))
		p := dispatch(t, s, in)
		if w := entryWrites(p); len(w) != 1 || !w[0].Removed || len(p.Ledger)+len(others(p))+len(p.Bound)+len(p.Actions) != 0 {
			t.Errorf("a unit that ended gets writes besides the entry's removal: %+v", p)
		}
	})
}

// TestIssuesConcludedWaitsForEarlierVersion checks a conclusion that changes
// the plan with the version an earlier result returned: this result carries
// no plan, and the hold still waits for the unit's change to settle.
func TestIssuesConcludedWaitsForEarlierVersion(t *testing.T) {
	s := returnedIssues([]port.ReviewIssue{issuePlan, issueOther}, []port.ReviewIssue{issuePlan}, pendingVersion)
	p := concluded(t, s, kinds.OutcomeDisposeIssues, changePlan("p1"), reject("o1"))
	upd, rel := holdWrites(p)
	if len(rel) != 0 || len(upd) != 1 || upd[0].Hold != holdArch || upd[0].Awaiting.Change != core.PlanChanges([]ids.ItemID{unit}) {
		t.Errorf("updates %+v, releases %+v, want the hold waiting for the unit's plan change", upd, rel)
	}
}

// TestIssuesConcludedRejectedWithPlanReleases checks a conclusion that
// rejects every issue while its result returns a plan: the conclusion
// changes no plan, so the hold is released now.
func TestIssuesConcludedRejectedWithPlanReleases(t *testing.T) {
	withPlan := func(a *kinds.ArchitectResult) { a.Plans = []kinds.PlanFile{{Unit: unit, Path: "plans/u.md"}} }
	p := concludedWith(t, returnedIssues([]port.ReviewIssue{issuePlan, issueOther}, nil), withPlan,
		kinds.OutcomeDisposeIssues, reject("p1"), reject("o1"))
	upd, rel := holdWrites(p)
	if len(upd) != 0 || len(rel) != 1 || rel[0].Hold != holdArch {
		t.Errorf("updates %+v, releases %+v, want the hold released now", upd, rel)
	}
}

// TestIssuesConcludedMissingKeepsHold checks a conclusion that leaves an
// open issue without a disposition: the entry goes back to the architect
// naming the issue, the run is marked and the hold stays.
func TestIssuesConcludedMissingKeepsHold(t *testing.T) {
	s := returnedIssues([]port.ReviewIssue{issuePlan, issueOther}, []port.ReviewIssue{issuePlan, issueOther}, pendingVersion)
	if m := notConcluded(t, s, kinds.OutcomeDisposeIssues, changePlan("p1")); !strings.Contains(m, "o1") {
		t.Errorf("text %q does not name the issue", m)
	}
}
