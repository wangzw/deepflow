package decisions

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/derive"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// The property tests run seeds 1 to derivedSeeds, each with derivedSteps
// random events and derivedSteps random corrections.
const (
	derivedSeeds = 20
	derivedSteps = 30
)

// TestDeleteEndingEventReopensItem checks the deletions the design describes:
// deleting a task's completed event makes it registered again and a work
// item's makes it started again; deleting a unit's approved event leaves its
// valid submission without a valid approval, so a dependency on the approval
// is no longer met; a deleted submitted event takes its submission out of the
// derivation.
func TestDeleteEndingEventReopensItem(t *testing.T) {
	f := newBook()
	taskDone := f.event(f.task("item-s"), ledger.Completed{})
	f.unit("item-v", f.task("item-t"))
	planVersion(f, "item-v", 1, true)
	f.event("item-v", ledger.Started{})
	submit(f, "item-v", "submission-9")
	approved := f.event("item-v", ledger.Approved{Submission: "submission-9", Approval: "approval-9"})
	f.workItem("item-w", "item-v")
	f.event("item-w", ledger.Started{})
	workCompleted := f.event("item-w", ledger.Completed{})
	f.unit("item-u", "item-t")
	planVersion(f, "item-u", 1, true)
	f.event("item-u", ledger.Started{})
	submit(f, "item-u", "submission-8")
	f.event("item-u", ledger.Returned{Submission: "submission-8", ReturnKind: ledger.ReturnKindReview, Issues: []ledger.ReviewIssue{
		{ID: "issue-1", Owner: ledger.IssueOwnerImplementation, Text: "The test is missing."},
	}})
	resubmitted := submit(f, "item-u", "submission-7")
	f.unit("item-x", "item-t")
	planVersion(f, "item-x", 1, true)
	dep := constrain(f, ledger.ConstraintKey{
		Kind: ledger.ConstraintDependency, Waiting: "item-x", Counterpart: "item-v",
		Until: ledger.UntilApproved, Blocks: ledger.BlocksStart,
	})
	b := f.book
	after := func(e ids.EventID) *model.Book {
		t.Helper()
		r, err := derive.Step(b, deletion(e), testEnv())
		if err != nil {
			t.Fatalf("deleting %s: %v", e, err)
		}
		return r.After
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}

	for _, c := range []struct {
		book *model.Book
		item ids.ItemID
		want ledger.Status
	}{
		{b, "item-s", ledger.StatusCompleted},
		{after(taskDone), "item-s", ledger.StatusRegistered},
		{b, "item-w", ledger.StatusCompleted},
		{after(workCompleted), "item-w", ledger.StatusStarted},
	} {
		got, err := derive.Status(c.book, c.item)
		must(err)
		if got != c.want {
			t.Errorf("%s is %s, want %s", c.item, got, c.want)
		}
	}

	for _, c := range []struct {
		book      *model.Book
		approval  bool
		value     ledger.ConstraintValue
		startable bool
	}{{b, true, ledger.Met, true}, {after(approved), false, ledger.NotMet, false}} {
		p, err := derive.Plans(c.book, "item-v")
		must(err)
		if p.ValidSubmission != "submission-9" || (p.ValidApproval != nil) != c.approval {
			t.Errorf("item-v has valid submission %q and approval %+v, want submission-9, approval %t",
				p.ValidSubmission, p.ValidApproval, c.approval)
		}
		v, err := derive.Value(c.book, dep)
		must(err)
		_, ok, err := derive.StartableAt(c.book, "item-x")
		must(err)
		if v != c.value || ok != c.startable {
			t.Errorf("dependency on the approval is %s, item-x startable %t; want %s, %t", v, ok, c.value, c.startable)
		}
	}

	for _, c := range []struct {
		book    *model.Book
		valid   ids.SubmissionID
		deleted bool
		open    int
	}{{b, "submission-7", false, 0}, {after(resubmitted), "", true, 1}} {
		p, err := derive.Plans(c.book, "item-u")
		must(err)
		if p.ValidSubmission != c.valid || len(p.Submissions) != 2 || p.Submissions[1].Deleted != c.deleted ||
			len(p.OpenIssues) != c.open {
			t.Errorf("item-u plans %+v, want valid submission %q, submission-7 deleted %t, %d open issues",
				p, c.valid, c.deleted, c.open)
		}
	}
}

// TestDeleteEqualsRemoval checks property 1 for deletions: on a random Book,
// what derive gives after DeleteEvent of a random deletable event equals what
// it gives for the same Book without that event.
func TestDeleteEqualsRemoval(t *testing.T) {
	changed := 0
	for seed := uint64(1); seed <= derivedSeeds; seed++ {
		r := rand.New(rand.NewPCG(seed, 0))
		b := genBook(r, derivedSteps)
		var events []ledger.EventRecord
		for _, id := range slices.Sorted(maps.Keys(b.Events)) {
			for _, e := range b.Events[id] {
				if e.Kind.Deletable(b.Items[id].Kind) {
					events = append(events, e)
				}
			}
		}
		e := events[r.IntN(len(events))]
		want, before := valuesOf(t, without(b, e)), deepCopy(b)
		res, err := derive.Step(b, deletion(e.ID), testEnv())
		if err != nil || len(res.Writes.Deletions) != 1 {
			t.Fatalf("seed %d: deleting %s gives %d deletions, error %v", seed, e.ID, len(res.Writes.Deletions), err)
		}
		if !reflect.DeepEqual(b, before) {
			t.Fatalf("seed %d: deleting %s changed the Book", seed, e.ID)
		}
		got := valuesOf(t, res.After)
		if d := diffValues(got, want); d != "" {
			t.Errorf("seed %d: after deleting %s (%s), %s", seed, e.ID, e.Kind, d)
		}
		if diffValues(got, valuesOf(t, b)) != "" {
			changed++
		}
	}
	if changed == 0 {
		t.Error("no deletion changed a derived value")
	}
}

// TestCorrectionNeverChangesDerivation checks property 2 for corrections: on
// a random Book, each of a sequence of random corrections of event reasons,
// causes, issue texts and decision fields writes one correction and leaves
// every derived value as it was.
func TestCorrectionNeverChangesDerivation(t *testing.T) {
	for seed := uint64(1); seed <= derivedSeeds; seed++ {
		r := rand.New(rand.NewPCG(seed, 0))
		b := genBook(r, derivedSteps)
		want := valuesOf(t, b)
		for step := range derivedSteps {
			m := randomCorrection(r, b, step)
			res, err := derive.Step(b, m, testEnv())
			if err != nil || len(res.Writes.Corrections) != 1 {
				t.Fatalf("seed %d step %d: %+v gives %d corrections, error %v",
					seed, step, m.in, len(res.Writes.Corrections), err)
			}
			if d := diffValues(valuesOf(t, res.After), want); d != "" {
				t.Fatalf("seed %d step %d: after %+v, %s", seed, step, m.in, d)
			}
			b = res.After
		}
	}
}

// planVersion registers plan version v of the item, its record and its
// plan-registered event, and activates it when activate is set.
func planVersion(f *bookBuilder, item ids.ItemID, v int, activate bool) {
	f.book.PlanVersions[item] = append(f.book.PlanVersions[item], ledger.PlanVersionRecord{
		Item: item, Version: v, RegisteredAt: f.tick(), RegisteredBy: testEngine,
	})
	f.event(item, ledger.PlanRegistered{Version: v})
	if activate {
		f.event(item, ledger.PlanActivated{Version: v})
	}
}

// submit adds submission s of the unit and its submitted event.
func submit(f *bookBuilder, unit ids.ItemID, s ids.SubmissionID) ids.EventID {
	f.book.Submissions[s] = ledger.SubmissionRecord{
		ID: s, Unit: unit, PlanVersion: 1, RegisteredAt: f.tick(), RegisteredBy: testEngine,
	}
	return f.event(unit, ledger.Submitted{Submission: s})
}

// constrain adds the dependency or wait k.
func constrain(f *bookBuilder, k ledger.ConstraintKey) ledger.ConstraintRecord {
	c := ledger.ConstraintRecord{Key: k, Reason: "it needs the code", RegisteredAt: f.tick(), RegisteredBy: testEngine}
	f.book.Constraints = append(f.book.Constraints, c)
	return c
}

// genBook returns a Book drawn with r: task item-t with units item-c, item-b
// and item-a, created in that order, work items item-y under item-c and
// item-x under item-b, three dependencies and a wait among them, two pending
// items, two session decisions that reject review issues and a user's
// decision, and steps events, each of which its item's state allows.
func genBook(r *rand.Rand, steps int) *model.Book {
	g := generator{f: newBook(), r: r, states: map[ids.ItemID]*genState{}}
	task := g.f.task("item-t")
	for _, u := range []ids.ItemID{"item-c", "item-b", "item-a"} {
		g.f.unit(u, task)
	}
	g.f.workItem("item-y", "item-c")
	g.f.workItem("item-x", "item-b")
	dep := func(waiting, on ids.ItemID, u ledger.Until, bl ledger.Blocks) ledger.ConstraintKey {
		return ledger.ConstraintKey{Kind: ledger.ConstraintDependency, Waiting: waiting, Counterpart: on, Until: u, Blocks: bl}
	}
	for _, k := range []ledger.ConstraintKey{
		dep("item-b", "item-c", ledger.UntilApproved, ledger.BlocksStart),
		dep("item-a", "item-c", ledger.UntilBoarded, ledger.BlocksBoard),
		dep("item-a", "item-y", ledger.UntilCompleted, ledger.BlocksStart),
		{Kind: ledger.ConstraintWait, Waiting: "item-a", Counterpart: "item-b"},
	} {
		constrain(g.f, k)
	}
	g.f.pending("pending-b", ledger.PendingRecord{Subject: ledger.PendingSubject{Project: testProject, Item: "item-b"}})
	g.f.pending("pending-a", ledger.PendingRecord{Subject: ledger.PendingSubject{Project: testProject}})
	for _, d := range []struct {
		item  ids.ItemID
		issue string
		basis *ledger.Basis
	}{{"item-c", "issue-1", nil}, {"item-b", "issue-2", &ledger.Basis{Pending: "pending-b"}}} {
		g.f.decision(ids.DecisionID("decision-"+d.item[5:]), ledger.DecisionRecord{
			Project: testProject, Item: d.item, Source: ledger.DecisionSourceSession, Question: "Does the issue stand?",
			Options: []string{"fix it", "reject it"}, Choice: "reject it", Rationale: "It is out of scope.",
			Undo: "Fix it later.", Basis: d.basis, RejectedIssues: []string{d.issue}, By: ledger.By{Registrant: testRun},
		})
	}
	g.f.decision("decision-a", ledger.DecisionRecord{
		Project: testProject, Source: ledger.DecisionSourceUser, Question: "Which base?", Choice: "origin/main",
		By: ledger.By{Registrant: testControl},
	})
	items, units := slices.Sorted(maps.Keys(g.f.book.Items)), []ids.ItemID{"item-c", "item-b", "item-a"}
	for g.n = range steps {
		for {
			id := items[r.IntN(len(items))]
			if r.IntN(4) > 0 {
				id = units[r.IntN(len(units))]
			}
			if c := g.next(id); len(c) > 0 {
				g.record(id, c[r.IntN(len(c))])
				break
			}
		}
	}
	return g.f.book
}

// generator draws the events of genBook, three in four of them on a unit; n
// is the number of the event being drawn, from which the identifiers it makes
// count down.
type generator struct {
	f      *bookBuilder
	r      *rand.Rand
	n      int
	states map[ids.ItemID]*genState
}

// genState is what an item's events so far allow next.
type genState struct {
	started, ended    bool
	versions, current int
	submission        ids.SubmissionID
	approved, boarded bool
}

func (g *generator) state(id ids.ItemID) *genState {
	if g.states[id] == nil {
		g.states[id] = &genState{}
	}
	return g.states[id]
}

// next returns the payloads of the events the item may have next: the events
// that move it on its way, and each group of the others with probability 1/4.
func (g *generator) next(id ids.ItemID) []ledger.Payload {
	s, n := g.state(id), 99-g.n
	var out []ledger.Payload
	maybe := func(p ...ledger.Payload) {
		if g.r.IntN(4) == 0 {
			out = append(out, p...)
		}
	}
	maybe(ledger.IssueLinked{Issue: ledger.IssueRef{Ref: fmt.Sprintf("#%d", n)}})
	switch g.f.book.Items[id].Kind {
	case ledger.ItemTask:
		if s.ended {
			return []ledger.Payload{ledger.Reopened{}}
		}
		maybe(ledger.Completed{}, ledger.Cancelled{})
		return append(out, ledger.NoMoreUnits{}, ledger.VerificationPassed{Grounds: "It works."},
			ledger.VerificationFailed{Grounds: "It fails."})
	case ledger.ItemWorkItem:
		switch {
		case s.ended:
			return nil
		case s.started:
			return []ledger.Payload{ledger.Completed{}, ledger.Cancelled{}}
		}
		return []ledger.Payload{ledger.Started{}}
	}
	if s.ended {
		return nil
	}
	maybe(ledger.Cancelled{})
	if s.versions > 0 {
		maybe(ledger.PlanRegistered{Version: s.versions + 1})
		maybe(ledger.PlanFailed{Version: s.versions, Failure: ledger.PlanFailureValidation, Reason: "It is wrong."})
	}
	if s.current > 0 {
		maybe(ledger.PlanInvalidated{Version: s.current, Invalidation: ledger.PlanInvalidationWithdrawn})
	}
	switch {
	case s.versions == 0:
		out = append(out, ledger.PlanRegistered{Version: 1})
	case s.current == 0:
		out = append(out, ledger.PlanActivated{Version: s.versions})
	case !s.started:
		out = append(out, ledger.Started{})
	case s.submission == "":
		out = append(out, ledger.Submitted{Submission: ids.SubmissionID(fmt.Sprintf("submission-%02d", n))})
	case !s.approved:
		out = append(out, ledger.Approved{Submission: s.submission, Approval: ids.ApprovalID(fmt.Sprintf("approval-%02d", n))},
			ledger.Returned{Submission: s.submission, ReturnKind: ledger.ReturnKindReview, Issues: []ledger.ReviewIssue{
				{ID: "issue-1", Owner: ledger.IssueOwnerImplementation, Text: "The test is missing."},
				{ID: "issue-2", Owner: ledger.IssueOwnerPlan, Text: "The plan is stale."},
			}})
	case !s.boarded:
		out = append(out, ledger.Boarded{TargetBranch: "main", Segment: "segment-s"}, ledger.Reworked{Report: int64(n)})
	default:
		out = append(out, ledger.Voided{Segment: "segment-s", Reason: "The segment failed."},
			ledger.Unboarded{Reason: ledger.UnboardReasonRework}, ledger.Landed{})
	}
	return out
}

// record adds the event with payload p to the item and updates its state.
func (g *generator) record(id ids.ItemID, p ledger.Payload) {
	s := g.state(id)
	switch p := p.(type) {
	case ledger.PlanRegistered:
		planVersion(g.f, id, p.Version, false)
		s.versions = p.Version
		return
	case ledger.Submitted:
		submit(g.f, id, p.Submission)
		s.submission, s.approved, s.boarded = p.Submission, false, false
		return
	case ledger.PlanActivated:
		s.current = p.Version
	case ledger.PlanInvalidated:
		s.current = 0
	case ledger.Started:
		s.started = true
	case ledger.Returned, ledger.Reworked:
		s.submission, s.approved, s.boarded = "", false, false
	case ledger.Approved:
		s.approved = true
	case ledger.Boarded:
		s.boarded = true
	case ledger.Voided, ledger.Unboarded:
		s.boarded = false
	case ledger.Completed:
		s.started, s.ended = false, g.f.book.Items[id].Kind != ledger.ItemWorkItem
	case ledger.Landed, ledger.Cancelled:
		s.ended = true
	case ledger.Reopened:
		s.ended = false
	}
	g.f.event(id, p)
}

// without returns a copy of b without event e.
func without(b *model.Book, e ledger.EventRecord) *model.Book {
	c := deepCopy(b)
	c.Events[e.Item] = slices.DeleteFunc(c.Events[e.Item], func(x ledger.EventRecord) bool { return x.ID == e.ID })
	return c
}

// randomCorrection returns a correction, drawn with r, of one field of an
// event or decision of b to a value the field does not hold: an event's
// reason or cause, an issue text of a returned event, or a decision's
// question, options, choice, rationale, undo or basis.
func randomCorrection(r *rand.Rand, b *model.Book, step int) correct {
	text := fmt.Sprintf("Text %d.", step)
	var events, returned []ledger.EventRecord
	for _, id := range slices.Sorted(maps.Keys(b.Events)) {
		for _, e := range b.Events[id] {
			events = append(events, e)
			if _, ok := e.Payload.(ledger.Returned); ok {
				returned = append(returned, e)
			}
		}
	}
	e := events[r.IntN(len(events))]
	switch r.IntN(4) {
	case 0:
		return eventCorrection(e.ID, ledger.EventFix{Reason: &text})
	case 1:
		cause := ledger.Cause{Kind: ledger.CauseKindRun, Run: ids.RunID(fmt.Sprintf("run-%d", step))}
		if x := events[r.IntN(len(events))]; x.ID != e.ID && x.ID != e.By.Cause.Event {
			cause = ledger.Cause{Kind: ledger.CauseKindEvent, Event: x.ID}
		}
		if e.By.Cause != (ledger.Cause{}) && r.IntN(3) == 0 {
			cause = ledger.Cause{}
		}
		return eventCorrection(e.ID, ledger.EventFix{Cause: &cause})
	case 2:
		if len(returned) == 0 {
			return eventCorrection(e.ID, ledger.EventFix{Reason: &text})
		}
		e = returned[r.IntN(len(returned))]
		issues := e.Payload.(ledger.Returned).Issues
		return eventCorrection(e.ID, ledger.EventFix{IssueTexts: map[string]string{issues[r.IntN(len(issues))].ID: text}})
	}
	d := b.Decisions[slices.Sorted(maps.Keys(b.Decisions))[r.IntN(len(b.Decisions))]]
	fix := []ledger.DecisionFix{
		{Question: &text}, {Options: []string{text, "keep it"}}, {Choice: &text}, {Rationale: &text}, {Undo: &text},
	}
	if i := r.IntN(len(fix) + 1); i < len(fix) {
		return decisionCorrection(d.ID, fix[i])
	}
	basis := ledger.Basis{Grant: fmt.Sprintf("grant-%d", step)}
	switch {
	case d.Basis != nil && r.IntN(3) == 0:
		basis = ledger.Basis{}
	case r.IntN(2) == 0 && (d.Basis == nil || d.Basis.Pending != "pending-a"):
		basis = ledger.Basis{Pending: "pending-a"}
	}
	return decisionCorrection(d.ID, ledger.DecisionFix{Basis: &basis})
}

// bookValues are what derive gives for every item and constraint of a Book.
type bookValues struct {
	Items       map[ids.ItemID]itemValues
	Constraints []ledger.ConstraintValue
}

// itemValues are what derive gives for one item: its status, since when,
// whether it was reopened and its issue; its plan versions with their states,
// its current version, its live submissions with the number of their returns
// and approvals, its valid submission and approval, its review returns, its
// open issues by identifier and whether it is on the train; a task's verdict;
// when a unit can start.
type itemValues struct {
	Status      ledger.Status
	Since       time.Time
	Reopened    bool
	Issue       *ledger.IssueRef
	Versions    []string
	Current     int
	Submissions []string
	Valid       ids.SubmissionID
	Approval    *ledger.Approval
	Returns     int
	OpenIssues  []string
	OnTrain     bool
	Verdict     ledger.TaskVerdict
	Startable   time.Time
	CanStart    bool
}

// valuesOf returns what derive gives for b, failing the test on its errors.
func valuesOf(t *testing.T, b *model.Book) bookValues {
	t.Helper()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("derive: %v", err)
		}
	}
	out := bookValues{Items: map[ids.ItemID]itemValues{}}
	for _, id := range slices.Sorted(maps.Keys(b.Items)) {
		view, err := derive.ItemView(b, id)
		must(err)
		p, err := derive.Plans(b, id)
		must(err)
		v := itemValues{
			Status: view.Status, Since: view.StatusSince, Reopened: view.Reopened, Issue: view.Issue, Current: p.Current,
			Valid: p.ValidSubmission, Approval: p.ValidApproval, Returns: p.ReviewReturns, OnTrain: p.OnTrain,
		}
		for _, pv := range p.Versions {
			v.Versions = append(v.Versions, fmt.Sprintf("%d %s", pv.Version, pv.State))
		}
		for _, s := range p.Submissions {
			if !s.Deleted {
				v.Submissions = append(v.Submissions, fmt.Sprintf("%s %d %d", s.ID, len(s.Returns), len(s.Approvals)))
			}
		}
		for _, i := range p.OpenIssues {
			v.OpenIssues = append(v.OpenIssues, i.ID)
		}
		switch b.Items[id].Kind {
		case ledger.ItemTask:
			v.Verdict, err = derive.Verdict(b, id)
		case ledger.ItemUnit:
			v.Startable, v.CanStart, err = derive.StartableAt(b, id)
		}
		must(err)
		out.Items[id] = v
	}
	for _, c := range b.Constraints {
		v, err := derive.Value(b, c)
		must(err)
		out.Constraints = append(out.Constraints, v)
	}
	return out
}

// diffValues describes the first difference between got and want, empty when
// they are equal.
func diffValues(got, want bookValues) string {
	for _, id := range slices.Sorted(maps.Keys(want.Items)) {
		if g, w := got.Items[id], want.Items[id]; !reflect.DeepEqual(g, w) {
			return fmt.Sprintf("%s derives\n%+v\nwant\n%+v", id, g, w)
		}
	}
	if !reflect.DeepEqual(got.Constraints, want.Constraints) {
		return fmt.Sprintf("constraints derive %v, want %v", got.Constraints, want.Constraints)
	}
	return ""
}
