package store

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

func sortedKeys[K ~string, V any](m map[K]V) []K { return slices.Sorted(maps.Keys(m)) }

func sorted[K ~string](keys ...K) []K { return slices.Sorted(slices.Values(keys)) }

func checkKeys[K ~string, V any](t *testing.T, name string, m map[K]V, want ...K) {
	t.Helper()
	if got := sortedKeys(m); !slices.Equal(got, sorted(want...)) {
		t.Errorf("%s = %q, want %q", name, got, sorted(want...))
	}
}

func mustLoad(t *testing.T, s *Store, ctx context.Context, tx *gorm.DB, scope model.Scope) *model.Book {
	t.Helper()
	book, err := s.Load(ctx, tx, scope)
	if err != nil {
		t.Fatalf("Load(%+v): %v", scope, err)
	}
	return book
}

// walkthrough is the records the named-object tests read: project P has task
// T with units U1 and U2; project Q has unit V. U1 waits for U2, holds, a plan
// version and a submission; decisions and a pending item belong to U2 and V.
type walkthrough struct {
	p, q            ids.ProjectID
	task, u1, u2, v ids.ItemID
	wi              ids.ItemID
	evU1, evU2, evV ledger.EventRecord
	hold            ids.HoldID
	submission      ids.SubmissionID
	decision        ids.DecisionID
	runDecision     ids.DecisionID
	otherDecision   ids.DecisionID
	pending         ids.PendingID
	run, otherRun   ids.RunID
}

func seedWalkthrough(t *testing.T, f *fixture) walkthrough {
	t.Helper()
	w := walkthrough{p: f.projectID(), q: f.projectID(), run: ids.New[ids.RunID](), otherRun: ids.New[ids.RunID]()}
	w.task = f.task(w.p, "task")
	w.u1 = f.unit(w.p, w.task, "unit one", nil)
	w.u2 = f.unit(w.p, w.task, "unit two", nil)
	w.v = f.unit(w.q, "", "unit of Q", &ledger.IntroducedBy{Units: []ids.ItemID{w.u1, w.u2}})
	w.wi = f.workItem(w.p, w.u1, "1")
	f.event(w.task, ledger.EventCreated, ledger.Cause{})
	w.evU1 = f.event(w.u1, ledger.EventCreated, ledger.Cause{})
	f.event(w.u1, ledger.EventStarted, ledger.Cause{})
	w.evU2 = f.event(w.u2, ledger.EventCreated, ledger.Cause{})
	w.evV = f.event(w.v, ledger.EventCreated, ledger.Cause{})
	f.event(w.wi, ledger.EventCreated, ledger.Cause{})
	f.dependency(w.u1, w.u2, ledger.UntilStarted, ledger.BlocksPlan)
	f.wait(w.v, w.u1)
	w.hold = f.hold(w.u1, w.u2, false)
	f.plan(w.u1, 1)
	w.submission = f.submission(w.u1, 1)
	w.decision = f.decision(w.p, w.u2, "")
	w.runDecision = f.decision(w.p, "", w.run)
	w.otherDecision = f.decision(w.p, w.u1, w.otherRun)
	w.pending = f.pending(w.q, w.v)
	return w
}

// TestLoadNamed checks what each field of Scope brings: the items it names
// directly or through a named record, each with its events, constraints as
// the waiting side, holds, plan versions and submissions, the named decisions
// and pending items, and the decisions of the session runs. Projects are not
// read.
func TestLoadNamed(t *testing.T) {
	tn := openLoadTenants(t)
	w := seedWalkthrough(t, newFixture(t, tn.first))
	cases := []struct {
		name      string
		scope     model.Scope
		items     []ids.ItemID
		decisions []ids.DecisionID
		pendings  []ids.PendingID
	}{
		{name: "items", scope: model.Scope{Items: []ids.ItemID{w.u1}}, items: []ids.ItemID{w.u1}},
		{name: "events", scope: model.Scope{Events: []ids.EventID{w.evV.ID}}, items: []ids.ItemID{w.v}},
		{name: "holds bring the item and the counterpart", scope: model.Scope{Holds: []ids.HoldID{w.hold}}, items: []ids.ItemID{w.u1, w.u2}},
		{name: "submissions", scope: model.Scope{Submissions: []ids.SubmissionID{w.submission}}, items: []ids.ItemID{w.u1}},
		{
			name: "decisions", scope: model.Scope{Decisions: []ids.DecisionID{w.decision}},
			items: []ids.ItemID{w.u2}, decisions: []ids.DecisionID{w.decision},
		},
		{
			name: "a decision of the project only", scope: model.Scope{Decisions: []ids.DecisionID{w.runDecision}},
			decisions: []ids.DecisionID{w.runDecision},
		},
		{name: "pendings", scope: model.Scope{Pendings: []ids.PendingID{w.pending}}, items: []ids.ItemID{w.v}, pendings: []ids.PendingID{w.pending}},
		{name: "session runs", scope: model.Scope{SessionRuns: []ids.RunID{w.run}}, decisions: []ids.DecisionID{w.runDecision}},
		{
			name:  "projects are not read",
			scope: model.Scope{Items: []ids.ItemID{w.u1}, Projects: []ids.ProjectID{w.p, w.q}},
			items: []ids.ItemID{w.u1},
		},
		{
			name: "the union of every field",
			scope: model.Scope{
				Items: []ids.ItemID{w.task}, Events: []ids.EventID{w.evU2.ID}, Holds: []ids.HoldID{w.hold},
				Submissions: []ids.SubmissionID{w.submission}, Decisions: []ids.DecisionID{w.decision},
				Pendings: []ids.PendingID{w.pending}, SessionRuns: []ids.RunID{w.run},
			},
			items:     []ids.ItemID{w.task, w.u1, w.u2, w.v},
			decisions: []ids.DecisionID{w.decision, w.runDecision}, pendings: []ids.PendingID{w.pending},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			book := mustLoad(t, tn.store, tn.ctx1, nil, c.scope)
			checkKeys(t, "Items", book.Items, c.items...)
			checkKeys(t, "Decisions", book.Decisions, c.decisions...)
			checkKeys(t, "Pendings", book.Pendings, c.pendings...)
			if book.Projects != nil {
				t.Errorf("Projects = %v, want nil", book.Projects)
			}
			for _, item := range c.items {
				if len(book.Events[item]) == 0 {
					t.Errorf("item %s has no events", item)
				}
			}
			for item := range book.Events {
				if _, ok := book.Items[item]; !ok {
					t.Errorf("events of %s without the item", item)
				}
			}
		})
	}

	t.Run("an item comes with its records", func(t *testing.T) {
		book := mustLoad(t, tn.store, tn.ctx1, nil, model.Scope{Items: []ids.ItemID{w.u1, w.v}})
		if got := book.Items[w.v].Unit.IntroducedBy; got == nil || !slices.Equal(got.Units, []ids.ItemID{w.u1, w.u2}) {
			t.Errorf("IntroducedBy of V = %+v, want the units U1 and U2", got)
		}
		if got := len(book.Events[w.u1]); got != 2 {
			t.Errorf("events of U1 = %d, want 2", got)
		}
		if len(book.Constraints) != 2 {
			t.Errorf("constraints = %+v, want the dependency of U1 and the wait of V", book.Constraints)
		}
		checkKeys(t, "Holds", book.Holds, w.hold)
		checkKeys(t, "Submissions", book.Submissions, w.submission)
		if got := book.PlanVersions[w.u1]; len(got) != 1 || got[0].Version != 1 {
			t.Errorf("plan versions of U1 = %+v, want version 1", got)
		}
		if book.Holds[w.hold].Counterpart != w.u2 {
			t.Errorf("hold = %+v, want counterpart U2", book.Holds[w.hold])
		}
	})

	t.Run("the constraints of an item are those it waits with", func(t *testing.T) {
		book := mustLoad(t, tn.store, tn.ctx1, nil, model.Scope{Items: []ids.ItemID{w.u2}})
		if len(book.Constraints) != 0 {
			t.Errorf("constraints = %+v, want none (U2 is only a counterpart)", book.Constraints)
		}
	})

	t.Run("records equal what the rows say", func(t *testing.T) {
		book := mustLoad(t, tn.store, tn.ctx1, nil, model.Scope{Items: []ids.ItemID{w.u2}})
		checkEqual(t, "event of U2", book.Events[w.u2][0], w.evU2)
	})
}

// TestLoadUnknownIsAbsent checks that an identifier that names nothing is
// absent and no error, and that an empty scope loads an empty Book with no
// statement.
func TestLoadUnknownIsAbsent(t *testing.T) {
	tn := openLoadTenants(t)
	w := seedWalkthrough(t, newFixture(t, tn.first))
	statements := countQueries(t, tn.first)

	empty := func(name string, book *model.Book) {
		t.Helper()
		if len(book.Items)+len(book.Events)+len(book.Constraints)+len(book.Holds)+len(book.PlanVersions)+
			len(book.Submissions)+len(book.Decisions)+len(book.Pendings) != 0 {
			t.Errorf("%s: Book = %+v, want empty", name, book)
		}
	}
	unknown := map[string]model.Scope{
		"item":       {Items: []ids.ItemID{ids.New[ids.ItemID]()}},
		"event":      {Events: []ids.EventID{ids.New[ids.EventID]()}},
		"hold":       {Holds: []ids.HoldID{ids.New[ids.HoldID]()}},
		"submission": {Submissions: []ids.SubmissionID{ids.New[ids.SubmissionID]()}},
		"decision":   {Decisions: []ids.DecisionID{ids.New[ids.DecisionID]()}},
		"pending":    {Pendings: []ids.PendingID{ids.New[ids.PendingID]()}},
		"run":        {SessionRuns: []ids.RunID{ids.New[ids.RunID]()}},
	}
	for name, scope := range unknown {
		empty(name, mustLoad(t, tn.store, tn.ctx1, nil, scope))
	}

	before := statements()
	book := mustLoad(t, tn.store, tn.ctx1, nil, model.Scope{Projects: []ids.ProjectID{w.p}, Closure: true})
	empty("empty scope", book)
	if book.Items == nil || book.Events == nil || book.Holds == nil || book.Decisions == nil {
		t.Errorf("an empty Book has nil maps: %+v", book)
	}
	if got := statements() - before; got != 0 {
		t.Errorf("an empty scope ran %d statements, want none", got)
	}

	mixed := mustLoad(t, tn.store, tn.ctx1, nil, model.Scope{
		Items: []ids.ItemID{ids.New[ids.ItemID](), w.v}, Events: []ids.EventID{ids.New[ids.EventID]()},
	})
	checkKeys(t, "Items", mixed.Items, w.v)
}

// TestLoadSessionRunDecisions checks that an empty session run selects none of
// the decisions the engine or a user registered, and that the decisions of a
// session run are read with the index ledger_decisions_run.
func TestLoadSessionRunDecisions(t *testing.T) {
	tn := openLoadTenants(t)
	w := seedWalkthrough(t, newFixture(t, tn.first))
	record := recordQueries(t, tn.first)

	empty := mustLoad(t, tn.store, tn.ctx1, nil, model.Scope{SessionRuns: []ids.RunID{""}})
	checkKeys(t, "Decisions of an empty run", empty.Decisions)

	var book *model.Book
	statements := record(func() { book = mustLoad(t, tn.store, tn.ctx1, nil, model.Scope{SessionRuns: []ids.RunID{w.run}}) })
	checkKeys(t, "Decisions of the run", book.Decisions, w.runDecision)
	var byRun []recorded
	for _, s := range statements {
		if strings.Contains(s.sql, "registered_run") {
			byRun = append(byRun, s)
		}
	}
	if len(byRun) != 1 {
		t.Fatalf("statements on registered_run = %+v, want one", byRun)
	}
	if used := sortedKeys(checkPlans(t, tn.first, byRun)); !slices.Equal(used, []string{"ledger_decisions_run"}) {
		t.Errorf("indexes used to read the decisions of a run = %q, want ledger_decisions_run", used)
	}
}

// TestLoadCompleteRecords checks that records come complete: deleted events,
// removed constraints, released holds, corrections and notes in order, and a
// pending item's answer and withdrawal.
func TestLoadCompleteRecords(t *testing.T) {
	tn := openLoadTenants(t)
	f := newFixture(t, tn.first)
	p := f.projectID()
	task := f.task(p, "task")
	u := f.unit(p, task, "unit", &ledger.IntroducedBy{Unknown: "not found"})
	w := f.unit(p, task, "other unit", nil)

	f.event(u, ledger.EventCreated, ledger.Cause{})
	dead := f.event(u, ledger.EventStarted, ledger.Cause{})
	f.deleteEvent(dead.ID, "registered by mistake")
	f.correction(targetEvent, string(dead.ID), u, 2, "second")
	f.correction(targetEvent, string(dead.ID), u, 1, "first")

	removed := f.dependency(u, w, ledger.UntilLanded, ledger.BlocksBoard)
	if err := tn.first.Model(&constraintRow{}).Where("seq = ?", removed).
		Updates(constraintRow{Removed: newRemoval(&ledger.Removal{At: schemaEpoch, By: f.engine(), Reason: "gone"})}).Error; err != nil {
		t.Fatal(err)
	}
	released := f.hold(u, "", true)
	decision := f.decision(p, u, "")
	f.correction(targetDecision, string(decision), "", 1, "fix the options")
	pending := f.pending(p, u)
	f.note(pending, 2, "second note")
	f.note(pending, 1, "first note")
	answer := ledger.PendingAnswer{At: schemaEpoch, Text: "yes", By: f.engine()}
	if err := tn.first.Model(&pendingRow{}).Where("id = ?", pending).
		Updates(pendingRow{AnsweredAt: &answer.At, AnswerText: answer.Text, AnswerBy: &answer.By}).Error; err != nil {
		t.Fatal(err)
	}

	book := mustLoad(t, tn.store, tn.ctx1, nil, model.Scope{Items: []ids.ItemID{u}, Decisions: []ids.DecisionID{decision}, Pendings: []ids.PendingID{pending}})

	events := book.Events[u]
	if len(events) != 2 || events[1].ID != dead.ID || events[1].Deleted == nil || events[1].Deleted.Reason != "registered by mistake" {
		t.Fatalf("events = %+v, want the second one deleted", events)
	}
	if events[0].Deleted != nil {
		t.Errorf("first event is deleted: %+v", events[0].Deleted)
	}
	if got := correctionReasons(events[1].Corrections); !slices.Equal(got, []string{"first", "second"}) {
		t.Errorf("event corrections = %q, want first, second", got)
	}
	if len(events[0].Corrections) != 0 {
		t.Errorf("first event has corrections %+v", events[0].Corrections)
	}
	if by := book.Items[u].Unit.IntroducedBy; by == nil || by.Unknown != "not found" || by.Units != nil {
		t.Errorf("IntroducedBy = %+v, want unknown only", by)
	}
	if len(book.Constraints) != 1 || book.Constraints[0].Removed == nil || book.Constraints[0].Removed.Reason != "gone" {
		t.Errorf("constraints = %+v, want the removed dependency", book.Constraints)
	}
	if h := book.Holds[released]; h.Released == nil || h.Released.Reason != "done" || h.Counterpart != "" {
		t.Errorf("hold = %+v, want a released hold without a counterpart", h)
	}
	d := book.Decisions[decision]
	if got := correctionReasons(d.Corrections); !slices.Equal(got, []string{"fix the options"}) {
		t.Errorf("decision corrections = %q", got)
	}
	if fix := d.Corrections[0].Decision; fix == nil || fix.Options == nil || len(fix.Options) != 0 {
		t.Errorf("decision fix = %+v, want an empty non-nil Options", fix)
	}
	pn := book.Pendings[pending]
	if len(pn.Notes) != 2 || pn.Notes[0].Text != "first note" || pn.Notes[1].Text != "second note" {
		t.Errorf("notes = %+v, want first and second in order", pn.Notes)
	}
	if pn.Answer == nil || pn.Answer.Text != "yes" || pn.Answer.By != f.engine() {
		t.Errorf("answer = %+v, want yes by the engine", pn.Answer)
	}
}

func correctionReasons(cs []ledger.CorrectionRecord) []string {
	var out []string
	for _, c := range cs {
		out = append(out, c.Reason)
	}
	return out
}

// TestLoadCauseDeleted checks that CauseDeleted is true exactly for an event
// whose cause event was deleted, whichever item and project the cause is in
// and whether or not the cause is in the Book.
func TestLoadCauseDeleted(t *testing.T) {
	tn := openLoadTenants(t)
	f := newFixture(t, tn.first)
	p, q := f.projectID(), f.projectID()
	x := f.unit(p, "", "cause's unit", nil)
	y := f.unit(q, "", "effect's unit", nil)
	sameItem := f.unit(p, "", "both", nil)

	gone := f.event(x, ledger.EventCreated, ledger.Cause{})
	kept := f.event(x, ledger.EventStarted, ledger.Cause{})
	f.deleteEvent(gone.ID, "mistake")
	across := f.event(y, ledger.EventCreated, ledger.Cause{Kind: ledger.CauseKindEvent, Event: gone.ID})
	fine := f.event(y, ledger.EventStarted, ledger.Cause{Kind: ledger.CauseKindEvent, Event: kept.ID})
	byRun := f.event(y, ledger.EventCompleted, ledger.Cause{Kind: ledger.CauseKindControl, Control: "stop"})
	first := f.event(sameItem, ledger.EventCreated, ledger.Cause{})
	f.deleteEvent(first.ID, "mistake")
	within := f.event(sameItem, ledger.EventStarted, ledger.Cause{Kind: ledger.CauseKindEvent, Event: first.ID})

	book := mustLoad(t, tn.store, tn.ctx1, nil, model.Scope{Items: []ids.ItemID{y, sameItem}})
	got := map[ids.EventID]bool{}
	for _, events := range book.Events {
		for _, e := range events {
			got[e.ID] = e.CauseDeleted
		}
	}
	want := map[ids.EventID]bool{across.ID: true, fine.ID: false, byRun.ID: false, first.ID: false, within.ID: true}
	if !maps.Equal(got, want) {
		t.Errorf("CauseDeleted = %v, want %v", got, want)
	}
}

// TestLoadOrders checks the orders of the Book: events by Seq, constraints by
// waiting, counterpart, kind, until, blocks, registration time and seq (two of
// one key registered at one instant in seq order), plan versions by version,
// unit origins, notes and corrections by position.
func TestLoadOrders(t *testing.T) {
	tn := openLoadTenants(t)
	f := newFixture(t, tn.first)
	p := f.projectID()
	at := func(n int) ids.ItemID { return ids.ItemID(fmt.Sprintf("00000000-0000-7000-8000-%012d", n)) }
	w1, w2, c10, c11 := at(1), at(2), at(10), at(11)
	for _, id := range []ids.ItemID{w1, w2, c10, c11} {
		row := unitRow(t, id, p)
		insert(t, tn.first, row)
		f.project[id] = p
	}

	for _, seq := range []int{3, 1, 2} {
		f.eventAt(w1, seq, ledger.EventCreated, ledger.Cause{})
	}
	for _, v := range []int{2, 3, 1} {
		f.plan(w1, v)
	}

	instant := schemaEpoch.Add(time.Hour)
	later := instant.Add(time.Minute)
	type spec struct {
		label string
		seq   int64
		key   ledger.ConstraintKey
		at    time.Time
		gone  bool
	}
	dep := func(waiting, counterpart ids.ItemID, until ledger.Until, blocks ledger.Blocks) ledger.ConstraintKey {
		return ledger.ConstraintKey{Kind: ledger.ConstraintDependency, Waiting: waiting, Counterpart: counterpart, Until: until, Blocks: blocks}
	}
	rows := []spec{
		{"w2-c10", 5, dep(w2, c10, ledger.UntilStarted, ledger.BlocksPlan), instant, false},
		{"w1-c11", 4, dep(w1, c11, ledger.UntilStarted, ledger.BlocksPlan), instant, false},
		{"w1-c10-wait", 3, ledger.ConstraintKey{Kind: ledger.ConstraintWait, Waiting: w1, Counterpart: c10}, instant, false},
		{"w1-c10-approved", 7, dep(w1, c10, ledger.UntilApproved, ledger.BlocksPlan), instant, false},
		{"w1-c10-start", 2, dep(w1, c10, ledger.UntilStarted, ledger.BlocksStart), instant, false},
		{"w1-c10-later", 9, dep(w1, c10, ledger.UntilStarted, ledger.BlocksPlan), later, false},
		{"w1-c10-second", 8, dep(w1, c10, ledger.UntilStarted, ledger.BlocksPlan), instant, true},
		{"w1-c10-first", 6, dep(w1, c10, ledger.UntilStarted, ledger.BlocksPlan), instant, true},
	}
	for _, r := range rows {
		rec := ledger.ConstraintRecord{Key: r.key, Reason: r.label, RegisteredAt: r.at, RegisteredBy: f.engine()}
		if r.gone {
			rec.Removed = &ledger.Removal{At: later, By: f.engine(), Reason: "gone"}
		}
		cr := newConstraintRow(rec, r.seq, p)
		insert(t, tn.first, &cr)
	}

	u := f.unit(p, "", "unit with parts", &ledger.IntroducedBy{Units: []ids.ItemID{c11, c10, w2}})
	pn := f.pending(p, u)
	f.note(pn, 3, "c")
	f.note(pn, 1, "a")
	f.note(pn, 2, "b")
	f.event(u, ledger.EventCreated, ledger.Cause{})

	book := mustLoad(t, tn.store, tn.ctx1, nil, model.Scope{Items: []ids.ItemID{w1, u}, Pendings: []ids.PendingID{pn}})

	var seqs []int
	for _, e := range book.Events[w1] {
		seqs = append(seqs, e.Seq)
	}
	if !slices.Equal(seqs, []int{1, 2, 3}) {
		t.Errorf("event order = %v, want 1 2 3", seqs)
	}
	var versions []int
	for _, v := range book.PlanVersions[w1] {
		versions = append(versions, v.Version)
	}
	if !slices.Equal(versions, []int{1, 2, 3}) {
		t.Errorf("plan version order = %v, want 1 2 3", versions)
	}
	var order []string
	for _, c := range book.Constraints {
		order = append(order, c.Reason)
	}
	want := []string{"w1-c10-approved", "w1-c10-first", "w1-c10-second", "w1-c10-later", "w1-c10-start", "w1-c10-wait", "w1-c11"}
	if !slices.Equal(order, want) {
		t.Errorf("constraint order = %q\n want %q", order, want)
	}
	if got := book.Items[u].Unit.IntroducedBy.Units; !slices.Equal(got, []ids.ItemID{c11, c10, w2}) {
		t.Errorf("IntroducedBy units = %q, want the order they were given in", got)
	}
	var notes []string
	for _, n := range book.Pendings[pn].Notes {
		notes = append(notes, n.Text)
	}
	if !slices.Equal(notes, []string{"a", "b", "c"}) {
		t.Errorf("notes = %q, want a b c", notes)
	}
}

// TestLoadStatementCount checks that Load runs as many statements for one item
// as for forty items of several projects, and one more for each item-keyed
// table per group of identifiers.
func TestLoadStatementCount(t *testing.T) {
	tn := openLoadTenants(t)
	f := newFixture(t, tn.first)
	statements := countQueries(t, tn.first)

	// richUnit has a record of every kind Load reads, so that every statement
	// is run whatever the number of items.
	richUnit := func(project ids.ProjectID, other ids.ItemID) ids.ItemID {
		u := f.unit(project, "", "unit", &ledger.IntroducedBy{Units: []ids.ItemID{other}})
		gone := f.event(other, ledger.EventCreated, ledger.Cause{})
		e := f.event(u, ledger.EventCreated, ledger.Cause{Kind: ledger.CauseKindEvent, Event: gone.ID})
		f.correction(targetEvent, string(e.ID), u, 1, "fix")
		f.dependency(u, other, ledger.UntilStarted, ledger.BlocksPlan)
		f.hold(u, other, false)
		f.plan(u, 1)
		f.submission(u, 1)
		return u
	}
	count := func(scope model.Scope) int {
		before := statements()
		mustLoad(t, tn.store, tn.ctx1, nil, scope)
		return statements() - before
	}
	newScope := func(decision ids.DecisionID, pending ids.PendingID, items ...ids.ItemID) model.Scope {
		return model.Scope{Items: items, Decisions: []ids.DecisionID{decision}, Pendings: []ids.PendingID{pending}}
	}

	projects := []ids.ProjectID{f.projectID(), f.projectID(), f.projectID()}
	anchor := f.unit(projects[0], "", "anchor", nil)
	decision := f.decision(projects[0], anchor, "")
	f.correction(targetDecision, string(decision), "", 1, "fix")
	pending := f.pending(projects[0], anchor)
	f.note(pending, 1, "note")

	one := richUnit(projects[0], anchor)
	var forty []ids.ItemID
	for i := range 40 {
		forty = append(forty, richUnit(projects[i%len(projects)], anchor))
	}
	single := count(newScope(decision, pending, one))
	many := count(newScope(decision, pending, forty...))
	if single != many {
		t.Errorf("statements for 1 item = %d, for 40 items = %d, want equal", single, many)
	}
	if single == 0 {
		t.Error("no statement was counted")
	}

	// The real group size is 500: a list of 1001 keys is three groups.
	var groups []int
	keys := make([]int, 1001)
	if err := inGroups(keys, func(g []int) error { groups = append(groups, len(g)); return nil }); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(groups, []int{500, 500, 1}) {
		t.Errorf("groups of 1001 keys = %v, want 500, 500, 1", groups)
	}

	// With a small group size, plain items show that only the item-keyed
	// statements grow with a second group.
	saved := groupSize
	groupSize = 10
	t.Cleanup(func() { groupSize = saved })
	plainIDs := make([]ids.ItemID, groupSize+1)
	plain := make([]itemRow, len(plainIDs))
	for i := range plain {
		plainIDs[i] = nextID[ids.ItemID](&f.ids)
		plain[i] = *unitRow(t, plainIDs[i], projects[0])
	}
	if err := tn.first.Create(&plain).Error; err != nil {
		t.Fatal(err)
	}
	base := count(model.Scope{Items: plainIDs[:1]})
	over := count(model.Scope{Items: plainIDs})
	const itemKeyed = 8 // items, origins, events, event corrections, constraints, holds, plan versions, submissions
	if over-base != itemKeyed {
		t.Errorf("statements for %d items = %d, for 1 = %d, want %d more", len(plainIDs), over, base, itemKeyed)
	}
	if got := len(mustLoad(t, tn.store, tn.ctx1, nil, model.Scope{Items: plainIDs}).Items); got != len(plainIDs) {
		t.Errorf("loaded %d items of %d", got, len(plainIDs))
	}
}

// TestLoadUsesCallerTx checks that Load reads in the caller's transaction,
// including its own writes, that a nil tx opens a read-only transaction of its
// own and that a handle that is not a transaction is refused.
func TestLoadUsesCallerTx(t *testing.T) {
	tn := openLoadTenants(t)
	f := newFixture(t, tn.first)
	p := f.projectID()
	committed := f.unit(p, "", "committed", nil)
	pending := unitRow(t, nextID[ids.ItemID](&f.ids), p)

	errRollback := errors.New("roll back")
	err := db.Transact(tn.ctx1, tn.first, func(_ context.Context, tx *gorm.DB) error {
		if err := tx.Create(pending).Error; err != nil {
			return err
		}
		book := mustLoad(t, tn.store, tn.ctx1, tx, model.Scope{Items: []ids.ItemID{committed, pending.ID}})
		checkKeys(t, "Items in the caller's write transaction", book.Items, committed, pending.ID)
		return errRollback
	})
	if !errors.Is(err, errRollback) {
		t.Fatalf("transaction: %v", err)
	}
	book := mustLoad(t, tn.store, tn.ctx1, nil, model.Scope{Items: []ids.ItemID{committed, pending.ID}})
	checkKeys(t, "Items after the rollback", book.Items, committed)

	err = dbtx.ReadOnly(t.Context(), tn.first, nil, func(tx *gorm.DB) error {
		book := mustLoad(t, tn.store, tn.ctx1, tx, model.Scope{Items: []ids.ItemID{committed}})
		checkKeys(t, "Items in a read-only transaction", book.Items, committed)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := tn.store.Load(tn.ctx1, tn.first, model.Scope{Items: []ids.ItemID{committed}}); !errors.Is(err, dbtx.ErrNotTransaction) {
		t.Errorf("Load on a handle that is not a transaction: error %v, want dbtx.ErrNotTransaction", err)
	}
}

// TestLoadEmptyScopeChecksTx checks that a scope that names nothing refuses a
// handle outside a transaction as any other scope does, and accepts nil and a
// transaction.
func TestLoadEmptyScopeChecksTx(t *testing.T) {
	tn := openLoadTenants(t)
	if _, err := tn.store.Load(tn.ctx1, tn.first, model.Scope{}); !errors.Is(err, dbtx.ErrNotTransaction) {
		t.Errorf("an empty scope on a handle that is not a transaction: error %v, want dbtx.ErrNotTransaction", err)
	}
	mustLoad(t, tn.store, tn.ctx1, nil, model.Scope{})
	err := dbtx.ReadOnly(tn.ctx1, tn.first, nil, func(tx *gorm.DB) error {
		mustLoad(t, tn.store, tn.ctx1, tx, model.Scope{})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// TestLoadTenantScoped checks that another tenant's rows with the same
// identifiers are invisible and that a context without a tenant is refused.
func TestLoadTenantScoped(t *testing.T) {
	tn := openLoadTenants(t)
	one := seedWalkthrough(t, newFixture(t, tn.first))
	two := newFixture(t, tn.second)
	// The same identifiers in the second tenant, with other contents.
	w := walkthrough{p: two.projectID(), q: two.projectID()}
	w.task = two.task(w.p, "other task")
	w.u1 = two.unit(w.p, w.task, "other unit one", nil)
	if w.u1 != one.u1 || w.task != one.task {
		t.Fatalf("the fixtures do not share identifiers: %s %s", w.u1, one.u1)
	}
	two.event(w.u1, ledger.EventCreated, ledger.Cause{})
	two.event(w.u1, ledger.EventStarted, ledger.Cause{})
	two.event(w.u1, ledger.EventCompleted, ledger.Cause{})

	scope := model.Scope{Items: []ids.ItemID{one.u1, one.v}, Decisions: []ids.DecisionID{one.decision}, Pendings: []ids.PendingID{one.pending}}
	first := mustLoad(t, tn.store, tn.ctx1, nil, scope)
	checkKeys(t, "tenant one Items", first.Items, one.u1, one.u2, one.v)
	if first.Items[one.u1].Title != "unit one" || len(first.Events[one.u1]) != 2 {
		t.Errorf("tenant one sees %+v with %d events", first.Items[one.u1], len(first.Events[one.u1]))
	}
	second := mustLoad(t, tn.store, tn.ctx2, nil, scope)
	checkKeys(t, "tenant two Items", second.Items, w.u1)
	if second.Items[w.u1].Title != "other unit one" || len(second.Events[w.u1]) != 3 {
		t.Errorf("tenant two sees %+v with %d events", second.Items[w.u1], len(second.Events[w.u1]))
	}
	if len(second.Decisions)+len(second.Pendings)+len(second.Constraints)+len(second.Holds)+len(second.Submissions) != 0 {
		t.Errorf("tenant two sees records of tenant one: %+v", second)
	}

	if _, err := tn.store.Load(context.Background(), nil, scope); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("Load without a tenant: error %v, want tenant.ErrNoTenantInContext", err)
	}
}
