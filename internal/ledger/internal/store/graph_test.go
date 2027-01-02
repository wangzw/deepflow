package store

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// openGraph is one tenant's items in every status, in projects P and Q, with
// constraints between them. P's task "reopened" was completed and reopened;
// Q's task "still ended" was completed and its reopening deleted. Units of
// "reopened": "registered"; "started", introduced by "registered", with
// events after its start that change no status; "landed". Q's units:
// "cancelled" and "open in Q", which started. Work items of "started": 1
// completed, 2 with its completion deleted, 3 with its start deleted. The
// start of "started" is corrected twice and caused by a deleted event of
// "cancelled"; the creation of "registered" is caused by an event that is not
// deleted. The open items also have holds, plan versions, a submission, a
// decision and a pending item. P's unit "entry", which depends on
// "reopened", reaches every item of the tenant but "entry" itself.
type openGraph struct {
	p, q                                          ids.ProjectID
	reopened, stillEnded                          ids.ItemID
	registered, started, landed, cancelled, qOpen ids.ItemID
	completed, undone, unstarted, entry           ids.ItemID
}

// scope names "entry" with the open graph.
func (g openGraph) scope() model.Scope {
	return model.Scope{Items: []ids.ItemID{g.entry}, OpenGraph: true}
}

func seedOpenGraph(t *testing.T, f *fixture) openGraph {
	t.Helper()
	g := openGraph{p: f.projectID(), q: f.projectID()}
	g.reopened = f.task(g.p, "reopened")
	g.stillEnded = f.task(g.q, "still ended")
	g.registered = f.unit(g.p, g.reopened, "registered", nil)
	g.started = f.unit(g.p, g.reopened, "started", &ledger.IntroducedBy{Units: []ids.ItemID{g.registered}})
	g.landed = f.unit(g.p, g.reopened, "landed", nil)
	g.cancelled = f.unit(g.q, "", "cancelled", nil)
	g.qOpen = f.unit(g.q, "", "open in Q", nil)
	g.completed = f.workItem(g.p, g.started, "1")
	g.undone = f.workItem(g.p, g.started, "2")
	g.unstarted = f.workItem(g.p, g.started, "3")
	g.entry = f.unit(g.p, "", "entry", nil)

	deleted := func(item ids.ItemID, kind ledger.EventKind) ledger.EventRecord {
		e := f.event(item, kind, ledger.Cause{})
		f.deleteEvent(e.ID, "registered by mistake")
		return e
	}
	qCreated := f.event(g.qOpen, ledger.EventCreated, ledger.Cause{})
	addEvents(f, g.qOpen, ledger.EventStarted)
	f.event(g.registered, ledger.EventCreated, ledger.Cause{Kind: ledger.CauseKindEvent, Event: qCreated.ID})
	addEvents(f, g.cancelled, ledger.EventCreated)
	gone := deleted(g.cancelled, ledger.EventIssueLinked)
	addEvents(f, g.cancelled, ledger.EventCancelled)
	addEvents(f, g.started, ledger.EventCreated)
	start := f.event(g.started, ledger.EventStarted, ledger.Cause{Kind: ledger.CauseKindEvent, Event: gone.ID})
	f.correction(targetEvent, string(start.ID), g.started, 1, "first")
	f.correction(targetEvent, string(start.ID), g.started, 2, "second")
	submitted := f.event(g.started, ledger.EventSubmitted, ledger.Cause{})
	f.correction(targetEvent, string(submitted.ID), g.started, 1, "of another event")
	addEvents(f, g.started, ledger.EventReturned)
	addEvents(f, g.reopened, ledger.EventCreated, ledger.EventCompleted, ledger.EventReopened)
	addEvents(f, g.stillEnded, ledger.EventCreated, ledger.EventCompleted)
	deleted(g.stillEnded, ledger.EventReopened)
	addEvents(f, g.landed, ledger.EventCreated, ledger.EventStarted, ledger.EventSubmitted, ledger.EventApproved,
		ledger.EventBoarded, ledger.EventLanded)
	addEvents(f, g.completed, ledger.EventCreated, ledger.EventStarted, ledger.EventCompleted)
	addEvents(f, g.undone, ledger.EventCreated, ledger.EventStarted)
	deleted(g.undone, ledger.EventCompleted)
	addEvents(f, g.unstarted, ledger.EventCreated)
	deleted(g.unstarted, ledger.EventStarted)
	addEvents(f, g.entry, ledger.EventCreated)

	removed := func(key ledger.ConstraintKey) {
		f.cseq++
		f.constraint(f.cseq, key, true)
	}
	f.dependency(g.started, g.registered, ledger.UntilStarted, ledger.BlocksPlan)
	f.dependency(g.qOpen, g.started, ledger.UntilLanded, ledger.BlocksStart)
	f.wait(g.registered, g.qOpen)
	f.dependency(g.registered, g.undone, ledger.UntilCompleted, ledger.BlocksBoard)
	f.dependency(g.registered, g.completed, ledger.UntilCompleted, ledger.BlocksBoard)
	f.dependency(g.started, g.landed, ledger.UntilLanded, ledger.BlocksBoard)
	f.dependency(g.cancelled, g.registered, ledger.UntilStarted, ledger.BlocksStart)
	removed(ledger.ConstraintKey{
		Kind: ledger.ConstraintDependency, Waiting: g.qOpen, Counterpart: g.registered,
		Until: ledger.UntilApproved, Blocks: ledger.BlocksBoard,
	})
	removed(ledger.ConstraintKey{Kind: ledger.ConstraintWait, Waiting: g.started, Counterpart: g.qOpen})
	removed(ledger.ConstraintKey{
		Kind: ledger.ConstraintDependency, Waiting: g.registered, Counterpart: g.qOpen,
		Until: ledger.UntilStarted, Blocks: ledger.BlocksPlan,
	})
	f.dependency(g.registered, g.qOpen, ledger.UntilStarted, ledger.BlocksPlan)
	f.dependency(g.entry, g.reopened, ledger.UntilCompleted, ledger.BlocksStart)
	f.dependency(g.qOpen, g.cancelled, ledger.UntilStarted, ledger.BlocksStart)
	f.dependency(g.qOpen, g.stillEnded, ledger.UntilCompleted, ledger.BlocksBoard)

	f.hold(g.registered, g.qOpen, false)
	f.plan(g.started, 1)
	f.submission(g.started, 1)
	f.decision(g.p, g.registered, "")
	f.pending(g.q, g.qOpen)
	return g
}

// openItems are the items of g that are open.
func (g openGraph) openItems() []ids.ItemID {
	return []ids.ItemID{g.registered, g.started, g.qOpen, g.reopened, g.undone, g.unstarted, g.entry}
}

// latestState returns the latest state-changing event of events that is not
// deleted.
func latestState(events []ledger.EventRecord) (ledger.EventRecord, bool) {
	for i := len(events) - 1; i >= 0; i-- {
		if e := events[i]; e.Kind.ChangesStatus() && e.Deleted == nil {
			return e, true
		}
	}
	return ledger.EventRecord{}, false
}

func equalRecords(a, b any) bool { return equalDeep(reflect.ValueOf(a), reflect.ValueOf(b)) }

// TestOpenGraphItems checks that the open graph reached from "entry" holds
// every item whose latest state-changing event that is not deleted is not
// landed, completed or cancelled, in both projects, each record as a named
// load gives it, no other item, no constraint that touches an ended item and
// none of the records a named item comes with.
func TestOpenGraphItems(t *testing.T) {
	tn := openLoadTenants(t)
	g := seedOpenGraph(t, newFixture(t, tn.first))
	book := mustLoad(t, tn.store, tn.ctx1, nil, g.scope())

	cases := []struct {
		name string
		item ids.ItemID
		open bool
	}{
		{"registered", g.registered, true},
		{"started, later events changing no status", g.started, true},
		{"started, in project Q", g.qOpen, true},
		{"landed", g.landed, false},
		{"completed", g.completed, false},
		{"cancelled", g.cancelled, false},
		{"a task completed then reopened", g.reopened, true},
		{"its completion deleted", g.undone, true},
		{"its start deleted", g.unstarted, true},
		{"its only later state-changing event deleted", g.stillEnded, false},
	}
	for _, c := range cases {
		if _, ok := book.Items[c.item]; ok != c.open {
			t.Errorf("%s: held %v, want %v", c.name, ok, c.open)
		}
	}
	checkKeys(t, "Items", book.Items, g.openItems()...)

	named := mustLoad(t, tn.store, tn.ctx1, nil, model.Scope{Items: g.openItems()})
	for _, id := range g.openItems() {
		if !equalRecords(book.Items[id], named.Items[id]) {
			t.Errorf("%s = %+v, want %+v", itemName(book, id), book.Items[id], named.Items[id])
		}
	}
	if n := len(book.Holds) + len(book.PlanVersions) + len(book.Submissions) + len(book.Decisions) + len(book.Pendings); n != 0 {
		t.Errorf("the open graph holds %d records besides items, events and constraints", n)
	}
	for _, c := range book.Constraints {
		for _, end := range []ids.ItemID{c.Key.Waiting, c.Key.Counterpart} {
			if _, ok := book.Items[end]; !ok {
				t.Errorf("a constraint touches %s, which is not open: %+v", itemName(named, end), c.Key)
			}
		}
	}
}

// TestOpenGraphStateEvents checks that each open item comes with exactly its
// latest state-changing event that is not deleted, as a named load gives that
// event: with its own corrections in order and whether its cause was deleted.
// "entry", which the scope names, has only that event.
func TestOpenGraphStateEvents(t *testing.T) {
	tn := openLoadTenants(t)
	g := seedOpenGraph(t, newFixture(t, tn.first))
	book := mustLoad(t, tn.store, tn.ctx1, nil, g.scope())

	want := map[ids.ItemID]ledger.EventKind{
		g.registered: ledger.EventCreated, g.started: ledger.EventStarted, g.qOpen: ledger.EventStarted,
		g.reopened: ledger.EventReopened, g.undone: ledger.EventStarted, g.unstarted: ledger.EventCreated,
		g.entry: ledger.EventCreated,
	}
	checkKeys(t, "Events", book.Events, slices.Collect(maps.Keys(want))...)
	named := mustLoad(t, tn.store, tn.ctx1, nil, model.Scope{Items: g.openItems()})
	for id, kind := range want {
		got := book.Events[id]
		latest, ok := latestState(named.Events[id])
		if !ok || latest.Kind != kind || len(got) != 1 || !equalRecords(got[0], latest) {
			t.Errorf("%s: events %+v, want only its %s event %+v", itemName(book, id), got, kind, latest)
		}
	}
	if start := book.Events[g.started][0]; !start.CauseDeleted ||
		!slices.Equal(correctionReasons(start.Corrections), []string{"first", "second"}) {
		t.Errorf("the start of started: CauseDeleted %v, corrections %q; want true, first and second",
			start.CauseDeleted, correctionReasons(start.Corrections))
	}
	if book.Events[g.registered][0].CauseDeleted {
		t.Error("the creation of registered: CauseDeleted, but its cause is not deleted")
	}
}

// TestOpenGraphConstraints checks that the open graph holds the constraints
// that are not removed between two open items, across projects, on an open
// work item, a dependency beside a wait of the same pair, and a key registered
// again after its removal; and no constraint on or of an ended item, no
// removed dependency and no cancelled wait.
func TestOpenGraphConstraints(t *testing.T) {
	tn := openLoadTenants(t)
	g := seedOpenGraph(t, newFixture(t, tn.first))
	book := mustLoad(t, tn.store, tn.ctx1, nil, g.scope())

	want := []string{
		"entry>reopened:completed", "open in Q>started:landed", "registered>open in Q:", "registered>open in Q:started",
		"registered>work item 2:completed", "started>registered:started",
	}
	if got := constraintNames(book); !slices.Equal(got, want) {
		t.Errorf("constraints = %q\n want %q", got, want)
	}
}

// TestOpenGraphReach checks that the open graph holds the open items reachable
// from the named unit "seed" and no other open item. The reach goes through a
// dependency to a unit of another project, from a task to its units, from a
// unit to its work items, through a wait, and from a work item to its unit. It
// does not go from a unit to its task, through an ended item or a removed
// dependency, and it does not reach an unrelated unit. The group size is
// lowered so that the first step of the reach spans two groups.
func TestOpenGraphReach(t *testing.T) {
	saved := groupSize
	groupSize = 2
	t.Cleanup(func() { groupSize = saved })
	tn := openLoadTenants(t)
	f := newFixture(t, tn.first)
	p, q := f.projectID(), f.projectID()
	created := func(id ids.ItemID, later ...ledger.EventKind) ids.ItemID {
		addEvents(f, id, append([]ledger.EventKind{ledger.EventCreated}, later...)...)
		return id
	}
	seed := created(f.unit(p, "", "seed", nil))
	inQ := created(f.unit(q, "", "in Q", nil), ledger.EventStarted)
	task := created(f.task(p, "task"))
	ofTask := created(f.unit(p, task, "unit of task", nil))
	landed := created(f.unit(p, task, "landed", nil), ledger.EventStarted, ledger.EventLanded)
	work := created(f.workItem(p, ofTask, "1"))
	waitedOn := created(f.unit(q, "", "waited on", nil))
	otherTask := created(f.task(p, "other task"))
	itsUnit := created(f.unit(p, otherTask, "its unit", nil), ledger.EventStarted)
	sibling := created(f.unit(p, otherTask, "sibling", nil))
	awaited := created(f.workItem(p, itsUnit, "2"))
	cancelled := created(f.unit(p, "", "cancelled", nil), ledger.EventCancelled)
	behind := created(f.unit(p, "", "behind cancelled", nil))
	removed := created(f.unit(p, "", "removed", nil))
	unrelated := created(f.unit(p, "", "unrelated", nil))

	f.dependency(seed, inQ, ledger.UntilStarted, ledger.BlocksStart)
	f.dependency(inQ, task, ledger.UntilCompleted, ledger.BlocksBoard)
	f.wait(ofTask, waitedOn)
	f.dependency(seed, awaited, ledger.UntilCompleted, ledger.BlocksStart)
	f.dependency(seed, cancelled, ledger.UntilStarted, ledger.BlocksStart)
	f.dependency(cancelled, behind, ledger.UntilStarted, ledger.BlocksStart)
	f.cseq++
	f.constraint(f.cseq, ledger.ConstraintKey{
		Kind: ledger.ConstraintDependency, Waiting: seed, Counterpart: removed,
		Until: ledger.UntilStarted, Blocks: ledger.BlocksStart,
	}, true)

	book := mustLoad(t, tn.store, tn.ctx1, nil, model.Scope{Items: []ids.ItemID{seed}, OpenGraph: true})
	checkKeys(t, "Items", book.Items, seed, inQ, task, ofTask, work, waitedOn, itsUnit, awaited)
	for _, id := range []ids.ItemID{landed, sibling, otherTask, cancelled, behind, removed, unrelated} {
		if _, ok := book.Items[id]; ok {
			t.Errorf("the open graph holds %s", itemName(book, id))
		}
	}
	if got, want := constraintNames(book), sorted(
		"in Q>task:completed", "seed>"+string(cancelled)+":started", "seed>"+string(removed)+":started removed",
		"seed>in Q:started", "seed>work item 2:completed", "unit of task>waited on:",
	); !slices.Equal(got, want) {
		t.Errorf("constraints = %q\n want %q", got, want)
	}
}

// causedEvent adds to b an event of kind on item, caused by the event cause
// unless cause is empty, and returns its identifier.
func causedEvent(b *bulk, item ids.ItemID, kind ledger.EventKind, cause ids.EventID) ids.EventID {
	f := b.f
	f.t.Helper()
	f.seq[item]++
	rec := ledger.EventRecord{
		ID: nextID[ids.EventID](&f.ids), Item: item, Seq: f.seq[item], Kind: kind, Payload: ledger.PayloadFor(kind),
		By: ledger.By{Registrant: f.engine(), Reason: string(kind)}, At: f.now(),
	}
	if cause != "" {
		rec.By.Cause = ledger.Cause{Kind: ledger.CauseKindEvent, Event: cause}
	}
	row, err := newEventRow(rec)
	if err != nil {
		f.t.Fatalf("event row: %v", err)
	}
	b.events = append(b.events, row)
	return rec.ID
}

// seedOpenGraphScale seeds n units across five projects. Every fifth one is
// completed; the others are open, each started by a cause of its own, its
// creation, with a correction of the start, and each depends on the open unit
// before it and on a completed one. It returns the open units in order.
func seedOpenGraphScale(t *testing.T, f *fixture, n int) []ids.ItemID {
	t.Helper()
	b := &bulk{f: f}
	projects := make([]ids.ProjectID, 5)
	for i := range projects {
		projects[i] = f.projectID()
	}
	var (
		corrections    []correctionRow
		previous, done ids.ItemID
		open           []ids.ItemID
	)
	for i := range n {
		u := b.item(ledger.ItemUnit, projects[i%len(projects)], "")
		if i%5 == 0 {
			b.event(u, ledger.EventCreated, ledger.EventCompleted)
			done = u
			continue
		}
		open = append(open, u)
		start := causedEvent(b, u, ledger.EventStarted, causedEvent(b, u, ledger.EventCreated, ""))
		old := "before"
		corrections = append(corrections, newCorrectionRow(targetEvent, string(start), 1, u, ledger.CorrectionRecord{
			At: f.now(), By: f.engine(), Reason: "fix", Event: &ledger.EventFix{Reason: &old},
		}))
		if previous != "" {
			b.dependency(u, previous, ledger.BlocksStart)
		}
		b.dependency(u, done, ledger.BlocksBoard)
		previous = u
	}
	b.insert()
	insertChunks(t, f.h, corrections)
	return open
}

// TestOpenGraphStatementCountAndIndex checks that the open graph follows its
// reach and not the open items outside it: named the fifth open unit of a
// chain, it runs as many statements for 10 units as for 75, whose 60 open
// units are three groups of identifiers, and holds the first five open units,
// the named unit's two constraints and the three between the units before it,
// and each of those units with its corrected start; that the latest
// state-changing events are read with the partial index on them; and that no
// statement scans a table. The group size is lowered for the test.
func TestOpenGraphStatementCountAndIndex(t *testing.T) {
	saved := groupSize
	groupSize = 20
	t.Cleanup(func() { groupSize = saved })
	tn := openLoadTenants(t)
	small := seedOpenGraphScale(t, newFixture(t, tn.first), 10)
	open := seedOpenGraphScale(t, newFixture(t, tn.second), 75)
	if len(open) <= 2*groupSize {
		t.Fatalf("the large fixture has %d open units, not more than two groups of %d", len(open), groupSize)
	}
	record := recordQueries(t, tn.first)
	fifth := func(units []ids.ItemID) model.Scope { return model.Scope{Items: units[4:5], OpenGraph: true} }

	var large *model.Book
	smallRun := record(func() { mustLoad(t, tn.store, tn.ctx1, nil, fifth(small)) })
	largeRun := record(func() { large = mustLoad(t, tn.store, tn.ctx2, nil, fifth(open)) })
	if len(smallRun) == 0 || len(smallRun) != len(largeRun) {
		t.Errorf("statements for 10 units = %d, for 75 = %d, want equal", len(smallRun), len(largeRun))
	}
	checkKeys(t, "Items", large.Items, open[:5]...)
	if len(large.Constraints) != 5 {
		t.Errorf("loaded %d constraints, want 5", len(large.Constraints))
	}
	for _, id := range open[:4] {
		if events := large.Events[id]; len(events) != 1 || events[0].Kind != ledger.EventStarted || len(events[0].Corrections) != 1 {
			t.Errorf("%s: events %+v, want its corrected start", id, events)
		}
	}

	var latest []recorded
	for _, s := range largeRun {
		if strings.Contains(s.sql, "ORDER BY seq DESC LIMIT 1") {
			latest = append(latest, s)
		}
	}
	if len(latest) == 0 || !checkPlans(t, tn.second, latest)["ledger_events_state"] {
		t.Errorf("the latest state-changing events are not read with ledger_events_state: %+v", latest)
	}
	want := []string{
		"ledger_constraints_waiting", "ledger_corrections_item", "ledger_events_item_seq", "ledger_events_state",
		"ledger_holds_item", "ledger_items_parent", "ledger_submissions_unit", "sqlite_autoindex_ledger_corrections_1",
		"sqlite_autoindex_ledger_events_1", "sqlite_autoindex_ledger_items_1", "sqlite_autoindex_ledger_plan_versions_1",
		"sqlite_autoindex_ledger_unit_origins_1",
	}
	if used := sortedKeys(checkPlans(t, tn.second, largeRun)); !slices.Equal(used, want) {
		t.Errorf("indexes used = %q\n want %q", used, want)
	}
}

// constraintKeys names each constraint of book by its key and registration
// time, sorted.
func constraintKeys(book *model.Book) []string {
	var out []string
	for _, c := range book.Constraints {
		out = append(out, fmt.Sprintf("%+v %v", c.Key, c.RegisteredAt))
	}
	slices.Sort(out)
	return out
}

// checkUnion checks that book holds the union of parts: every item of a part
// with the longest event list a part gives it, every constraint of a part
// once, and the other records of the parts.
func checkUnion(t *testing.T, book *model.Book, parts ...*model.Book) {
	t.Helper()
	items := map[ids.ItemID]ledger.ItemRecord{}
	events := map[ids.ItemID][]ledger.EventRecord{}
	constraints := newSet[string]()
	holds, submissions := newSet[ids.HoldID](), newSet[ids.SubmissionID]()
	for _, p := range parts {
		maps.Copy(items, p.Items)
		for id, list := range p.Events {
			if len(list) > len(events[id]) {
				events[id] = list
			}
		}
		constraints.add(constraintKeys(p)...)
		holds.add(slices.Collect(maps.Keys(p.Holds))...)
		submissions.add(slices.Collect(maps.Keys(p.Submissions))...)
	}
	checkKeys(t, "Items", book.Items, slices.Collect(maps.Keys(items))...)
	for id, list := range events {
		if !equalRecords(book.Events[id], list) {
			t.Errorf("%s has %d events, want the %d a part gives", itemName(book, id), len(book.Events[id]), len(list))
		}
	}
	if got, want := constraintKeys(book), slices.Sorted(slices.Values(constraints.list())); !slices.Equal(got, want) {
		t.Errorf("constraints = %q\n want %q", got, want)
	}
	checkKeys(t, "Holds", book.Holds, holds.list()...)
	checkKeys(t, "Submissions", book.Submissions, submissions.list()...)
}

// TestOpenGraphWithNamedItems checks that the open graph reached from "entry"
// and what a scope names beside "entry" load as their union: the named items
// complete, ended ones included, the other open items with their one event,
// and each record once, also when the closure of a written item loads some
// open items again.
func TestOpenGraphWithNamedItems(t *testing.T) {
	tn := openLoadTenants(t)
	g := seedOpenGraph(t, newFixture(t, tn.first))
	graph := mustLoad(t, tn.store, tn.ctx1, nil, g.scope())

	t.Run("named items", func(t *testing.T) {
		scope := model.Scope{Items: []ids.ItemID{g.started, g.landed}}
		named := mustLoad(t, tn.store, tn.ctx1, nil, scope)
		scope.Items, scope.OpenGraph = append(scope.Items, g.entry), true
		book := mustLoad(t, tn.store, tn.ctx1, nil, scope)
		checkUnion(t, book, named, graph)
		checkConsistent(t, book)
		if len(book.Events[g.started]) < 2 || len(book.PlanVersions[g.started]) != 1 {
			t.Errorf("started comes with %d events and %d plan versions, want all of them",
				len(book.Events[g.started]), len(book.PlanVersions[g.started]))
		}
	})
	t.Run("closure", func(t *testing.T) {
		closure := mustLoad(t, tn.store, tn.ctx1, nil, closureScope(g.registered, g.entry))
		shared := 0
		for id := range closure.Items {
			if _, ok := graph.Items[id]; ok {
				shared++
			}
		}
		if shared < 2 {
			t.Fatalf("the closure and the open graph share %d items, want overlapping loads", shared)
		}
		scope := closureScope(g.registered, g.entry)
		scope.OpenGraph = true
		book := mustLoad(t, tn.store, tn.ctx1, nil, scope)
		checkUnion(t, book, closure, graph)
		checkConsistent(t, book)
	})
}

// TestOpenGraphTenantScoped checks that the open graph reads one tenant's
// rows: the same identifiers in the other tenant, with later state-changing
// events and constraints of their own, change nothing, and a context without
// a tenant is refused. In tenant two "registered" is cancelled, so "started"
// reaches "open in Q" only through a constraint of its own.
func TestOpenGraphTenantScoped(t *testing.T) {
	tn := openLoadTenants(t)
	f1, f2 := newFixture(t, tn.first), newFixture(t, tn.second)
	one, two := seedOpenGraph(t, f1), seedOpenGraph(t, f2)
	if one != two {
		t.Fatalf("the fixtures do not share identifiers: %+v, %+v", one, two)
	}
	addEvents(f1, one.qOpen, ledger.EventCancelled)
	addEvents(f2, two.registered, ledger.EventCancelled)
	f2.dependency(two.started, two.qOpen, ledger.UntilStarted, ledger.BlocksBoard)
	f2.dependency(two.started, two.undone, ledger.UntilCompleted, ledger.BlocksBoard)

	first := mustLoad(t, tn.store, tn.ctx1, nil, one.scope())
	checkKeys(t, "tenant one's items", first.Items,
		one.registered, one.started, one.reopened, one.undone, one.unstarted, one.entry)
	if got, want := constraintNames(first), []string{
		"entry>reopened:completed", "registered>work item 2:completed", "started>registered:started",
	}; !slices.Equal(got, want) {
		t.Errorf("tenant one's constraints = %q, want %q", got, want)
	}
	second := mustLoad(t, tn.store, tn.ctx2, nil, two.scope())
	checkKeys(t, "tenant two's items", second.Items,
		two.started, two.qOpen, two.reopened, two.undone, two.unstarted, two.entry)
	if got, want := constraintNames(second), []string{
		"entry>reopened:completed", "open in Q>started:landed", "started>open in Q:started", "started>work item 2:completed",
	}; !slices.Equal(got, want) {
		t.Errorf("tenant two's constraints = %q, want %q", got, want)
	}

	if _, err := tn.store.Load(context.Background(), nil, one.scope()); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("Load without a tenant: error %v, want tenant.ErrNoTenantInContext", err)
	}
}
