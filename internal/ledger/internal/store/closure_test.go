package store

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

func addEvents(f *fixture, item ids.ItemID, kinds ...ledger.EventKind) {
	f.t.Helper()
	for _, k := range kinds {
		f.event(item, k, ledger.Cause{})
	}
}

// closureWalkthrough is the first table of design-ledger "走查" with
// neighbours. Project P has task T with units U, V and S (S cancelled); V
// depends on U twice (d1 until approved for the start, d2 until boarded for
// boarding) and on X, a unit of P outside T; Q's unit W depends on U (d3). X
// and S have records of the kinds a tier 1 item comes with. P's unit loner,
// R's task otherTask and its unit otherUnit are unrelated to U; X and
// otherUnit depend on loner.
type closureWalkthrough struct {
	p, q, r                     ids.ProjectID
	task, u, v, s, w, x         ids.ItemID
	loner, otherTask, otherUnit ids.ItemID
	otherSubmission             ids.SubmissionID
}

func seedClosureWalkthrough(t *testing.T, f *fixture) closureWalkthrough {
	t.Helper()
	c := closureWalkthrough{p: f.projectID(), q: f.projectID(), r: f.projectID()}
	c.task = f.task(c.p, "T")
	c.u = f.unit(c.p, c.task, "U", nil)
	c.v = f.unit(c.p, c.task, "V", nil)
	c.s = f.unit(c.p, c.task, "S", nil)
	c.w = f.unit(c.q, "", "W", nil)
	c.x = f.unit(c.p, "", "X", nil)
	c.loner = f.unit(c.p, "", "loner", nil)
	c.otherTask = f.task(c.r, "other task")
	c.otherUnit = f.unit(c.r, c.otherTask, "other unit", nil)

	addEvents(f, c.task, ledger.EventCreated)
	addEvents(f, c.u, ledger.EventCreated, ledger.EventStarted, ledger.EventSubmitted, ledger.EventApproved)
	addEvents(f, c.v, ledger.EventCreated, ledger.EventStarted)
	addEvents(f, c.s, ledger.EventCreated, ledger.EventCancelled)
	addEvents(f, c.w, ledger.EventCreated)
	addEvents(f, c.x, ledger.EventCreated, ledger.EventStarted)
	for _, id := range []ids.ItemID{c.loner, c.otherTask, c.otherUnit} {
		addEvents(f, id, ledger.EventCreated)
	}

	f.dependency(c.v, c.u, ledger.UntilApproved, ledger.BlocksStart)
	f.dependency(c.v, c.u, ledger.UntilBoarded, ledger.BlocksBoard)
	f.dependency(c.w, c.u, ledger.UntilLanded, ledger.BlocksStart)
	f.dependency(c.v, c.x, ledger.UntilLanded, ledger.BlocksBoard)
	f.dependency(c.x, c.loner, ledger.UntilStarted, ledger.BlocksPlan)
	f.dependency(c.otherUnit, c.loner, ledger.UntilStarted, ledger.BlocksPlan)

	f.plan(c.u, 1)
	f.submission(c.u, 1)
	f.plan(c.v, 1)
	f.hold(c.w, "", false)
	f.plan(c.x, 1)
	f.submission(c.x, 1)
	f.hold(c.x, "", false)
	f.plan(c.s, 1)
	f.hold(c.s, "", true)
	f.plan(c.otherUnit, 1)
	c.otherSubmission = f.submission(c.otherUnit, 1)
	return c
}

func closureScope(items ...ids.ItemID) model.Scope {
	return model.Scope{Items: items, Closure: true}
}

func itemName(book *model.Book, id ids.ItemID) string {
	if rec, ok := book.Items[id]; ok {
		return rec.Title
	}
	return string(id)
}

// recordsIn counts the records the Book holds of item as the waiting or
// holding side: constraints, holds, plan versions and submissions.
func recordsIn(book *model.Book, item ids.ItemID) int64 {
	n := int64(len(book.PlanVersions[item]))
	for _, c := range book.Constraints {
		if c.Key.Waiting == item {
			n++
		}
	}
	for _, h := range book.Holds {
		if h.Item == item {
			n++
		}
	}
	for _, s := range book.Submissions {
		if s.Unit == item {
			n++
		}
	}
	return n
}

// recordsOf counts the same records in the tables.
func recordsOf(t *testing.T, h *gorm.DB, item ids.ItemID) int64 {
	t.Helper()
	return countWhere[constraintRow](t, h, "waiting_id = ?", item) + countWhere[holdRow](t, h, "item_id = ?", item) +
		countWhere[planVersionRow](t, h, "item_id = ?", item) + countWhere[submissionRow](t, h, "unit_id = ?", item)
}

// checkTiers checks that the Book holds exactly the items of tier1 and tier2,
// each with all its events, the tier 1 items with all their constraints as
// the waiting side, holds, plan versions and submissions, and the tier 2
// items with none of them.
func checkTiers(t *testing.T, h *gorm.DB, book *model.Book, tier1, tier2 []ids.ItemID) {
	t.Helper()
	checkKeys(t, "Items", book.Items, union(tier1, tier2)...)
	for _, id := range union(tier1, tier2) {
		if got, want := int64(len(book.Events[id])), countWhere[eventRow](t, h, "item_id = ?", id); got != want {
			t.Errorf("%s has %d events, want %d", itemName(book, id), got, want)
		}
	}
	for _, id := range tier1 {
		if got, want := recordsIn(book, id), recordsOf(t, h, id); got != want {
			t.Errorf("tier 1 item %s has %d records, want %d", itemName(book, id), got, want)
		}
	}
	for _, id := range tier2 {
		if got := recordsIn(book, id); got != 0 {
			t.Errorf("tier 2 item %s has %d records, want none", itemName(book, id), got)
		}
	}
}

// checkConsistent checks that every record of the Book names items the Book
// holds and that each event and constraint is held once.
func checkConsistent(t *testing.T, book *model.Book) {
	t.Helper()
	has := func(what string, id ids.ItemID) {
		t.Helper()
		if _, ok := book.Items[id]; !ok {
			t.Errorf("%s names %s, which the Book does not hold", what, id)
		}
	}
	events := map[ids.EventID]bool{}
	for item, list := range book.Events {
		has("an event", item)
		for _, e := range list {
			if events[e.ID] {
				t.Errorf("event %s is held twice", e.ID)
			}
			events[e.ID] = true
		}
	}
	constraints := map[string]bool{}
	for _, c := range book.Constraints {
		has("a constraint", c.Key.Waiting)
		has("a constraint", c.Key.Counterpart)
		if len(book.Events[c.Key.Counterpart]) == 0 {
			t.Errorf("the counterpart %s of a constraint comes without events", itemName(book, c.Key.Counterpart))
		}
		key := fmt.Sprintf("%+v %v", c.Key, c.RegisteredAt)
		if constraints[key] {
			t.Errorf("constraint %s is held twice", key)
		}
		constraints[key] = true
	}
	for _, h := range book.Holds {
		has("a hold", h.Item)
	}
	for _, s := range book.Submissions {
		has("a submission", s.Unit)
	}
}

// constraintNames names the Book's constraints as waiting>counterpart:until,
// sorted.
func constraintNames(book *model.Book) []string {
	var out []string
	for _, c := range book.Constraints {
		name := fmt.Sprintf("%s>%s:%s", itemName(book, c.Key.Waiting), itemName(book, c.Key.Counterpart), c.Key.Until)
		if c.Removed != nil {
			name += " removed"
		}
		out = append(out, name)
	}
	slices.Sort(out)
	return out
}

// TestClosureWalkthroughU checks the closure of U in the walkthrough: U, its
// task T and its waiters V and W (of another project) in tier 1, the
// counterpart X and T's other unit S in tier 2, and nothing unrelated.
func TestClosureWalkthroughU(t *testing.T) {
	tn := openLoadTenants(t)
	c := seedClosureWalkthrough(t, newFixture(t, tn.first))
	for _, id := range []ids.ItemID{c.x, c.s} {
		if recordsOf(t, tn.first, id) == 0 {
			t.Fatalf("the fixture gives %s no records to leave out", id)
		}
	}

	book := mustLoad(t, tn.store, tn.ctx1, nil, closureScope(c.u))
	checkTiers(t, tn.first, book, []ids.ItemID{c.u, c.task, c.v, c.w}, []ids.ItemID{c.x, c.s})
	checkConsistent(t, book)
	want := []string{"V>U:approved", "V>U:boarded", "V>X:landed", "W>U:landed"}
	if got := constraintNames(book); !slices.Equal(got, want) {
		t.Errorf("constraints = %q, want %q", got, want)
	}
	for id, rec := range book.Items {
		if rec.Project != c.p && rec.Project != c.q {
			t.Errorf("item %s of project %s is loaded", itemName(book, id), rec.Project)
		}
	}
}

// TestClosureWorkItemsAndTasks checks that a waiter on a work item under the
// written unit and a waiter on the task of the written unit are loaded, that a
// counterpart that is a work item brings its unit as tier 2 and that a
// written work item brings its unit and task.
func TestClosureWorkItemsAndTasks(t *testing.T) {
	tn := openLoadTenants(t)
	f := newFixture(t, tn.first)
	p, q := f.projectID(), f.projectID()
	task := f.task(p, "T")
	u := f.unit(p, task, "U", nil)
	sibling := f.unit(p, task, "sibling", nil)
	wi := f.workItem(p, u, "1")
	onWorkItem := f.unit(p, "", "waits on U's work item", nil)
	onTask := f.unit(q, "", "waits on T", nil)
	onSibling := f.unit(p, "", "waits on the sibling", nil)
	yTask := f.task(q, "Y's task")
	y := f.unit(q, yTask, "Y", nil)
	wy := f.workItem(q, y, "1")
	for _, id := range []ids.ItemID{task, u, sibling, wi, onWorkItem, onTask, onSibling, yTask, y, wy} {
		addEvents(f, id, ledger.EventCreated)
	}
	f.dependency(onWorkItem, wi, ledger.UntilLanded, ledger.BlocksStart)
	f.dependency(onTask, task, ledger.UntilLanded, ledger.BlocksStart)
	f.dependency(onSibling, sibling, ledger.UntilLanded, ledger.BlocksStart)
	f.dependency(u, wy, ledger.UntilLanded, ledger.BlocksBoard)
	f.plan(u, 1)
	f.plan(y, 1)
	f.plan(sibling, 1)

	cases := []struct {
		name         string
		written      ids.ItemID
		tier1, tier2 []ids.ItemID
	}{
		{
			name: "a written unit", written: u,
			tier1: []ids.ItemID{u, task, onWorkItem, onTask}, tier2: []ids.ItemID{wi, wy, y, sibling},
		},
		{
			name: "a written work item", written: wi,
			tier1: []ids.ItemID{wi, u, task, onWorkItem, onTask}, tier2: []ids.ItemID{wy, y, sibling},
		},
		{
			name: "another unit of the task", written: sibling,
			tier1: []ids.ItemID{sibling, task, onSibling, onTask}, tier2: []ids.ItemID{u},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			book := mustLoad(t, tn.store, tn.ctx1, nil, closureScope(c.written))
			checkTiers(t, tn.first, book, c.tier1, c.tier2)
			checkConsistent(t, book)
		})
	}
}

// TestClosureHoldsNaming checks that an unreleased hold naming the written
// item loads its holder, of another project too, with the holder's holds and
// events, and that a released hold or a hold naming another item does not.
func TestClosureHoldsNaming(t *testing.T) {
	tn := openLoadTenants(t)
	f := newFixture(t, tn.first)
	p, q := f.projectID(), f.projectID()
	u := f.unit(p, "", "U", nil)
	other := f.unit(p, "", "other", nil)
	holder := f.unit(q, "", "holder", nil)
	formerHolder := f.unit(p, "", "former holder", nil)
	otherHolder := f.unit(p, "", "holds another unit", nil)
	for _, id := range []ids.ItemID{u, other, holder, formerHolder, otherHolder} {
		addEvents(f, id, ledger.EventCreated, ledger.EventStarted)
	}
	live := f.hold(holder, u, false)
	earlier := f.hold(holder, "", true)
	f.hold(formerHolder, u, true)
	f.hold(otherHolder, other, false)

	book := mustLoad(t, tn.store, tn.ctx1, nil, closureScope(u))
	checkTiers(t, tn.first, book, []ids.ItemID{u, holder}, nil)
	checkConsistent(t, book)
	checkKeys(t, "Holds", book.Holds, live, earlier)
	if h := book.Holds[live]; h.Counterpart != u || h.Released != nil {
		t.Errorf("hold = %+v, want an unreleased hold naming U", h)
	}
}

// TestClosureIgnoresRemoved checks that a removed dependency or a cancelled
// wait on the written unit, on its work item or on its task makes no waiter,
// while a live constraint does, with the removed constraint of the same key
// beside it.
func TestClosureIgnoresRemoved(t *testing.T) {
	tn := openLoadTenants(t)
	f := newFixture(t, tn.first)
	p := f.projectID()
	task := f.task(p, "T")
	u := f.unit(p, task, "U", nil)
	wi := f.workItem(p, u, "1")
	removedDependency := f.unit(p, "", "removed dependency", nil)
	cancelledWait := f.unit(p, "", "cancelled wait", nil)
	removedOnWorkItem := f.unit(p, "", "removed on the work item", nil)
	removedOnTask := f.unit(p, "", "removed on the task", nil)
	live := f.unit(p, "", "live after a removed one", nil)
	for _, id := range []ids.ItemID{task, u, wi, removedDependency, cancelledWait, removedOnWorkItem, removedOnTask, live} {
		addEvents(f, id, ledger.EventCreated)
	}
	removed := func(key ledger.ConstraintKey) {
		f.cseq++
		f.constraint(f.cseq, key, true)
	}
	dependency := func(waiting, counterpart ids.ItemID) ledger.ConstraintKey {
		return ledger.ConstraintKey{
			Kind: ledger.ConstraintDependency, Waiting: waiting, Counterpart: counterpart,
			Until: ledger.UntilLanded, Blocks: ledger.BlocksStart,
		}
	}
	removed(dependency(removedDependency, u))
	removed(ledger.ConstraintKey{Kind: ledger.ConstraintWait, Waiting: cancelledWait, Counterpart: u})
	removed(dependency(removedOnWorkItem, wi))
	removed(dependency(removedOnTask, task))
	removed(dependency(live, u))
	f.dependency(live, u, ledger.UntilLanded, ledger.BlocksStart)

	book := mustLoad(t, tn.store, tn.ctx1, nil, closureScope(u))
	checkTiers(t, tn.first, book, []ids.ItemID{u, task, live}, nil)
	checkConsistent(t, book)
	want := []string{"live after a removed one>U:landed", "live after a removed one>U:landed removed"}
	if got := constraintNames(book); !slices.Equal(got, want) {
		t.Errorf("constraints = %q, want %q", got, want)
	}
}

// TestClosureTiers checks what each tier comes with when the written item
// changes, that the closure of named objects is the union of their closures
// with each record held once, and that a scope whose named objects reach no
// item loads no item.
func TestClosureTiers(t *testing.T) {
	tn := openLoadTenants(t)
	f := newFixture(t, tn.first)
	c := seedClosureWalkthrough(t, f)
	projectDecision := f.decision(c.p, "", "")

	t.Run("a unit of V's is tier 2 when V is written", func(t *testing.T) {
		book := mustLoad(t, tn.store, tn.ctx1, nil, closureScope(c.v))
		checkTiers(t, tn.first, book, []ids.ItemID{c.v, c.task}, []ids.ItemID{c.u, c.x, c.s})
		checkConsistent(t, book)
	})

	t.Run("named objects", func(t *testing.T) {
		ofU := mustLoad(t, tn.store, tn.ctx1, nil, closureScope(c.u))
		ofV := mustLoad(t, tn.store, tn.ctx1, nil, closureScope(c.v))
		ofSubmission := mustLoad(t, tn.store, tn.ctx1, nil,
			model.Scope{Submissions: []ids.SubmissionID{c.otherSubmission}, Closure: true})
		book := mustLoad(t, tn.store, tn.ctx1, nil, model.Scope{
			Items: []ids.ItemID{c.u, c.v}, Submissions: []ids.SubmissionID{c.otherSubmission}, Closure: true,
		})
		checkKeys(t, "Items", book.Items,
			union(sortedKeys(ofU.Items), sortedKeys(ofV.Items), sortedKeys(ofSubmission.Items))...)
		checkTiers(t, tn.first, book,
			[]ids.ItemID{c.u, c.v, c.task, c.w, c.otherUnit, c.otherTask}, []ids.ItemID{c.x, c.s, c.loner})
		checkConsistent(t, book)
		want := slices.Concat(constraintNames(ofU), constraintNames(ofSubmission))
		slices.Sort(want)
		if got := constraintNames(book); !slices.Equal(got, want) {
			t.Errorf("constraints = %q, want %q", got, want)
		}
	})

	t.Run("no item", func(t *testing.T) {
		statements := countQueries(t, tn.first)
		before := statements()
		book := mustLoad(t, tn.store, tn.ctx1, nil, model.Scope{Closure: true})
		if len(book.Items) != 0 || statements() != before {
			t.Errorf("Closure alone loaded %d items with %d statements, want none", len(book.Items), statements()-before)
		}
		for name, scope := range map[string]model.Scope{
			"an unknown item":                {Items: []ids.ItemID{ids.New[ids.ItemID]()}, Closure: true},
			"a decision of the project only": {Decisions: []ids.DecisionID{projectDecision}, Closure: true},
		} {
			book := mustLoad(t, tn.store, tn.ctx1, nil, scope)
			if len(book.Items)+len(book.Events)+len(book.Constraints)+len(book.Holds) != 0 {
				t.Errorf("%s: Book = %+v, want no item", name, book)
			}
		}
	})
}

// recorded is a statement run on the database: its text and arguments.
type recorded struct {
	sql  string
	vars []any
}

// recordQueries returns a function that runs fn and returns the SELECT
// statements run on handle's database meanwhile. A subquery GORM renders into
// a statement runs the query callbacks as a dry run and is not recorded.
func recordQueries(t *testing.T, handle *gorm.DB) func(fn func()) []recorded {
	t.Helper()
	var (
		mu  sync.Mutex
		on  bool
		got []recorded
	)
	if err := handle.Callback().Query().Register("record-queries:"+t.Name(), func(db *gorm.DB) {
		mu.Lock()
		defer mu.Unlock()
		if on && !db.DryRun {
			got = append(got, recorded{sql: db.Statement.SQL.String(), vars: slices.Clone(db.Statement.Vars)})
		}
	}); err != nil {
		t.Fatalf("register the statement recorder: %v", err)
	}
	return func(fn func()) []recorded {
		mu.Lock()
		on, got = true, nil
		mu.Unlock()
		fn()
		mu.Lock()
		defer mu.Unlock()
		on = false
		return got
	}
}

var planLine = regexp.MustCompile(`^(SEARCH|SCAN) (?:TABLE )?(\w+)(?: USING (?:COVERING )?INDEX (\w+))?`)

// checkPlans runs EXPLAIN QUERY PLAN on each statement and checks that it
// searches its ledger table with an index of the migration and scans none. It
// returns the indexes used.
func checkPlans(t *testing.T, handle *gorm.DB, statements []recorded) map[string]bool {
	t.Helper()
	var names []string
	query(t, handle, &names, "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name LIKE 'ledger_%'")
	known := newSet(names...)
	used := map[string]bool{}
	for _, s := range statements {
		var plan []struct{ Detail string }
		query(t, handle, &plan, "EXPLAIN QUERY PLAN "+s.sql, s.vars...)
		searched := false
		for _, line := range plan {
			m := planLine.FindStringSubmatch(line.Detail)
			switch {
			case m == nil || !strings.HasPrefix(m[2], "ledger_"):
			case m[1] == "SCAN":
				t.Errorf("%s\nscans %s: %s", s.sql, m[2], line.Detail)
			case known.has(m[3]):
				searched = true
				used[m[3]] = true
			default:
				t.Errorf("%s\nuses no index of the migration: %s", s.sql, line.Detail)
			}
		}
		if !searched {
			t.Errorf("%s\nsearches no ledger table with an index: %+v", s.sql, plan)
		}
	}
	return used
}

// bulk collects the rows of a large fixture and inserts them a hundred to a
// statement. Identifiers, times and sequence numbers come from f.
type bulk struct {
	f           *fixture
	items       []itemRow
	events      []eventRow
	constraints []constraintRow
	holds       []holdRow
}

func (b *bulk) item(kind ledger.ItemKind, project ids.ProjectID, parent ids.ItemID) ids.ItemID {
	f := b.f
	f.t.Helper()
	rec := ledger.ItemRecord{
		ID: nextID[ids.ItemID](&f.ids), Kind: kind, Project: project, Parent: parent, Title: string(kind),
		CreatedAt: f.now(), CreatedBy: f.engine(),
	}
	if kind == ledger.ItemWorkItem {
		rec.WorkItem = &ledger.WorkItemFields{Number: "1"}
	} else {
		rec.Unit = &ledger.UnitFields{Priority: ledger.PriorityNormal}
	}
	row, _, err := newItemRows(rec)
	if err != nil {
		f.t.Fatalf("item row: %v", err)
	}
	b.items = append(b.items, row)
	f.project[rec.ID] = project
	return rec.ID
}

func (b *bulk) event(item ids.ItemID, kinds ...ledger.EventKind) {
	f := b.f
	f.t.Helper()
	for _, kind := range kinds {
		f.seq[item]++
		row, err := newEventRow(ledger.EventRecord{
			ID: nextID[ids.EventID](&f.ids), Item: item, Seq: f.seq[item], Kind: kind, Payload: ledger.PayloadFor(kind),
			By: ledger.By{Registrant: f.engine(), Reason: string(kind)}, At: f.now(),
		})
		if err != nil {
			f.t.Fatalf("event row: %v", err)
		}
		b.events = append(b.events, row)
	}
}

func (b *bulk) dependency(waiting, counterpart ids.ItemID, blocks ledger.Blocks) {
	f := b.f
	f.cseq++
	b.constraints = append(b.constraints, newConstraintRow(ledger.ConstraintRecord{
		Key: ledger.ConstraintKey{
			Kind: ledger.ConstraintDependency, Waiting: waiting, Counterpart: counterpart,
			Until: ledger.UntilLanded, Blocks: blocks,
		},
		Reason: "because", RegisteredAt: f.now(), RegisteredBy: f.engine(),
	}, f.cseq, f.project[waiting]))
}

func (b *bulk) hold(item, counterpart ids.ItemID) {
	f := b.f
	b.holds = append(b.holds, newHoldRow(ledger.HoldRecord{
		ID: nextID[ids.HoldID](&f.ids), Item: item, Reason: "waiting", Counterpart: counterpart,
		PlacedAt: f.now(), PlacedBy: f.engine(),
	}, f.project[item]))
}

func (b *bulk) insert() {
	insertChunks(b.f.t, b.f.h, b.items)
	insertChunks(b.f.t, b.f.h, b.events)
	insertChunks(b.f.t, b.f.h, b.constraints)
	insertChunks(b.f.t, b.f.h, b.holds)
}

func insertChunks[R any](t *testing.T, h *gorm.DB, rows []R) {
	t.Helper()
	for len(rows) > 0 {
		chunk := rows[:min(len(rows), 100)]
		insert(t, h, &chunk)
		rows = rows[len(chunk):]
	}
}

// seedScale seeds the walkthrough's shape at a size, across five projects:
// task T with units U and sibling and U's work item; open units, each waiting
// on U, on the work item or on T and on an ended unit (or an ended unit's work
// item), every fifth one holding U; and four ended units per open unit. It
// returns U.
func seedScale(t *testing.T, f *fixture, open int) ids.ItemID {
	t.Helper()
	projects := make([]ids.ProjectID, 5)
	for i := range projects {
		projects[i] = f.projectID()
	}
	task := f.task(projects[0], "T")
	u := f.unit(projects[0], task, "U", nil)
	wi := f.workItem(projects[0], u, "1")
	sibling := f.unit(projects[0], task, "sibling", nil)
	for _, id := range []ids.ItemID{task, u, wi, sibling} {
		addEvents(f, id, ledger.EventCreated)
	}
	b := &bulk{f: f}
	ended := make([]ids.ItemID, 4*open)
	for i := range ended {
		ended[i] = b.item(ledger.ItemUnit, projects[i%len(projects)], "")
		b.event(ended[i], ledger.EventCreated, ledger.EventCompleted)
	}
	awaited := []ids.ItemID{u, wi, task}
	for i := range open {
		project := projects[i%len(projects)]
		o := b.item(ledger.ItemUnit, project, "")
		b.event(o, ledger.EventCreated, ledger.EventStarted)
		b.dependency(o, awaited[i%len(awaited)], ledger.BlocksStart)
		counterpart := ended[i]
		if i%4 == 0 {
			counterpart = b.item(ledger.ItemWorkItem, project, ended[i])
			b.event(counterpart, ledger.EventCreated)
		}
		b.dependency(o, counterpart, ledger.BlocksBoard)
		if i%5 == 0 {
			b.hold(o, u)
		}
	}
	b.insert()
	return u
}

// TestClosureStatementCountAndIndexes checks that the closure of U runs as many
// statements with 10 open units as with 150 open and 600 ended units, and
// that each statement searches with the index of the migration meant for it.
func TestClosureStatementCountAndIndexes(t *testing.T) {
	tn := openLoadTenants(t)
	small := seedScale(t, newFixture(t, tn.first), 10)
	large := seedScale(t, newFixture(t, tn.second), 150)
	record := recordQueries(t, tn.first)

	var smallBook, largeBook *model.Book
	smallRun := record(func() { smallBook = mustLoad(t, tn.store, tn.ctx1, nil, closureScope(small)) })
	largeRun := record(func() { largeBook = mustLoad(t, tn.store, tn.ctx2, nil, closureScope(large)) })
	if len(smallRun) == 0 || len(smallRun) != len(largeRun) {
		t.Errorf("statements with 10 open units = %d, with 150 = %d, want equal", len(smallRun), len(largeRun))
	}
	if len(smallBook.Items) >= len(largeBook.Items) || len(largeBook.Items) < 150 {
		t.Errorf("loaded %d items of the small fixture and %d of the large one", len(smallBook.Items), len(largeBook.Items))
	}
	checkConsistent(t, largeBook)

	want := []string{
		"ledger_constraints_counterpart", "ledger_constraints_waiting", "ledger_corrections_item",
		"ledger_events_item_seq", "ledger_holds_counterpart", "ledger_holds_item", "ledger_items_parent",
		"ledger_submissions_unit", "sqlite_autoindex_ledger_items_1", "sqlite_autoindex_ledger_plan_versions_1",
		"sqlite_autoindex_ledger_unit_origins_1",
	}
	if used := sortedKeys(checkPlans(t, tn.second, largeRun)); !slices.Equal(used, want) {
		t.Errorf("indexes used = %q\n want %q", used, want)
	}
}

// TestClosureTenantScoped checks that the closure reads one tenant's rows: a
// waiter that exists in one tenant only, with identifiers both tenants use, is
// loaded in its own tenant alone, and a context without a tenant is refused.
func TestClosureTenantScoped(t *testing.T) {
	tn := openLoadTenants(t)
	f1, f2 := newFixture(t, tn.first), newFixture(t, tn.second)
	one, two := seedClosureWalkthrough(t, f1), seedClosureWalkthrough(t, f2)
	if one != two {
		t.Fatalf("the fixtures do not share identifiers: %+v, %+v", one, two)
	}
	f1.dependency(one.otherTask, one.u, ledger.UntilLanded, ledger.BlocksStart)
	f2.dependency(two.loner, two.u, ledger.UntilLanded, ledger.BlocksStart)

	first := mustLoad(t, tn.store, tn.ctx1, nil, closureScope(one.u))
	checkTiers(t, tn.first, first, []ids.ItemID{one.u, one.task, one.v, one.w, one.otherTask}, []ids.ItemID{one.x, one.s})
	second := mustLoad(t, tn.store, tn.ctx2, nil, closureScope(two.u))
	checkTiers(t, tn.second, second, []ids.ItemID{two.u, two.task, two.v, two.w, two.loner}, []ids.ItemID{two.x, two.s})

	if _, err := tn.store.Load(context.Background(), nil, closureScope(one.u)); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("Load without a tenant: error %v, want tenant.ErrNoTenantInContext", err)
	}
}
