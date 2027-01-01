package store

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	. "github.com/wangzw/deepflow/internal/ledger/internal/reads/readstest"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// fixtureWrites returns the Writes that put b, a Book like Fixture, into the
// tables: each record as a new one, and the corrections, notes, answers and
// withdrawals as the writes Persist takes for them. A correction may replace
// only an event's reason or a decision's rationale, as Fixture's do.
func fixtureWrites(t *testing.T, b *model.Book) model.Writes {
	t.Helper()
	var w model.Writes
	for _, id := range sortedKeys(b.Items) {
		w.Items = append(w.Items, b.Items[id])
	}
	for _, item := range sortedKeys(b.Events) {
		for _, e := range b.Events[item] {
			for _, c := range e.Corrections {
				if c.Event == nil || c.Event.Cause != nil || c.Event.IssueTexts != nil {
					t.Fatalf("event %s: correction %+v replaces more than the reason", e.ID, c)
				}
				w.Corrections = append(w.Corrections, model.CorrectionWrite{
					Event: e.ID, Record: c, NewEvent: &ledger.EventFix{Reason: &e.By.Reason},
				})
			}
			e.Corrections = nil
			w.Events = append(w.Events, e)
		}
	}
	w.Constraints = b.Constraints
	for _, id := range sortedKeys(b.Holds) {
		w.Holds = append(w.Holds, b.Holds[id])
	}
	for _, id := range sortedKeys(b.PlanVersions) {
		w.PlanVersions = append(w.PlanVersions, b.PlanVersions[id]...)
	}
	for _, id := range sortedKeys(b.Submissions) {
		w.Submissions = append(w.Submissions, b.Submissions[id])
	}
	for _, id := range sortedKeys(b.Decisions) {
		d := b.Decisions[id]
		for _, c := range d.Corrections {
			if f := c.Decision; f == nil || f.Question != nil || f.Options != nil || f.Choice != nil || f.Undo != nil ||
				f.Basis != nil {
				t.Fatalf("decision %s: correction %+v replaces more than the rationale", id, c)
			}
			w.Corrections = append(w.Corrections, model.CorrectionWrite{
				Decision: id, Record: c, NewDecision: &ledger.DecisionFix{Rationale: &d.Rationale},
			})
		}
		d.Corrections = nil
		w.Decisions = append(w.Decisions, d)
	}
	for _, id := range sortedKeys(b.Pendings) {
		p := b.Pendings[id]
		for _, n := range p.Notes {
			w.PendingNotes = append(w.PendingNotes, model.PendingNoteWrite{Pending: id, Note: n})
		}
		if p.Answer != nil {
			w.PendingAnswers = append(w.PendingAnswers, model.PendingAnswerWrite{Pending: id, Answer: *p.Answer})
		}
		if p.Withdrawn != nil {
			w.PendingWithdrawals = append(w.PendingWithdrawals, model.PendingWithdrawal{Pending: id, Removal: *p.Withdrawn})
		}
		p.Notes, p.Answer, p.Withdrawn = nil, nil, nil
		w.Pendings = append(w.Pendings, p)
	}
	return w
}

// lookupWorld is a store whose tenant one holds a Book, Fixture changed by
// edit, written through Persist, and a Mem over the same Book.
type lookupWorld struct {
	loadTenants
	mem *Mem
}

func openLookupWorld(t *testing.T, edits ...func(*model.Book)) lookupWorld {
	t.Helper()
	tn := openLoadTenants(t)
	b := Fixture()
	for _, edit := range edits {
		edit(b)
	}
	mustPersist(t, tn, fixtureWrites(t, b))
	return lookupWorld{loadTenants: tn, mem: NewMem(b)}
}

// read runs fn in a read-only transaction of tenant one.
func (w lookupWorld) read(t *testing.T, fn func(tx *gorm.DB)) {
	t.Helper()
	if err := dbtx.ReadOnly(w.ctx1, w.first, nil, func(tx *gorm.DB) error { fn(tx); return nil }); err != nil {
		t.Fatalf("read-only transaction: %v", err)
	}
}

// lookupCall is one call of a Lookup method. Its answer prints the same for
// equal answers: lists of records become sorted identifiers.
type lookupCall func(l model.Lookup, ctx context.Context, tx *gorm.DB) (any, error)

func callItems(q model.ItemQuery) lookupCall {
	return func(l model.Lookup, ctx context.Context, tx *gorm.DB) (any, error) { return l.Items(ctx, tx, q) }
}

func callChildren(parents ...ids.ItemID) lookupCall {
	return func(l model.Lookup, ctx context.Context, tx *gorm.DB) (any, error) {
		return l.Children(ctx, tx, parents)
	}
}

func callWaiters(of ...ids.ItemID) lookupCall {
	return func(l model.Lookup, ctx context.Context, tx *gorm.DB) (any, error) { return l.Waiters(ctx, tx, of) }
}

func callConstraints(q model.ConstraintQuery) lookupCall {
	return func(l model.Lookup, ctx context.Context, tx *gorm.DB) (any, error) {
		records, err := l.Constraints(ctx, tx, q)
		var out []string
		for _, c := range records {
			out = append(out, link(c.Key.Waiting, c.Key.Counterpart))
		}
		slices.Sort(out)
		return out, err
	}
}

// link names a constraint of Fixture, where no two share both ends.
func link(waiting, counterpart ids.ItemID) string { return string(waiting) + ">" + string(counterpart) }

// links names constraints given as pairs of ends, sorted.
func links(ends ...ids.ItemID) []string {
	var out []string
	for i := 0; i < len(ends); i += 2 {
		out = append(out, link(ends[i], ends[i+1]))
	}
	slices.Sort(out)
	return out
}

func holdIDs(holds []ledger.HoldRecord) []ids.HoldID {
	var out []ids.HoldID
	for _, h := range holds {
		out = append(out, h.ID)
	}
	return out
}

func callHolds(q model.HoldQuery) lookupCall {
	return func(l model.Lookup, ctx context.Context, tx *gorm.DB) (any, error) {
		records, err := l.Holds(ctx, tx, q)
		out := holdIDs(records)
		slices.Sort(out)
		return out, err
	}
}

func callHoldsNaming(of ...ids.ItemID) lookupCall {
	return func(l model.Lookup, ctx context.Context, tx *gorm.DB) (any, error) {
		named, err := l.HoldsNaming(ctx, tx, of)
		out := map[ids.ItemID][]ids.HoldID{}
		for item, list := range named {
			out[item] = holdIDs(list)
		}
		return out, err
	}
}

func callDecisions(q model.DecisionQuery) lookupCall {
	return func(l model.Lookup, ctx context.Context, tx *gorm.DB) (any, error) { return l.Decisions(ctx, tx, q) }
}

func callPendings(q model.PendingQuery) lookupCall {
	return func(l model.Lookup, ctx context.Context, tx *gorm.DB) (any, error) { return l.Pendings(ctx, tx, q) }
}

type lookupCase struct {
	name string
	call lookupCall
	want any
}

// checkLookups runs each case on the store and on the Mem in one transaction
// and compares both answers with want.
func checkLookups(t *testing.T, w lookupWorld, cases []lookupCase) {
	t.Helper()
	w.read(t, func(tx *gorm.DB) {
		for _, c := range cases {
			for name, l := range map[string]model.Lookup{"store": w.store, "mem": w.mem} {
				got, err := c.call(l, w.ctx1, tx)
				if err != nil || fmt.Sprint(got) != fmt.Sprint(c.want) {
					t.Errorf("%s on the %s = %v, %v; want %v", c.name, name, got, err, c.want)
				}
			}
		}
	})
}

type itemIDs = []ids.ItemID

// TestLookupItems checks that Items selects by each stored attribute and by
// their combination, in ascending order, as the Mem does.
func TestLookupItems(t *testing.T) {
	checkLookups(t, openLookupWorld(t), []lookupCase{
		{
			"units of project A", callItems(model.ItemQuery{Project: ProjectA, Kinds: []ledger.ItemKind{ledger.ItemUnit}}),
			itemIDs{UnitReturned, UnitLanded, UnitCancelled, UnitBlocked, UnitOfEndedTask},
		},
		{"tasks", callItems(model.ItemQuery{Kinds: []ledger.ItemKind{ledger.ItemTask}}), itemIDs{TaskA, TaskEnded, TaskB}},
		{"parent", callItems(model.ItemQuery{Parent: UnitReturned}), itemIDs{WorkItemCompleted, WorkItemStarted}},
		{"requirement", callItems(model.ItemQuery{Requirement: RequirementA}), itemIDs{TaskA}},
		{"report", callItems(model.ItemQuery{Report: ReportA}), itemIDs{TaskEnded}},
		{
			"identifiers", callItems(model.ItemQuery{IDs: itemIDs{UnitStartableB, TaskA, UnknownItem, TaskA}}),
			itemIDs{TaskA, UnitStartableB},
		},
		{
			"latest state", callItems(model.ItemQuery{Project: ProjectB, LatestStateKinds: []ledger.EventKind{ledger.EventCreated}}),
			itemIDs{TaskB, UnitStartableB},
		},
		{"no match", callItems(model.ItemQuery{Project: ProjectA, Parent: TaskB}), itemIDs{}},
		{"all", callItems(model.ItemQuery{}), allItems},
	})
}

// unitRelanded is a unit of TaskB whose landing was deleted, so its latest
// state-changing event not deleted is its start.
const unitRelanded ids.ItemID = "00000000-0000-7000-8000-040000000099"

// addUnitRelanded adds unitRelanded and its events to b.
func addUnitRelanded(b *model.Book) {
	at := time.Date(2026, time.May, 1, 8, 0, 0, 0, time.UTC)
	engine := ledger.Registrant{Kind: ledger.RegistrantKindEngine}
	b.Items[unitRelanded] = ledger.ItemRecord{
		ID: unitRelanded, Kind: ledger.ItemUnit, Project: ProjectB, Parent: TaskB, Title: "relanded",
		CreatedAt: at, CreatedBy: engine, Unit: &ledger.UnitFields{Priority: ledger.PriorityNormal},
	}
	for i, kind := range []ledger.EventKind{ledger.EventCreated, ledger.EventStarted, ledger.EventLanded} {
		b.Events[unitRelanded] = append(b.Events[unitRelanded], ledger.EventRecord{
			ID: ids.EventID(fmt.Sprintf("00000000-0000-7000-8000-05000000099%d", i)), Item: unitRelanded, Seq: i + 1,
			Kind: kind, Payload: ledger.PayloadFor(kind), By: ledger.By{Registrant: engine},
			At: at.Add(time.Duration(i) * time.Minute),
		})
	}
	b.Events[unitRelanded][2].Deleted = &ledger.Deletion{At: at.Add(time.Hour), By: engine, Reason: "wrong unit"}
}

// TestLookupLatestStateKinds checks that LatestStateKinds selects by the
// latest state-changing event not deleted, found with ledger_events_state.
func TestLookupLatestStateKinds(t *testing.T) {
	w := openLookupWorld(t, addUnitRelanded)
	kinds := func(k ...ledger.EventKind) lookupCall { return callItems(model.ItemQuery{LatestStateKinds: k}) }
	checkLookups(t, w, []lookupCase{
		{"landed", kinds(ledger.EventLanded), itemIDs{UnitLanded, UnitOfEndedTask}},
		{"started", kinds(ledger.EventStarted), itemIDs{
			UnitReturned, WorkItemStarted, UnitStartedB, UnitApprovedReturned, UnitReworkedApproved, unitRelanded,
		}},
		{"ended", kinds(ledger.EventCompleted, ledger.EventCancelled), itemIDs{WorkItemCompleted, UnitCancelled, TaskEnded}},
		{"not a state", kinds(ledger.EventIssueLinked), itemIDs{}},
	})
	record := recordQueries(t, w.first)
	statements := record(func() {
		w.read(t, func(tx *gorm.DB) {
			_, _ = w.store.Items(w.ctx1, tx, model.ItemQuery{LatestStateKinds: []ledger.EventKind{ledger.EventStarted}})
		})
	})
	if !checkPlans(t, w.first, statements)["ledger_events_state"] {
		t.Errorf("the latest state-changing events are not read with ledger_events_state: %+v", statements)
	}
}

// TestLookupChildren checks that Children lists the children of each parent
// that has any and none for an unknown or empty identifier.
func TestLookupChildren(t *testing.T) {
	checkLookups(t, openLookupWorld(t), []lookupCase{
		{"parents", callChildren(TaskA, UnitReturned, UnitLanded, TaskB, UnknownItem, ""), map[ids.ItemID]itemIDs{
			TaskA:        {UnitReturned, UnitLanded, UnitCancelled, UnitBlocked},
			UnitReturned: {WorkItemCompleted, WorkItemStarted},
			TaskB:        {UnitStartedB, UnitStartableB, UnitApprovedReturned, UnitReworkedApproved},
		}},
		{"none", callChildren(), map[ids.ItemID]itemIDs{}},
	})
}

// TestLookupConstraints checks that Constraints selects by waiting item,
// counterpart and project, removed ones only when asked.
func TestLookupConstraints(t *testing.T) {
	live := links(UnitBlocked, UnitLanded, UnitBlocked, TaskEnded, UnitBlocked, UnitStartedB,
		UnitStartableB, WorkItemCompleted, UnitStartableB, UnitLanded, UnitOfEndedTask, UnitCancelled)
	checkLookups(t, openLookupWorld(t), []lookupCase{
		{"all live", callConstraints(model.ConstraintQuery{}), live},
		{
			"waiting", callConstraints(model.ConstraintQuery{Waiting: itemIDs{UnitBlocked}}),
			links(UnitBlocked, UnitLanded, UnitBlocked, TaskEnded, UnitBlocked, UnitStartedB),
		},
		{
			"waiting with removed", callConstraints(model.ConstraintQuery{Waiting: itemIDs{UnitBlocked}, IncludeRemoved: true}),
			links(UnitBlocked, UnitLanded, UnitBlocked, TaskEnded, UnitBlocked, UnitStartedB, UnitBlocked, UnitCancelled),
		},
		{
			"counterparts", callConstraints(model.ConstraintQuery{Counterparts: itemIDs{UnitLanded, UnitReturned}}),
			links(UnitBlocked, UnitLanded, UnitStartableB, UnitLanded),
		},
		{
			"project B with removed", callConstraints(model.ConstraintQuery{Project: ProjectB, IncludeRemoved: true}),
			links(UnitStartableB, WorkItemCompleted, UnitStartableB, UnitLanded, UnitStartableB, UnitReturned),
		},
		{"both ends", callConstraints(model.ConstraintQuery{
			Waiting: itemIDs{UnitStartableB}, Counterparts: itemIDs{UnitReturned}, IncludeRemoved: true,
		}), links(UnitStartableB, UnitReturned)},
	})
}

// TestLookupWaiters checks that Waiters lists the live waiters on an item and
// on its work items, not on a task's units.
func TestLookupWaiters(t *testing.T) {
	checkLookups(t, openLookupWorld(t), []lookupCase{
		{
			"items", callWaiters(UnitReturned, WorkItemCompleted, UnitLanded, UnitCancelled, TaskA, TaskEnded, UnknownItem),
			map[ids.ItemID]itemIDs{
				UnitReturned:      {UnitStartableB},
				WorkItemCompleted: {UnitStartableB},
				UnitLanded:        {UnitBlocked, UnitStartableB},
				UnitCancelled:     {UnitOfEndedTask},
				TaskEnded:         {UnitBlocked},
			},
		},
		{"none", callWaiters(), map[ids.ItemID]itemIDs{}},
	})
}

// TestLookupHolds checks that Holds selects by item and project, released
// ones only when asked.
func TestLookupHolds(t *testing.T) {
	checkLookups(t, openLookupWorld(t), []lookupCase{
		{"unreleased", callHolds(model.HoldQuery{}), []ids.HoldID{HoldOpen, HoldNaming}},
		{"all", callHolds(model.HoldQuery{IncludeReleased: true}), []ids.HoldID{HoldOpen, HoldNaming, HoldReleased}},
		{"items", callHolds(model.HoldQuery{Items: itemIDs{UnitBlocked, UnitReturned}}), []ids.HoldID{HoldOpen}},
		{"project A", callHolds(model.HoldQuery{Project: ProjectA}), []ids.HoldID{HoldOpen}},
		{
			"project A with released", callHolds(model.HoldQuery{Project: ProjectA, IncludeReleased: true}),
			[]ids.HoldID{HoldOpen, HoldReleased},
		},
	})
}

// TestLookupHoldsNaming checks that HoldsNaming lists the unreleased holds
// naming each item.
func TestLookupHoldsNaming(t *testing.T) {
	checkLookups(t, openLookupWorld(t), []lookupCase{
		{
			"items", callHoldsNaming(UnitReturned, UnitStartedB, UnitBlocked, ""),
			map[ids.ItemID][]ids.HoldID{UnitReturned: {HoldNaming}},
		},
		{"none", callHoldsNaming(), map[ids.ItemID][]ids.HoldID{}},
	})
}

// TestLookupDecisions checks that Decisions selects by identifier, item,
// project and source.
func TestLookupDecisions(t *testing.T) {
	checkLookups(t, openLookupWorld(t), []lookupCase{
		{
			"all", callDecisions(model.DecisionQuery{}),
			[]ids.DecisionID{DecisionRejects, DecisionUser, DecisionProject, DecisionB},
		},
		{
			"items", callDecisions(model.DecisionQuery{Items: itemIDs{UnitBlocked, UnitReturned}}),
			[]ids.DecisionID{DecisionRejects, DecisionUser},
		},
		{
			"project and source", callDecisions(model.DecisionQuery{Project: ProjectA, Source: ledger.DecisionSourceSession}),
			[]ids.DecisionID{DecisionRejects, DecisionProject},
		},
		{
			"identifiers", callDecisions(model.DecisionQuery{IDs: []ids.DecisionID{DecisionB, DecisionRejects, "unknown"}}),
			[]ids.DecisionID{DecisionRejects, DecisionB},
		},
	})
}

// TestLookupPendings checks that Pendings selects by identifier, item,
// project and whether a pending item was answered or withdrawn.
func TestLookupPendings(t *testing.T) {
	yes, no := ptr(true), ptr(false)
	checkLookups(t, openLookupWorld(t), []lookupCase{
		{"item", callPendings(model.PendingQuery{Item: UnitBlocked}), []ids.PendingID{PendingBlocker, PendingAnswered}},
		{
			"project", callPendings(model.PendingQuery{Project: ProjectA}),
			[]ids.PendingID{PendingBlocker, PendingAnswered, PendingProject},
		},
		{"open", callPendings(model.PendingQuery{Answered: no, Withdrawn: no}), []ids.PendingID{PendingBlocker, PendingProject}},
		{"answered", callPendings(model.PendingQuery{Answered: yes}), []ids.PendingID{PendingAnswered}},
		{"withdrawn", callPendings(model.PendingQuery{Withdrawn: yes}), []ids.PendingID{PendingWithdrawn}},
		{
			"identifiers", callPendings(model.PendingQuery{IDs: []ids.PendingID{PendingProject, "unknown"}}),
			[]ids.PendingID{PendingProject},
		},
	})
}

// allItems are Fixture's items.
var allItems = itemIDs{
	TaskA, UnitReturned, WorkItemCompleted, WorkItemStarted, UnitLanded, UnitCancelled,
	UnitBlocked, TaskEnded, UnitOfEndedTask, TaskB, UnitStartedB, UnitStartableB, UnitApprovedReturned,
	UnitReworkedApproved,
}

// TestLookupChunksLongLists checks, with groups of two, that a list of
// identifiers longer than a group is read one group at a time, each list of a
// query in its own groups, and that the answers are those of the Mem.
func TestLookupChunksLongLists(t *testing.T) {
	w := openLookupWorld(t)
	saved := groupSize
	groupSize = 2
	t.Cleanup(func() { groupSize = saved })
	record := recordQueries(t, w.first)
	for _, c := range []struct {
		lookupCase
		statements int
	}{
		{lookupCase{"items", callItems(model.ItemQuery{IDs: append(slices.Clone(allItems), UnknownItem)}), allItems}, 8},
		{lookupCase{"children", callChildren(TaskA, UnitReturned, TaskB), map[ids.ItemID]itemIDs{
			TaskA: {UnitReturned, UnitLanded, UnitCancelled, UnitBlocked}, UnitReturned: {WorkItemCompleted, WorkItemStarted},
			TaskB: {UnitStartedB, UnitStartableB, UnitApprovedReturned, UnitReworkedApproved},
		}}, 2},
		{lookupCase{"constraints", callConstraints(model.ConstraintQuery{
			Waiting:      itemIDs{UnitBlocked, UnitStartableB, UnitOfEndedTask},
			Counterparts: itemIDs{UnitLanded, UnitStartedB, UnitCancelled}, IncludeRemoved: true,
		}), links(UnitBlocked, UnitLanded, UnitBlocked, UnitStartedB, UnitBlocked, UnitCancelled,
			UnitStartableB, UnitLanded, UnitOfEndedTask, UnitCancelled)}, 4},
		{lookupCase{"waiters", callWaiters(UnitReturned, UnitLanded, UnitCancelled), map[ids.ItemID]itemIDs{
			UnitReturned: {UnitStartableB}, UnitLanded: {UnitBlocked, UnitStartableB}, UnitCancelled: {UnitOfEndedTask},
		}}, 4},
		{lookupCase{
			"holds", callHolds(model.HoldQuery{Items: itemIDs{UnitBlocked, UnitStartedB, UnitReturned}, IncludeReleased: true}),
			[]ids.HoldID{HoldOpen, HoldNaming, HoldReleased},
		}, 2},
		{lookupCase{
			"holds naming", callHoldsNaming(UnitStartedB, UnitBlocked, UnitReturned),
			map[ids.ItemID][]ids.HoldID{UnitReturned: {HoldNaming}},
		}, 2},
		{lookupCase{"decisions", callDecisions(model.DecisionQuery{
			IDs:   []ids.DecisionID{DecisionB, DecisionProject, DecisionUser, DecisionRejects},
			Items: itemIDs{UnitReturned, UnitBlocked, UnitStartedB},
		}), []ids.DecisionID{DecisionRejects, DecisionUser, DecisionB}}, 4},
		{lookupCase{"pendings", callPendings(model.PendingQuery{
			IDs: []ids.PendingID{PendingProject, PendingWithdrawn, PendingAnswered, PendingBlocker, "unknown"},
		}), []ids.PendingID{PendingBlocker, PendingAnswered, PendingWithdrawn, PendingProject}}, 3},
	} {
		statements := record(func() { checkLookups(t, w, []lookupCase{c.lookupCase}) })
		if len(statements) != c.statements {
			t.Errorf("%s ran %d statements, want %d", c.name, len(statements), c.statements)
		}
	}
}

// TestLookupStatementCount checks that each method runs as many statements for
// one identifier as for a group of them, one or, for Waiters, two, and none
// for an empty batch.
func TestLookupStatementCount(t *testing.T) {
	w := openLookupWorld(t)
	many := slices.Clone(allItems)
	for range 40 {
		many = append(many, ids.New[ids.ItemID]())
	}
	one := allItems[4:5]
	record := recordQueries(t, w.first)
	for _, c := range []struct {
		name       string
		one, many  lookupCall
		statements int
	}{
		{"Items", callItems(model.ItemQuery{IDs: one}), callItems(model.ItemQuery{IDs: many, LatestStateKinds: []ledger.EventKind{ledger.EventStarted}}), 1},
		{"Children", callChildren(one...), callChildren(many...), 1},
		{"Constraints", callConstraints(model.ConstraintQuery{Waiting: one}), callConstraints(model.ConstraintQuery{Waiting: many, Counterparts: many}), 1},
		{"Waiters", callWaiters(one...), callWaiters(many...), 2},
		{"Holds", callHolds(model.HoldQuery{Items: one}), callHolds(model.HoldQuery{Items: many, IncludeReleased: true}), 1},
		{"HoldsNaming", callHoldsNaming(one...), callHoldsNaming(many...), 1},
		{"Decisions", callDecisions(model.DecisionQuery{Items: one}), callDecisions(model.DecisionQuery{Items: many, Project: ProjectA}), 1},
		{"Pendings", callPendings(model.PendingQuery{Item: one[0]}), callPendings(model.PendingQuery{IDs: []ids.PendingID{PendingBlocker, PendingProject}}), 1},
	} {
		for size, call := range map[string]lookupCall{"one": c.one, "many": c.many} {
			statements := record(func() { w.read(t, func(tx *gorm.DB) { _, _ = call(w.store, w.ctx1, tx) }) })
			if len(statements) != c.statements {
				t.Errorf("%s with %s ran %d statements, want %d", c.name, size, len(statements), c.statements)
			}
		}
	}
	for name, call := range map[string]lookupCall{"Children": callChildren(), "Waiters": callWaiters(), "HoldsNaming": callHoldsNaming()} {
		if statements := record(func() { w.read(t, func(tx *gorm.DB) { _, _ = call(w.store, w.ctx1, tx) }) }); len(statements) != 0 {
			t.Errorf("%s of no item ran %d statements, want none", name, len(statements))
		}
	}
}

// TestLookupUsesIndexes checks that each query the reader makes searches its
// tables with the index of the migration it relies on and scans none.
func TestLookupUsesIndexes(t *testing.T) {
	w := openLookupWorld(t)
	no := ptr(false)
	record := recordQueries(t, w.first)
	for _, c := range []struct {
		name  string
		call  lookupCall
		index string
	}{
		{"items by project and kind", callItems(model.ItemQuery{Project: ProjectA, Kinds: []ledger.ItemKind{ledger.ItemUnit}}), "ledger_items_project_kind"},
		{"items by parent", callItems(model.ItemQuery{Parent: TaskA}), "ledger_items_parent"},
		{"items by requirement", callItems(model.ItemQuery{Requirement: RequirementA}), "ledger_items_origin_requirement"},
		{"items by report", callItems(model.ItemQuery{Report: ReportA}), "ledger_items_origin_report"},
		{"items by identifier", callItems(model.ItemQuery{IDs: allItems}), "sqlite_autoindex_ledger_items_1"},
		{"children", callChildren(TaskA, TaskB), "ledger_items_parent"},
		{"constraints by waiting", callConstraints(model.ConstraintQuery{Waiting: allItems}), "ledger_constraints_waiting"},
		{"constraints by counterpart", callConstraints(model.ConstraintQuery{Counterparts: allItems}), "ledger_constraints_counterpart"},
		{"waiters", callWaiters(UnitReturned, UnitLanded), "ledger_constraints_counterpart"},
		{"work items of the waited", callWaiters(UnitReturned, UnitLanded), "ledger_items_parent"},
		{"holds by item", callHolds(model.HoldQuery{Items: allItems, IncludeReleased: true}), "ledger_holds_item"},
		{"holds by project", callHolds(model.HoldQuery{Project: ProjectA}), "ledger_holds_project"},
		{"holds naming", callHoldsNaming(UnitReturned, UnitStartedB), "ledger_holds_counterpart"},
		{"decisions by item", callDecisions(model.DecisionQuery{Items: allItems}), "ledger_decisions_item"},
		{"decisions by project", callDecisions(model.DecisionQuery{Project: ProjectA}), "ledger_decisions_project"},
		{"pending items by item", callPendings(model.PendingQuery{Item: UnitBlocked}), "ledger_pendings_item"},
		{"pending items by project", callPendings(model.PendingQuery{Project: ProjectA}), "ledger_pendings_project"},
		{"open pending items", callPendings(model.PendingQuery{Answered: no, Withdrawn: no}), "ledger_pendings_open"},
	} {
		statements := record(func() { w.read(t, func(tx *gorm.DB) { _, _ = c.call(w.store, w.ctx1, tx) }) })
		if used := checkPlans(t, w.first, statements); !used[c.index] {
			t.Errorf("%s uses %q, not %s: %+v", c.name, sortedKeys(used), c.index, statements)
		}
	}
}

// everyLookup calls each method of Lookup with Fixture's identifiers, for the
// tests of what a call may see.
var everyLookup = map[string]lookupCall{
	"Items":       callItems(model.ItemQuery{}),
	"Children":    callChildren(allItems...),
	"Constraints": callConstraints(model.ConstraintQuery{IncludeRemoved: true}),
	"Waiters":     callWaiters(allItems...),
	"Holds":       callHolds(model.HoldQuery{IncludeReleased: true}),
	"HoldsNaming": callHoldsNaming(allItems...),
	"Decisions":   callDecisions(model.DecisionQuery{}),
	"Pendings":    callPendings(model.PendingQuery{}),
}

// TestLookupTenantScoped checks that a tenant sees none of another tenant's
// records: tenant one holds Fixture, tenant two one task of its own.
func TestLookupTenantScoped(t *testing.T) {
	w := openLookupWorld(t)
	own := ledger.ItemRecord{
		ID: ids.New[ids.ItemID](), Kind: ledger.ItemTask, Project: ProjectA, Title: "own",
		CreatedAt: time.Date(2026, time.May, 2, 8, 0, 0, 0, time.UTC),
		CreatedBy: ledger.Registrant{Kind: ledger.RegistrantKindEngine},
		Task:      &ledger.TaskFields{Scope: "s", DoneCriteria: "d"},
	}
	err := db.Transact(w.ctx2, w.second, func(ctx context.Context, tx *gorm.DB) error {
		return w.store.Persist(ctx, tx, model.Writes{Items: []ledger.ItemRecord{own}})
	})
	if err != nil {
		t.Fatalf("persist tenant two's task: %v", err)
	}
	err = dbtx.ReadOnly(w.ctx2, w.second, nil, func(tx *gorm.DB) error {
		for name, call := range everyLookup {
			want := "[]"
			switch name {
			case "Items":
				want = fmt.Sprint(itemIDs{own.ID})
			case "Children", "Waiters", "HoldsNaming":
				want = "map[]"
			}
			got, callErr := call(w.store, w.ctx2, tx)
			if callErr != nil || fmt.Sprint(got) != want {
				t.Errorf("%s in tenant two = %v, %v; want %s", name, got, callErr, want)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("read tenant two: %v", err)
	}
	w.read(t, func(tx *gorm.DB) {
		if got, err := w.store.Items(w.ctx1, tx, model.ItemQuery{IDs: itemIDs{own.ID}}); err != nil || len(got) != 0 {
			t.Errorf("tenant one sees tenant two's task: %v, %v", got, err)
		}
	})
}

// TestLookupRequiresTenant checks that every method refuses a context without
// a tenant.
func TestLookupRequiresTenant(t *testing.T) {
	w := openLookupWorld(t)
	w.read(t, func(tx *gorm.DB) {
		for name, call := range everyLookup {
			if _, err := call(w.store, t.Context(), tx); !errors.Is(err, tenant.ErrNoTenantInContext) {
				t.Errorf("%s without a tenant: %v, want %v", name, err, tenant.ErrNoTenantInContext)
			}
		}
	})
}
