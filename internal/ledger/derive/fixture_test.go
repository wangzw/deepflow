package derive

import (
	"fmt"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

const fixtureProject ids.ProjectID = "project-p"

var (
	fixtureBase   = time.Date(2026, time.March, 2, 9, 0, 0, 0, time.UTC)
	fixtureEngine = ledger.Registrant{Kind: ledger.RegistrantKindEngine}
)

// fixture builds a Book for tests. Every record it registers is one minute
// later than the one before, and every event gets the next Seq of its item.
type fixture struct {
	book *model.Book
	now  time.Time
	last int
}

func newFixture() *fixture {
	return &fixture{
		book: &model.Book{
			Items:        map[ids.ItemID]ledger.ItemRecord{},
			Events:       map[ids.ItemID][]ledger.EventRecord{},
			Holds:        map[ids.HoldID]ledger.HoldRecord{},
			PlanVersions: map[ids.ItemID][]ledger.PlanVersionRecord{},
			Submissions:  map[ids.SubmissionID]ledger.SubmissionRecord{},
			Decisions:    map[ids.DecisionID]ledger.DecisionRecord{},
			Pendings:     map[ids.PendingID]ledger.PendingRecord{},
			Projects:     map[ids.ProjectID]bool{fixtureProject: true},
		},
		now: fixtureBase.Add(-time.Minute),
	}
}

func (f *fixture) tick() time.Time {
	f.now = f.now.Add(time.Minute)
	return f.now
}

func (f *fixture) nextID(prefix string) string {
	f.last++
	return fmt.Sprintf("%s-%d", prefix, f.last)
}

// item registers an item of kind k under parent, zero for a task, with its
// created event.
func (f *fixture) item(id ids.ItemID, k ledger.ItemKind, parent ids.ItemID) ids.ItemID {
	created := f.event(id, ledger.Created{})
	rec := ledger.ItemRecord{
		ID: id, Kind: k, Project: fixtureProject, Parent: parent, Title: "title of " + string(id),
		CreatedAt: created.At, CreatedBy: fixtureEngine,
	}
	switch k {
	case ledger.ItemTask:
		rec.Task = &ledger.TaskFields{TargetBranch: "main"}
	case ledger.ItemUnit:
		rec.Unit = &ledger.UnitFields{Priority: ledger.PriorityNormal}
	case ledger.ItemWorkItem:
		rec.WorkItem = &ledger.WorkItemFields{Number: "W1"}
	}
	f.book.Items[id] = rec
	return id
}

func (f *fixture) task(id ids.ItemID) ids.ItemID { return f.item(id, ledger.ItemTask, "") }

func (f *fixture) unit(id, task ids.ItemID) ids.ItemID { return f.item(id, ledger.ItemUnit, task) }

func (f *fixture) workItem(id, unit ids.ItemID) ids.ItemID {
	return f.item(id, ledger.ItemWorkItem, unit)
}

// event registers an event with payload p on the item.
func (f *fixture) event(item ids.ItemID, p ledger.Payload) ledger.EventRecord {
	e := ledger.EventRecord{
		ID: ids.EventID(f.nextID("event")), Item: item, Seq: len(f.book.Events[item]) + 1,
		Kind: p.Kind(), Payload: p, By: ledger.By{Registrant: fixtureEngine}, At: f.tick(),
	}
	f.book.Events[item] = append(f.book.Events[item], e)
	return e
}

// deleteEvent marks the event deleted.
func (f *fixture) deleteEvent(e ledger.EventRecord) {
	events := f.book.Events[e.Item]
	for i := range events {
		if events[i].ID == e.ID {
			events[i].Deleted = &ledger.Deletion{At: f.tick(), By: fixtureEngine, Reason: "registered by mistake"}
		}
	}
}

// plan registers version v of the item's plan with its plan-registered event.
func (f *fixture) plan(item ids.ItemID, v int) ledger.EventRecord {
	e := f.event(item, ledger.PlanRegistered{Version: v})
	f.book.PlanVersions[item] = append(f.book.PlanVersions[item], ledger.PlanVersionRecord{
		Item: item, Version: v, CopyPath: fmt.Sprintf("plans/%s-v%d.md", item, v), Digest: "digest",
		RegisteredAt: e.At, RegisteredBy: fixtureEngine,
	})
	return e
}

// submit registers submission id of the unit for plan version v with its
// submitted event.
func (f *fixture) submit(unit ids.ItemID, id ids.SubmissionID, v int) ledger.EventRecord {
	e := f.event(unit, ledger.Submitted{Submission: id})
	f.book.Submissions[id] = ledger.SubmissionRecord{
		ID: id, Unit: unit, PlanVersion: v, RegisteredAt: e.At, RegisteredBy: fixtureEngine,
	}
	return e
}

// constraint registers a dependency or wait.
func (f *fixture) constraint(key ledger.ConstraintKey, reason string) ledger.ConstraintKey {
	f.book.Constraints = append(f.book.Constraints, ledger.ConstraintRecord{
		Key: key, Reason: reason, RegisteredAt: f.tick(), RegisteredBy: fixtureEngine,
	})
	return key
}

// removeConstraint removes the dependency or cancels the wait with the key
// that is not removed yet.
func (f *fixture) removeConstraint(key ledger.ConstraintKey) {
	for i := range f.book.Constraints {
		if c := &f.book.Constraints[i]; c.Key == key && c.Removed == nil {
			c.Removed = &ledger.Removal{At: f.tick(), By: fixtureEngine, Reason: "no longer needed"}
		}
	}
}

// decision registers a session's decision on the item rejecting the review
// issues with the given identifiers.
func (f *fixture) decision(item ids.ItemID, rejected ...string) ids.DecisionID {
	id := ids.DecisionID(f.nextID("decision"))
	f.book.Decisions[id] = ledger.DecisionRecord{
		ID: id, Project: fixtureProject, Item: item, Source: ledger.DecisionSourceSession,
		Question: "are the issues valid", Choice: "reject", RejectedIssues: rejected,
		RegisteredAt: f.tick(), By: ledger.By{Registrant: fixtureEngine},
	}
	return id
}

func dependency(waiting, on ids.ItemID, until ledger.Until, blocks ledger.Blocks) ledger.ConstraintKey {
	return ledger.ConstraintKey{
		Kind: ledger.ConstraintDependency, Waiting: waiting, Counterpart: on, Until: until, Blocks: blocks,
	}
}

func wait(waiting, counterpart ids.ItemID) ledger.ConstraintKey {
	return ledger.ConstraintKey{Kind: ledger.ConstraintWait, Waiting: waiting, Counterpart: counterpart}
}

// reversed returns a copy of b with every item's events in reverse order, so
// that a test can check that derivation orders them by Seq.
func reversed(b *model.Book) *model.Book {
	c := *b
	c.Events = map[ids.ItemID][]ledger.EventRecord{}
	for id, events := range b.Events {
		r := slices.Clone(events)
		slices.Reverse(r)
		c.Events[id] = r
	}
	return &c
}
