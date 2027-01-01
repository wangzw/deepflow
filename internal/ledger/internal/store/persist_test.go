package store

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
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

// persistWorld is a set of records written by Persist in the tests: a task,
// two units (the second introduced by the first), a work item under the second
// unit, and what belongs to them. Identifiers are in descending text order.
type persistWorld struct {
	ids     descendingIDs
	clock   int
	project ids.ProjectID
	task    ids.ItemID
	u1, u2  ids.ItemID
	wi      ids.ItemID
}

func newPersistWorld() *persistWorld {
	w := &persistWorld{}
	w.project = nextID[ids.ProjectID](&w.ids)
	w.task, w.u1, w.u2, w.wi = nextID[ids.ItemID](&w.ids), nextID[ids.ItemID](&w.ids), nextID[ids.ItemID](&w.ids), nextID[ids.ItemID](&w.ids)
	return w
}

func (w *persistWorld) now() time.Time {
	w.clock++
	return schemaEpoch.Add(time.Duration(w.clock) * time.Minute)
}

func engineBy(reason string) ledger.By {
	return ledger.By{Registrant: ledger.Registrant{Kind: ledger.RegistrantKindEngine}, Reason: reason}
}

func (w *persistWorld) items() []ledger.ItemRecord {
	engine := ledger.Registrant{Kind: ledger.RegistrantKindEngine}
	return []ledger.ItemRecord{
		{
			ID: w.task, Kind: ledger.ItemTask, Project: w.project, Title: "task", CreatedAt: w.now(), CreatedBy: engine,
			Task: &ledger.TaskFields{
				Origin: ledger.Origin{Requirement: "req-1"}, Scope: "scope", DoneCriteria: "done",
				TargetBranch: "main", Interfaces: "interfaces",
			},
		},
		{
			ID: w.u1, Kind: ledger.ItemUnit, Project: w.project, Parent: w.task, Title: "unit one", CreatedAt: w.now(),
			CreatedBy: engine, Unit: &ledger.UnitFields{Priority: ledger.PriorityHigh, Urgent: true},
		},
		{
			ID: w.u2, Kind: ledger.ItemUnit, Project: w.project, Parent: w.task, Title: "unit two", CreatedAt: w.now(),
			CreatedBy: engine, Unit: &ledger.UnitFields{
				Priority: ledger.PriorityNormal, Fix: true, IntroducedBy: &ledger.IntroducedBy{Units: []ids.ItemID{w.u1}},
			},
		},
		{
			ID: w.wi, Kind: ledger.ItemWorkItem, Project: w.project, Parent: w.u2, Title: "work item", CreatedAt: w.now(),
			CreatedBy: engine, WorkItem: &ledger.WorkItemFields{Number: "7"},
		},
	}
}

func (w *persistWorld) event(item ids.ItemID, seq int, kind ledger.EventKind, payload ledger.Payload, cause ledger.Cause) ledger.EventRecord {
	by := engineBy(string(kind))
	by.Cause = cause
	return ledger.EventRecord{
		ID: nextID[ids.EventID](&w.ids), Item: item, Seq: seq, Kind: kind, Payload: payload, By: by, At: w.now(),
	}
}

func (w *persistWorld) dependency(waiting, counterpart ids.ItemID) ledger.ConstraintRecord {
	return ledger.ConstraintRecord{
		Key: ledger.ConstraintKey{
			Kind: ledger.ConstraintDependency, Waiting: waiting, Counterpart: counterpart,
			Until: ledger.UntilLanded, Blocks: ledger.BlocksStart,
		},
		Reason: "needs it", RegisteredAt: w.now(), RegisteredBy: ledger.Registrant{Kind: ledger.RegistrantKindEngine},
	}
}

func (w *persistWorld) wait(waiting, counterpart ids.ItemID) ledger.ConstraintRecord {
	return ledger.ConstraintRecord{
		Key:    ledger.ConstraintKey{Kind: ledger.ConstraintWait, Waiting: waiting, Counterpart: counterpart},
		Reason: "waits for it", RegisteredAt: w.now(), RegisteredBy: ledger.Registrant{Kind: ledger.RegistrantKindEngine},
	}
}

func (w *persistWorld) hold(item, counterpart ids.ItemID) ledger.HoldRecord {
	return ledger.HoldRecord{
		ID: nextID[ids.HoldID](&w.ids), Item: item, Reason: "waiting", Detail: "detail", Counterpart: counterpart,
		Awaiting: ledger.HoldAwaiting{Change: "a change"}, PlacedAt: w.now(),
		PlacedBy: ledger.Registrant{Kind: ledger.RegistrantKindEngine},
	}
}

func (w *persistWorld) removal(reason string) ledger.Removal {
	return ledger.Removal{At: w.now(), By: ledger.Registrant{Kind: ledger.RegistrantKindControl, Control: "c1"}, Reason: reason}
}

// structure is a Writes of every group this unit's Persist writes first.
func (w *persistWorld) structure() model.Writes {
	size := &ledger.ChangeSize{Files: 3, CodeAdded: 10, TestAdded: 20}
	return model.Writes{
		By:    engineBy("whole write"),
		Items: w.items(),
		Events: []ledger.EventRecord{
			w.event(w.task, 1, ledger.EventCreated, ledger.Created{}, ledger.Cause{}),
			w.event(w.u1, 1, ledger.EventCreated, ledger.Created{}, ledger.Cause{}),
			w.event(w.u1, 2, ledger.EventStarted, ledger.Started{}, ledger.Cause{Kind: ledger.CauseKindRun, Run: "run-1"}),
			w.event(w.u1, 3, ledger.EventLanded, ledger.Landed{Base: "b", Tip: "t", Size: size}, ledger.Cause{}),
			w.event(w.u2, 1, ledger.EventCreated, ledger.Created{}, ledger.Cause{}),
		},
		Constraints: []ledger.ConstraintRecord{w.wait(w.u2, w.u1), w.dependency(w.u2, w.u1)},
		Holds:       []ledger.HoldRecord{w.hold(w.u1, w.u2)},
		PlanVersions: []ledger.PlanVersionRecord{
			{
				Item: w.u2, Version: 1, CopyPath: "plans/1.md", Digest: "d1", NeedsWorktree: true,
				Credentials: []string{"deploy"}, RegisteredAt: w.now(),
				RegisteredBy: ledger.Registrant{Kind: ledger.RegistrantKindEngine},
			},
			{
				Item: w.u2, Version: 2, CopyPath: "plans/2.md", Digest: "d2", ChangesCode: true, RegisteredAt: w.now(),
				RegisteredBy: ledger.Registrant{Kind: ledger.RegistrantKindEngine},
			},
		},
		Submissions: []ledger.SubmissionRecord{{
			ID: nextID[ids.SubmissionID](&w.ids), Unit: w.u2, PlanVersion: 1,
			Commits:  &ledger.CommitRange{Base: "b", Tip: "t"},
			Evidence: &ledger.Artifact{Path: "evidence.md", Digest: "e"}, RegisteredAt: w.now(),
			RegisteredBy: ledger.Registrant{Kind: ledger.RegistrantKindRun, Run: "run-2"},
		}},
	}
}

func (w *persistWorld) all() []ids.ItemID { return []ids.ItemID{w.task, w.u1, w.u2, w.wi} }

// persist runs Persist of w in a write transaction of tenant one.
func persist(tn loadTenants, w model.Writes) error {
	return db.Transact(tn.ctx1, tn.first, func(_ context.Context, tx *gorm.DB) error {
		return tn.store.Persist(tn.ctx1, tx, w)
	})
}

func mustPersist(t *testing.T, tn loadTenants, w model.Writes) {
	t.Helper()
	if err := persist(tn, w); err != nil {
		t.Fatalf("Persist: %v", err)
	}
}

func loadItems(t *testing.T, tn loadTenants, items ...ids.ItemID) *model.Book {
	t.Helper()
	return mustLoad(t, tn.store, tn.ctx1, nil, model.Scope{Items: items})
}

// modelOf is the Book the records of w amount to: what a model of the writes
// expects Load to give back.
func modelOf(w model.Writes) *model.Book {
	b := newBook()
	for _, r := range w.Items {
		b.Items[r.ID] = r
	}
	for _, e := range w.Events {
		b.Events[e.Item] = append(b.Events[e.Item], e)
	}
	b.Constraints = append(b.Constraints, w.Constraints...)
	for _, h := range w.Holds {
		b.Holds[h.ID] = h
	}
	for _, p := range w.PlanVersions {
		b.PlanVersions[p.Item] = append(b.PlanVersions[p.Item], p)
	}
	for _, s := range w.Submissions {
		b.Submissions[s.ID] = s
	}
	return b
}

// TestPersistStructureRoundTrip persists a Writes of every group of this part
// and checks that Load gives back what a model of the writes expects, with
// constraints in the order of Load and nothing in the other tenant.
func TestPersistStructureRoundTrip(t *testing.T) {
	tn := openLoadTenants(t)
	w := newPersistWorld()
	writes := w.structure()
	mustPersist(t, tn, writes)

	want := modelOf(writes)
	// Load orders a key's constraints by kind: dependencies before waits.
	want.Constraints = []ledger.ConstraintRecord{writes.Constraints[1], writes.Constraints[0]}
	got := loadItems(t, tn, w.all()...)
	checkEqual(t, "Items", got.Items, want.Items)
	checkEqual(t, "Events", got.Events, want.Events)
	checkEqual(t, "Constraints", got.Constraints, want.Constraints)
	checkEqual(t, "Holds", got.Holds, want.Holds)
	checkEqual(t, "PlanVersions", got.PlanVersions, want.PlanVersions)
	checkEqual(t, "Submissions", got.Submissions, want.Submissions)

	rows := fetch[constraintRow](t, tn.first, "seq", "1 = 1")
	if len(rows) != 2 || rows[0].Seq != 1 || rows[1].Seq != 2 || rows[0].ProjectID != w.project {
		t.Errorf("constraint rows = %+v, want seq 1 and 2 with the waiting item's project", rows)
	}
	if h := take[holdRow](t, tn.first, "item_id = ?", w.u1); h.ProjectID != w.project {
		t.Errorf("hold project = %q, want the held item's %q", h.ProjectID, w.project)
	}

	other := mustLoad(t, tn.store, tn.ctx2, nil, model.Scope{Items: w.all()})
	if len(other.Items)+len(other.Events)+len(other.Constraints)+len(other.Holds) != 0 {
		t.Errorf("tenant two sees the rows of tenant one: %+v", other)
	}
}

// TestPersistItemUpdate checks that an update replaces the title, scope and
// criteria of a task, the priority, flags and origins of a unit, and nothing
// else, and that origins go from units to an unknown reason and back.
func TestPersistItemUpdate(t *testing.T) {
	tn := openLoadTenants(t)
	w := newPersistWorld()
	base := w.structure()
	mustPersist(t, tn, base)
	before := modelOf(base).Items

	task := before[w.task]
	newTask := task
	newTask.Title = "new task title"
	newTask.Task = &ledger.TaskFields{
		Origin: ledger.Origin{Requirement: "changed"}, Scope: "new scope", DoneCriteria: "new criteria",
		TargetBranch: "changed", Interfaces: "changed",
	}
	newTask.CreatedBy = ledger.Registrant{Kind: ledger.RegistrantKindControl}
	unit := before[w.u2]
	toUnknown := unit
	toUnknown.Title = "unit two again"
	toUnknown.Unit = &ledger.UnitFields{
		Priority: ledger.PriorityHigh, Urgent: true, Theme: true, Fix: false,
		IntroducedBy: &ledger.IntroducedBy{Unknown: "not found"},
	}
	mustPersist(t, tn, model.Writes{ItemUpdates: []model.ItemUpdate{{Old: task, New: newTask}, {Old: unit, New: toUnknown}}})

	got := loadItems(t, tn, w.all()...).Items
	wantTask := task
	wantTask.Title = "new task title"
	wantTask.Task = &ledger.TaskFields{
		Origin: task.Task.Origin, Scope: "new scope", DoneCriteria: "new criteria",
		TargetBranch: task.Task.TargetBranch, Interfaces: task.Task.Interfaces,
	}
	wantUnit := unit
	wantUnit.Title = "unit two again"
	wantUnit.Unit = &ledger.UnitFields{
		Priority: ledger.PriorityHigh, Urgent: true, Theme: true, Fix: true,
		IntroducedBy: &ledger.IntroducedBy{Unknown: "not found"},
	}
	checkEqual(t, "task after the update", got[w.task], wantTask)
	checkEqual(t, "unit after the update to unknown", got[w.u2], wantUnit)
	checkEqual(t, "the other units and the work item", []ledger.ItemRecord{got[w.u1], got[w.wi]},
		[]ledger.ItemRecord{before[w.u1], before[w.wi]})
	if n := countWhere[unitOriginRow](t, tn.first, "unit_id = ?", w.u2); n != 0 {
		t.Errorf("origin rows of the unit after the update to unknown = %d, want 0", n)
	}

	back := wantUnit
	back.Unit = &ledger.UnitFields{
		Priority: ledger.PriorityNormal, Fix: true, IntroducedBy: &ledger.IntroducedBy{Units: []ids.ItemID{w.u1, w.task}},
	}
	mustPersist(t, tn, model.Writes{ItemUpdates: []model.ItemUpdate{{Old: wantUnit, New: back}}})
	checkEqual(t, "unit after the update back to units", loadItems(t, tn, w.u2).Items[w.u2], back)
}

// TestPersistConstraintLifecycle checks the sequence numbers, the reason
// replacement, the removal of the live row only, and that a removed key can be
// registered again with the earlier removed row left alone.
func TestPersistConstraintLifecycle(t *testing.T) {
	tn := openLoadTenants(t)
	w := newPersistWorld()
	mustPersist(t, tn, model.Writes{Items: w.items()})
	first := w.dependency(w.u2, w.u1)
	mustPersist(t, tn, model.Writes{Constraints: []ledger.ConstraintRecord{first, w.wait(w.u2, w.u1)}})

	mustPersist(t, tn, model.Writes{ConstraintReasons: []model.ConstraintReason{{Key: first.Key, Old: first.Reason, New: "new reason"}}})
	rows := fetch[constraintRow](t, tn.first, "seq", "kind = ?", ledger.ConstraintDependency)
	if len(rows) != 1 || rows[0].Reason != "new reason" || rows[0].RegisteredAt.IsZero() || rows[0].Removed.At != nil {
		t.Fatalf("after the reason update: %+v", rows)
	}
	if n := countWhere[constraintRow](t, tn.first, "kind = ? AND reason = ?", ledger.ConstraintWait, "waits for it"); n != 1 {
		t.Errorf("the wait's reason changed: %d rows keep the old reason, want 1", n)
	}

	gone := w.removal("not needed")
	mustPersist(t, tn, model.Writes{ConstraintRemovals: []model.ConstraintRemoval{{Key: first.Key, Removal: gone}}})
	book := loadItems(t, tn, w.u2)
	var removed *ledger.ConstraintRecord
	for i, c := range book.Constraints {
		if c.Key == first.Key {
			removed = &book.Constraints[i]
		}
	}
	if removed == nil || removed.Removed == nil {
		t.Fatalf("the removed dependency is missing or not marked removed: %+v", book.Constraints)
	}
	checkEqual(t, "removal", *removed.Removed, gone)

	again := w.dependency(w.u2, w.u1)
	again.Reason = "again"
	mustPersist(t, tn, model.Writes{Constraints: []ledger.ConstraintRecord{again}})
	rows = fetch[constraintRow](t, tn.first, "seq", "kind = ?", ledger.ConstraintDependency)
	if len(rows) != 2 || rows[1].Seq <= rows[0].Seq || rows[0].Removed.At == nil || rows[1].Removed.At != nil {
		t.Fatalf("after registering the key again: %+v", rows)
	}

	second := w.removal("not needed again")
	mustPersist(t, tn, model.Writes{ConstraintRemovals: []model.ConstraintRemoval{{Key: first.Key, Removal: second}}})
	rows = fetch[constraintRow](t, tn.first, "seq", "kind = ?", ledger.ConstraintDependency)
	if len(rows) != 2 || rows[0].Removed.Reason != "not needed" || !rows[0].Removed.At.Equal(gone.At) ||
		rows[1].Removed.Reason != "not needed again" || !rows[1].Removed.At.Equal(second.At) {
		t.Errorf("the removal of the live row changed the earlier removed one: %+v", rows)
	}
}

// TestPersistHoldLifecycle checks that an update changes what the hold waits
// for and nothing else, and that a release marks the hold.
func TestPersistHoldLifecycle(t *testing.T) {
	tn := openLoadTenants(t)
	w := newPersistWorld()
	placed := w.hold(w.u1, "")
	mustPersist(t, tn, model.Writes{Items: w.items(), Holds: []ledger.HoldRecord{placed}})
	checkEqual(t, "hold without counterpart", loadItems(t, tn, w.u1).Holds[placed.ID], placed)

	awaiting := ledger.HoldAwaiting{Pending: "pending-1"}
	mustPersist(t, tn, model.Writes{HoldUpdates: []model.HoldUpdate{{Hold: placed.ID, Old: placed.Awaiting, New: awaiting}}})
	want := placed
	want.Awaiting = awaiting
	checkEqual(t, "hold after the update", loadItems(t, tn, w.u1).Holds[placed.ID], want)

	release := w.removal("released")
	mustPersist(t, tn, model.Writes{HoldReleases: []model.HoldRelease{{Hold: placed.ID, Removal: release}}})
	want.Released = &release
	checkEqual(t, "hold after the release", loadItems(t, tn, w.u1).Holds[placed.ID], want)

	err := persist(tn, model.Writes{HoldReleases: []model.HoldRelease{{Hold: placed.ID, Removal: w.removal("again")}}})
	if !errors.Is(err, ErrConflict) {
		t.Errorf("a second release: error %v, want ErrConflict", err)
	}
}

// TestPersistEventDeletionAndSize checks that a deletion marks the event and
// keeps its Seq, that a size is stored and merged into the landed payload and
// that a second deletion or size is a conflict.
func TestPersistEventDeletionAndSize(t *testing.T) {
	tn := openLoadTenants(t)
	w := newPersistWorld()
	created := w.event(w.u1, 1, ledger.EventCreated, ledger.Created{}, ledger.Cause{})
	started := w.event(w.u1, 2, ledger.EventStarted, ledger.Started{}, ledger.Cause{})
	landed := w.event(w.u1, 3, ledger.EventLanded, ledger.Landed{Base: "b", Tip: "t"}, ledger.Cause{})
	mustPersist(t, tn, model.Writes{Items: w.items(), Events: []ledger.EventRecord{created, started, landed}})

	gone := ledger.Deletion(w.removal("recorded twice"))
	mustPersist(t, tn, model.Writes{Deletions: []model.EventDeletion{{Event: started.ID, Deletion: gone}}})
	events := loadItems(t, tn, w.u1).Events[w.u1]
	if len(events) != 3 || events[1].Seq != 2 || events[1].Deleted == nil || events[0].Deleted != nil || events[2].Deleted != nil {
		t.Fatalf("events after the deletion: %+v", events)
	}
	checkEqual(t, "deletion", *events[1].Deleted, gone)
	if err := persist(tn, model.Writes{Deletions: []model.EventDeletion{{Event: started.ID, Deletion: gone}}}); !errors.Is(err, ErrConflict) {
		t.Errorf("a second deletion: error %v, want ErrConflict", err)
	}

	size := ledger.ChangeSize{Files: 2, CodeAdded: 5, DocAdded: 1}
	mustPersist(t, tn, model.Writes{Sizes: []model.SizeWrite{{Event: landed.ID, New: size}}})
	events = loadItems(t, tn, w.u1).Events[w.u1]
	checkEqual(t, "landed payload", events[2].Payload, ledger.Payload(ledger.Landed{Base: "b", Tip: "t", Size: &size}))
	if row := take[eventRow](t, tn.first, "id = ?", landed.ID); strings.Contains(row.Payload, "CodeAdded") {
		t.Errorf("the stored payload holds the size: %s", row.Payload)
	}
	if err := persist(tn, model.Writes{Sizes: []model.SizeWrite{{Event: landed.ID, New: size}}}); !errors.Is(err, ErrConflict) {
		t.Errorf("a second size: error %v, want ErrConflict", err)
	}
	if err := persist(tn, model.Writes{Sizes: []model.SizeWrite{{Event: created.ID, New: size}}}); !errors.Is(err, ErrInvalid) {
		t.Errorf("a size of an event that is not landed: error %v, want ErrInvalid", err)
	}
	if err := persist(tn, model.Writes{Sizes: []model.SizeWrite{{Event: "missing", New: size}}}); !errors.Is(err, ErrNotFound) {
		t.Errorf("a size of a missing event: error %v, want ErrNotFound", err)
	}
}

// TestPersistPlanAndSubmission checks a repoint and the refusal of a second
// plan version of one number.
func TestPersistPlanAndSubmission(t *testing.T) {
	tn := openLoadTenants(t)
	w := newPersistWorld()
	writes := w.structure()
	mustPersist(t, tn, writes)
	sub := writes.Submissions[0]

	mustPersist(t, tn, model.Writes{Repoints: []model.Repoint{{Submission: sub.ID, Old: 1, New: 2, Reason: "plan changed"}}})
	want := sub
	want.PlanVersion = 2
	got := loadItems(t, tn, w.u2)
	checkEqual(t, "submission after the repoint", got.Submissions[sub.ID], want)
	checkEqual(t, "plan versions", got.PlanVersions[w.u2], writes.PlanVersions)

	dup := writes.PlanVersions[0]
	if err := persist(tn, model.Writes{PlanVersions: []ledger.PlanVersionRecord{dup}}); !errors.Is(err, ErrConflict) {
		t.Errorf("a second plan version 1: error %v, want ErrConflict", err)
	}
	if err := persist(tn, model.Writes{Repoints: []model.Repoint{{Submission: "missing", Old: 1, New: 2}}}); !errors.Is(err, ErrNotFound) {
		t.Errorf("a repoint of a missing submission: error %v, want ErrNotFound", err)
	}
}

// TestPersistRefusesDefects checks the error class and, for a refused record,
// the field the message names.
func TestPersistRefusesDefects(t *testing.T) {
	tn := openLoadTenants(t)
	w := newPersistWorld()
	base := w.structure()
	mustPersist(t, tn, base)
	ghost := nextID[ids.ItemID](&w.ids)
	bad := func(mutate func(*ledger.ItemRecord)) model.Writes {
		rec := w.items()[1]
		rec.ID = nextID[ids.ItemID](&w.ids)
		mutate(&rec)
		return model.Writes{Items: []ledger.ItemRecord{rec}}
	}
	event := func(mutate func(*ledger.EventRecord)) model.Writes {
		e := w.event(w.u2, 9, ledger.EventStarted, ledger.Started{}, ledger.Cause{})
		mutate(&e)
		return model.Writes{Events: []ledger.EventRecord{e}}
	}
	dep := w.dependency(w.wi, w.u1)
	dep.Key.Blocks = ledger.BlocksStart

	cases := []struct {
		name  string
		write model.Writes
		want  error
		field string
	}{
		{"a live dependency again", model.Writes{Constraints: []ledger.ConstraintRecord{base.Constraints[1]}}, ErrConflict, ""},
		{"a dependency twice in one write", model.Writes{Constraints: []ledger.ConstraintRecord{dep, dep}}, ErrConflict, ""},
		{"a second event of a sequence number", event(func(e *ledger.EventRecord) { e.Seq = 1 }), ErrConflict, ""},
		{"an item twice", model.Writes{Items: base.Items[:1]}, ErrConflict, ""},
		{"a removal of a missing constraint", model.Writes{ConstraintRemovals: []model.ConstraintRemoval{{
			Key: w.dependency(w.u1, w.u2).Key, Removal: w.removal("x"),
		}}}, ErrNotFound, ""},
		{"a reason of a missing constraint", model.Writes{ConstraintReasons: []model.ConstraintReason{{
			Key: w.dependency(w.u1, w.u2).Key, New: "x",
		}}}, ErrNotFound, ""},
		{"an update of a missing item", model.Writes{ItemUpdates: []model.ItemUpdate{{New: bad(func(*ledger.ItemRecord) {}).Items[0]}}}, ErrNotFound, ""},
		{"an update of a missing hold", model.Writes{HoldUpdates: []model.HoldUpdate{{Hold: "missing"}}}, ErrNotFound, ""},
		{"a release of a missing hold", model.Writes{HoldReleases: []model.HoldRelease{{Hold: "missing", Removal: w.removal("x")}}}, ErrNotFound, ""},
		{"a deletion of a missing event", model.Writes{Deletions: []model.EventDeletion{{Event: "missing", Deletion: ledger.Deletion(w.removal("x"))}}}, ErrNotFound, ""},
		{"an event of a missing item", model.Writes{Events: []ledger.EventRecord{
			w.event(ghost, 1, ledger.EventCreated, ledger.Created{}, ledger.Cause{}),
		}}, ErrNotFound, ""},
		{"a dependency of a missing item", model.Writes{Constraints: []ledger.ConstraintRecord{w.dependency(ghost, w.u1)}}, ErrNotFound, ""},
		{"a hold of a missing item", model.Writes{Holds: []ledger.HoldRecord{w.hold(ghost, "")}}, ErrNotFound, ""},
		{"an item of an invalid kind", bad(func(r *ledger.ItemRecord) { r.Kind = "folder" }), ErrInvalid, "Kind"},
		{"an item without a project", bad(func(r *ledger.ItemRecord) { r.Project = "" }), ErrInvalid, "Project"},
		{"a unit of an invalid priority", bad(func(r *ledger.ItemRecord) { r.Unit.Priority = "urgent" }), ErrInvalid, "Priority"},
		{"a unit with two kinds of origin", bad(func(r *ledger.ItemRecord) {
			r.Unit.IntroducedBy = &ledger.IntroducedBy{Units: []ids.ItemID{w.u1}, Unknown: "x"}
		}), ErrInvalid, "introduced"},
		{"an item without the part of its kind", bad(func(r *ledger.ItemRecord) { r.Unit, r.WorkItem = nil, &ledger.WorkItemFields{} }), ErrInvalid, "part"},
		{"an item without a registrant", bad(func(r *ledger.ItemRecord) { r.CreatedBy = ledger.Registrant{} }), ErrInvalid, "CreatedBy"},
		{"an event without an item", event(func(e *ledger.EventRecord) { e.Item = "" }), ErrInvalid, "Item"},
		{"an event of an invalid kind", event(func(e *ledger.EventRecord) { e.Kind = "vanished" }), ErrInvalid, "Kind"},
		{"an event of sequence zero", event(func(e *ledger.EventRecord) { e.Seq = 0 }), ErrInvalid, "Seq"},
		{"an event with the payload of another kind", event(func(e *ledger.EventRecord) { e.Payload = ledger.Created{} }), ErrInvalid, "payload"},
		{"an event with an invalid cause", event(func(e *ledger.EventRecord) { e.By.Cause.Kind = "luck" }), ErrInvalid, "Cause"},
		{"an event with corrections", event(func(e *ledger.EventRecord) {
			e.Corrections = []ledger.CorrectionRecord{{}}
		}), ErrInvalid, "Corrections"},
		{"a dependency with an invalid step", model.Writes{Constraints: []ledger.ConstraintRecord{func() ledger.ConstraintRecord {
			c := w.dependency(w.wi, w.u1)
			c.Key.Until = "someday"
			return c
		}()}}, ErrInvalid, "Until"},
		{"a wait with a step", model.Writes{Constraints: []ledger.ConstraintRecord{func() ledger.ConstraintRecord {
			c := w.wait(w.wi, w.u1)
			c.Key.Blocks = ledger.BlocksPlan
			return c
		}()}}, ErrInvalid, "wait"},
		{"a constraint of an invalid kind", model.Writes{Constraints: []ledger.ConstraintRecord{func() ledger.ConstraintRecord {
			c := w.wait(w.wi, w.u1)
			c.Key.Kind = "promise"
			return c
		}()}}, ErrInvalid, "Key.Kind"},
		{"a hold without a reason", model.Writes{Holds: []ledger.HoldRecord{func() ledger.HoldRecord {
			h := w.hold(w.u1, "")
			h.Reason = ""
			return h
		}()}}, ErrInvalid, "Reason"},
		{"a plan version zero", model.Writes{PlanVersions: []ledger.PlanVersionRecord{{
			Item: w.u1, RegisteredBy: ledger.Registrant{Kind: ledger.RegistrantKindEngine},
		}}}, ErrInvalid, "Version"},
		{"a submission without a unit", model.Writes{Submissions: []ledger.SubmissionRecord{{
			ID: "s", PlanVersion: 1, RegisteredBy: ledger.Registrant{Kind: ledger.RegistrantKindEngine},
		}}}, ErrInvalid, "Unit"},
		{"a removal without a time", model.Writes{HoldReleases: []model.HoldRelease{{
			Hold: base.Holds[0].ID, Removal: ledger.Removal{By: ledger.Registrant{Kind: ledger.RegistrantKindEngine}},
		}}}, ErrInvalid, "Removal.At"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := persist(tn, c.write)
			if !errors.Is(err, c.want) {
				t.Fatalf("error %v, want one matching %v", err, c.want)
			}
			if c.field != "" && !strings.Contains(err.Error(), c.field) {
				t.Errorf("error %q does not name %q", err, c.field)
			}
		})
	}
	// None of the refused writes left a row behind.
	checkEqual(t, "Items after the refusals", loadItems(t, tn, w.all()...).Items, modelOf(base).Items)
	if n := countWhere[eventRow](t, tn.first, "1 = 1"); int(n) != len(base.Events) {
		t.Errorf("event rows = %d, want %d", n, len(base.Events))
	}
}

// countStatements counts the statements of every kind run on handle's
// database from now on; the returned function reads the count.
func countStatements(t *testing.T, handle *gorm.DB) func() int {
	t.Helper()
	var n atomic.Int64
	cb := handle.Callback()
	processors := []interface {
		Register(name string, fn func(*gorm.DB)) error
	}{cb.Create(), cb.Query(), cb.Update(), cb.Delete(), cb.Row(), cb.Raw()}
	for _, p := range processors {
		if err := p.Register("count-statements:"+t.Name(), func(*gorm.DB) { n.Add(1) }); err != nil {
			t.Fatalf("register the statement counter: %v", err)
		}
	}
	return func() int { return int(n.Load()) }
}

// TestPersistRefusesPayloadEnumerations checks that an invalid enumeration in
// the payload of a new event, or in the cause a correction replaced, is
// refused with ErrInvalid naming the field before any statement of the write
// runs, the insert of the new item the write begins with included.
func TestPersistRefusesPayloadEnumerations(t *testing.T) {
	tn := openLoadTenants(t)
	w := newPersistWorld()
	base := w.structure()
	mustPersist(t, tn, base)
	statements := countStatements(t, tn.first)

	withItem := func(writes model.Writes) model.Writes {
		item := w.items()[1]
		item.ID = nextID[ids.ItemID](&w.ids)
		writes.Items = []ledger.ItemRecord{item}
		return writes
	}
	seq := 10
	event := func(payload ledger.Payload) model.Writes {
		seq++
		return withItem(model.Writes{Events: []ledger.EventRecord{w.event(w.u2, seq, payload.Kind(), payload, ledger.Cause{})}})
	}
	arranged := func(mutate func(*ledger.ConstraintKey)) model.Writes {
		key := w.dependency(w.u2, w.u1).Key
		mutate(&key)
		return event(ledger.DependencyArranged{Dependency: key})
	}
	replaced := withItem(model.Writes{Corrections: []model.CorrectionWrite{{
		Event: base.Events[0].ID, NewEvent: &ledger.EventFix{Cause: &ledger.Cause{}},
		Record: ledger.CorrectionRecord{
			At: w.now(), By: ledger.Registrant{Kind: ledger.RegistrantKindEngine}, Reason: "wrong cause",
			Event: &ledger.EventFix{Cause: &ledger.Cause{Kind: "luck"}},
		},
	}}})
	cases := []struct {
		name  string
		write model.Writes
		field string
	}{
		{"a return kind", event(ledger.Returned{Submission: "s1", ReturnKind: "verdict"}), "ReturnKind"},
		{"an issue owner", event(ledger.Returned{
			Submission: "s1", ReturnKind: ledger.ReturnKindReview, Issues: []ledger.ReviewIssue{{ID: "i1", Owner: "nobody"}},
		}), "Owner"},
		{"a plan failure", event(ledger.PlanFailed{Version: 1, Failure: "boredom"}), "Failure"},
		{"a plan invalidation", event(ledger.PlanInvalidated{Version: 1, Invalidation: "forgotten"}), "Invalidation"},
		{"an unboard reason", event(ledger.Unboarded{Reason: "whim"}), "Reason"},
		{"the kind of an arranged dependency", arranged(func(k *ledger.ConstraintKey) { k.Kind = "promise" }), "Dependency.Kind"},
		{"the until of an arranged dependency", arranged(func(k *ledger.ConstraintKey) { k.Until = "someday" }), "Dependency.Until"},
		{"the blocks of an arranged dependency", arranged(func(k *ledger.ConstraintKey) { k.Blocks = "lunch" }), "Dependency.Blocks"},
		{"the cause a correction replaced", replaced, "Record.Event.Cause.Kind"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			before := statements()
			if err := persist(tn, c.write); !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), c.field) {
				t.Errorf("error %v, want ErrInvalid naming %s", err, c.field)
			}
			if n := statements() - before; n != 0 {
				t.Errorf("%d statements ran before the refusal, want none", n)
			}
		})
	}
}

// TestPersistRefusesRemovalsWithoutTime checks that a removal, release,
// withdrawal or deletion without a time is refused with ErrInvalid both when
// it comes with a new record and when it updates a row, and that the refused
// writes leave the rows as they were.
func TestPersistRefusesRemovalsWithoutTime(t *testing.T) {
	tn := openLoadTenants(t)
	w := newPersistWorld()
	base := w.structure()
	pending := w.pending(ledger.PendingSubject{})
	base.Pendings = []ledger.PendingRecord{pending}
	mustPersist(t, tn, base)

	untimed := ledger.Removal{By: ledger.Registrant{Kind: ledger.RegistrantKindEngine}, Reason: "no time"}
	deleted := w.event(w.u2, 9, ledger.EventStarted, ledger.Started{}, ledger.Cause{})
	deleted.Deleted = (*ledger.Deletion)(&untimed)
	removed := w.dependency(w.wi, w.u1)
	removed.Removed = &untimed
	released := w.hold(w.u2, "")
	released.Released = &untimed
	cases := []struct {
		name  string
		write model.Writes
		field string
	}{
		{"a new event deleted", model.Writes{Events: []ledger.EventRecord{deleted}}, "Deleted.At"},
		{"a new constraint removed", model.Writes{Constraints: []ledger.ConstraintRecord{removed}}, "Removed.At"},
		{"a new hold released", model.Writes{Holds: []ledger.HoldRecord{released}}, "Released.At"},
		{"a deletion", model.Writes{Deletions: []model.EventDeletion{{
			Event: base.Events[0].ID, Deletion: ledger.Deletion(untimed),
		}}}, "Deletion.At"},
		{"a removal", model.Writes{ConstraintRemovals: []model.ConstraintRemoval{{
			Key: base.Constraints[0].Key, Removal: untimed,
		}}}, "Removal.At"},
		{"a release", model.Writes{HoldReleases: []model.HoldRelease{{Hold: base.Holds[0].ID, Removal: untimed}}}, "Removal.At"},
		{"a withdrawal", model.Writes{PendingWithdrawals: []model.PendingWithdrawal{{
			Pending: pending.ID, Removal: untimed,
		}}}, "Removal.At"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if err := persist(tn, c.write); !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), c.field) {
				t.Errorf("error %v, want ErrInvalid naming %s", err, c.field)
			}
		})
	}

	got, want := loadItems(t, tn, w.all()...), modelOf(base)
	checkEqual(t, "Events after the refusals", got.Events, want.Events)
	checkEqual(t, "Constraints after the refusals", got.Constraints,
		[]ledger.ConstraintRecord{base.Constraints[1], base.Constraints[0]})
	checkEqual(t, "Holds after the refusals", got.Holds, want.Holds)
	if p := loadWords(t, tn, model.Scope{Pendings: []ids.PendingID{pending.ID}}).Pendings[pending.ID]; p.Withdrawn != nil {
		t.Errorf("pending item after the refusals = %+v, want it not withdrawn", p)
	}
}

// TestPersistRollsBackWholeWrite checks that an error in the middle of a
// Writes, returned from the transaction function, leaves none of its rows.
func TestPersistRollsBackWholeWrite(t *testing.T) {
	tn := openLoadTenants(t)
	w := newPersistWorld()
	mustPersist(t, tn, model.Writes{Items: w.items()[:3]})

	fails := model.Writes{
		Items:  w.items()[3:],
		Events: []ledger.EventRecord{w.event(w.wi, 1, ledger.EventCreated, ledger.Created{}, ledger.Cause{})},
		Constraints: []ledger.ConstraintRecord{
			w.dependency(w.u2, w.u1), w.dependency(w.u2, w.u1),
		},
		Holds: []ledger.HoldRecord{w.hold(w.u1, "")},
	}
	if err := persist(tn, fails); !errors.Is(err, ErrConflict) {
		t.Fatalf("error %v, want ErrConflict", err)
	}
	book := loadItems(t, tn, w.all()...)
	checkKeys(t, "Items after the rollback", book.Items, w.task, w.u1, w.u2)
	if len(book.Events)+len(book.Constraints)+len(book.Holds) != 0 {
		t.Errorf("rows of the refused write remain: %+v", book)
	}
}

// TestPersistNeedsTransaction checks the guards: no transaction, no tenant,
// and a Writes of By and Duplicate only writes nothing.
func TestPersistNeedsTransaction(t *testing.T) {
	tn := openLoadTenants(t)
	w := newPersistWorld()
	writes := model.Writes{Items: w.items()}

	if err := tn.store.Persist(tn.ctx1, nil, writes); !errors.Is(err, dbtx.ErrNotTransaction) {
		t.Errorf("nil transaction: error %v, want dbtx.ErrNotTransaction", err)
	}
	if err := tn.store.Persist(tn.ctx1, tn.first, writes); !errors.Is(err, dbtx.ErrNotTransaction) {
		t.Errorf("a handle that is not a transaction: error %v, want dbtx.ErrNotTransaction", err)
	}
	if n := countWhere[itemRow](t, tn.first, "1 = 1"); n != 0 {
		t.Errorf("item rows after the refused calls = %d, want 0", n)
	}

	err := db.Transact(context.Background(), tn.first, func(_ context.Context, tx *gorm.DB) error {
		return tn.store.Persist(context.Background(), tx, writes)
	})
	if !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("a context without a tenant: error %v, want tenant.ErrNoTenantInContext", err)
	}

	only := model.Writes{By: engineBy("repeat"), Duplicate: ledger.RecordRef{Kind: ledger.RecordKindItem, ID: "x"}}
	mustPersist(t, tn, only)
	for _, table := range Tables() {
		var n int64
		if err := tn.first.Table(table).Count(&n).Error; err != nil || n != 0 {
			t.Errorf("table %s after a Writes of By and Duplicate: %d rows, %v", table, n, err)
		}
	}
}
