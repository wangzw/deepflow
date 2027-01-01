package store

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/internal/store/storetest"
)

// fixture seeds the tables of one tenant with records like those of
// design-ledger "走查": tasks, units, work items, constraints, holds,
// submissions, decisions and pending items. It writes rows directly, so the
// tests of the store do not depend on Persist. Identifiers are given in
// descending text order and times advance by a minute for each call, so a
// test that passes cannot owe it to the order of insertion.
type fixture struct {
	t       *testing.T
	h       *gorm.DB
	ids     descendingIDs
	clock   int
	seq     map[ids.ItemID]int
	cseq    int64
	project map[ids.ItemID]ids.ProjectID
}

func newFixture(t *testing.T, h *gorm.DB) *fixture {
	t.Helper()
	return &fixture{t: t, h: h, seq: map[ids.ItemID]int{}, project: map[ids.ItemID]ids.ProjectID{}}
}

func (f *fixture) now() time.Time {
	f.clock++
	return schemaEpoch.Add(time.Duration(f.clock) * time.Minute)
}

func (f *fixture) engine() ledger.Registrant {
	return ledger.Registrant{Kind: ledger.RegistrantKindEngine}
}

func (f *fixture) run(id ids.RunID) ledger.Registrant {
	return ledger.Registrant{Kind: ledger.RegistrantKindRun, Run: id}
}

func (f *fixture) projectID() ids.ProjectID { return nextID[ids.ProjectID](&f.ids) }

func (f *fixture) addItem(rec ledger.ItemRecord) ids.ItemID {
	f.t.Helper()
	rec.ID = nextID[ids.ItemID](&f.ids)
	rec.CreatedAt, rec.CreatedBy = f.now(), f.engine()
	row, origins, err := newItemRows(rec)
	if err != nil {
		f.t.Fatalf("item row: %v", err)
	}
	insert(f.t, f.h, &row)
	for i := range origins {
		insert(f.t, f.h, &origins[i])
	}
	f.project[rec.ID] = rec.Project
	return rec.ID
}

func (f *fixture) task(project ids.ProjectID, title string) ids.ItemID {
	return f.addItem(ledger.ItemRecord{
		Kind: ledger.ItemTask, Project: project, Title: title,
		Task: &ledger.TaskFields{Scope: "scope of " + title, DoneCriteria: "done"},
	})
}

func (f *fixture) unit(project ids.ProjectID, task ids.ItemID, title string, by *ledger.IntroducedBy) ids.ItemID {
	return f.addItem(ledger.ItemRecord{
		Kind: ledger.ItemUnit, Project: project, Parent: task, Title: title,
		Unit: &ledger.UnitFields{Priority: ledger.PriorityNormal, IntroducedBy: by},
	})
}

func (f *fixture) workItem(project ids.ProjectID, unit ids.ItemID, number string) ids.ItemID {
	return f.addItem(ledger.ItemRecord{
		Kind: ledger.ItemWorkItem, Project: project, Parent: unit, Title: "work item " + number,
		WorkItem: &ledger.WorkItemFields{Number: number},
	})
}

// event appends an event of kind to item, at the item's next sequence number.
func (f *fixture) event(item ids.ItemID, kind ledger.EventKind, cause ledger.Cause) ledger.EventRecord {
	f.t.Helper()
	f.seq[item]++
	return f.eventAt(item, f.seq[item], kind, cause)
}

// eventAt inserts an event with the given sequence number.
func (f *fixture) eventAt(item ids.ItemID, seq int, kind ledger.EventKind, cause ledger.Cause) ledger.EventRecord {
	f.t.Helper()
	payload := ledger.PayloadFor(kind)
	if payload == nil {
		f.t.Fatalf("no payload for event kind %q", kind)
	}
	rec := ledger.EventRecord{
		ID: nextID[ids.EventID](&f.ids), Item: item, Seq: seq, Kind: kind, Payload: payload,
		By: ledger.By{Registrant: f.engine(), Cause: cause, Reason: fmt.Sprintf("%s %d", kind, seq)}, At: f.now(),
	}
	row, err := newEventRow(rec)
	if err != nil {
		f.t.Fatalf("event row: %v", err)
	}
	insert(f.t, f.h, &row)
	return rec
}

func (f *fixture) deleteEvent(id ids.EventID, reason string) {
	f.t.Helper()
	del := newRemoval(&ledger.Removal{At: f.now(), By: f.engine(), Reason: reason})
	res := f.h.Model(&eventRow{}).Where("id = ?", id).Updates(eventRow{Deleted: del})
	if res.Error != nil || res.RowsAffected != 1 {
		f.t.Fatalf("delete event %s: %d rows, %v", id, res.RowsAffected, res.Error)
	}
}

func (f *fixture) correction(kind correctionTarget, target string, item ids.ItemID, position int, reason string) ledger.CorrectionRecord {
	f.t.Helper()
	rec := ledger.CorrectionRecord{At: f.now(), By: f.engine(), Reason: reason}
	if kind == targetEvent {
		old := "old " + reason
		rec.Event = &ledger.EventFix{Reason: &old}
	} else {
		rec.Decision = &ledger.DecisionFix{Options: []string{}}
	}
	row := newCorrectionRow(kind, target, position, item, rec)
	insert(f.t, f.h, &row)
	return rec
}

// constraint inserts a dependency or wait with the given seq. removed marks it
// removed.
func (f *fixture) constraint(seq int64, key ledger.ConstraintKey, removed bool) {
	f.t.Helper()
	rec := ledger.ConstraintRecord{
		Key: key, Reason: "because", RegisteredAt: f.now(), RegisteredBy: f.engine(),
	}
	if removed {
		rec.Removed = &ledger.Removal{At: f.now(), By: f.engine(), Reason: "not needed"}
	}
	row := newConstraintRow(rec, seq, f.project[key.Waiting])
	insert(f.t, f.h, &row)
}

func (f *fixture) dependency(waiting, counterpart ids.ItemID, until ledger.Until, blocks ledger.Blocks) int64 {
	f.cseq++
	f.constraint(f.cseq, ledger.ConstraintKey{
		Kind: ledger.ConstraintDependency, Waiting: waiting, Counterpart: counterpart, Until: until, Blocks: blocks,
	}, false)
	return f.cseq
}

func (f *fixture) wait(waiting, counterpart ids.ItemID) int64 {
	f.cseq++
	f.constraint(f.cseq, ledger.ConstraintKey{Kind: ledger.ConstraintWait, Waiting: waiting, Counterpart: counterpart}, false)
	return f.cseq
}

func (f *fixture) hold(item, counterpart ids.ItemID, released bool) ids.HoldID {
	f.t.Helper()
	rec := ledger.HoldRecord{
		ID: nextID[ids.HoldID](&f.ids), Item: item, Reason: "waiting", Counterpart: counterpart,
		PlacedAt: f.now(), PlacedBy: f.engine(),
	}
	if released {
		rec.Released = &ledger.Removal{At: f.now(), By: f.engine(), Reason: "done"}
	}
	row := newHoldRow(rec, f.project[item])
	insert(f.t, f.h, &row)
	return rec.ID
}

func (f *fixture) plan(item ids.ItemID, version int) {
	f.t.Helper()
	row := newPlanVersionRow(ledger.PlanVersionRecord{
		Item: item, Version: version, CopyPath: fmt.Sprintf("plans/%d.md", version), Digest: "d",
		RegisteredAt: f.now(), RegisteredBy: f.engine(),
	})
	insert(f.t, f.h, &row)
}

func (f *fixture) submission(unit ids.ItemID, plan int) ids.SubmissionID {
	f.t.Helper()
	row := newSubmissionRow(ledger.SubmissionRecord{
		ID: nextID[ids.SubmissionID](&f.ids), Unit: unit, PlanVersion: plan,
		Commits:      &ledger.CommitRange{Base: "base", Tip: "tip"},
		RegisteredAt: f.now(), RegisteredBy: f.engine(),
	})
	insert(f.t, f.h, &row)
	return row.ID
}

func (f *fixture) decision(project ids.ProjectID, item ids.ItemID, run ids.RunID) ids.DecisionID {
	f.t.Helper()
	by := ledger.By{Registrant: f.engine(), Reason: "decided"}
	if run != "" {
		by.Registrant = f.run(run)
	}
	row := newDecisionRow(ledger.DecisionRecord{
		ID: nextID[ids.DecisionID](&f.ids), Project: project, Item: item, Source: ledger.DecisionSourceSession,
		Question: "which?", Options: []string{"a", "b"}, Choice: "a", Rationale: "because", Undo: "switch",
		RegisteredAt: f.now(), By: by,
	})
	insert(f.t, f.h, &row)
	return row.ID
}

func (f *fixture) pending(project ids.ProjectID, item ids.ItemID) ids.PendingID {
	f.t.Helper()
	row := newPendingRow(ledger.PendingRecord{
		ID: nextID[ids.PendingID](&f.ids), Subject: ledger.PendingSubject{Project: project, Item: item},
		Kind: ledger.PendingKindDecision, Stops: ledger.PendingStopsAction, Question: "what?",
		RaisedAt: f.now(), By: ledger.By{Registrant: f.engine(), Reason: "raised"},
	})
	insert(f.t, f.h, &row)
	return row.ID
}

func (f *fixture) note(pending ids.PendingID, position int, text string) {
	f.t.Helper()
	row := newPendingNoteRow(pending, position, ledger.PendingNote{At: f.now(), Text: text})
	insert(f.t, f.h, &row)
}

// loadTenants is a store on a database of the tests and a context and handle
// in each of two tenants.
type loadTenants struct {
	store         *Store
	ctx1, ctx2    context.Context
	first, second *gorm.DB
}

func openLoadTenants(t *testing.T) loadTenants {
	t.Helper()
	handle := storetest.Open(t)
	s, err := New(Config{DB: handle})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx1 := tenanttest.Enter(t, t.Context(), "tenant-one")
	ctx2 := tenanttest.Enter(t, t.Context(), "tenant-two")
	return loadTenants{
		store: s, ctx1: ctx1, ctx2: ctx2, first: handle.WithContext(ctx1), second: handle.WithContext(ctx2),
	}
}

// countQueries counts the SELECT statements run on handle's database from now
// on; the returned function reads the count.
func countQueries(t *testing.T, handle *gorm.DB) func() int {
	t.Helper()
	var n atomic.Int64
	if err := handle.Callback().Query().Register("count-queries:"+t.Name(), func(*gorm.DB) { n.Add(1) }); err != nil {
		t.Fatalf("register the statement counter: %v", err)
	}
	return func() int { return int(n.Load()) }
}
