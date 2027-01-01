package derive

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

const otherProject ids.ProjectID = "project-q"

// newEvent returns an event with payload p on the item that b does not hold:
// the item's next Seq in b, a new identifier and the fixture's next time.
func (f *fixture) newEvent(b *model.Book, item ids.ItemID, p ledger.Payload) ledger.EventRecord {
	return ledger.EventRecord{
		ID: ids.EventID(f.nextID("event")), Item: item, Seq: len(b.Events[item]) + 1,
		Kind: p.Kind(), Payload: p, By: ledger.By{Registrant: fixtureEngine}, At: f.tick(),
	}
}

// eventWrite returns a write that registers one event with payload p on the
// item of b.
func (f *fixture) eventWrite(b *model.Book, item ids.ItemID, p ledger.Payload) (model.Writes, ledger.EventRecord) {
	e := f.newEvent(b, item, p)
	return model.Writes{Events: []ledger.EventRecord{e}}, e
}

// holdOn places a hold on the item naming the counterpart.
func (f *fixture) holdOn(item, counterpart ids.ItemID) ids.HoldID {
	id := f.hold(item)
	h := f.book.Holds[id]
	h.Counterpart = counterpart
	f.book.Holds[id] = h
	return id
}

func compareStep(t *testing.T, b *model.Book, w model.Writes) (*model.Book, []ledger.Change) {
	t.Helper()
	after, err := Apply(b, w)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	changes, err := Compare(b, after, w)
	if err != nil {
		t.Fatalf("Compare: %v", err)
	}
	return after, changes
}

func checkChanges(t *testing.T, got, want []ledger.Change, when string) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s: changes are\n%s\nwant\n%s", when, changesText(got), changesText(want))
	}
}

func changesText(cs []ledger.Change) string {
	var out []string
	for _, c := range cs {
		d := c.Detail
		s := fmt.Sprintf("  %s %s %s %v %s %v", c.Project, c.Item, c.Kind, c.Records, d.EventKind, d.Fields)
		if d.Constraint != nil {
			s += fmt.Sprintf(" %+v", *d.Constraint)
		}
		if d.CausedBy != nil {
			s += fmt.Sprintf(" by %+v", *d.CausedBy)
		}
		out = append(out, s)
	}
	return strings.Join(out, "\n")
}

func rref[K ~string](kind ledger.RecordKind, id K) ledger.RecordRef {
	return ledger.RecordRef{Kind: kind, ID: string(id)}
}

func eventChange(p ids.ProjectID, e ledger.EventRecord, more ...ledger.RecordRef) ledger.Change {
	return ledger.Change{
		Project: p, Item: e.Item, Kind: ledger.ChangeEvent,
		Records: append([]ledger.RecordRef{rref(ledger.RecordKindEvent, e.ID)}, more...),
		Detail:  ledger.ChangeDetail{EventKind: e.Kind},
	}
}

func deletedChange(p ids.ProjectID, e ledger.EventRecord, more ...ledger.RecordRef) ledger.Change {
	c := eventChange(p, e, more...)
	c.Kind = ledger.ChangeEventDeleted
	return c
}

func valueChange(p ids.ProjectID, kind ledger.ChangeKind, k ledger.ConstraintKey, cause *ledger.EventRecord) ledger.Change {
	c := ledger.Change{Project: p, Item: k.Waiting, Kind: kind, Detail: ledger.ChangeDetail{Constraint: &k}}
	if cause != nil {
		c.Detail.CausedBy = &ledger.EventRef{Item: cause.Item, Event: cause.ID}
	}
	return c
}

// walkStep is one step of a walkthrough: it builds a write on the Book before
// the step and says which changes it appends.
type walkStep struct {
	what string
	run  func(b *model.Book) (model.Writes, []ledger.Change)
}

func walk(t *testing.T, b *model.Book, steps []walkStep) {
	t.Helper()
	for _, s := range steps {
		w, want := s.run(b)
		var got []ledger.Change
		b, got = compareStep(t, b, w)
		checkChanges(t, got, want, s.what)
	}
}

// TestDiffWalkthrough41to53 checks that the design's walkthrough from U's
// submission to V's cancellation appends changes 41 to 53 in order.
func TestDiffWalkthrough41to53(t *testing.T) {
	f := newFixture()
	task := f.task("task-t")
	u, v := f.unit("unit-u", task), f.unit("unit-v", task)
	taskQ := f.task("task-q")
	unitW := f.unit("unit-w", taskQ)
	f.book.Projects[otherProject] = true
	for _, id := range []ids.ItemID{taskQ, unitW} {
		rec := f.book.Items[id]
		rec.Project = otherProject
		f.book.Items[id] = rec
	}
	for _, id := range []ids.ItemID{u, v, unitW} {
		f.plan(id, 1)
		f.event(id, ledger.PlanActivated{Version: 1})
	}
	f.event(u, ledger.Started{})
	d1 := f.constraint(dependency(v, u, ledger.UntilApproved, ledger.BlocksStart), "uses U's code")
	d2 := f.constraint(dependency(v, u, ledger.UntilBoarded, ledger.BlocksBoard), "uses U's code")
	d3 := f.constraint(dependency(unitW, u, ledger.UntilLanded, ledger.BlocksStart), "uses U's schema")
	p := fixtureProject
	s1, a1 := rref(ledger.RecordKindSubmission, "s1"), rref(ledger.RecordKindApproval, "a1")
	onU := func(what string, pl ledger.Payload, derived func(e *ledger.EventRecord) ledger.Change) walkStep {
		return walkStep{what, func(b *model.Book) (model.Writes, []ledger.Change) {
			w, e := f.eventWrite(b, u, pl)
			return w, []ledger.Change{eventChange(p, e), derived(&e)}
		}}
	}
	walk(t, f.book, []walkStep{
		{"41: U submits", func(b *model.Book) (model.Writes, []ledger.Change) {
			w, e := f.eventWrite(b, u, ledger.Submitted{Submission: "s1"})
			w.Submissions = []ledger.SubmissionRecord{{ID: "s1", Unit: u, PlanVersion: 1, RegisteredAt: e.At}}
			return w, []ledger.Change{eventChange(p, e, s1)}
		}},
		{"42-43: the review approves", func(b *model.Book) (model.Writes, []ledger.Change) {
			w, e := f.eventWrite(b, u, ledger.Approved{Submission: "s1", Approval: "a1"})
			return w, []ledger.Change{eventChange(p, e, s1, a1), valueChange(p, ledger.ChangeConstraintMet, d1, &e)}
		}},
		onU("44-45: U boards", ledger.Boarded{TargetBranch: "main", Segment: "seg-1"}, func(e *ledger.EventRecord) ledger.Change {
			return valueChange(p, ledger.ChangeConstraintMet, d2, e)
		}),
		onU("46-47: U's segment is voided", ledger.Voided{Segment: "seg-1"}, func(e *ledger.EventRecord) ledger.Change {
			return valueChange(p, ledger.ChangeConstraintUnmet, d2, e)
		}),
		onU("48-49: U boards again", ledger.Boarded{TargetBranch: "main", Segment: "seg-2"}, func(e *ledger.EventRecord) ledger.Change {
			return valueChange(p, ledger.ChangeConstraintMet, d2, e)
		}),
		onU("50-51: U lands", ledger.Landed{Base: "b1", Tip: "t1"}, func(e *ledger.EventRecord) ledger.Change {
			return valueChange(otherProject, ledger.ChangeConstraintMet, d3, e)
		}),
		{"52-53: the user cancels V", func(b *model.Book) (model.Writes, []ledger.Change) {
			w, e := f.eventWrite(b, v, ledger.Cancelled{})
			return w, []ledger.Change{eventChange(p, e), {Project: p, Item: task, Kind: ledger.ChangeUnitsEnded}}
		}},
	})
}

// TestDiffWalkthrough60to65 checks the design's walkthrough of Y's wrong
// approval, its deletion and Y's cancellation.
func TestDiffWalkthrough60to65(t *testing.T) {
	f := newFixture()
	task := f.task("task-t")
	x, y := f.unit("unit-x", task), f.unit("unit-y", task)
	f.plan(y, 1)
	f.event(y, ledger.PlanActivated{Version: 1})
	f.event(y, ledger.Started{})
	f.submit(y, "s1", 1)
	d4 := f.constraint(dependency(x, y, ledger.UntilApproved, ledger.BlocksStart), "needs Y's interface")
	p := fixtureProject
	s1, a1 := rref(ledger.RecordKindSubmission, "s1"), rref(ledger.RecordKindApproval, "a1")
	var approved ledger.EventRecord
	walk(t, f.book, []walkStep{
		{"60-61: Y's approval is registered by mistake", func(b *model.Book) (model.Writes, []ledger.Change) {
			w, e := f.eventWrite(b, y, ledger.Approved{Submission: "s1", Approval: "a1"})
			approved = e
			return w, []ledger.Change{eventChange(p, e, s1, a1), valueChange(p, ledger.ChangeConstraintMet, d4, &e)}
		}},
		{"62-63: the approval is deleted", func(*model.Book) (model.Writes, []ledger.Change) {
			del := ledger.Deletion{At: f.tick(), By: fixtureEngine, Reason: "registered by mistake"}
			w := model.Writes{Deletions: []model.EventDeletion{{Event: approved.ID, Deletion: del}}}
			return w, []ledger.Change{
				deletedChange(p, approved, s1, a1), valueChange(p, ledger.ChangeConstraintUnmet, d4, &approved),
			}
		}},
		{"64-65: Y is cancelled", func(b *model.Book) (model.Writes, []ledger.Change) {
			w, e := f.eventWrite(b, y, ledger.Cancelled{})
			return w, []ledger.Change{eventChange(p, e), valueChange(p, ledger.ChangeConstraintNeverMet, d4, &e)}
		}},
	})
}

// compareCase is a write on compareBook and the changes Compare gives for it.
type compareCase struct {
	name string
	w    model.Writes
	want []ledger.Change
}

// compareBook is applyBook with unit-v, open under task-t, and a wait of
// unit-v on unit-u, which has landed.
func compareBook() (*model.Book, applyRefs) {
	b, r := applyBook()
	at := fixtureBase.Add(12 * time.Hour)
	b.Items["unit-v"] = ledger.ItemRecord{
		ID: "unit-v", Kind: ledger.ItemUnit, Project: fixtureProject, Parent: "task-t", Title: "title of unit-v",
		CreatedAt: at, CreatedBy: fixtureEngine, Unit: &ledger.UnitFields{Priority: ledger.PriorityNormal},
	}
	b.Events["unit-v"] = []ledger.EventRecord{{
		ID: "event-v", Item: "unit-v", Seq: 1, Kind: ledger.EventCreated, Payload: ledger.Created{}, At: at,
	}}
	b.Constraints = append(b.Constraints, ledger.ConstraintRecord{
		Key: wait("unit-v", "unit-u"), Reason: "shares a table", RegisteredAt: at,
	})
	return b, r
}

// ownCases gives, for each field of model.Writes, the write of applyCases
// with the event that registers a new item, plan version or submission, and
// two writes to the wait of unit-v, each with the changes Compare gives for
// it on compareBook b.
func ownCases(b *model.Book, r applyRefs) []compareCase {
	p, at, seq := fixtureProject, fixtureBase.Add(24*time.Hour), len(b.Events["unit-u"])+1
	ev := func(id ids.EventID, item ids.ItemID, seq int, pl ledger.Payload) ledger.EventRecord {
		return ledger.EventRecord{ID: id, Item: item, Seq: seq, Kind: pl.Kind(), Payload: pl, At: at}
	}
	created := ev("event-n", "work-n", 1, ledger.Created{})
	planned := ev("event-v2", "unit-u", seq, ledger.PlanRegistered{Version: 2})
	submitted := ev("event-s2", "unit-u", seq, ledger.Submitted{Submission: "submission-2"})
	change := func(item ids.ItemID, kind ledger.ChangeKind, d ledger.ChangeDetail, records ...ledger.RecordRef) ledger.Change {
		return ledger.Change{Project: p, Item: item, Kind: kind, Records: records, Detail: d}
	}
	updated := func(item ids.ItemID, before, after ledger.ItemAttributes, fields ...string) ledger.Change {
		return change(item, ledger.ChangeItemUpdated, ledger.ChangeDetail{Fields: fields, ItemBefore: &before, ItemAfter: &after})
	}
	deps := []ledger.DependencySpec{
		{On: "unit-v", Until: ledger.UntilLanded, Blocks: ledger.BlocksStart, Reason: "needs the schema again"},
	}
	unitBefore := ledger.ItemAttributes{
		Title: "title of unit-u", Priority: ledger.PriorityNormal,
		IntroducedBy: &ledger.IntroducedBy{Units: []ids.ItemID{"unit-x"}}, Dependencies: deps,
	}
	withDeps := func(d []ledger.DependencySpec) ledger.ItemAttributes {
		a := unitBefore
		a.Dependencies = d
		return a
	}
	holdDetail := ledger.ChangeDetail{HoldReason: "waiting-for-user"}
	pendingKinds := map[string]ledger.ChangeKind{
		"PendingNotes": ledger.ChangePendingNoted, "PendingAnswers": ledger.ChangePendingAnswered,
		"PendingWithdrawals": ledger.ChangePendingWithdrawn,
	}
	var out []compareCase
	for _, c := range applyCases(r) {
		w, want := c.w, []ledger.Change(nil)
		switch c.field {
		case "Items":
			w.Events = []ledger.EventRecord{created}
			want = []ledger.Change{eventChange(p, created)}
		case "ItemUpdates":
			unitAfter := unitBefore
			unitAfter.Title, unitAfter.Priority, unitAfter.Urgent, unitAfter.Theme = "unit", ledger.PriorityHigh, true, true
			unitAfter.IntroducedBy = &ledger.IntroducedBy{Unknown: "?"}
			want = []ledger.Change{
				updated("unit-u", unitBefore, unitAfter, "title", "priority", "urgent", "theme", "introduced-by"),
				updated("task-t", ledger.ItemAttributes{Title: "title of task-t"},
					ledger.ItemAttributes{Title: "task", Scope: "scope", DoneCriteria: "criteria"}, "title", "scope", "done-criteria"),
			}
		case "Events":
			want = []ledger.Change{eventChange(p, w.Events[0]), eventChange(p, w.Events[1])}
		case "Deletions":
			want = []ledger.Change{deletedChange(p, r.cause)}
		case "Sizes":
			want = []ledger.Change{
				change("unit-u", ledger.ChangeEventSized, ledger.ChangeDetail{}, rref(ledger.RecordKindEvent, r.landed.ID)),
			}
		case "Constraints":
			want = []ledger.Change{change("unit-u", ledger.ChangeWaitStarted, ledger.ChangeDetail{Counterpart: "unit-v"})}
		case "ConstraintReasons":
			renamed := slices.Clone(deps)
			renamed[0].Reason = "new"
			want = []ledger.Change{updated("unit-u", unitBefore, withDeps(renamed), "dependencies")}
		case "ConstraintRemovals":
			want = []ledger.Change{updated("unit-u", unitBefore, withDeps(nil), "dependencies")}
		case "Holds":
			want = []ledger.Change{change("task-t", ledger.ChangeHoldPlaced, holdDetail, rref(ledger.RecordKindHold, "hold-new"))}
		case "HoldUpdates":
			d := holdDetail
			d.AwaitingBefore, d.AwaitingAfter = &ledger.HoldAwaiting{Change: "schema-landed"}, &ledger.HoldAwaiting{Pending: r.pending}
			want = []ledger.Change{change("unit-u", ledger.ChangeHoldUpdated, d, rref(ledger.RecordKindHold, r.hold))}
		case "HoldReleases":
			want = []ledger.Change{change("unit-u", ledger.ChangeHoldReleased, holdDetail, rref(ledger.RecordKindHold, r.hold))}
		case "PlanVersions":
			w.Events = []ledger.EventRecord{planned}
			want = []ledger.Change{eventChange(p, planned)}
		case "Submissions":
			w.Events = []ledger.EventRecord{submitted}
			want = []ledger.Change{eventChange(p, submitted, rref(ledger.RecordKindSubmission, "submission-2"))}
		case "Repoints":
			want = []ledger.Change{change("unit-u", ledger.ChangeSubmissionUpdated, ledger.ChangeDetail{
				PlanVersionBefore: 1, PlanVersionAfter: 2, Reason: "v2",
			}, rref(ledger.RecordKindSubmission, r.submission))}
		case "Decisions":
			w.Decisions[0].Source, w.Decisions[1].Source = ledger.DecisionSourceSession, ledger.DecisionSourceUser
			want = []ledger.Change{
				change("work-w", ledger.ChangeDecisionRecorded, ledger.ChangeDetail{Source: ledger.DecisionSourceSession},
					rref(ledger.RecordKindDecision, "decision-w")),
				change("", ledger.ChangeDecisionRecorded, ledger.ChangeDetail{Source: ledger.DecisionSourceUser},
					rref(ledger.RecordKindDecision, "decision-p")),
			}
		case "Corrections":
			want = []ledger.Change{
				change("task-t", ledger.ChangeEventCorrected, ledger.ChangeDetail{Fields: []string{"reason", "cause"}},
					rref(ledger.RecordKindEvent, r.caused.ID)),
				change("unit-u", ledger.ChangeEventCorrected, ledger.ChangeDetail{Fields: []string{"issue-texts"}},
					rref(ledger.RecordKindEvent, r.returned.ID)),
				change("unit-u", ledger.ChangeDecisionCorrected, ledger.ChangeDetail{Fields: []string{"question", "options", "basis"}},
					rref(ledger.RecordKindDecision, r.decision)),
			}
		case "Pendings":
			want = []ledger.Change{
				change("work-w", ledger.ChangePendingRaised, ledger.ChangeDetail{}, rref(ledger.RecordKindPending, "pending-w")),
				change("", ledger.ChangePendingRaised, ledger.ChangeDetail{}, rref(ledger.RecordKindPending, "pending-p")),
			}
		case "PendingNotes", "PendingAnswers", "PendingWithdrawals":
			want = []ledger.Change{change("unit-u", pendingKinds[c.field], ledger.ChangeDetail{}, rref(ledger.RecordKindPending, r.pending))}
		}
		out = append(out, compareCase{c.field, w, want})
	}
	waitKey, waitDetail := wait("unit-v", "unit-u"), ledger.ChangeDetail{Counterpart: "unit-u"}
	return append(out,
		compareCase{
			"wait registered again with a new reason",
			model.Writes{ConstraintReasons: []model.ConstraintReason{{Key: waitKey, Old: "shares a table", New: "shares two"}}},
			[]ledger.Change{change("unit-v", ledger.ChangeWaitStarted, waitDetail)},
		},
		compareCase{
			"wait cancelled",
			model.Writes{ConstraintRemovals: []model.ConstraintRemoval{{Key: waitKey, Removal: ledger.Removal{At: at, Reason: "done"}}}},
			[]ledger.Change{change("unit-v", ledger.ChangeWaitCancelled, waitDetail)},
		},
	)
}

// TestCompareOwnChanges checks the own change each kind of row gives, with its
// project, item, records and detail.
func TestCompareOwnChanges(t *testing.T) {
	b, r := compareBook()
	for _, c := range ownCases(b, r) {
		before, _ := compareBook()
		_, got := compareStep(t, before, c.w)
		checkChanges(t, got, c.want, c.name)
	}
}

// TestChangedMatchesOwnChanges checks that the items of a write's own changes
// are exactly the items ChangedItems gives for it.
func TestChangedMatchesOwnChanges(t *testing.T) {
	b, r := compareBook()
	for _, c := range ownCases(b, r) {
		before, _ := compareBook()
		changed, err := ChangedItems(before, c.w)
		if err != nil {
			t.Fatalf("%s: ChangedItems: %v", c.name, err)
		}
		_, changes := compareStep(t, before, c.w)
		var own []ids.ItemID
		for _, ch := range changes {
			switch ch.Kind {
			case ledger.ChangeConstraintMet, ledger.ChangeConstraintUnmet, ledger.ChangeConstraintNeverMet,
				ledger.ChangeHoldItemEnded, ledger.ChangeUnitsEnded:
				continue
			}
			if ch.Item != "" {
				own = append(own, ch.Item)
			}
		}
		slices.Sort(own)
		if own = slices.Compact(own); !slices.Equal(own, changed) {
			t.Errorf("%s: own changes are under %v; ChangedItems gives %v", c.name, own, changed)
		}
	}
}

// TestCompareRules checks which constraint, hold and task differences give a
// change, and that an update that changes nothing gives none.
func TestCompareRules(t *testing.T) {
	p := fixtureProject
	del := ledger.Deletion{At: fixtureBase.Add(24 * time.Hour), By: fixtureEngine, Reason: "registered by mistake"}
	cases := []struct {
		name  string
		build func(f *fixture, task ids.ItemID) (model.Writes, []ledger.Change)
	}{
		{"an ended waiter gets no constraint change", func(f *fixture, task ids.ItemID) (model.Writes, []ledger.Change) {
			a, b, c := f.unit("unit-a", task), f.unit("unit-b", task), f.unit("unit-c", task)
			k := f.constraint(dependency(a, b, ledger.UntilStarted, ledger.BlocksStart), "needs b")
			f.constraint(dependency(c, b, ledger.UntilStarted, ledger.BlocksStart), "needs b")
			f.event(c, ledger.Cancelled{})
			w, e := f.eventWrite(f.book, b, ledger.Started{})
			return w, []ledger.Change{eventChange(p, e), valueChange(p, ledger.ChangeConstraintMet, k, &e)}
		}},
		{"the cause is the call's event with the highest Seq", func(f *fixture, task ids.ItemID) (model.Writes, []ledger.Change) {
			a, b := f.unit("unit-a", task), f.unit("unit-b", task)
			k := f.constraint(dependency(a, b, ledger.UntilStarted, ledger.BlocksStart), "needs b")
			started := f.newEvent(f.book, b, ledger.Started{})
			completed := f.newEvent(f.book, b, ledger.Completed{})
			completed.Seq++
			return model.Writes{Events: []ledger.EventRecord{completed, started}}, []ledger.Change{
				eventChange(p, completed), eventChange(p, started), valueChange(p, ledger.ChangeConstraintMet, k, &completed),
			}
		}},
		{"a new constraint gets a change only when never met", func(f *fixture, task ids.ItemID) (model.Writes, []ledger.Change) {
			gone, open, started := f.unit("unit-a", task), f.unit("unit-b", task), f.unit("unit-c", task)
			f.event(gone, ledger.Cancelled{})
			f.event(started, ledger.Started{})
			n := ledger.ItemRecord{ID: "unit-n", Kind: ledger.ItemUnit, Project: p, Parent: task, Unit: &ledger.UnitFields{}}
			created := f.newEvent(f.book, n.ID, ledger.Created{})
			never := dependency(n.ID, gone, ledger.UntilLanded, ledger.BlocksStart)
			w := model.Writes{Items: []ledger.ItemRecord{n}, Events: []ledger.EventRecord{created}}
			for _, k := range []ledger.ConstraintKey{
				dependency(n.ID, open, ledger.UntilLanded, ledger.BlocksStart), never,
				dependency(n.ID, started, ledger.UntilStarted, ledger.BlocksStart),
			} {
				w.Constraints = append(w.Constraints, ledger.ConstraintRecord{Key: k, Reason: "needs it", RegisteredAt: created.At})
			}
			return w, []ledger.Change{eventChange(p, created), valueChange(p, ledger.ChangeConstraintNeverMet, never, nil)}
		}},
		{"a removed constraint gets no change", func(f *fixture, task ids.ItemID) (model.Writes, []ledger.Change) {
			a, gone := f.unit("unit-a", task), f.unit("unit-b", task)
			f.event(gone, ledger.Cancelled{})
			k := f.constraint(dependency(a, gone, ledger.UntilLanded, ledger.BlocksStart), "needs b")
			w := model.Writes{ConstraintRemovals: []model.ConstraintRemoval{{Key: k, Removal: ledger.Removal{At: f.tick()}}}}
			before := ledger.ItemAttributes{Title: "title of unit-a", Priority: ledger.PriorityNormal, Dependencies: []ledger.DependencySpec{
				{On: gone, Until: ledger.UntilLanded, Blocks: ledger.BlocksStart, Reason: "needs b"},
			}}
			after := before
			after.Dependencies = nil
			return w, []ledger.Change{{Project: p, Item: a, Kind: ledger.ChangeItemUpdated, Detail: ledger.ChangeDetail{
				Fields: []string{"dependencies"}, ItemBefore: &before, ItemAfter: &after,
			}}}
		}},
		{"a work item counterpart is never met once its unit is cancelled", func(f *fixture, task ids.ItemID) (model.Writes, []ledger.Change) {
			a, d := f.unit("unit-a", task), f.unit("unit-d", task)
			k := f.constraint(dependency(a, f.workItem("work-d", d), ledger.UntilCompleted, ledger.BlocksStart), "needs work-d")
			w, e := f.eventWrite(f.book, d, ledger.Cancelled{})
			return w, []ledger.Change{eventChange(p, e), valueChange(p, ledger.ChangeConstraintNeverMet, k, &e)}
		}},
		{"a live hold gets hold-item-ended when its counterpart ends", func(f *fixture, task ids.ItemID) (model.Writes, []ledger.Change) {
			a, e, done := f.unit("unit-a", task), f.unit("unit-e", task), f.unit("unit-f", task)
			f.event(done, ledger.Cancelled{})
			live := f.holdOn(a, e)
			f.release(f.holdOn(a, e))
			f.holdOn(a, done)
			ends, linked := f.newEvent(f.book, e, ledger.Completed{}), f.newEvent(f.book, done, ledger.IssueLinked{})
			return model.Writes{Events: []ledger.EventRecord{ends, linked}}, []ledger.Change{
				eventChange(p, ends), eventChange(p, linked),
				{
					Project: p, Item: a, Kind: ledger.ChangeHoldItemEnded, Records: []ledger.RecordRef{rref(ledger.RecordKindHold, live)},
					Detail: ledger.ChangeDetail{Hold: live, CounterpartStatus: ledger.StatusCompleted},
				},
			}
		}},
		{"units-ended when the last unit of an open task ends", func(f *fixture, task ids.ItemID) (model.Writes, []ledger.Change) {
			f.event(f.unit("unit-a", task), ledger.Landed{})
			w, e := f.eventWrite(f.book, f.unit("unit-b", task), ledger.Completed{})
			return w, []ledger.Change{eventChange(p, e), {Project: p, Item: task, Kind: ledger.ChangeUnitsEnded}}
		}},
		{"no units-ended when the units had all ended", func(f *fixture, task ids.ItemID) (model.Writes, []ledger.Change) {
			a := f.unit("unit-a", task)
			f.event(a, ledger.Cancelled{})
			w, e := f.eventWrite(f.book, a, ledger.IssueLinked{})
			return w, []ledger.Change{eventChange(p, e)}
		}},
		{"no units-ended when a unit stops being ended", func(f *fixture, task ids.ItemID) (model.Writes, []ledger.Change) {
			ended := f.event(f.unit("unit-a", task), ledger.Cancelled{})
			return model.Writes{Deletions: []model.EventDeletion{{Event: ended.ID, Deletion: del}}},
				[]ledger.Change{deletedChange(p, ended)}
		}},
		{"no units-ended for a task that has ended", func(f *fixture, task ids.ItemID) (model.Writes, []ledger.Change) {
			a := f.unit("unit-a", task)
			f.event(task, ledger.Completed{})
			w, e := f.eventWrite(f.book, a, ledger.Cancelled{})
			return w, []ledger.Change{eventChange(p, e)}
		}},
		{"an update that changes nothing gives no change", func(f *fixture, task ids.ItemID) (model.Writes, []ledger.Change) {
			a := f.book.Items[f.unit("unit-a", task)]
			return model.Writes{ItemUpdates: []model.ItemUpdate{{Old: a, New: a}}}, nil
		}},
		{"a hold placed on an item created in the same call", func(f *fixture, task ids.ItemID) (model.Writes, []ledger.Change) {
			a := f.unit("unit-a", task)
			n := ledger.ItemRecord{ID: "unit-n", Kind: ledger.ItemUnit, Project: p, Parent: task, Unit: &ledger.UnitFields{}}
			created := f.newEvent(f.book, n.ID, ledger.Created{})
			hold := ledger.HoldRecord{ID: "hold-n", Item: a, Reason: "waiting-for-user", Counterpart: n.ID}
			return model.Writes{Items: []ledger.ItemRecord{n}, Events: []ledger.EventRecord{created}, Holds: []ledger.HoldRecord{hold}},
				[]ledger.Change{eventChange(p, created), {
					Project: p, Item: a, Kind: ledger.ChangeHoldPlaced, Records: []ledger.RecordRef{rref(ledger.RecordKindHold, hold.ID)},
					Detail: ledger.ChangeDetail{HoldReason: hold.Reason},
				}}
		}},
	}
	for _, c := range cases {
		f := newFixture()
		w, want := c.build(f, f.task("task-t"))
		_, got := compareStep(t, f.book, w)
		checkChanges(t, got, want, c.name)
		_, got = compareStep(t, reversed(f.book), w)
		checkChanges(t, got, want, c.name+", events reversed")
	}
}

// TestCompareOrder checks that one call's changes come as own changes,
// constraint changes, hold-item-ended and units-ended, each group in its
// fixed order.
func TestCompareOrder(t *testing.T) {
	f := newFixture()
	p := fixtureProject
	task, taskM, taskO := f.task("task-t"), f.task("task-m"), f.task("task-o")
	a1, a2 := f.unit("unit-a1", task), f.unit("unit-a2", task)
	b, b2 := f.unit("unit-b", taskO), f.unit("unit-b2", taskM)
	f.event(b, ledger.Started{})
	keys := []ledger.ConstraintKey{
		dependency(a2, b, ledger.UntilLanded, ledger.BlocksStart),
		wait(a1, b),
		dependency(a1, b, ledger.UntilStarted, ledger.BlocksStart),
		dependency(a1, b, ledger.UntilLanded, ledger.BlocksBoard),
		dependency(a1, b, ledger.UntilApproved, ledger.BlocksStart),
	}
	for _, k := range keys {
		f.constraint(k, "needs b")
	}
	var deps []ledger.DependencySpec
	for _, k := range []ledger.ConstraintKey{keys[4], keys[3], keys[2]} {
		deps = append(deps, ledger.DependencySpec{On: b, Until: k.Until, Blocks: k.Blocks, Reason: "needs b"})
	}
	for _, h := range []ledger.HoldRecord{{ID: "hold-b", Item: a2}, {ID: "hold-a", Item: a1}} {
		h.Counterpart, h.Reason, h.PlacedAt = b, "waiting-for-user", f.tick()
		f.book.Holds[h.ID] = h
	}
	renamed := f.book.Items[a1]
	renamed.Title = "renamed"
	cancelB, cancelB2 := f.newEvent(f.book, b, ledger.Cancelled{}), f.newEvent(f.book, b2, ledger.Cancelled{})
	w := model.Writes{
		ItemUpdates: []model.ItemUpdate{{Old: f.book.Items[a1], New: renamed}},
		Events:      []ledger.EventRecord{cancelB, cancelB2},
		Holds:       []ledger.HoldRecord{{ID: "hold-new", Item: a2, Reason: "waiting-for-user", PlacedAt: cancelB.At}},
		Decisions:   []ledger.DecisionRecord{{ID: "decision-p", Project: p, Source: ledger.DecisionSourceUser, Question: "q"}},
	}
	before := ledger.ItemAttributes{Title: "title of unit-a1", Priority: ledger.PriorityNormal, Dependencies: deps}
	after := before
	after.Title = "renamed"
	ended := func(item ids.ItemID, hold ids.HoldID) ledger.Change {
		return ledger.Change{
			Project: p, Item: item, Kind: ledger.ChangeHoldItemEnded, Records: []ledger.RecordRef{rref(ledger.RecordKindHold, hold)},
			Detail: ledger.ChangeDetail{Hold: hold, CounterpartStatus: ledger.StatusCancelled},
		}
	}
	never := func(k ledger.ConstraintKey) ledger.Change {
		return valueChange(p, ledger.ChangeConstraintNeverMet, k, &cancelB)
	}
	_, got := compareStep(t, f.book, w)
	checkChanges(t, got, []ledger.Change{
		{Project: p, Item: a1, Kind: ledger.ChangeItemUpdated, Detail: ledger.ChangeDetail{
			Fields: []string{"title"}, ItemBefore: &before, ItemAfter: &after,
		}},
		eventChange(p, cancelB), eventChange(p, cancelB2),
		{
			Project: p, Item: a2, Kind: ledger.ChangeHoldPlaced, Records: []ledger.RecordRef{rref(ledger.RecordKindHold, "hold-new")},
			Detail: ledger.ChangeDetail{HoldReason: "waiting-for-user"},
		},
		{
			Project: p, Kind: ledger.ChangeDecisionRecorded, Records: []ledger.RecordRef{rref(ledger.RecordKindDecision, "decision-p")},
			Detail: ledger.ChangeDetail{Source: ledger.DecisionSourceUser},
		},
		never(keys[4]), never(keys[3]), never(keys[2]), never(keys[1]), never(keys[0]),
		ended(a1, "hold-a"), ended(a2, "hold-b"),
		{Project: p, Item: taskM, Kind: ledger.ChangeUnitsEnded},
		{Project: p, Item: taskO, Kind: ledger.ChangeUnitsEnded},
	}, "one call")
}

// TestCompareIncomplete checks that a Book lacking a record the comparison
// needs gives ErrIncomplete, and that a write that adds or deletes no event
// and adds or removes no item or constraint needs only what its rows name.
func TestCompareIncomplete(t *testing.T) {
	f := newFixture()
	task, other := f.task("task-t"), f.task("task-w")
	d, e, g := f.unit("unit-d", task), f.unit("unit-e", task), f.unit("unit-g", task)
	a, h := f.unit("unit-a", other), f.unit("unit-h", other)
	f.constraint(dependency(a, f.workItem("work-d", d), ledger.UntilCompleted, ledger.BlocksStart), "needs work-d")
	f.holdOn(h, e)
	released := f.hold(a)
	linked := f.event(e, ledger.IssueLinked{Issue: ledger.IssueRef{Ref: "7"}})
	at := f.tick()
	w := model.Writes{
		Events:       []ledger.EventRecord{f.newEvent(f.book, d, ledger.Cancelled{}), f.newEvent(f.book, e, ledger.Cancelled{})},
		Deletions:    []model.EventDeletion{{Event: linked.ID, Deletion: ledger.Deletion{At: at, Reason: "wrong issue"}}},
		HoldReleases: []model.HoldRelease{{Hold: released, Removal: ledger.Removal{At: at, Reason: "answered"}}},
	}
	after, got := compareStep(t, f.book, w)
	if len(got) != 6 {
		t.Fatalf("the whole Book gives changes\n%s\nwant 4 own changes, a constraint change and hold-item-ended", changesText(got))
	}
	for _, c := range []struct {
		name string
		drop func(b *model.Book)
	}{
		{"the item of a new event", func(b *model.Book) { delete(b.Items, d) }},
		{"the events of a waiting item", func(b *model.Book) { delete(b.Events, a) }},
		{"the events of a work item counterpart's unit", func(b *model.Book) { delete(b.Events, d) }},
		{"the item of a hold whose counterpart ends", func(b *model.Book) { delete(b.Items, h) }},
		{"the events of a unit under a task whose unit ends", func(b *model.Book) { delete(b.Events, g) }},
		{"the task of a unit that ends", func(b *model.Book) { delete(b.Items, task) }},
		{"a deleted event", func(b *model.Book) {
			b.Events[e] = slices.DeleteFunc(b.Events[e], func(x ledger.EventRecord) bool { return x.ID == linked.ID })
		}},
		{"a released hold", func(b *model.Book) { delete(b.Holds, released) }},
	} {
		pre, _ := Apply(f.book, model.Writes{})
		post, _ := Apply(after, model.Writes{})
		c.drop(pre)
		c.drop(post)
		if _, err := Compare(pre, post, w); !errors.Is(err, ErrIncomplete) {
			t.Errorf("without %s: Compare returns %v; want ErrIncomplete", c.name, err)
		}
	}

	p := fixtureProject
	named := &model.Book{Pendings: map[ids.PendingID]ledger.PendingRecord{
		"pending-1": {ID: "pending-1", Subject: ledger.PendingSubject{Project: p, Item: "unit-z"}},
	}}
	walk(t, named, []walkStep{
		{"a decision on a Book of named records", func(*model.Book) (model.Writes, []ledger.Change) {
			return model.Writes{Decisions: []ledger.DecisionRecord{{ID: "decision-1", Project: p, Item: "unit-z", Choice: "c"}}},
				[]ledger.Change{{
					Project: p, Item: "unit-z", Kind: ledger.ChangeDecisionRecorded,
					Records: []ledger.RecordRef{rref(ledger.RecordKindDecision, "decision-1")},
				}}
		}},
		{"its correction and a note", func(*model.Book) (model.Writes, []ledger.Change) {
			return model.Writes{
				Corrections: []model.CorrectionWrite{{Decision: "decision-1", Record: ledger.CorrectionRecord{
					Decision: &ledger.DecisionFix{Options: []string{}, Choice: ptr("c")},
				}, NewDecision: &ledger.DecisionFix{Options: []string{"c", "d"}, Choice: ptr("d")}}},
				PendingNotes: []model.PendingNoteWrite{{Pending: "pending-1", Note: ledger.PendingNote{Text: "asked"}}},
			}, []ledger.Change{
				{
					Project: p, Item: "unit-z", Kind: ledger.ChangeDecisionCorrected,
					Records: []ledger.RecordRef{rref(ledger.RecordKindDecision, "decision-1")},
					Detail:  ledger.ChangeDetail{Fields: []string{"options", "choice"}},
				},
				{
					Project: p, Item: "unit-z", Kind: ledger.ChangePendingNoted,
					Records: []ledger.RecordRef{rref(ledger.RecordKindPending, "pending-1")},
				},
			}
		}},
	})
}
