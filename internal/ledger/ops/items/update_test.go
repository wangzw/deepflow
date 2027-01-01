package items

import (
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

var (
	readerDep = dependencyKey("unit-b", "unit-y", ledger.UntilLanded, ledger.BlocksStart)
	taskDep   = dependencyKey("unit-b", "task-c", ledger.UntilCompleted, ledger.BlocksStart)
	// readerSpec and taskSpec name readerDep and taskDep for a removal.
	readerSpec = ledger.DependencySpec{On: "unit-y", Until: ledger.UntilLanded, Blocks: ledger.BlocksStart, Reason: "not needed"}
	taskSpec   = ledger.DependencySpec{On: "task-c", Until: ledger.UntilCompleted, Blocks: ledger.BlocksStart, Reason: "not needed"}
)

// updateBook returns createBook()'s book with the landed fix unit unit-f under
// task-c, the removed dependency taskDep and the live dependency readerDep.
func updateBook() *model.Book {
	f, _ := createBook()
	f.unit("unit-f", "task-c")
	f.book.Items["unit-f"].Unit.Fix = true
	f.event("unit-f", ledger.Landed{Base: "base-1", Tip: "tip-1"})
	f.book.Constraints = []ledger.ConstraintRecord{
		{Key: taskDep, Reason: "waited for the task", Removed: &ledger.Removal{At: testNow.Add(-time.Hour), By: testEngine, Reason: "done"}},
		{Key: readerDep, Reason: "needs the reader"},
	}
	return f.book
}

// change runs the mutation of in on b with a new Env.
func change(b *model.Book, c Cycles, in ledger.UpdateInput) (model.Writes, error) {
	return (&updateItem{in: in, cycles: c}).Apply(b, testEnv())
}

func ptr[T any](v T) *T { return &v }

func spec(on ids.ItemID, until ledger.Until, blocks ledger.Blocks) ledger.DependencySpec {
	return ledger.DependencySpec{On: on, Until: until, Blocks: blocks, Reason: "uses its code"}
}

func specs(deps ...ledger.DependencySpec) []ledger.DependencySpec { return deps }

type updateCase struct {
	name string
	in   ledger.UpdateInput
	want wantErr
}

// runUpdateCases applies each case's call, by the engine unless it sets By, on
// updateBook() with a cycle check that returns cycleErr.
func runUpdateCases(t *testing.T, cycleErr error, cases []updateCase) {
	t.Helper()
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			if tt.in.By == (ledger.By{}) {
				tt.in.By = engineBy
			}
			_, err := change(updateBook(), &fakeCycles{err: cycleErr}, tt.in)
			tt.want.check(t, err)
		})
	}
}

// updateForm and updateText want an ErrForm or a *ledger.TextError naming the
// field f of UpdateInput.
func updateForm(f string) wantErr { return wantErr{form: "UpdateInput." + f} }

func updateText(f string) wantErr { return wantErr{text: "UpdateInput." + f} }

// TestUpdateAttributes checks that the attributes given replace those of the
// record in one ItemUpdate, with no constraint row.
func TestUpdateAttributes(t *testing.T) {
	b := updateBook()
	for _, tt := range []struct {
		name string
		in   ledger.UpdateInput
		edit func(r *ledger.ItemRecord)
	}{
		{"title of a work item", ledger.UpdateInput{Item: "work-a", Title: ptr("Shared checks")}, func(r *ledger.ItemRecord) { r.Title = "Shared checks" }},
		{
			"scope and criteria of a task",
			ledger.UpdateInput{Item: "task-c", Scope: ptr("the ledger"), DoneCriteria: ptr("writes checked")},
			func(r *ledger.ItemRecord) { r.Task.Scope, r.Task.DoneCriteria = "the ledger", "writes checked" },
		},
		{
			"flags of a unit",
			ledger.UpdateInput{Item: "unit-b", Priority: ptr(ledger.PriorityHigh), Urgent: ptr(true), Theme: ptr(false)},
			func(r *ledger.ItemRecord) { r.Unit.Priority, r.Unit.Urgent = ledger.PriorityHigh, true },
		},
	} {
		tt.in.By = engineBy
		old := b.Items[tt.in.Item]
		now := deepCopy(old)
		tt.edit(&now)
		want := model.Writes{By: engineBy, ItemUpdates: []model.ItemUpdate{{Old: old, New: now}}}
		if w, err := change(b, &fakeCycles{}, tt.in); err != nil || !reflect.DeepEqual(w, want) {
			t.Errorf("%s: error = %v, writes = %+v, want %+v", tt.name, err, w, want)
		}
	}
}

// TestUpdateUnchangedWritesNothing checks that values equal to the current
// ones write nothing and run no cycle check, also when a call is applied again
// after its writes.
func TestUpdateUnchangedWritesNothing(t *testing.T) {
	b := updateBook()
	none := model.Writes{By: engineBy}
	live := readerSpec
	live.Reason = "needs the reader"
	current := ledger.UpdateInput{
		Item: "unit-b", Title: ptr("title of unit-b"), Priority: ptr(ledger.PriorityNormal), Theme: ptr(false),
		AddDependencies: specs(live), RemoveDependencies: specs(taskSpec), By: engineBy,
	}
	cycles := &fakeCycles{}
	if w, err := change(b, cycles, current); err != nil || !reflect.DeepEqual(w, none) || len(cycles.calls) != 0 {
		t.Errorf("current values: error = %v, writes = %+v, cycle checks %d, want nothing", err, w, len(cycles.calls))
	}

	again := ledger.UpdateInput{
		Item: "unit-f", Title: ptr("Fix the reader"), IntroducedBy: &ledger.IntroducedBy{Units: []ids.ItemID{"unit-y"}},
		AddDependencies: specs(spec("task-d", ledger.UntilCompleted, ledger.BlocksPlan)), By: engineBy,
	}
	w, err := change(b, &fakeCycles{}, again)
	if err != nil || len(w.ItemUpdates) != 1 || len(w.Constraints) != 1 {
		t.Fatalf("first call: error = %v, writes = %+v, want an update and a dependency", err, w)
	}
	after := deepCopy(b)
	after.Items["unit-f"] = w.ItemUpdates[0].New
	after.Constraints = append(after.Constraints, w.Constraints...)
	cycles = &fakeCycles{}
	if w, err = change(after, cycles, again); err != nil || !reflect.DeepEqual(w, none) || len(cycles.calls) != 0 {
		t.Errorf("again: error = %v, writes = %+v, cycle checks %d, want nothing", err, w, len(cycles.calls))
	}
}

// TestUpdateKindFields checks that the item exists and that a call gives only
// the fields of its kind.
func TestUpdateKindFields(t *testing.T) {
	deps := specs(spec("unit-y", ledger.UntilLanded, ledger.BlocksStart))
	runUpdateCases(t, nil, []updateCase{
		{name: "title of a task", in: ledger.UpdateInput{Item: "task-c", Title: ptr("Deliver the ledger")}},
		{name: "scope and criteria of a task", in: ledger.UpdateInput{Item: "task-c", Scope: ptr(""), DoneCriteria: ptr("done")}},
		{name: "theme of a unit", in: ledger.UpdateInput{Item: "unit-b", Theme: ptr(true)}},
		{name: "dependency of a work item", in: ledger.UpdateInput{Item: "work-a", AddDependencies: deps}},
		{"missing item", ledger.UpdateInput{Item: "unit-gone", Title: ptr("Write rules")}, notFoundErr(ledger.RecordKindItem, "unit-gone")},
		{"scope of a unit", ledger.UpdateInput{Item: "unit-b", Scope: ptr("rules")}, updateForm("Scope")},
		{"done criteria of a work item", ledger.UpdateInput{Item: "work-a", DoneCriteria: ptr("done")}, updateForm("DoneCriteria")},
		{"priority of a task", ledger.UpdateInput{Item: "task-c", Priority: ptr(ledger.PriorityHigh)}, updateForm("Priority")},
		{"urgent of a work item", ledger.UpdateInput{Item: "work-a", Urgent: ptr(true)}, updateForm("Urgent")},
		{"theme of a task", ledger.UpdateInput{Item: "task-c", Theme: ptr(true)}, updateForm("Theme")},
		{"introduced-by of a work item", ledger.UpdateInput{Item: "work-a", IntroducedBy: &ledger.IntroducedBy{Unknown: "lost"}}, updateForm("IntroducedBy")},
		{"dependency of a task", ledger.UpdateInput{Item: "task-c", AddDependencies: deps}, updateForm("AddDependencies")},
		{"removal from a task", ledger.UpdateInput{Item: "task-c", RemoveDependencies: specs(readerSpec)}, updateForm("RemoveDependencies")},
	})
}

// TestUpdateDependencyReplace checks that removing a dependency and adding
// another in one call writes the removal and the new record and checks the
// cycle with both keys, and that a live key both removed and added stays:
// with the reason it is added with, or unchanged when the reason is the same.
func TestUpdateDependencyReplace(t *testing.T) {
	b := updateBook()
	by := ledger.By{Registrant: ledger.Registrant{Kind: ledger.RegistrantKindControl, Control: "control-c"}}
	approved := dependencyKey("unit-b", "unit-y", ledger.UntilApproved, ledger.BlocksStart)
	in := ledger.UpdateInput{
		Item: "unit-b", AddDependencies: specs(spec("unit-y", ledger.UntilApproved, ledger.BlocksStart)), RemoveDependencies: specs(readerSpec), By: by,
	}
	cycles := &fakeCycles{}
	w, err := change(b, cycles, in)
	want := model.Writes{
		By:                 by,
		ConstraintRemovals: []model.ConstraintRemoval{{Key: readerDep, Removal: ledger.Removal{At: testNow, By: by.Registrant, Reason: "not needed"}}},
		Constraints:        []ledger.ConstraintRecord{{Key: approved, Reason: "uses its code", RegisteredAt: testNow, RegisteredBy: by.Registrant}},
	}
	if err != nil || !reflect.DeepEqual(w, want) {
		t.Errorf("error = %v, writes = %+v, want %+v", err, w, want)
	}
	if len(cycles.calls) != 1 || cycles.calls[0].items != nil || !reflect.DeepEqual(cycles.calls[0].added, []ledger.ConstraintKey{approved}) ||
		!reflect.DeepEqual(cycles.calls[0].removed, []ledger.ConstraintKey{readerDep}) {
		t.Errorf("cycle checks = %+v, want one with the new and the removed key", cycles.calls)
	}

	in.AddDependencies = specs(spec("unit-y", ledger.UntilLanded, ledger.BlocksStart))
	cycles = &fakeCycles{}
	w, err = change(b, cycles, in)
	want = model.Writes{By: by, ConstraintReasons: []model.ConstraintReason{{Key: readerDep, Old: "needs the reader", New: "uses its code"}}}
	if err != nil || !reflect.DeepEqual(w, want) || len(cycles.calls) != 0 {
		t.Errorf("same key: error = %v, writes = %+v, cycle checks %d, want %+v and none", err, w, len(cycles.calls), want)
	}
	in.AddDependencies[0].Reason = "needs the reader"
	if w, err = change(b, cycles, in); err != nil || !reflect.DeepEqual(w, model.Writes{By: by}) || len(cycles.calls) != 0 {
		t.Errorf("same key and reason: error = %v, writes = %+v, cycle checks %d, want nothing", err, w, len(cycles.calls))
	}
}

// TestUpdateAddDependency checks that a live dependency added again changes at
// most its reason, that one whose record was removed is new, that equal
// dependencies of the call merge with the last reason, and the form and the
// counterpart of each added one.
func TestUpdateAddDependency(t *testing.T) {
	b := updateBook()
	add := func(deps ...ledger.DependencySpec) ledger.UpdateInput {
		return ledger.UpdateInput{Item: "unit-b", AddDependencies: deps, By: engineBy}
	}
	again := spec("unit-y", ledger.UntilLanded, ledger.BlocksStart)
	cycles := &fakeCycles{}
	w, err := change(b, cycles, add(again))
	want := model.Writes{By: engineBy, ConstraintReasons: []model.ConstraintReason{{Key: readerDep, Old: "needs the reader", New: "uses its code"}}}
	if err != nil || !reflect.DeepEqual(w, want) || len(cycles.calls) != 0 {
		t.Errorf("live again: error = %v, writes = %+v, cycle checks %d, want %+v and none", err, w, len(cycles.calls), want)
	}

	first := spec("task-c", ledger.UntilCompleted, ledger.BlocksStart)
	first.Reason = "waits for the task"
	board := dependencyKey("unit-b", "task-z", ledger.UntilCompleted, ledger.BlocksBoard)
	w, err = change(b, cycles, add(first, spec("task-z", ledger.UntilCompleted, ledger.BlocksBoard), spec("task-c", ledger.UntilCompleted, ledger.BlocksStart)))
	want = model.Writes{By: engineBy, Constraints: []ledger.ConstraintRecord{
		{Key: taskDep, Reason: "uses its code", RegisteredAt: testNow, RegisteredBy: testEngine},
		{Key: board, Reason: "uses its code", RegisteredAt: testNow, RegisteredBy: testEngine},
	}}
	if err != nil || !reflect.DeepEqual(w, want) || len(cycles.calls) != 1 {
		t.Errorf("new keys: error = %v, writes = %+v, cycle checks %d, want %+v and one", err, w, len(cycles.calls), want)
	}

	blank := spec("task-z", ledger.UntilCompleted, ledger.BlocksStart)
	blank.Reason = " "
	runUpdateCases(t, nil, []updateCase{
		{name: "counterpart in another project", in: add(spec("task-z", ledger.UntilCompleted, ledger.BlocksPlan))},
		{name: "work item on itself, left to the cycle check", in: ledger.UpdateInput{Item: "work-a", AddDependencies: specs(spec("work-a", ledger.UntilCompleted, ledger.BlocksStart))}},
		{"work item holds back its plan", ledger.UpdateInput{Item: "work-a", AddDependencies: specs(spec("unit-y", ledger.UntilLanded, ledger.BlocksPlan))}, updateForm("AddDependencies[0].Blocks")},
		{"unknown step held back", add(spec("unit-y", ledger.UntilLanded, "merge")), updateForm("AddDependencies[0].Blocks")},
		{"blank reason", add(again, blank), updateForm("AddDependencies[1].Reason")},
		{"no counterpart", add(spec("", ledger.UntilLanded, ledger.BlocksStart)), updateForm("AddDependencies[0].On")},
		{"missing counterpart", add(spec("unit-gone", ledger.UntilLanded, ledger.BlocksStart)), targetErr(ledger.TargetRoleCounterpart, ledger.RecordKindItem, "unit-gone")},
		{"task landed", add(again, spec("task-z", ledger.UntilLanded, ledger.BlocksStart)), updateForm("AddDependencies[1].Until")},
		{"work item approved", add(spec("work-a", ledger.UntilApproved, ledger.BlocksStart)), updateForm("AddDependencies[0].Until")},
	})
}

// TestUpdateRemoveDependency checks that removing a live dependency writes its
// removal with the call's time, registrant and last reason, that removing one
// already removed writes nothing, that one never registered is not found, and
// the form of each removal.
func TestUpdateRemoveDependency(t *testing.T) {
	b := updateBook()
	run := ledger.By{Registrant: ledger.Registrant{Kind: ledger.RegistrantKindRun, Run: "run-r"}}
	remove := func(edit func(d *ledger.DependencySpec), deps ...ledger.DependencySpec) ledger.UpdateInput {
		d := readerSpec
		edit(&d)
		return ledger.UpdateInput{Item: "unit-b", RemoveDependencies: append(deps, d), By: run}
	}
	cycles := &fakeCycles{}
	w, err := change(b, cycles, remove(func(d *ledger.DependencySpec) { d.Reason = "the reader moved" }, readerSpec))
	want := model.Writes{By: run, ConstraintRemovals: []model.ConstraintRemoval{
		{Key: readerDep, Removal: ledger.Removal{At: testNow, By: run.Registrant, Reason: "the reader moved"}},
	}}
	if err != nil || !reflect.DeepEqual(w, want) || len(cycles.calls) != 0 {
		t.Errorf("live: error = %v, writes = %+v, cycle checks %d, want %+v and none", err, w, len(cycles.calls), want)
	}
	removed := ledger.UpdateInput{Item: "unit-b", RemoveDependencies: specs(taskSpec), By: run}
	if w, err = change(b, cycles, removed); err != nil || !reflect.DeepEqual(w, model.Writes{By: run}) {
		t.Errorf("already removed: error = %v, writes = %+v, want nothing", err, w)
	}

	runUpdateCases(t, nil, []updateCase{
		{"never registered", remove(func(d *ledger.DependencySpec) { d.Until = ledger.UntilApproved }), notFoundErr(ledger.RecordKindConstraint, "unit-b/unit-y/approved/start")},
		{"no counterpart", remove(func(d *ledger.DependencySpec) { d.On = "" }), updateForm("RemoveDependencies[0].On")},
		{"no step waited for", remove(func(d *ledger.DependencySpec) { d.Until = "" }), updateForm("RemoveDependencies[0].Until")},
		{"no step held back", remove(func(d *ledger.DependencySpec) { d.Blocks = "" }, taskSpec), updateForm("RemoveDependencies[1].Blocks")},
		{"blank reason", remove(func(d *ledger.DependencySpec) { d.Reason = "" }), updateForm("RemoveDependencies[0].Reason")},
	})
}

// TestUpdateIntroducedBy checks that only a fix unit takes IntroducedBy, also
// after it ended, naming other units or a reason.
func TestUpdateIntroducedBy(t *testing.T) {
	units := &ledger.IntroducedBy{Units: []ids.ItemID{"unit-y", "unit-b"}}
	w, err := change(updateBook(), &fakeCycles{}, ledger.UpdateInput{Item: "unit-f", IntroducedBy: units, By: engineBy})
	if err != nil || len(w.ItemUpdates) != 1 || !reflect.DeepEqual(w.ItemUpdates[0].New.Unit.IntroducedBy, units) {
		t.Errorf("error = %v, writes = %+v, want the units on the ended fix unit", err, w)
	}
	fix := func(ib ledger.IntroducedBy) ledger.UpdateInput {
		return ledger.UpdateInput{Item: "unit-f", IntroducedBy: &ib}
	}
	runUpdateCases(t, nil, []updateCase{
		{name: "reason", in: fix(ledger.IntroducedBy{Unknown: "the history was rewritten"})},
		{"unit that is not a fix", ledger.UpdateInput{Item: "unit-b", IntroducedBy: units}, updateForm("IntroducedBy")},
		{"units and a reason", fix(ledger.IntroducedBy{Units: []ids.ItemID{"unit-b"}, Unknown: "lost"}), updateForm("IntroducedBy")},
		{"neither", fix(ledger.IntroducedBy{}), updateForm("IntroducedBy")},
		{"blank reason", fix(ledger.IntroducedBy{Unknown: " "}), updateForm("IntroducedBy.Unknown")},
		{"the unit itself", fix(ledger.IntroducedBy{Units: []ids.ItemID{"unit-b", "unit-f"}}), updateForm("IntroducedBy.Units[1]")},
		{"missing unit", fix(ledger.IntroducedBy{Units: []ids.ItemID{"unit-gone"}}), targetErr(ledger.TargetRoleIntroducedBy, ledger.RecordKindItem, "unit-gone")},
		{"not a unit", fix(ledger.IntroducedBy{Units: []ids.ItemID{"unit-b", "work-a"}}), updateForm("IntroducedBy.Units[1]")},
	})
}

// TestUpdateRejectsCycle checks that the cycle check runs once when the call
// adds a new key, with the new and the removed keys and no item, that its
// error comes back as it is and that a call without a new key is not checked.
func TestUpdateRejectsCycle(t *testing.T) {
	b := updateBook()
	in := ledger.UpdateInput{
		Item: "unit-b", AddDependencies: specs(spec("unit-f", ledger.UntilApproved, ledger.BlocksBoard), spec("task-c", ledger.UntilCompleted, ledger.BlocksStart)),
		RemoveDependencies: specs(readerSpec, taskSpec), By: engineBy,
	}
	cycle := &ledger.CycleError{Items: []ids.ItemID{"unit-f", "unit-b"}}
	cycles := &fakeCycles{err: cycle}
	w, err := change(b, cycles, in)
	if got, ok := errors.AsType[*ledger.CycleError](err); !ok || got != cycle || err.Error() != cycle.Error() ||
		!ledger.IsRecoverable(err) || !reflect.DeepEqual(w, model.Writes{}) {
		t.Errorf("error = %v, writes = %+v, want the recoverable cycle as it is and no writes", err, w)
	}
	added := []ledger.ConstraintKey{dependencyKey("unit-b", "unit-f", ledger.UntilApproved, ledger.BlocksBoard), taskDep}
	if len(cycles.calls) != 1 || cycles.calls[0].items != nil || !reflect.DeepEqual(cycles.calls[0].added, added) ||
		!reflect.DeepEqual(cycles.calls[0].removed, []ledger.ConstraintKey{readerDep}) {
		t.Errorf("cycle checks = %+v, want one with the keys %v and the removed %v", cycles.calls, added, readerDep)
	}
	broken := errors.New("cycle: the book lacks an item")
	if _, err = change(b, &fakeCycles{err: broken}, in); !errors.Is(err, broken) || err.Error() != broken.Error() {
		t.Errorf("error = %v, want the cycle check's error as it is", err)
	}
	for _, call := range []ledger.UpdateInput{
		{Item: "unit-b", AddDependencies: specs(spec("unit-y", ledger.UntilLanded, ledger.BlocksStart)), By: engineBy},
		{Item: "unit-b", RemoveDependencies: specs(readerSpec), By: engineBy},
	} {
		cycles = &fakeCycles{err: cycle}
		if _, err = change(b, cycles, call); err != nil || len(cycles.calls) != 0 {
			t.Errorf("%+v: error = %v, cycle checks %d, want neither", call, err, len(cycles.calls))
		}
	}
}

// TestUpdateText checks the texts of the title, the reasons of the added and
// removed dependencies and By.Reason.
func TestUpdateText(t *testing.T) {
	twoLines := spec("task-z", ledger.UntilCompleted, ledger.BlocksStart)
	twoLines.Reason = "uses\nits code"
	listed := readerSpec
	listed.Reason = "- not needed"
	title := ptr("Write rules")
	runUpdateCases(t, nil, []updateCase{
		{name: "title of 80 characters", in: ledger.UpdateInput{Item: "unit-b", Title: ptr(strings.Repeat("t", 80))}},
		{name: "reason with a link", in: ledger.UpdateInput{Item: "unit-b", Title: title, By: ledger.By{Registrant: testEngine, Reason: "see [the plan](https://example.com/plan)"}}},
		{"title too long", ledger.UpdateInput{Item: "unit-b", Title: ptr(strings.Repeat("t", 81))}, updateText("Title")},
		{"added reason on two lines", ledger.UpdateInput{Item: "unit-b", AddDependencies: specs(twoLines)}, updateText("AddDependencies[0].Reason")},
		{"removal reason read as a list", ledger.UpdateInput{Item: "unit-b", RemoveDependencies: specs(listed)}, updateText("RemoveDependencies[0].Reason")},
		{"reason read as a list", ledger.UpdateInput{Item: "unit-b", Title: title, By: ledger.By{Registrant: testEngine, Reason: "- approved"}}, wantErr{text: "By.Reason"}},
	})
}

// TestUpdateErrorOrder checks that of two defects the one earlier in the order
// of checks is returned, with a cycle check that always finds a cycle.
func TestUpdateErrorOrder(t *testing.T) {
	long := ptr(strings.Repeat("t", 81))
	gone := ledger.Cause{Kind: ledger.CauseKindEvent, Event: "event-gone"}
	never := readerSpec
	never.Until = ledger.UntilApproved
	noReason := readerSpec
	noReason.Reason = ""
	listed := readerSpec
	listed.Reason = "- x"
	lost := spec("unit-gone", ledger.UntilLanded, ledger.BlocksStart)
	plain := spec("task-z", ledger.UntilCompleted, ledger.BlocksStart)
	twoLines := plain
	twoLines.Reason = "a\nb"
	lostUnit := &ledger.IntroducedBy{Units: []ids.ItemID{"unit-lost"}}
	in := func(item ids.ItemID, edit func(u *ledger.UpdateInput)) ledger.UpdateInput {
		u := ledger.UpdateInput{Item: item, By: engineBy}
		edit(&u)
		return u
	}
	runUpdateCases(t, &ledger.CycleError{Items: []ids.ItemID{"unit-b"}}, []updateCase{
		{"By before item", in("unit-gone", func(u *ledger.UpdateInput) { u.By.Registrant.Kind = "robot" }), wantErr{form: "By.Registrant.Kind"}},
		{"item before fields", in("unit-gone", func(u *ledger.UpdateInput) { u.Scope = ptr("rules") }), notFoundErr(ledger.RecordKindItem, "unit-gone")},
		{"fields before values", in("unit-b", func(u *ledger.UpdateInput) { u.Scope, u.Title = ptr("rules"), ptr("") }), updateForm("Scope")},
		{"values before removals", in("unit-b", func(u *ledger.UpdateInput) { u.Title, u.RemoveDependencies = ptr(""), specs(never) }), updateForm("Title")},
		{"removal forms before removals", in("unit-b", func(u *ledger.UpdateInput) { u.RemoveDependencies = specs(never, noReason) }), updateForm("RemoveDependencies[1].Reason")},
		{"removals before counterparts", in("unit-b", func(u *ledger.UpdateInput) { u.AddDependencies, u.RemoveDependencies = specs(lost), specs(never) }), notFoundErr(ledger.RecordKindConstraint, "unit-b/unit-y/approved/start")},
		{"counterpart before introduced-by", in("unit-f", func(u *ledger.UpdateInput) { u.AddDependencies, u.IntroducedBy = specs(lost), lostUnit }), targetErr(ledger.TargetRoleCounterpart, ledger.RecordKindItem, "unit-gone")},
		{"introduced-by before cause", in("unit-f", func(u *ledger.UpdateInput) { u.IntroducedBy, u.By.Cause = lostUnit, gone }), targetErr(ledger.TargetRoleIntroducedBy, ledger.RecordKindItem, "unit-lost")},
		{"cause before text", in("unit-b", func(u *ledger.UpdateInput) { u.By.Cause, u.Title = gone, long }), targetErr(ledger.TargetRoleCause, ledger.RecordKindEvent, "event-gone")},
		{"title before reasons", in("unit-b", func(u *ledger.UpdateInput) { u.Title, u.AddDependencies = long, specs(twoLines) }), updateText("Title")},
		{"added before removed reasons", in("unit-b", func(u *ledger.UpdateInput) { u.AddDependencies, u.RemoveDependencies = specs(twoLines), specs(listed) }), updateText("AddDependencies[0].Reason")},
		{"removed reason before By.Reason", in("unit-b", func(u *ledger.UpdateInput) { u.RemoveDependencies, u.By.Reason = specs(listed), "- x" }), updateText("RemoveDependencies[0].Reason")},
		{"text before cycle", in("unit-b", func(u *ledger.UpdateInput) { u.AddDependencies, u.By.Reason = specs(plain), "- x" }), wantErr{text: "By.Reason"}},
		{"cycle last", in("unit-b", func(u *ledger.UpdateInput) { u.AddDependencies = specs(plain) }), wantErr{cycle: true}},
	})
}

// TestUpdateScope checks that the scope names the item, the units of
// IntroducedBy, the counterparts of the dependencies added and removed and the
// cause, with the closure, and the open graph only when the call adds a
// dependency; and that it holds every item the writes name.
func TestUpdateScope(t *testing.T) {
	b := updateBook()
	b.Constraints = append(b.Constraints, ledger.ConstraintRecord{
		Key: dependencyKey("unit-f", "task-c", ledger.UntilCompleted, ledger.BlocksStart), Reason: "waits for the task",
	})
	in := ledger.UpdateInput{
		Item: "unit-f", Priority: ptr(ledger.PriorityNormal), IntroducedBy: &ledger.IntroducedBy{Units: []ids.ItemID{"unit-y", "unit-b"}},
		AddDependencies: specs(
			spec("task-z", ledger.UntilCompleted, ledger.BlocksStart), spec("work-a", ledger.UntilStarted, ledger.BlocksBoard),
			spec("unit-y", ledger.UntilLanded, ledger.BlocksPlan),
		),
		RemoveDependencies: specs(taskSpec),
		By:                 ledger.By{Registrant: testEngine, Cause: ledger.Cause{Kind: ledger.CauseKindDecision, Decision: "decision-d"}},
	}
	want := model.Scope{
		Items: []ids.ItemID{"unit-f", "unit-y", "unit-b", "task-z", "work-a", "task-c"}, Closure: true, OpenGraph: true,
		Decisions: []ids.DecisionID{"decision-d"},
	}
	if got := (&updateItem{in: in}).Scope(); !reflect.DeepEqual(got, want) {
		t.Errorf("scope = %+v, want %+v", got, want)
	}
	in.By.Cause = ledger.Cause{}
	w, err := change(b, &fakeCycles{}, in)
	if err != nil || len(w.ItemUpdates) != 1 || len(w.ConstraintRemovals) != 1 || len(w.Constraints) != 3 {
		t.Fatalf("error = %v, writes = %+v, want an update, a removal and three dependencies", err, w)
	}
	named := append(namedItems(b, w), w.ItemUpdates[0].New.ID)
	named = append(named, w.ItemUpdates[0].New.Unit.IntroducedBy.Units...)
	for _, r := range w.ConstraintRemovals {
		named = append(named, r.Key.Waiting, r.Key.Counterpart)
	}
	for _, id := range named {
		if !slices.Contains(want.Items, id) {
			t.Errorf("the writes name %s, which the scope lacks", id)
		}
	}

	removal := &updateItem{in: ledger.UpdateInput{Item: "unit-b", RemoveDependencies: specs(taskSpec), By: engineBy}}
	want = model.Scope{Items: []ids.ItemID{"unit-b", "task-c"}, Closure: true}
	if got := removal.Scope(); !reflect.DeepEqual(got, want) {
		t.Errorf("removal only: scope = %+v, want %+v", got, want)
	}
}

// TestUpdateApplyDoesNotChangeBook checks that neither a call that writes every
// kind of row nor one that fails changes the book, and that the same input
// gives the same writes.
func TestUpdateApplyDoesNotChangeBook(t *testing.T) {
	b := updateBook()
	boardDep := dependencyKey("unit-b", "task-z", ledger.UntilCompleted, ledger.BlocksBoard)
	b.Constraints = append(b.Constraints, ledger.ConstraintRecord{Key: boardDep, Reason: "needs the task"})
	before := deepCopy(b)
	in := ledger.UpdateInput{
		Item: "unit-b", Title: ptr("Write rules"), Priority: ptr(ledger.PriorityHigh),
		AddDependencies:    specs(spec("unit-y", ledger.UntilLanded, ledger.BlocksStart), spec("task-c", ledger.UntilCompleted, ledger.BlocksStart)),
		RemoveDependencies: specs(ledger.DependencySpec{On: "task-z", Until: ledger.UntilCompleted, Blocks: ledger.BlocksBoard, Reason: "not needed"}),
		By:                 engineBy,
	}
	first, err := change(b, &fakeCycles{}, in)
	again, errAgain := change(b, &fakeCycles{}, in)
	if err != nil || errAgain != nil || !reflect.DeepEqual(first, again) || len(first.ItemUpdates) != 1 || len(first.ConstraintRemovals) != 1 ||
		len(first.ConstraintReasons) != 1 || len(first.Constraints) != 1 {
		t.Errorf("writes = %+v then %+v, errors %v and %v, want the same update, removal, reason and dependency twice", first, again, err, errAgain)
	}
	fix := ledger.UpdateInput{Item: "unit-f", Urgent: ptr(true), IntroducedBy: &ledger.IntroducedBy{Unknown: "lost"}, By: engineBy}
	fixed, err := change(b, &fakeCycles{}, fix)
	if err != nil || len(fixed.ItemUpdates) != 1 {
		t.Errorf("fix unit: error = %v, writes = %+v, want one update", err, fixed)
	}
	in.AddDependencies[1].On = "unit-gone"
	_, err = change(b, &fakeCycles{}, in)
	targetErr(ledger.TargetRoleCounterpart, ledger.RecordKindItem, "unit-gone").check(t, err)
	if !reflect.DeepEqual(b, before) {
		t.Error("Apply changed the book")
	}
}
