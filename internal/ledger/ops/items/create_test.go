package items

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

const otherProject ids.ProjectID = "project-o"

var engineBy = ledger.By{Registrant: testEngine}

// createBook returns a book holding, in project P, the task task-c with the
// unit unit-b, its work item work-a and the cancelled unit unit-e, and the
// completed task task-d; in project O, the task task-z with the unit unit-y.
// The derivation says unit-e and task-d have ended.
func createBook() (*bookBuilder, *fakeDerivation) {
	f := newBook()
	task := f.task("task-c")
	f.workItem("work-a", f.unit("unit-b", task))
	f.unit("unit-e", task)
	f.event("unit-e", ledger.Cancelled{})
	f.task("task-d")
	f.event("task-d", ledger.Completed{})
	f.unit("unit-y", f.task("task-z"))
	for _, id := range []ids.ItemID{"task-z", "unit-y"} {
		rec := f.book.Items[id]
		rec.Project = otherProject
		f.book.Items[id] = rec
	}
	f.book.Projects[otherProject] = true
	return f, &fakeDerivation{ended: map[ids.ItemID]bool{"unit-e": true, "task-d": true}}
}

// batch returns a valid call that creates the task t1, its units u1 and u2
// and the work item w1 of u1.
func batch() ledger.CreateInput {
	return ledger.CreateInput{
		Project: testProject,
		Tasks: []ledger.NewTask{{
			Ref: "t1", Title: "Deliver the ledger", Origin: ledger.Origin{Requirement: "requirement-q"}, TargetBranch: "main",
		}},
		Units: []ledger.NewUnit{
			{Ref: "u1", Task: fresh("t1"), Title: "Write rules"},
			{Ref: "u2", Task: fresh("t1"), Title: "Read rules"},
		},
		WorkItems: []ledger.NewWorkItem{{Ref: "w1", Unit: fresh("u1"), Number: "W1", Title: "Shared checks"}},
		By:        engineBy,
	}
}

func fresh(ref string) ledger.ItemRef { return ledger.ItemRef{Ref: ref} }

func existing(id ids.ItemID) ledger.ItemRef { return ledger.ItemRef{ID: id} }

func dep(waiting, on ledger.ItemRef, until ledger.Until, blocks ledger.Blocks) ledger.NewDependency {
	return ledger.NewDependency{Waiting: waiting, On: on, Until: until, Blocks: blocks, Reason: "uses its code"}
}

func dependencyKey(waiting, on ids.ItemID, until ledger.Until, blocks ledger.Blocks) ledger.ConstraintKey {
	return ledger.ConstraintKey{Kind: ledger.ConstraintDependency, Waiting: waiting, Counterpart: on, Until: until, Blocks: blocks}
}

// create runs the mutation of in on b with a new Env.
func create(b *model.Book, d Derivation, c Cycles, in ledger.CreateInput) (*createItems, model.Writes, error) {
	m := &createItems{in: in, derivation: d, cycles: c}
	w, err := m.Apply(b, testEnv())
	return m, w, err
}

// wantErr is the error a call must fail with; the zero value wants none. form
// is the field an ErrForm names, text the field a *ledger.TextError names.
type wantErr struct {
	form, text string
	notFound   *ledger.NotFoundError
	target     *ledger.TargetNotFoundError
	cycle      bool
}

func (want wantErr) check(t *testing.T, err error) {
	t.Helper()
	var ok bool
	switch {
	case want.form != "":
		ok = errors.Is(err, ledger.ErrForm) && strings.Contains(err.Error(), want.form+":") && !ledger.IsRecoverable(err)
	case want.text != "":
		te, is := errors.AsType[*ledger.TextError](err)
		ok = is && te.Field == want.text && ledger.IsRecoverable(err)
	case want.notFound != nil:
		nf, is := errors.AsType[*ledger.NotFoundError](err)
		ok = is && *nf == *want.notFound && !ledger.IsRecoverable(err)
	case want.target != nil:
		tnf, is := errors.AsType[*ledger.TargetNotFoundError](err)
		ok = is && *tnf == *want.target && ledger.IsRecoverable(err)
	case want.cycle:
		_, is := errors.AsType[*ledger.CycleError](err)
		ok = is && ledger.IsRecoverable(err)
	default:
		ok = err == nil
	}
	if !ok {
		t.Errorf("error = %v, want form %q, text %q, not found %v, target %v, cycle %v",
			err, want.form, want.text, want.notFound, want.target, want.cycle)
	}
}

type createCase struct {
	name string
	edit func(in *ledger.CreateInput)
	want wantErr
}

// runCreateCases applies each case's edit of batch() on createBook() with a
// cycle check that returns cycleErr.
func runCreateCases(t *testing.T, cycleErr error, cases []createCase) {
	t.Helper()
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			f, d := createBook()
			in := batch()
			tt.edit(&in)
			_, _, err := create(f.book, d, &fakeCycles{err: cycleErr}, in)
			tt.want.check(t, err)
		})
	}
}

// createForm and createText want an ErrForm or a *ledger.TextError naming the
// field f of CreateInput.
func createForm(f string) wantErr { return wantErr{form: "CreateInput." + f} }

func createText(f string) wantErr { return wantErr{text: "CreateInput." + f} }

func notFoundErr(kind ledger.RecordKind, id string) wantErr {
	return wantErr{notFound: &ledger.NotFoundError{Kind: kind, ID: id}}
}

func targetErr(role ledger.TargetRole, kind ledger.RecordKind, id string) wantErr {
	return wantErr{target: &ledger.TargetNotFoundError{Role: role, Kind: kind, ID: id}}
}

func withDep(waiting, on ledger.ItemRef, until ledger.Until, blocks ledger.Blocks) func(*ledger.CreateInput) {
	return withDeps(dep(waiting, on, until, blocks))
}

func withDeps(deps ...ledger.NewDependency) func(*ledger.CreateInput) {
	return func(in *ledger.CreateInput) { in.Dependencies = deps }
}

// TestCreateRegistersBatch checks the records and created events of a batch
// with new and existing parents, and the map from Ref to identifier.
func TestCreateRegistersBatch(t *testing.T) {
	f, d := createBook()
	in := batch()
	in.Tasks[0].Scope, in.Tasks[0].DoneCriteria, in.Tasks[0].Interfaces = "the write rules", "tests pass", "ledger.Writer"
	in.Units[0].Priority, in.Units[0].Urgent, in.Units[0].Theme = ledger.PriorityHigh, true, true
	in.Units[1].Task = existing("task-c")
	in.WorkItems = append(in.WorkItems, ledger.NewWorkItem{Ref: "w2", Unit: existing("unit-b"), Number: "W2", Title: "Writer"})
	in.By = ledger.By{Registrant: testEngine, Cause: ledger.Cause{Kind: ledger.CauseKindRun, Run: "run-r"}, Reason: "the plan was approved"}
	cycles := &fakeCycles{}
	m, w, err := create(f.book, d, cycles, in)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	item := func(id ids.ItemID, k ledger.ItemKind, parent ids.ItemID, title string) ledger.ItemRecord {
		return ledger.ItemRecord{ID: id, Kind: k, Project: testProject, Parent: parent, Title: title, CreatedAt: testNow, CreatedBy: testEngine}
	}
	t1 := item("item-8", ledger.ItemTask, "", "Deliver the ledger")
	t1.Task = &ledger.TaskFields{
		Origin: ledger.Origin{Requirement: "requirement-q"}, Scope: "the write rules", DoneCriteria: "tests pass",
		TargetBranch: "main", Interfaces: "ledger.Writer",
	}
	u1 := item("item-9", ledger.ItemUnit, "item-8", "Write rules")
	u1.Unit = &ledger.UnitFields{Priority: ledger.PriorityHigh, Urgent: true, Theme: true}
	u2 := item("item-10", ledger.ItemUnit, "task-c", "Read rules")
	u2.Unit = &ledger.UnitFields{Priority: ledger.PriorityNormal}
	w1 := item("item-11", ledger.ItemWorkItem, "item-9", "Shared checks")
	w1.WorkItem = &ledger.WorkItemFields{Number: "W1"}
	w2 := item("item-12", ledger.ItemWorkItem, "unit-b", "Writer")
	w2.WorkItem = &ledger.WorkItemFields{Number: "W2"}
	want := model.Writes{By: in.By, Items: []ledger.ItemRecord{t1, u1, u2, w1, w2}}
	for i, r := range want.Items {
		want.Events = append(want.Events, ledger.EventRecord{
			ID: ids.EventID(fmt.Sprintf("event-%d", 13+i)), Item: r.ID, Seq: 1, Kind: ledger.EventCreated,
			Payload: ledger.Created{}, By: in.By, At: testNow,
		})
	}
	if !reflect.DeepEqual(w, want) {
		t.Errorf("writes = %+v, want %+v", w, want)
	}
	wantRefs := map[string]ids.ItemID{"t1": "item-8", "u1": "item-9", "u2": "item-10", "w1": "item-11", "w2": "item-12"}
	if !reflect.DeepEqual(m.refs, wantRefs) {
		t.Errorf("refs = %v, want %v", m.refs, wantRefs)
	}
	if len(cycles.calls) != 1 || !reflect.DeepEqual(cycles.calls[0], cycleCall{items: want.Items}) {
		t.Errorf("cycle checks = %+v, want one with the new items and no key", cycles.calls)
	}
}

// TestCreateBatchWithInnerDeps checks the walkthrough's batch: a task with
// units U and V and a work item under each, V's two dependencies on U by Ref,
// one work item's dependency on the other and U's dependency on a unit of
// another project.
func TestCreateBatchWithInnerDeps(t *testing.T) {
	f, d := createBook()
	in := batch()
	in.WorkItems = append(in.WorkItems, ledger.NewWorkItem{Ref: "w2", Unit: fresh("u2"), Number: "W1", Title: "Reader"})
	in.Dependencies = []ledger.NewDependency{
		dep(fresh("u2"), fresh("u1"), ledger.UntilApproved, ledger.BlocksStart),
		dep(fresh("u2"), fresh("u1"), ledger.UntilBoarded, ledger.BlocksBoard),
		dep(fresh("w2"), fresh("w1"), ledger.UntilCompleted, ledger.BlocksStart),
		dep(fresh("u1"), existing("unit-y"), ledger.UntilLanded, ledger.BlocksStart),
	}
	in.Dependencies[3].Reason = "needs the reader of project O"
	cycles := &fakeCycles{}
	m, w, err := create(f.book, d, cycles, in)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	keys := []ledger.ConstraintKey{
		dependencyKey("item-10", "item-9", ledger.UntilApproved, ledger.BlocksStart),
		dependencyKey("item-10", "item-9", ledger.UntilBoarded, ledger.BlocksBoard),
		dependencyKey("item-12", "item-11", ledger.UntilCompleted, ledger.BlocksStart),
		dependencyKey("item-9", "unit-y", ledger.UntilLanded, ledger.BlocksStart),
	}
	var want []ledger.ConstraintRecord
	for i, k := range keys {
		want = append(want, ledger.ConstraintRecord{Key: k, Reason: in.Dependencies[i].Reason, RegisteredAt: testNow, RegisteredBy: testEngine})
	}
	if !reflect.DeepEqual(w.Constraints, want) || w.ConstraintReasons != nil {
		t.Errorf("constraints = %+v, reasons = %+v, want %+v and none", w.Constraints, w.ConstraintReasons, want)
	}
	if len(w.Items) != 5 || len(w.Events) != 5 || m.refs["w2"] != "item-12" || w.Items[4].Parent != "item-10" {
		t.Errorf("items = %+v, events = %+v, refs = %v, want five new items with w2 item-12 under item-10", w.Items, w.Events, m.refs)
	}
	if len(cycles.calls) != 1 || !reflect.DeepEqual(cycles.calls[0], cycleCall{items: w.Items, added: keys}) {
		t.Errorf("cycle checks = %+v, want one with the new items and keys", cycles.calls)
	}
	if s := m.Scope(); !slices.Contains(s.Items, "unit-y") || !s.OpenGraph {
		t.Errorf("scope = %+v, want unit-y in Items and OpenGraph", s)
	}
}

// TestCreateHierarchy checks where new units and work items may be placed.
func TestCreateHierarchy(t *testing.T) {
	runCreateCases(t, nil, []createCase{
		{name: "unit under an existing task", edit: func(in *ledger.CreateInput) { in.Units[1].Task = existing("task-c") }},
		{name: "work item under an existing unit", edit: func(in *ledger.CreateInput) { in.WorkItems[0].Unit = existing("unit-b") }},
		{"unit under a new unit", func(in *ledger.CreateInput) { in.Units[0].Task = fresh("u2") }, createForm("Units[0].Task")},
		{"unit under a Ref that names nothing", func(in *ledger.CreateInput) { in.Units[1].Task = fresh("t9") }, createForm("Units[1].Task")},
		{"work item under a new task", func(in *ledger.CreateInput) { in.WorkItems[0].Unit = fresh("t1") }, createForm("WorkItems[0].Unit")},
		{"unit under an existing unit", func(in *ledger.CreateInput) { in.Units[0].Task = existing("unit-b") }, createForm("Units[0].Task")},
		{"work item under an existing task", func(in *ledger.CreateInput) { in.WorkItems[0].Unit = existing("task-c") }, createForm("WorkItems[0].Unit")},
		{"unit under a task of another project", func(in *ledger.CreateInput) { in.Units[0].Task = existing("task-z") }, createForm("Units[0].Task")},
		{"unit under a missing task", func(in *ledger.CreateInput) { in.Units[0].Task = existing("task-gone") }, notFoundErr(ledger.RecordKindItem, "task-gone")},
		{"unit under an ended task", func(in *ledger.CreateInput) { in.Units[1].Task = existing("task-d") }, createForm("Units[1].Task")},
		{"work item under an ended unit", func(in *ledger.CreateInput) { in.WorkItems[0].Unit = existing("unit-e") }, createForm("WorkItems[0].Unit")},
	})

	f, d := createBook()
	d.err = errors.New("derive: the book lacks an event")
	in := batch()
	in.Units[0].Task = existing("task-c")
	if _, _, err := create(f.book, d, &fakeCycles{}, in); !errors.Is(err, d.err) {
		t.Errorf("error = %v, want the derivation's error", err)
	}
}

// TestCreateRefs checks the project, the presence of items, the Refs of new
// items and the form of every ItemRef.
func TestCreateRefs(t *testing.T) {
	noItems := func(in *ledger.CreateInput) { in.Tasks, in.Units, in.WorkItems = nil, nil, nil }
	runCreateCases(t, nil, []createCase{
		{"project not registered", func(in *ledger.CreateInput) { in.Project = "project-gone" }, notFoundErr(ledger.RecordKindProject, "project-gone")},
		{"no item", noItems, wantErr{form: "CreateInput"}},
		{"dependencies only", func(in *ledger.CreateInput) {
			noItems(in)
			withDep(existing("unit-b"), existing("work-a"), ledger.UntilStarted, ledger.BlocksStart)(in)
		}, wantErr{form: "CreateInput"}},
		{"blank Ref", func(in *ledger.CreateInput) { in.Tasks[0].Ref = " " }, createForm("Tasks[0].Ref")},
		{"Ref of a unit given to a work item", func(in *ledger.CreateInput) { in.WorkItems[0].Ref = "u2" }, createForm("WorkItems[0].Ref")},
		{"Ref of a task given to a unit", func(in *ledger.CreateInput) { in.Units[1].Ref = "t1" }, createForm("Units[1].Ref")},
		{"parent with ID and Ref", func(in *ledger.CreateInput) { in.Units[0].Task = ledger.ItemRef{ID: "task-c", Ref: "t1"} }, createForm("Units[0].Task")},
		{"parent with neither", func(in *ledger.CreateInput) { in.WorkItems[0].Unit = ledger.ItemRef{} }, createForm("WorkItems[0].Unit")},
		{"waiting item with neither", withDep(ledger.ItemRef{}, fresh("u1"), ledger.UntilStarted, ledger.BlocksStart), createForm("Dependencies[0].Waiting")},
		{
			"counterpart with ID and Ref", withDep(fresh("u2"), ledger.ItemRef{ID: "unit-b", Ref: "u1"}, ledger.UntilStarted, ledger.BlocksStart),
			createForm("Dependencies[0].On"),
		},
	})
}

// TestCreateRequiredContent checks the contents every new item must have and
// those it may leave empty.
func TestCreateRequiredContent(t *testing.T) {
	runCreateCases(t, nil, []createCase{
		{name: "task without scope, done criteria or interfaces", edit: func(*ledger.CreateInput) {}},
		{name: "task from a report", edit: func(in *ledger.CreateInput) { in.Tasks[0].Origin = ledger.Origin{Report: "report-r"} }},
		{"blank task title", func(in *ledger.CreateInput) { in.Tasks[0].Title = "" }, createForm("Tasks[0].Title")},
		{"blank unit title", func(in *ledger.CreateInput) { in.Units[1].Title = "  " }, createForm("Units[1].Title")},
		{"blank work item title", func(in *ledger.CreateInput) { in.WorkItems[0].Title = "" }, createForm("WorkItems[0].Title")},
		{"task without origin", func(in *ledger.CreateInput) { in.Tasks[0].Origin = ledger.Origin{} }, createForm("Tasks[0].Origin")},
		{"task with two origins", func(in *ledger.CreateInput) { in.Tasks[0].Origin.Report = "report-r" }, createForm("Tasks[0].Origin")},
		{"task without target branch", func(in *ledger.CreateInput) { in.Tasks[0].TargetBranch = " " }, createForm("Tasks[0].TargetBranch")},
		{"work item without number", func(in *ledger.CreateInput) { in.WorkItems[0].Number = "" }, createForm("WorkItems[0].Number")},
	})
}

// TestCreateDefaultPriority checks that a unit created without a priority is
// normal, a fix unit high, and that a given priority is kept.
func TestCreateDefaultPriority(t *testing.T) {
	for _, tt := range []struct {
		name        string
		fix         bool
		given, want ledger.Priority
	}{
		{name: "unit", want: ledger.PriorityNormal},
		{name: "fix unit", fix: true, want: ledger.PriorityHigh},
		{name: "fix unit given normal", fix: true, given: ledger.PriorityNormal, want: ledger.PriorityNormal},
		{name: "unit given high", given: ledger.PriorityHigh, want: ledger.PriorityHigh},
	} {
		f, d := createBook()
		in := batch()
		in.Units[0].Fix, in.Units[0].Priority = tt.fix, tt.given
		_, w, err := create(f.book, d, &fakeCycles{}, in)
		if err != nil || len(w.Items) != 4 {
			t.Errorf("%s: error = %v, items = %+v, want four", tt.name, err, w.Items)
			continue
		}
		if u := w.Items[1].Unit; u.Priority != tt.want || u.Fix != tt.fix {
			t.Errorf("%s: unit fields = %+v, want priority %s", tt.name, u, tt.want)
		}
	}
	runCreateCases(t, nil, []createCase{
		{"unknown priority", func(in *ledger.CreateInput) { in.Units[0].Priority = "urgent" }, createForm("Units[0].Priority")},
	})
}

// TestCreateIntroducedBy checks that only a fix unit names the units that
// introduced its defect, in exactly one of the two forms, and that the units
// named exist and are units.
func TestCreateIntroducedBy(t *testing.T) {
	fix := func(ib *ledger.IntroducedBy) func(*ledger.CreateInput) {
		return func(in *ledger.CreateInput) { in.Units[0].Fix, in.Units[0].IntroducedBy = true, ib }
	}
	runCreateCases(t, nil, []createCase{
		{name: "units of two projects", edit: fix(&ledger.IntroducedBy{Units: []ids.ItemID{"unit-y", "unit-b"}})},
		{name: "ended unit", edit: fix(&ledger.IntroducedBy{Units: []ids.ItemID{"unit-e"}})},
		{name: "not found", edit: fix(&ledger.IntroducedBy{Unknown: "the history was rewritten"})},
		{name: "fix unit without it", edit: fix(nil)},
		{"not a fix unit", func(in *ledger.CreateInput) { in.Units[0].IntroducedBy = &ledger.IntroducedBy{Unknown: "unclear"} }, createForm("Units[0].IntroducedBy")},
		{"units and a reason", fix(&ledger.IntroducedBy{Units: []ids.ItemID{"unit-b"}, Unknown: "unclear"}), createForm("Units[0].IntroducedBy")},
		{"neither", fix(&ledger.IntroducedBy{}), createForm("Units[0].IntroducedBy")},
		{"blank reason", fix(&ledger.IntroducedBy{Unknown: " "}), createForm("Units[0].IntroducedBy.Unknown")},
		{
			"missing unit", fix(&ledger.IntroducedBy{Units: []ids.ItemID{"unit-b", "unit-gone"}}),
			targetErr(ledger.TargetRoleIntroducedBy, ledger.RecordKindItem, "unit-gone"),
		},
		{"a task", fix(&ledger.IntroducedBy{Units: []ids.ItemID{"task-c"}}), createForm("Units[0].IntroducedBy.Units[0]")},
	})

	f, d := createBook()
	in := batch()
	fix(&ledger.IntroducedBy{Units: []ids.ItemID{"unit-y"}})(&in)
	_, w, err := create(f.book, d, &fakeCycles{}, in)
	if err != nil || len(w.Items) != 4 || !reflect.DeepEqual(w.Items[1].Unit.IntroducedBy, in.Units[0].IntroducedBy) {
		t.Errorf("error = %v, items = %+v, want u1 with IntroducedBy %+v", err, w.Items, in.Units[0].IntroducedBy)
	}
}

// TestCreateDependencyForms checks which dependencies a call may add and the
// errors of those it may not.
func TestCreateDependencyForms(t *testing.T) {
	blank := dep(fresh("u2"), fresh("u1"), ledger.UntilApproved, ledger.BlocksStart)
	blank.Reason = " "
	runCreateCases(t, nil, []createCase{
		{name: "unit on a new unit", edit: withDep(fresh("u2"), fresh("u1"), ledger.UntilApproved, ledger.BlocksStart)},
		{name: "existing unit on a new work item", edit: withDep(existing("unit-b"), fresh("w1"), ledger.UntilStarted, ledger.BlocksPlan)},
		{name: "work item on an existing task", edit: withDep(fresh("w1"), existing("task-c"), ledger.UntilCompleted, ledger.BlocksStart)},
		{name: "unit on an ended unit", edit: withDep(fresh("u1"), existing("unit-e"), ledger.UntilLanded, ledger.BlocksBoard)},
		{name: "unit on itself", edit: withDep(fresh("u1"), fresh("u1"), ledger.UntilLanded, ledger.BlocksStart)},
		{"new task waiting", withDep(fresh("t1"), fresh("u1"), ledger.UntilStarted, ledger.BlocksStart), createForm("Dependencies[0].Waiting")},
		{"existing task waiting", withDep(existing("task-c"), fresh("u1"), ledger.UntilStarted, ledger.BlocksStart), createForm("Dependencies[0].Waiting")},
		{"missing waiting item", withDep(existing("unit-gone"), fresh("u1"), ledger.UntilStarted, ledger.BlocksStart), notFoundErr(ledger.RecordKindItem, "unit-gone")},
		{"work item holding back board", withDep(fresh("w1"), fresh("u2"), ledger.UntilApproved, ledger.BlocksBoard), createForm("Dependencies[0].Blocks")},
		{"unknown step held back", withDep(fresh("u1"), fresh("u2"), ledger.UntilApproved, "merge"), createForm("Dependencies[0].Blocks")},
		{"new task awaited until approved", withDep(fresh("u1"), fresh("t1"), ledger.UntilApproved, ledger.BlocksStart), createForm("Dependencies[0].Until")},
		{"existing work item awaited until landed", withDep(fresh("u1"), existing("work-a"), ledger.UntilLanded, ledger.BlocksStart), createForm("Dependencies[0].Until")},
		{"Ref that names nothing", withDep(fresh("u1"), fresh("u9"), ledger.UntilStarted, ledger.BlocksStart), createForm("Dependencies[0].On")},
		{
			"missing counterpart", withDep(fresh("u1"), existing("unit-gone"), ledger.UntilStarted, ledger.BlocksStart),
			targetErr(ledger.TargetRoleCounterpart, ledger.RecordKindItem, "unit-gone"),
		},
		{"blank reason", withDeps(blank), createForm("Dependencies[0].Reason")},
	})
}

// TestCreateDependencyMerge checks that equal dependencies of one call merge
// with the last reason, that one equal to a live dependency changes at most
// its reason and that one whose earlier record was removed is new.
func TestCreateDependencyMerge(t *testing.T) {
	f, d := createBook()
	live := dependencyKey("unit-b", "unit-y", ledger.UntilLanded, ledger.BlocksStart)
	gone := dependencyKey("unit-b", "task-c", ledger.UntilCompleted, ledger.BlocksStart)
	removal := &ledger.Removal{At: testNow.Add(-time.Hour), By: testEngine, Reason: "not needed"}
	f.book.Constraints = []ledger.ConstraintRecord{
		{Key: gone, Reason: "waited for the task", Removed: removal},
		{Key: live, Reason: "needed the old reader", Removed: removal},
		{Key: live, Reason: "needs the reader"},
	}
	in := batch()
	in.Dependencies = []ledger.NewDependency{
		dep(fresh("u2"), fresh("u1"), ledger.UntilApproved, ledger.BlocksStart),
		dep(existing("unit-b"), existing("unit-y"), ledger.UntilLanded, ledger.BlocksStart),
		dep(existing("unit-b"), existing("task-c"), ledger.UntilCompleted, ledger.BlocksStart),
		dep(fresh("u2"), fresh("u1"), ledger.UntilApproved, ledger.BlocksStart),
	}
	in.Dependencies[1].Reason = "needs the reader"
	in.Dependencies[2].Reason = "waits for the task again"
	in.Dependencies[3].Reason = "needs its reviewed code"
	cycles := &fakeCycles{}
	_, w, err := create(f.book, d, cycles, in)
	merged := dependencyKey("item-10", "item-9", ledger.UntilApproved, ledger.BlocksStart)
	want := []ledger.ConstraintRecord{
		{Key: merged, Reason: "needs its reviewed code", RegisteredAt: testNow, RegisteredBy: testEngine},
		{Key: gone, Reason: "waits for the task again", RegisteredAt: testNow, RegisteredBy: testEngine},
	}
	if err != nil || !reflect.DeepEqual(w.Constraints, want) || w.ConstraintReasons != nil {
		t.Errorf("error = %v, constraints = %+v, reasons = %+v, want %+v and none", err, w.Constraints, w.ConstraintReasons, want)
	}
	if len(cycles.calls) != 1 || !reflect.DeepEqual(cycles.calls[0].added, []ledger.ConstraintKey{merged, gone}) {
		t.Errorf("cycle checks = %+v, want one with the two new keys", cycles.calls)
	}

	in.Dependencies = []ledger.NewDependency{dep(existing("unit-b"), existing("unit-y"), ledger.UntilLanded, ledger.BlocksStart)}
	cycles = &fakeCycles{}
	_, w, err = create(f.book, d, cycles, in)
	wantReasons := []model.ConstraintReason{{Key: live, Old: "needs the reader", New: "uses its code"}}
	if err != nil || w.Constraints != nil || !reflect.DeepEqual(w.ConstraintReasons, wantReasons) {
		t.Errorf("error = %v, constraints = %+v, reasons = %+v, want none and %+v", err, w.Constraints, w.ConstraintReasons, wantReasons)
	}
	if len(cycles.calls) != 1 || cycles.calls[0].added != nil {
		t.Errorf("cycle checks = %+v, want one without keys", cycles.calls)
	}
}

// TestCreateRejectsCycle checks that the cycle check runs once on the new
// items and keys, that a cycle names the Refs of the new items on it and that
// a call of tasks only is not checked.
func TestCreateRejectsCycle(t *testing.T) {
	f, d := createBook()
	in := batch()
	in.Dependencies = []ledger.NewDependency{
		dep(fresh("u1"), fresh("u2"), ledger.UntilLanded, ledger.BlocksStart),
		dep(fresh("u2"), existing("unit-b"), ledger.UntilApproved, ledger.BlocksStart),
		dep(existing("unit-b"), fresh("u1"), ledger.UntilStarted, ledger.BlocksStart),
	}
	cycle := &ledger.CycleError{Items: []ids.ItemID{"item-10", "unit-b", "item-9"}}
	cycles := &fakeCycles{err: cycle}
	_, w, err := create(f.book, d, cycles, in)
	if got, ok := errors.AsType[*ledger.CycleError](err); !ok || got != cycle || !ledger.IsRecoverable(err) || !reflect.DeepEqual(w, model.Writes{}) {
		t.Errorf("error = %v, writes = %+v, want the recoverable cycle and no writes", err, w)
	}
	if msg := fmt.Sprint(err); !strings.HasPrefix(msg, cycle.Error()) || !strings.Contains(msg, "item-10 is u2, item-9 is u1") ||
		strings.Contains(msg, "unit-b is") {
		t.Errorf("message = %q, want the cycle with the Refs of item-10 and item-9", msg)
	}
	wantKeys := []ledger.ConstraintKey{
		dependencyKey("item-9", "item-10", ledger.UntilLanded, ledger.BlocksStart),
		dependencyKey("item-10", "unit-b", ledger.UntilApproved, ledger.BlocksStart),
		dependencyKey("unit-b", "item-9", ledger.UntilStarted, ledger.BlocksStart),
	}
	if len(cycles.calls) != 1 || len(cycles.calls[0].items) != 4 || cycles.calls[0].items[3].ID != "item-11" ||
		!reflect.DeepEqual(cycles.calls[0].added, wantKeys) || cycles.calls[0].removed != nil {
		t.Errorf("cycle checks = %+v, want one with four new items and the keys %v", cycles.calls, wantKeys)
	}

	broken := errors.New("cycle: added dependency names an unknown item")
	_, _, err = create(f.book, d, &fakeCycles{err: broken}, in)
	if !errors.Is(err, broken) || fmt.Sprint(err) != broken.Error() {
		t.Errorf("error = %v, want the cycle check's error as it is", err)
	}
	oldItems := &ledger.CycleError{Items: []ids.ItemID{"unit-y", "unit-b"}}
	if _, _, err = create(f.book, d, &fakeCycles{err: oldItems}, in); fmt.Sprint(err) != oldItems.Error() {
		t.Errorf("error = %v, want a cycle without new items as it is", err)
	}

	cycles = &fakeCycles{err: cycle}
	_, _, err = create(f.book, d, cycles, ledger.CreateInput{Project: testProject, Tasks: in.Tasks, By: engineBy})
	if err != nil || len(cycles.calls) != 0 {
		t.Errorf("tasks only: error = %v, cycle checks = %+v, want neither", err, cycles.calls)
	}
}

// TestCreateText checks the texts of titles, dependency reasons and By.Reason.
func TestCreateText(t *testing.T) {
	twoLines := dep(fresh("u2"), fresh("u1"), ledger.UntilApproved, ledger.BlocksStart)
	twoLines.Reason = "uses\nits code"
	runCreateCases(t, nil, []createCase{
		{name: "title of 80 characters", edit: func(in *ledger.CreateInput) { in.Tasks[0].Title = strings.Repeat("t", 80) }},
		{name: "reason with a link", edit: func(in *ledger.CreateInput) { in.By.Reason = "see [the plan](https://example.com/plan)" }},
		{"task title too long", func(in *ledger.CreateInput) { in.Tasks[0].Title = strings.Repeat("t", 81) }, createText("Tasks[0].Title")},
		{"unit title on two lines", func(in *ledger.CreateInput) { in.Units[1].Title = "Read\nrules" }, createText("Units[1].Title")},
		{"work item title too long", func(in *ledger.CreateInput) { in.WorkItems[0].Title = strings.Repeat("w", 90) }, createText("WorkItems[0].Title")},
		{"dependency reason on two lines", withDeps(twoLines), createText("Dependencies[0].Reason")},
		{"reason read as a list", func(in *ledger.CreateInput) { in.By.Reason = "- approved" }, wantErr{text: "By.Reason"}},
	})
}

// TestCreateErrorOrder checks that of two defects the one earlier in the
// order of checks is returned, with a cycle check that always finds a cycle.
func TestCreateErrorOrder(t *testing.T) {
	long := strings.Repeat("t", 81)
	gone := ledger.Cause{Kind: ledger.CauseKindEvent, Event: "event-gone"}
	blank := dep(fresh("u2"), fresh("u1"), ledger.UntilApproved, ledger.BlocksStart)
	blank.Reason = ""
	twoLines := dep(fresh("u2"), fresh("u1"), ledger.UntilApproved, ledger.BlocksStart)
	twoLines.Reason = "a\nb"
	lost := dep(fresh("u1"), existing("unit-gone"), ledger.UntilStarted, ledger.BlocksStart)
	introducedBy := func(in *ledger.CreateInput) {
		in.Units[1].Fix, in.Units[1].IntroducedBy = true, &ledger.IntroducedBy{Units: []ids.ItemID{"unit-lost"}}
	}
	runCreateCases(t, &ledger.CycleError{Items: []ids.ItemID{"item-9"}}, []createCase{
		{"By before project", func(in *ledger.CreateInput) { in.By.Registrant.Kind, in.Project = "robot", "project-gone" }, wantErr{form: "By.Registrant.Kind"}},
		{"project before content", func(in *ledger.CreateInput) { in.Project, in.Tasks[0].Title = "project-gone", "" }, notFoundErr(ledger.RecordKindProject, "project-gone")},
		{"Ref before parent", func(in *ledger.CreateInput) { in.WorkItems[0].Ref, in.Units[0].Task = "u1", existing("task-gone") }, createForm("WorkItems[0].Ref")},
		{"parent before content", func(in *ledger.CreateInput) { in.Units[0].Task, in.Tasks[0].Title = existing("task-gone"), "" }, notFoundErr(ledger.RecordKindItem, "task-gone")},
		{"form before a missing counterpart", withDeps(lost, blank), createForm("Dependencies[1].Reason")},
		{"counterpart before introduced-by", func(in *ledger.CreateInput) { introducedBy(in); withDeps(lost)(in) }, targetErr(ledger.TargetRoleCounterpart, ledger.RecordKindItem, "unit-gone")},
		{"introduced-by before cause", func(in *ledger.CreateInput) { introducedBy(in); in.By.Cause = gone }, targetErr(ledger.TargetRoleIntroducedBy, ledger.RecordKindItem, "unit-lost")},
		{"cause before text", func(in *ledger.CreateInput) { in.By.Cause, in.Tasks[0].Title = gone, long }, targetErr(ledger.TargetRoleCause, ledger.RecordKindEvent, "event-gone")},
		{"texts in input order", func(in *ledger.CreateInput) {
			in.WorkItems[0].Title, in.By.Reason = long, "- approved"
			withDeps(twoLines)(in)
		}, createText("WorkItems[0].Title")},
		{"reason before By.Reason", func(in *ledger.CreateInput) { in.By.Reason = "- approved"; withDeps(twoLines)(in) }, createText("Dependencies[0].Reason")},
		{"text before cycle", func(in *ledger.CreateInput) { in.By.Reason = "- approved" }, wantErr{text: "By.Reason"}},
		{"cycle last", func(*ledger.CreateInput) {}, wantErr{cycle: true}},
	})
}

// TestCreateScope checks that the scope names every existing item the call
// refers to, the project and the cause, with the closure, and the open graph
// unless the call creates tasks only.
func TestCreateScope(t *testing.T) {
	in := batch()
	in.Units = append(in.Units, ledger.NewUnit{
		Ref: "u3", Task: existing("task-c"), Title: "Fix the reader", Fix: true,
		IntroducedBy: &ledger.IntroducedBy{Units: []ids.ItemID{"unit-y", "unit-b"}},
	})
	in.WorkItems = append(in.WorkItems, ledger.NewWorkItem{Ref: "w2", Unit: existing("unit-b"), Number: "W2", Title: "Writer"})
	in.Dependencies = []ledger.NewDependency{
		dep(existing("unit-b"), fresh("u1"), ledger.UntilApproved, ledger.BlocksStart),
		dep(fresh("u2"), existing("work-a"), ledger.UntilCompleted, ledger.BlocksStart),
		dep(fresh("u1"), existing("unit-y"), ledger.UntilLanded, ledger.BlocksStart),
	}
	in.By.Cause = ledger.Cause{Kind: ledger.CauseKindEvent, Event: "task-c/e1"}
	m := &createItems{in: in}
	want := model.Scope{
		Items: []ids.ItemID{"task-c", "unit-y", "unit-b", "work-a"}, Closure: true, OpenGraph: true,
		Events: []ids.EventID{"task-c/e1"}, Projects: []ids.ProjectID{testProject},
	}
	if got := m.Scope(); !reflect.DeepEqual(got, want) {
		t.Errorf("scope = %+v, want %+v", got, want)
	}
	f, d := createBook()
	_, w, err := create(f.book, d, &fakeCycles{}, in)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	for _, id := range namedItems(f.book, w) {
		if !slices.Contains(want.Items, id) {
			t.Errorf("the writes name %s, which the scope lacks", id)
		}
	}

	tasksOnly := &createItems{in: ledger.CreateInput{Project: testProject, Tasks: in.Tasks, By: engineBy}}
	want = model.Scope{Closure: true, Projects: []ids.ProjectID{testProject}}
	if got := tasksOnly.Scope(); !reflect.DeepEqual(got, want) {
		t.Errorf("tasks only: scope = %+v, want %+v", got, want)
	}
}

// namedItems returns the items of b that the records of w name: parents,
// introduced-by units and both sides of constraints.
func namedItems(b *model.Book, w model.Writes) []ids.ItemID {
	var named []ids.ItemID
	for _, r := range w.Items {
		named = append(named, r.Parent)
		if r.Unit != nil && r.Unit.IntroducedBy != nil {
			named = append(named, r.Unit.IntroducedBy.Units...)
		}
	}
	for _, c := range w.Constraints {
		named = append(named, c.Key.Waiting, c.Key.Counterpart)
	}
	for _, c := range w.ConstraintReasons {
		named = append(named, c.Key.Waiting, c.Key.Counterpart)
	}
	return slices.DeleteFunc(named, func(id ids.ItemID) bool { _, ok := b.Items[id]; return !ok })
}

// TestCreateApplyDoesNotChangeBook checks that neither a call that writes nor
// one that fails changes the book it is given.
func TestCreateApplyDoesNotChangeBook(t *testing.T) {
	f, d := createBook()
	f.book.Constraints = []ledger.ConstraintRecord{
		{Key: dependencyKey("unit-b", "unit-y", ledger.UntilLanded, ledger.BlocksStart), Reason: "needs the reader"},
	}
	before := deepCopy(f.book)
	in := batch()
	in.Units[1].Task = existing("task-c")
	in.Dependencies = []ledger.NewDependency{
		dep(existing("unit-b"), existing("unit-y"), ledger.UntilLanded, ledger.BlocksStart),
		dep(fresh("u2"), existing("unit-b"), ledger.UntilApproved, ledger.BlocksStart),
	}
	_, w, err := create(f.book, d, &fakeCycles{}, in)
	if err != nil || len(w.ConstraintReasons) != 1 || len(w.Constraints) != 1 {
		t.Errorf("error = %v, writes = %+v, want one reason and one new dependency", err, w)
	}
	in.Dependencies[1].On = existing("unit-gone")
	_, _, err = create(f.book, d, &fakeCycles{}, in)
	wantErr{target: &ledger.TargetNotFoundError{Role: ledger.TargetRoleCounterpart, Kind: ledger.RecordKindItem, ID: "unit-gone"}}.check(t, err)
	if !reflect.DeepEqual(f.book, before) {
		t.Error("Apply changed the book")
	}
}

// TestCreateWritesInvariants applies 200 random valid batches over a small
// book and checks that each succeeds with consistent writes, the same writes
// again for the same input, and leaves the book unchanged.
func TestCreateWritesInvariants(t *testing.T) {
	rng := rand.New(rand.NewPCG(49, 0))
	f, d := createBook()
	before := deepCopy(f.book)
	for n := range 200 {
		in := randomBatch(rng, f.book)
		m, w, err := create(f.book, d, &fakeCycles{}, in)
		if err != nil {
			t.Fatalf("batch %d: %v\ninput: %+v", n, err, in)
		}
		if _, again, _ := create(f.book, d, &fakeCycles{}, in); !reflect.DeepEqual(again, w) {
			t.Errorf("batch %d: writes differ for the same input", n)
		}
		checkCreateWrites(t, n, f.book, m, in, w)
	}
	if !reflect.DeepEqual(f.book, before) {
		t.Error("Apply changed the book")
	}
}

// randomBatch returns a valid call over createBook's book: up to two tasks,
// three units and three work items, each under a new or an existing parent,
// and up to four dependencies of valid forms between new and existing items.
func randomBatch(rng *rand.Rand, b *model.Book) ledger.CreateInput {
	in := ledger.CreateInput{Project: testProject, By: engineBy}
	type candidate struct {
		ref  ledger.ItemRef
		kind ledger.ItemKind
	}
	var all []candidate
	for _, id := range []ids.ItemID{"task-c", "unit-b", "work-a", "unit-e", "task-z", "unit-y"} {
		all = append(all, candidate{existing(id), b.Items[id].Kind})
	}
	parents := map[ledger.ItemKind][]ledger.ItemRef{ledger.ItemTask: {existing("task-c")}, ledger.ItemUnit: {existing("unit-b")}}
	add := func(ref string, k ledger.ItemKind) {
		all = append(all, candidate{fresh(ref), k})
		parents[k] = append(parents[k], fresh(ref))
	}
	tasks, units, works := rng.IntN(3), rng.IntN(4), rng.IntN(4)
	if tasks+units+works == 0 {
		units = 1
	}
	for i := range tasks {
		in.Tasks = append(in.Tasks, ledger.NewTask{
			Ref: fmt.Sprintf("t%d", i), Title: "task", Origin: ledger.Origin{Report: "report-r"}, TargetBranch: "main",
		})
		add(fmt.Sprintf("t%d", i), ledger.ItemTask)
	}
	for i := range units {
		u := ledger.NewUnit{
			Ref: fmt.Sprintf("u%d", i), Task: parents[ledger.ItemTask][rng.IntN(len(parents[ledger.ItemTask]))], Title: "unit",
			Priority: []ledger.Priority{"", ledger.PriorityHigh, ledger.PriorityNormal}[rng.IntN(3)], Fix: rng.IntN(2) == 0,
		}
		if u.Fix && rng.IntN(2) == 0 {
			u.IntroducedBy = &ledger.IntroducedBy{Units: []ids.ItemID{"unit-y"}}
		}
		in.Units = append(in.Units, u)
		add(u.Ref, ledger.ItemUnit)
	}
	for i := range works {
		ref := fmt.Sprintf("w%d", i)
		in.WorkItems = append(in.WorkItems, ledger.NewWorkItem{
			Ref: ref, Unit: parents[ledger.ItemUnit][rng.IntN(len(parents[ledger.ItemUnit]))], Number: "W1", Title: "work",
		})
		add(ref, ledger.ItemWorkItem)
	}
	waiters := slices.DeleteFunc(slices.Clone(all), func(c candidate) bool { return c.kind == ledger.ItemTask })
	for range rng.IntN(5) {
		waiting, on := waiters[rng.IntN(len(waiters))], all[rng.IntN(len(all))]
		blocks := slices.DeleteFunc(ledger.Blocks("").Values(), func(s ledger.Blocks) bool { return !ledger.ValidBlocks(waiting.kind, s) })
		untils := slices.DeleteFunc(ledger.Until("").Values(), func(s ledger.Until) bool { return !ledger.ValidUntil(on.kind, s) })
		in.Dependencies = append(in.Dependencies, dep(waiting.ref, on.ref, untils[rng.IntN(len(untils))], blocks[rng.IntN(len(blocks))]))
	}
	return in
}

// checkCreateWrites checks the writes of a valid batch: every item of in is
// created with one created event with Seq 1, identifiers are new and unique,
// parents are in the
// item's project and of the right kind, every new dependency has a valid form
// and the scope names every existing item the writes name.
func checkCreateWrites(t *testing.T, n int, b *model.Book, m *createItems, in ledger.CreateInput, w model.Writes) {
	t.Helper()
	kinds := map[ids.ItemID]ledger.ItemKind{}
	projects := map[ids.ItemID]ids.ProjectID{}
	for id, r := range b.Items {
		kinds[id], projects[id] = r.Kind, r.Project
	}
	seen := map[string]bool{}
	for _, r := range w.Items {
		if _, ok := kinds[r.ID]; ok || seen[string(r.ID)] {
			t.Errorf("batch %d: item identifier %s is not new", n, r.ID)
		}
		seen[string(r.ID)] = true
		kinds[r.ID], projects[r.ID] = r.Kind, r.Project
	}
	for _, e := range w.Events {
		if seen[string(e.ID)] {
			t.Errorf("batch %d: event identifier %s is not new", n, e.ID)
		}
		seen[string(e.ID)] = true
	}
	parentKind := map[ledger.ItemKind]ledger.ItemKind{ledger.ItemUnit: ledger.ItemTask, ledger.ItemWorkItem: ledger.ItemUnit}
	for _, r := range w.Items {
		created := slices.DeleteFunc(slices.Clone(w.Events), func(e ledger.EventRecord) bool { return e.Item != r.ID })
		if len(created) != 1 || created[0].Kind != ledger.EventCreated || created[0].Seq != 1 {
			t.Errorf("batch %d: events of %s = %+v, want one created event with Seq 1", n, r.ID, created)
		}
		if r.Kind != ledger.ItemTask && (kinds[r.Parent] != parentKind[r.Kind] || projects[r.Parent] != r.Project || r.Project != testProject) {
			t.Errorf("batch %d: %s %s is under %s, a %s of project %s", n, r.Kind, r.ID, r.Parent, kinds[r.Parent], projects[r.Parent])
		}
	}
	for _, c := range w.Constraints {
		if !ledger.ValidBlocks(kinds[c.Key.Waiting], c.Key.Blocks) || !ledger.ValidUntil(kinds[c.Key.Counterpart], c.Key.Until) {
			t.Errorf("batch %d: dependency %s has an invalid form", n, dependencyID(c.Key))
		}
	}
	if created := len(in.Tasks) + len(in.Units) + len(in.WorkItems); len(w.Items) != created || len(m.refs) != created {
		t.Errorf("batch %d: %d new items and %d refs, want %d", n, len(w.Items), len(m.refs), created)
	}
	for _, id := range namedItems(b, w) {
		if !slices.Contains(m.Scope().Items, id) {
			t.Errorf("batch %d: the writes name %s, which the scope lacks", n, id)
		}
	}
}
