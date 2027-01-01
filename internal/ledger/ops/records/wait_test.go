package records

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

const (
	unitU ids.ItemID = "unit-9"
	unitX ids.ItemID = "unit-10"
)

var keyUX = ledger.ConstraintKey{Kind: ledger.ConstraintWait, Waiting: unitU, Counterpart: unitX}

// waitBook returns a builder of a Book with task-3, unit-9 and work-11 in
// project-p, task-4 and unit-10 in project-q, and what add adds.
func waitBook(add func(*bookBuilder)) func() *model.Book {
	return func() *model.Book {
		f := newBook()
		f.item("task-3", ledger.ItemTask, projectP, "")
		f.item(unitU, ledger.ItemUnit, projectP, "task-3")
		f.item("work-11", ledger.ItemWorkItem, projectP, unitU)
		f.item("task-4", ledger.ItemTask, projectQ, "")
		f.item(unitX, ledger.ItemUnit, projectQ, "task-4")
		if add != nil {
			add(f)
		}
		return f.book
	}
}

func liveWaitUX(f *bookBuilder)      { f.constraint(keyUX, "waits for unit-10", false) }
func cancelledWaitUX(f *bookBuilder) { f.constraint(keyUX, "an earlier reason", true) }

func waitInput(r ledger.Registrant, reason string) ledger.WaitInput {
	return ledger.WaitInput{Unit: unitU, On: unitX, By: ledger.By{Registrant: r, Reason: reason}}
}

// Changes of a wait input, for the rejection tables.
var (
	blankReason = func(in *ledger.WaitInput) { in.By.Reason = " " }
	twoLines    = func(in *ledger.WaitInput) { in.By.Reason = "waits\nfor unit-10" }
	noUnit      = func(in *ledger.WaitInput) { in.Unit = "unit-77" }
	noCounter   = func(in *ledger.WaitInput) { in.On = "unit-78" }
	noCause     = func(in *ledger.WaitInput) { in.By.Cause = ledger.Cause{Kind: ledger.CauseKindEvent, Event: "event-10"} }
	unitIs      = func(id ids.ItemID) func(*ledger.WaitInput) { return func(in *ledger.WaitInput) { in.Unit = id } }
	counterIs   = func(id ids.ItemID) func(*ledger.WaitInput) { return func(in *ledger.WaitInput) { in.On = id } }
	registrant  = func(r ledger.Registrant) func(*ledger.WaitInput) {
		return func(in *ledger.WaitInput) { in.By.Registrant = r }
	}
)

// changed returns in after the changes, in order.
func changed(in ledger.WaitInput, changes ...func(*ledger.WaitInput)) ledger.WaitInput {
	for _, c := range changes {
		c(&in)
	}
	return in
}

func sameBook(t *testing.T, got *model.Book, build func() *model.Book) {
	t.Helper()
	if want := build(); !reflect.DeepEqual(got, want) {
		t.Fatalf("Apply changed the Book:\n got %#v\nwant %#v", got, want)
	}
}

// TestStartWaitRegisters checks that a new wait on a unit of another project
// is one constraint record written after one cycle check of that wait alone,
// and that the Book is left unchanged.
func TestStartWaitRegisters(t *testing.T) {
	build := waitBook(nil)
	b := build()
	cycles := &fakeCycles{}
	in := waitInput(testRun, "waits for the interface of unit-10")
	w, err := (&startWait{in: in, derivation: &fakeDerivation{}, cycles: cycles}).Apply(b, testEnv())
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	want := model.Writes{By: in.By, Constraints: []ledger.ConstraintRecord{{
		Key: keyUX, Reason: in.By.Reason, RegisteredAt: testNow, RegisteredBy: testRun,
	}}}
	if !reflect.DeepEqual(w, want) {
		t.Fatalf("Writes = %#v, want %#v", w, want)
	}
	if want := []cycleCall{{added: []ledger.ConstraintKey{keyUX}}}; !reflect.DeepEqual(cycles.calls, want) {
		t.Fatalf("CheckCycle calls = %#v, want %#v", cycles.calls, want)
	}
	sameBook(t, b, build)
}

// TestStartWaitAgain checks that registering the live wait again with the same
// reason writes nothing and with another reason replaces the reason, neither
// with a cycle check.
func TestStartWaitAgain(t *testing.T) {
	build := waitBook(func(f *bookBuilder) { cancelledWaitUX(f); liveWaitUX(f) })
	for _, tc := range []struct {
		name, reason string
		want         func(in ledger.WaitInput) model.Writes
	}{
		{"same reason", "waits for unit-10", func(ledger.WaitInput) model.Writes { return model.Writes{} }},
		{"new reason", "waits for the merge of unit-10", func(in ledger.WaitInput) model.Writes {
			return model.Writes{By: in.By, ConstraintReasons: []model.ConstraintReason{{
				Key: keyUX, Old: "waits for unit-10", New: in.By.Reason,
			}}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := build()
			cycles := &fakeCycles{}
			in := waitInput(testEngine, tc.reason)
			w, err := (&startWait{in: in, derivation: &fakeDerivation{}, cycles: cycles}).Apply(b, testEnv())
			if err != nil {
				t.Fatalf("Apply: %v", err)
			}
			if want := tc.want(in); !reflect.DeepEqual(w, want) {
				t.Fatalf("Writes = %#v, want %#v", w, want)
			}
			if len(cycles.calls) != 0 {
				t.Fatalf("CheckCycle called %d times, want 0", len(cycles.calls))
			}
			sameBook(t, b, build)
		})
	}
}

// TestStartWaitRejects checks each refusal of StartWait, its recoverability,
// that of two defects the earlier check reports, and that a refused call
// reaches no cycle check.
func TestStartWaitRejects(t *testing.T) {
	failure := errors.New("book lacks the item")
	valid := waitInput(testEngine, "waits for unit-10")
	counterMissing := &ledger.TargetNotFoundError{Role: ledger.TargetRoleCounterpart, Kind: ledger.RecordKindItem, ID: "unit-78"}
	causeMissing := &ledger.TargetNotFoundError{Role: ledger.TargetRoleCause, Kind: ledger.RecordKindEvent, ID: "event-10"}
	for _, tc := range []struct {
		name    string
		changes []func(*ledger.WaitInput)
		ended   bool
		derive  error
		want    error
	}{
		{name: "run registrant without run", changes: changes(registrant(ledger.Registrant{Kind: ledger.RegistrantKindRun})), want: ledger.ErrForm},
		{name: "blank reason", changes: changes(blankReason), want: ledger.ErrForm},
		{name: "unit missing", changes: changes(noUnit), want: &ledger.NotFoundError{Kind: ledger.RecordKindItem, ID: "unit-77"}},
		{name: "waiting item is a task", changes: changes(unitIs("task-3")), want: ledger.ErrForm},
		{name: "waiting item is a work item", changes: changes(unitIs("work-11")), want: ledger.ErrForm},
		{name: "counterpart is a task", changes: changes(counterIs("task-4")), want: ledger.ErrForm},
		{name: "counterpart is a work item", changes: changes(counterIs("work-11")), want: ledger.ErrForm},
		{name: "unit ended", ended: true, want: ledger.ErrEnded},
		{name: "derivation fails", derive: failure, want: failure},
		{name: "counterpart missing", changes: changes(noCounter), want: counterMissing},
		{name: "cause missing", changes: changes(noCause), want: causeMissing},
		{name: "reason on two lines", changes: changes(twoLines), want: &ledger.TextError{Field: "By.Reason", Problem: ledger.TextProblemNotOneLine}},
		{name: "reason too long", changes: changes(func(in *ledger.WaitInput) { in.By.Reason = strings.Repeat("x", 201) }), want: &ledger.TextError{Field: "By.Reason", Problem: ledger.TextProblemTooLong}},
		{name: "blank reason before missing unit", changes: changes(blankReason, noUnit), want: ledger.ErrForm},
		{name: "missing unit before missing counterpart", changes: changes(noUnit, noCounter), want: &ledger.NotFoundError{Kind: ledger.RecordKindItem, ID: "unit-77"}},
		{name: "counterpart kind before ended", changes: changes(counterIs("task-4")), ended: true, want: ledger.ErrForm},
		{name: "ended before missing counterpart", changes: changes(noCounter), ended: true, want: ledger.ErrEnded},
		{name: "missing counterpart before missing cause", changes: changes(noCounter, noCause), want: counterMissing},
		{name: "missing cause before bad text", changes: changes(noCause, twoLines), want: causeMissing},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cycles := &fakeCycles{err: &ledger.CycleError{Items: []ids.ItemID{unitX, unitU}}}
			d := &fakeDerivation{ended: map[ids.ItemID]bool{unitU: tc.ended}, err: tc.derive}
			m := &startWait{in: changed(valid, tc.changes...), derivation: d, cycles: cycles}
			w, err := m.Apply(waitBook(nil)(), testEnv())
			assertError(t, err, tc.want)
			if !reflect.DeepEqual(w, model.Writes{}) || len(cycles.calls) != 0 {
				t.Fatalf("a refused call wrote %#v after %d cycle checks", w, len(cycles.calls))
			}
		})
	}
}

// TestStartWaitCycle checks that the cycle check runs once for a new wait and
// that its *ledger.CycleError, and any other error of the port, come back
// unchanged with nothing written.
func TestStartWaitCycle(t *testing.T) {
	for _, portErr := range []error{
		&ledger.CycleError{Items: []ids.ItemID{unitX, unitU}},
		errors.New("book lacks the open graph"),
	} {
		t.Run(portErr.Error(), func(t *testing.T) {
			cycles := &fakeCycles{err: portErr}
			m := &startWait{in: waitInput(testEngine, "waits for unit-10"), derivation: &fakeDerivation{}, cycles: cycles}
			w, err := m.Apply(waitBook(nil)(), testEnv())
			assertError(t, err, portErr)
			if !reflect.DeepEqual(w, model.Writes{}) {
				t.Fatalf("Writes = %#v, want none", w)
			}
			if want := []cycleCall{{added: []ledger.ConstraintKey{keyUX}}}; !reflect.DeepEqual(cycles.calls, want) {
				t.Fatalf("CheckCycle calls = %#v, want %#v", cycles.calls, want)
			}
		})
	}
}

// TestStartWaitAfterCancel checks that a cancelled wait on the same
// counterpart does not make the same wait: a new record is written after a
// cycle check and the cancelled one stays.
func TestStartWaitAfterCancel(t *testing.T) {
	build := waitBook(cancelledWaitUX)
	b := build()
	cycles := &fakeCycles{}
	in := waitInput(testControl, "waits for unit-10 again")
	w, err := (&startWait{in: in, derivation: &fakeDerivation{}, cycles: cycles}).Apply(b, testEnv())
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	want := model.Writes{By: in.By, Constraints: []ledger.ConstraintRecord{{
		Key: keyUX, Reason: in.By.Reason, RegisteredAt: testNow, RegisteredBy: testControl,
	}}}
	if !reflect.DeepEqual(w, want) {
		t.Fatalf("Writes = %#v, want %#v", w, want)
	}
	if len(cycles.calls) != 1 {
		t.Fatalf("CheckCycle called %d times, want 1", len(cycles.calls))
	}
	sameBook(t, b, build)
}

// TestCancelWait checks that cancelling the live wait writes its removal, also
// when the unit has ended, and that cancelling a wait already cancelled writes
// nothing.
func TestCancelWait(t *testing.T) {
	in := waitInput(testControl, "the review of unit-10 is no longer needed")
	removal := model.Writes{By: in.By, ConstraintRemovals: []model.ConstraintRemoval{{
		Key: keyUX, Removal: ledger.Removal{At: testNow, By: testControl, Reason: in.By.Reason},
	}}}
	for _, tc := range []struct {
		name string
		add  func(*bookBuilder)
		want model.Writes
	}{
		{"live wait", liveWaitUX, removal},
		{"cancelled only", cancelledWaitUX, model.Writes{}},
		{"registered again after a cancel", func(f *bookBuilder) { cancelledWaitUX(f); liveWaitUX(f) }, removal},
		{"unit ended", func(f *bookBuilder) { liveWaitUX(f); f.event(unitU, ledger.Cancelled{}) }, removal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			build := waitBook(tc.add)
			b := build()
			w, err := (&cancelWait{in: in}).Apply(b, testEnv())
			if err != nil {
				t.Fatalf("Apply: %v", err)
			}
			if !reflect.DeepEqual(w, tc.want) {
				t.Fatalf("Writes = %#v, want %#v", w, tc.want)
			}
			sameBook(t, b, build)
		})
	}
}

// TestCancelWaitRejects checks each refusal of CancelWait, its recoverability,
// and that of two defects the earlier check reports.
func TestCancelWaitRejects(t *testing.T) {
	valid := waitInput(testEngine, "unit-10 was cancelled")
	noWait := &ledger.NotFoundError{Kind: ledger.RecordKindConstraint, ID: "unit-9/unit-10"}
	causeMissing := &ledger.TargetNotFoundError{Role: ledger.TargetRoleCause, Kind: ledger.RecordKindEvent, ID: "event-10"}
	badText := &ledger.TextError{Field: "By.Reason", Problem: ledger.TextProblemNotOneLine}
	for _, tc := range []struct {
		name    string
		add     func(*bookBuilder)
		changes []func(*ledger.WaitInput)
		want    error
	}{
		{"control registrant without control", liveWaitUX, changes(registrant(ledger.Registrant{Kind: ledger.RegistrantKindControl})), ledger.ErrForm},
		{"blank reason", liveWaitUX, changes(blankReason), ledger.ErrForm},
		{"unit missing", liveWaitUX, changes(noUnit), &ledger.NotFoundError{Kind: ledger.RecordKindItem, ID: "unit-77"}},
		{"no wait", nil, nil, noWait},
		{"only a dependency", func(f *bookBuilder) {
			f.constraint(ledger.ConstraintKey{
				Kind: ledger.ConstraintDependency, Waiting: unitU, Counterpart: unitX,
				Until: ledger.UntilLanded, Blocks: ledger.BlocksStart,
			}, "needs unit-10", false)
		}, nil, noWait},
		{"a wait on another counterpart", func(f *bookBuilder) {
			f.constraint(ledger.ConstraintKey{Kind: ledger.ConstraintWait, Waiting: unitU, Counterpart: "unit-12"}, "waits", false)
		}, nil, noWait},
		{"cause missing", liveWaitUX, changes(noCause), causeMissing},
		{"reason on two lines", liveWaitUX, changes(twoLines), badText},
		{"blank reason before missing wait", nil, changes(blankReason), ledger.ErrForm},
		{"missing unit before missing cause", liveWaitUX, changes(noUnit, noCause), &ledger.NotFoundError{Kind: ledger.RecordKindItem, ID: "unit-77"}},
		{"missing wait before missing cause", nil, changes(noCause), noWait},
		{"missing cause before bad text", liveWaitUX, changes(noCause, twoLines), causeMissing},
		{"bad text before cancelled again", cancelledWaitUX, changes(twoLines), badText},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, err := (&cancelWait{in: changed(valid, tc.changes...)}).Apply(waitBook(tc.add)(), testEnv())
			assertError(t, err, tc.want)
			if !reflect.DeepEqual(w, model.Writes{}) {
				t.Fatalf("a refused call wrote %#v", w)
			}
		})
	}
}

// TestWaitScope checks that both wait mutations name the unit and the
// counterpart with the closure and the cause's record, and that only StartWait
// adds the open graph.
func TestWaitScope(t *testing.T) {
	caused := func(c ledger.Cause) ledger.WaitInput {
		return changed(waitInput(testEngine, "waits"), func(in *ledger.WaitInput) { in.By.Cause = c })
	}
	both := []ids.ItemID{unitU, unitX}
	for _, tc := range []struct {
		name string
		m    model.Mutation
		want model.Scope
	}{
		{"start", &startWait{in: waitInput(testEngine, "waits")}, model.Scope{Items: both, Closure: true, OpenGraph: true}},
		{
			"start caused by an event", &startWait{in: caused(ledger.Cause{Kind: ledger.CauseKindEvent, Event: "event-10"})},
			model.Scope{Items: both, Closure: true, OpenGraph: true, Events: []ids.EventID{"event-10"}},
		},
		{
			"start caused by a run", &startWait{in: caused(ledger.Cause{Kind: ledger.CauseKindRun, Run: "run-7"})},
			model.Scope{Items: both, Closure: true, OpenGraph: true},
		},
		{"cancel", &cancelWait{in: waitInput(testEngine, "done")}, model.Scope{Items: both, Closure: true}},
		{
			"cancel caused by a decision", &cancelWait{in: caused(ledger.Cause{Kind: ledger.CauseKindDecision, Decision: "decision-12"})},
			model.Scope{Items: both, Closure: true, Decisions: []ids.DecisionID{"decision-12"}},
		},
		{
			"cancel caused by a pending item", &cancelWait{in: caused(ledger.Cause{Kind: ledger.CauseKindPending, Pending: "pending-9"})},
			model.Scope{Items: both, Closure: true, Pendings: []ids.PendingID{"pending-9"}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.m.Scope(); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("Scope = %#v, want %#v", got, tc.want)
			}
		})
	}
}

func changes(c ...func(*ledger.WaitInput)) []func(*ledger.WaitInput) { return c }
