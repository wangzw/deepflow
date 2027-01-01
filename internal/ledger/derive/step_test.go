package derive

import (
	"errors"
	"reflect"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// fakeMutation returns fixed writes or a fixed error and keeps the
// environment it was given.
type fakeMutation struct {
	w   model.Writes
	err error
	env model.Env
}

func (m *fakeMutation) Scope() model.Scope { return model.Scope{Closure: true} }

func (m *fakeMutation) Apply(_ *model.Book, env model.Env) (model.Writes, error) {
	m.env = env
	return m.w, m.err
}

// TestStepComposes checks that Step returns the mutation's writes with the
// Book, changes and changed items they give, returns the mutation's error
// unchanged and gives no change for a duplicate.
func TestStepComposes(t *testing.T) {
	f := newFixture()
	task := f.task("task-t")
	a, b := f.unit("unit-a", task), f.unit("unit-b", task)
	k := f.constraint(dependency(a, b, ledger.UntilLanded, ledger.BlocksStart), "needs b")
	book := f.book
	w, cancel := f.eventWrite(book, b, ledger.Cancelled{})
	env := model.Env{Now: cancel.At}

	m := &fakeMutation{w: w}
	got, err := Step(book, m, env)
	if err != nil {
		t.Fatalf("Step: %v", err)
	}
	after, err := Apply(book, w)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	want := Result{Writes: w, After: after, Changed: []ids.ItemID{b}, Changes: []ledger.Change{
		eventChange(fixtureProject, cancel), valueChange(fixtureProject, ledger.ChangeConstraintNeverMet, k, &cancel),
	}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Step gives %+v\nwant %+v", got, want)
	}
	if !reflect.DeepEqual(m.env, env) {
		t.Errorf("the mutation got env %+v; want %+v", m.env, env)
	}

	cycle := &ledger.CycleError{Items: []ids.ItemID{a, b}}
	got, err = Step(book, &fakeMutation{w: w, err: cycle}, env)
	if e, ok := errors.AsType[*ledger.CycleError](err); !ok || e != cycle || errors.Unwrap(err) != nil ||
		!ledger.IsRecoverable(err) || !reflect.DeepEqual(got, Result{}) {
		t.Errorf("Step of a failing mutation gives %+v, %v; want a zero Result and the mutation's error", got, err)
	}

	lost := model.Writes{Deletions: []model.EventDeletion{{Event: "event-lost"}}}
	if got, err = Step(book, &fakeMutation{w: lost}, env); !errors.Is(err, ErrIncomplete) || !reflect.DeepEqual(got, Result{}) {
		t.Errorf("Step of a write the Book cannot take gives %+v, %v; want a zero Result and ErrIncomplete", got, err)
	}

	dup := w
	dup.Duplicate = ledger.RecordRef{Kind: ledger.RecordKindEvent, ID: "event-1"}
	got, err = Step(book, &fakeMutation{w: dup}, env)
	if err != nil || !reflect.DeepEqual(got, Result{Writes: dup, After: book}) {
		t.Errorf("Step of a duplicate gives %+v, %v; want its writes, the same Book and no change", got, err)
	}
}
