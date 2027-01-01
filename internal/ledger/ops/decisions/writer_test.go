package decisions

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

type ctxKey struct{}

// fakeRunner runs a mutation on book with testEnv, as the pipeline does,
// and reports changed as the items the write changed. It fails with err when
// that is set.
type fakeRunner struct {
	book    *model.Book
	changed []ids.ItemID
	err     error

	ctx   context.Context
	tx    *gorm.DB
	calls int
}

func (r *fakeRunner) Run(ctx context.Context, tx *gorm.DB, m model.Mutation) (model.Applied, error) {
	r.ctx, r.tx = ctx, tx
	r.calls++
	if r.err != nil {
		return model.Applied{}, r.err
	}
	w, err := m.Apply(r.book, testEnv())
	if err != nil {
		return model.Applied{}, err
	}
	applied := model.Applied{Writes: w}
	rest := w
	rest.By, rest.Duplicate = ledger.By{}, ledger.RecordRef{}
	if !reflect.ValueOf(rest).IsZero() {
		applied.Changes = []ledger.Change{{}}
		applied.Changed = r.changed
	}
	return applied, nil
}

// newWriter returns a Writer over a fakeRunner on f's Book.
func newWriter(t *testing.T, f *bookBuilder, changed ...ids.ItemID) (*Writer, *fakeRunner) {
	t.Helper()
	r := &fakeRunner{book: f.book, changed: changed}
	w, err := New(Config{Runner: r})
	if err != nil {
		t.Fatalf("New() = %v", err)
	}
	return w, r
}

var (
	testCtx = context.WithValue(context.Background(), ctxKey{}, "marker")
	testTx  = &gorm.DB{}
)

// TestNewRequiresRunner checks that a Config without a Runner is refused.
func TestNewRequiresRunner(t *testing.T) {
	if w, err := New(Config{}); err == nil || w != nil {
		t.Errorf("New(Config{}) = %v, %v; want nil and an error", w, err)
	}
}

// TestWriterDecisionResult checks that a new decision returns the identifier
// of its record and the items the runner reports.
func TestWriterDecisionResult(t *testing.T) {
	w, r := newWriter(t, decisionBook(), "item-u")
	got, err := w.RecordDecision(testCtx, testTx, sessionDecision())
	want := ledger.DecisionResult{Decision: "decision-9999", Changed: []ids.ItemID{"item-u"}}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("RecordDecision() = %+v, %v; want %+v", got, err, want)
	}
	if r.ctx != testCtx || r.tx != testTx || r.calls != 1 {
		t.Errorf("runner got ctx %v, tx %p, %d calls; want the caller's ctx and tx, one call", r.ctx, r.tx, r.calls)
	}

	in := sessionDecision()
	in.Item = ""
	w, _ = newWriter(t, decisionBook())
	got, err = w.RecordDecision(testCtx, testTx, in)
	if err != nil || got.Decision != "decision-9999" || got.Duplicate || len(got.Changed) != 0 {
		t.Errorf("RecordDecision(project only) = %+v, %v; want a new decision and no changed item", got, err)
	}
}

// TestWriterDecisionDuplicate checks that a repeated session decision
// returns the earlier identifier, is marked a duplicate and changes nothing.
func TestWriterDecisionDuplicate(t *testing.T) {
	f := decisionBook()
	earlier := asRecord(sessionDecision())
	earlier.By.Registrant = testRun
	f.decision("decision-e", earlier)
	w, _ := newWriter(t, f, "item-u")
	got, err := w.RecordDecision(testCtx, testTx, sessionDecision())
	want := ledger.DecisionResult{Decision: "decision-e", Duplicate: true}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("RecordDecision() = %+v, %v; want %+v", got, err, want)
	}
}

// TestWriterOutcomeApplied checks, for each method that returns an Outcome,
// that a change gives Applied and the runner's items, and that a call that
// changes nothing gives neither.
func TestWriterOutcomeApplied(t *testing.T) {
	answered := ledger.PendingAnswerInput{Pending: "pending-d", Text: earlierAnswer.Text, By: ledger.By{Registrant: testControl}}
	deletedBook := func() *bookBuilder {
		f := amendBook()
		events := f.book.Events["item-w"]
		for i := range events {
			if events[i].ID == workDone {
				events[i].Deleted = &ledger.Deletion{At: testNow, By: testControl, Reason: "earlier"}
			}
		}
		return f
	}
	sameChoice := "origin/main"
	cases := []struct {
		name   string
		book   func() *bookBuilder
		change func(*Writer) (ledger.Outcome, error)
		none   func(*Writer) (ledger.Outcome, error)
	}{
		{
			name: "note", book: pendingBook,
			change: func(w *Writer) (ledger.Outcome, error) {
				return w.NotePending(testCtx, testTx, ledger.PendingNoteInput{Pending: "pending-n", Text: "Asked again.", By: ledger.By{Registrant: testEngine}})
			},
		},
		{
			name: "answer", book: pendingBook,
			change: func(w *Writer) (ledger.Outcome, error) {
				return w.AnswerPending(testCtx, testTx, ledger.PendingAnswerInput{Pending: "pending-n", Text: "origin/main", By: ledger.By{Registrant: testControl}})
			},
			none: func(w *Writer) (ledger.Outcome, error) { return w.AnswerPending(testCtx, testTx, answered) },
		},
		{
			name: "withdraw", book: pendingBook,
			change: func(w *Writer) (ledger.Outcome, error) {
				return w.WithdrawPending(testCtx, testTx, ledger.PendingWithdrawInput{Pending: "pending-n", By: ledger.By{Registrant: testEngine, Reason: "moot"}})
			},
			none: func(w *Writer) (ledger.Outcome, error) {
				return w.WithdrawPending(testCtx, testTx, ledger.PendingWithdrawInput{Pending: "pending-w", By: ledger.By{Registrant: testEngine, Reason: "moot"}})
			},
		},
		{
			name: "correct", book: amendBook,
			change: func(w *Writer) (ledger.Outcome, error) {
				c := ledger.DecisionFix{Choice: new("a shared kit")}
				return w.Correct(testCtx, testTx, ledger.CorrectionInput{Decision: "decision-u", DecisionFix: &c, By: fixBy})
			},
			none: func(w *Writer) (ledger.Outcome, error) {
				c := ledger.DecisionFix{Choice: &sameChoice}
				return w.Correct(testCtx, testTx, ledger.CorrectionInput{Decision: "decision-u", DecisionFix: &c, By: fixBy})
			},
		},
		{
			name: "delete", book: deletedBook,
			change: func(w *Writer) (ledger.Outcome, error) {
				return w.DeleteEvent(testCtx, testTx, ledger.DeleteInput{Event: workStarted, By: fixBy})
			},
			none: func(w *Writer) (ledger.Outcome, error) {
				return w.DeleteEvent(testCtx, testTx, ledger.DeleteInput{Event: workDone, By: fixBy})
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			w, _ := newWriter(t, c.book(), "item-u")
			got, err := c.change(w)
			if want := (ledger.Outcome{Applied: true, Changed: []ids.ItemID{"item-u"}}); err != nil || !reflect.DeepEqual(got, want) {
				t.Errorf("a change gave %+v, %v; want %+v", got, err, want)
			}
			if c.none == nil {
				return
			}
			w, _ = newWriter(t, c.book(), "item-u")
			if got, err := c.none(w); err != nil || got.Applied || len(got.Changed) != 0 {
				t.Errorf("no change gave %+v, %v; want Applied false and no items", got, err)
			}
		})
	}
}

// TestWriterChangedItems checks that each of the seven methods returns
// exactly the items the runner reports, the same list each time, and none
// when the runner reports none.
func TestWriterChangedItems(t *testing.T) {
	items := []ids.ItemID{"item-u", "item-w"}
	calls := map[string]func(*Writer) ([]ids.ItemID, error){
		"RecordDecision": func(w *Writer) ([]ids.ItemID, error) {
			in := sessionDecision()
			in.Question = "Another question?"
			r, err := w.RecordDecision(testCtx, testTx, in)
			return r.Changed, err
		},
		"RaisePending": func(w *Writer) ([]ids.ItemID, error) {
			r, err := w.RaisePending(testCtx, testTx, itemPending())
			return r.Changed, err
		},
		"NotePending": func(w *Writer) ([]ids.ItemID, error) {
			r, err := w.NotePending(testCtx, testTx, ledger.PendingNoteInput{Pending: "pending-n", Text: "Asked again.", By: ledger.By{Registrant: testEngine}})
			return r.Changed, err
		},
		"AnswerPending": func(w *Writer) ([]ids.ItemID, error) {
			r, err := w.AnswerPending(testCtx, testTx, ledger.PendingAnswerInput{Pending: "pending-n", Text: "origin/main", By: ledger.By{Registrant: testControl}})
			return r.Changed, err
		},
		"WithdrawPending": func(w *Writer) ([]ids.ItemID, error) {
			r, err := w.WithdrawPending(testCtx, testTx, ledger.PendingWithdrawInput{Pending: "pending-n", By: ledger.By{Registrant: testEngine, Reason: "moot"}})
			return r.Changed, err
		},
		"Correct": func(w *Writer) ([]ids.ItemID, error) {
			c := ledger.DecisionFix{Choice: new("a shared kit")}
			r, err := w.Correct(testCtx, testTx, ledger.CorrectionInput{Decision: "decision-u", DecisionFix: &c, By: fixBy})
			return r.Changed, err
		},
		"DeleteEvent": func(w *Writer) ([]ids.ItemID, error) {
			r, err := w.DeleteEvent(testCtx, testTx, ledger.DeleteInput{Event: workStarted, By: fixBy})
			return r.Changed, err
		},
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			w, _ := newWriter(t, amendBook(), items...)
			if got, err := call(w); err != nil || !reflect.DeepEqual(got, items) {
				t.Errorf("Changed = %v, %v; want %v", got, err, items)
			}
			w, _ = newWriter(t, amendBook())
			if got, err := call(w); err != nil || len(got) != 0 {
				t.Errorf("Changed = %v, %v; want none", got, err)
			}
		})
	}
}

// TestWriterPassesErrors checks that an error of the runner reaches the
// caller as the same value, classified as before, and that every method
// returns it with a zero result.
func TestWriterPassesErrors(t *testing.T) {
	errs := []error{
		&ledger.AnsweredError{Existing: ledger.PendingAnswer{Text: "origin/main"}},
		&ledger.DeleteRefusedError{Refusal: ledger.DeleteRefusalCreation},
		&ledger.TextError{Field: "By.Reason", Limit: 200},
		&ledger.NotFoundError{Kind: ledger.RecordKindEvent, ID: "event-x"},
		errors.New("the store is down"),
	}
	for _, want := range errs {
		w, _ := newWriter(t, amendBook())
		w.runner.(*fakeRunner).err = want
		check := func(name string, got error, zero bool) {
			if !errors.Is(got, want) || ledger.IsRecoverable(got) != ledger.IsRecoverable(want) {
				t.Errorf("%T via %s = %v; want the same value", want, name, got)
			}
			if !zero {
				t.Errorf("%T via %s: result is not zero", want, name)
			}
		}
		d, err := w.RecordDecision(testCtx, testTx, sessionDecision())
		check("RecordDecision", err, reflect.DeepEqual(d, ledger.DecisionResult{}))
		p, err := w.RaisePending(testCtx, testTx, itemPending())
		check("RaisePending", err, reflect.DeepEqual(p, ledger.PendingResult{}))
		var o [5]ledger.Outcome
		var errs [5]error
		o[0], errs[0] = w.NotePending(testCtx, testTx, ledger.PendingNoteInput{})
		o[1], errs[1] = w.AnswerPending(testCtx, testTx, ledger.PendingAnswerInput{})
		o[2], errs[2] = w.WithdrawPending(testCtx, testTx, ledger.PendingWithdrawInput{})
		o[3], errs[3] = w.Correct(testCtx, testTx, ledger.CorrectionInput{})
		o[4], errs[4] = w.DeleteEvent(testCtx, testTx, ledger.DeleteInput{})
		for i, name := range []string{"NotePending", "AnswerPending", "WithdrawPending", "Correct", "DeleteEvent"} {
			check(name, errs[i], reflect.DeepEqual(o[i], ledger.Outcome{}))
		}
	}
}

// TestWriterPassesMutationErrors checks that an error of a rule, found while
// the runner applies the mutation, reaches the caller unchanged.
func TestWriterPassesMutationErrors(t *testing.T) {
	w, _ := newWriter(t, pendingBook())
	_, err := w.AnswerPending(testCtx, testTx, ledger.PendingAnswerInput{Pending: "pending-d", Text: "another", By: ledger.By{Registrant: testControl}})
	var answered *ledger.AnsweredError
	if !errors.As(err, &answered) || answered.Existing.Text != earlierAnswer.Text || !ledger.IsRecoverable(err) {
		t.Errorf("AnswerPending() = %v; want *AnsweredError holding the earlier answer", err)
	}
	_, err = w.DeleteEvent(testCtx, testTx, ledger.DeleteInput{Event: "item-x/e1", By: fixBy})
	var missing *ledger.NotFoundError
	if !errors.As(err, &missing) || ledger.IsRecoverable(err) {
		t.Errorf("DeleteEvent() = %v; want *NotFoundError, not recoverable", err)
	}
}
