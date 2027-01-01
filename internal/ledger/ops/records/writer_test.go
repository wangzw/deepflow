package records

import (
	"context"
	"errors"
	"go/parser"
	"go/token"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// The nine methods of ledger.Writer this package implements.
var _ interface {
	StartWait(context.Context, *gorm.DB, ledger.WaitInput) (ledger.Outcome, error)
	CancelWait(context.Context, *gorm.DB, ledger.WaitInput) (ledger.Outcome, error)
	PlaceHold(context.Context, *gorm.DB, ledger.HoldInput) (ledger.HoldResult, error)
	UpdateHold(context.Context, *gorm.DB, ledger.HoldUpdateInput) (ledger.Outcome, error)
	ReleaseHold(context.Context, *gorm.DB, ledger.HoldReleaseInput) (ledger.Outcome, error)
	RegisterPlanVersion(context.Context, *gorm.DB, ledger.PlanVersionInput) (ledger.PlanVersionResult, error)
	RegisterSubmission(context.Context, *gorm.DB, ledger.SubmissionInput) (ledger.SubmissionResult, error)
	RepointSubmission(context.Context, *gorm.DB, ledger.RepointInput) (ledger.Outcome, error)
	RecordSize(context.Context, *gorm.DB, ledger.SizeInput) (ledger.Outcome, error)
} = (*Writer)(nil)

// TestWriterSignatures is the compile-time assertion above; it fails to build
// when a method signature differs from ledger.Writer's.
func TestWriterSignatures(t *testing.T) {
	if reflect.TypeFor[*Writer]().NumMethod() != 9 {
		t.Fatalf("Writer has %d methods, want 9", reflect.TypeFor[*Writer]().NumMethod())
	}
}

// scriptRunner runs a mutation on a fresh Book and answers like the Runner
// does: one change when the mutation wrote anything, and changed as the
// changed items then. A set err is returned instead.
type scriptRunner struct {
	book    func() *model.Book
	changed []ids.ItemID
	err     error
	applied model.Applied
}

func (r *scriptRunner) Run(_ context.Context, _ *gorm.DB, m model.Mutation) (model.Applied, error) {
	if r.err != nil {
		return model.Applied{}, r.err
	}
	w, err := m.Apply(r.book(), testEnv())
	if err != nil {
		return model.Applied{}, err
	}
	a := model.Applied{Writes: w}
	if w.By = (ledger.By{}); !reflect.DeepEqual(w, model.Writes{}) {
		a.Changes = []ledger.Change{{}}
		a.Changed = r.changed
	}
	r.applied = a
	return a, nil
}

// writerOn returns a Writer whose Runner works on book, with cycles and the
// derivation of the Book's plan versions.
func writerOn(t *testing.T, book func() *model.Book, cycles Cycles, changed ...ids.ItemID) (*Writer, *scriptRunner) {
	t.Helper()
	r := &scriptRunner{book: book, changed: changed}
	w, err := New(Config{Runner: r, Derivation: bookDerivation(book()), Cycles: cycles})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return w, r
}

var changedItems = []ids.ItemID{"unit-10", "unit-9"}

// TestWriterMapsResults checks that each method turns what the Runner applied
// into its result: Applied and Changed of an Outcome, the identifiers the
// writes hold in the other results.
func TestWriterMapsResults(t *testing.T) {
	ctx := context.Background()
	by := ledger.By{Registrant: testEngine, Reason: "because"}
	outcomes := []struct {
		name string
		book func() *model.Book
		call func(*Writer) (ledger.Outcome, error)
	}{
		{"StartWait", waitBook(nil), func(w *Writer) (ledger.Outcome, error) {
			return w.StartWait(ctx, nil, waitInput(testEngine, "waits for unit-10"))
		}},
		{"CancelWait", waitBook(liveWaitUX), func(w *Writer) (ledger.Outcome, error) {
			return w.CancelWait(ctx, nil, waitInput(testEngine, "no longer needed"))
		}},
		{"UpdateHold", holdBook(nil), func(w *Writer) (ledger.Outcome, error) {
			return w.UpdateHold(ctx, nil, ledger.HoldUpdateInput{Hold: holdLive, Awaiting: ledger.HoldAwaiting{Pending: pendingNew}, By: by})
		}},
		{"ReleaseHold", holdBook(nil), func(w *Writer) (ledger.Outcome, error) {
			return w.ReleaseHold(ctx, nil, ledger.HoldReleaseInput{Hold: holdLive, By: by})
		}},
		{"RepointSubmission", submissionBook(nil), func(w *Writer) (ledger.Outcome, error) {
			return w.RepointSubmission(ctx, nil, repointInput())
		}},
		{"RecordSize", sizeBook(nil), func(w *Writer) (ledger.Outcome, error) {
			return w.RecordSize(ctx, nil, sizeInput())
		}},
	}
	for _, tc := range outcomes {
		t.Run(tc.name, func(t *testing.T) {
			w, _ := writerOn(t, tc.book, &fakeCycles{}, changedItems...)
			got, err := tc.call(w)
			if err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			if want := (ledger.Outcome{Applied: true, Changed: changedItems}); !reflect.DeepEqual(got, want) {
				t.Fatalf("Outcome = %#v, want %#v", got, want)
			}
		})
	}

	t.Run("PlaceHold", func(t *testing.T) {
		w, _ := writerOn(t, holdBook(nil), &fakeCycles{}, changedItems...)
		got, err := w.PlaceHold(ctx, nil, placeInput())
		if err != nil {
			t.Fatalf("PlaceHold: %v", err)
		}
		if want := (ledger.HoldResult{Hold: "hold-8", Changed: changedItems}); !reflect.DeepEqual(got, want) {
			t.Fatalf("HoldResult = %#v, want %#v", got, want)
		}
	})
	t.Run("RegisterPlanVersion", func(t *testing.T) {
		w, r := writerOn(t, planBook(nil), &fakeCycles{}, changedItems...)
		got, err := w.RegisterPlanVersion(ctx, nil, planInput())
		if err != nil {
			t.Fatalf("RegisterPlanVersion: %v", err)
		}
		if want := (ledger.PlanVersionResult{Version: 1, Event: "event-8", Changed: changedItems}); !reflect.DeepEqual(got, want) {
			t.Fatalf("PlanVersionResult = %#v, want %#v", got, want)
		}
		if len(r.applied.Writes.Events) != 1 || r.applied.Writes.Events[0].ID != got.Event {
			t.Fatalf("Event %q is not the one written: %#v", got.Event, r.applied.Writes.Events)
		}
	})
	t.Run("RegisterSubmission", func(t *testing.T) {
		w, r := writerOn(t, submissionBook(nil), &fakeCycles{}, changedItems...)
		got, err := w.RegisterSubmission(ctx, nil, submissionInput())
		if err != nil {
			t.Fatalf("RegisterSubmission: %v", err)
		}
		wr := r.applied.Writes
		if len(wr.Submissions) != 1 || len(wr.Events) != 1 {
			t.Fatalf("Writes = %#v, want one submission and one event", wr)
		}
		want := ledger.SubmissionResult{Submission: wr.Submissions[0].ID, Event: wr.Events[0].ID, Changed: changedItems}
		if !reflect.DeepEqual(got, want) || got.Submission == "" || got.Event == "" {
			t.Fatalf("SubmissionResult = %#v, want %#v with both identifiers", got, want)
		}
	})
}

// TestWriterPassesErrors checks that an error of the Runner and an error of
// the mutation come back as they are, a recoverable one still recoverable,
// with the zero result.
func TestWriterPassesErrors(t *testing.T) {
	ctx := context.Background()
	sentinel := errors.New("the database is gone")

	w, r := writerOn(t, waitBook(nil), &fakeCycles{})
	r.err = sentinel
	if out, err := w.StartWait(ctx, nil, waitInput(testEngine, "r")); !errors.Is(err, sentinel) || !reflect.DeepEqual(out, ledger.Outcome{}) {
		t.Fatalf("StartWait = %#v, %v; want the Runner's error and no outcome", out, err)
	}
	if res, err := w.PlaceHold(ctx, nil, placeInput()); !errors.Is(err, sentinel) || !reflect.DeepEqual(res, ledger.HoldResult{}) {
		t.Fatalf("PlaceHold = %#v, %v; want the Runner's error and no result", res, err)
	}
	if res, err := w.RegisterPlanVersion(ctx, nil, planInput()); !errors.Is(err, sentinel) || !reflect.DeepEqual(res, ledger.PlanVersionResult{}) {
		t.Fatalf("RegisterPlanVersion = %#v, %v; want the Runner's error and no result", res, err)
	}
	if res, err := w.RegisterSubmission(ctx, nil, submissionInput()); !errors.Is(err, sentinel) || !reflect.DeepEqual(res, ledger.SubmissionResult{}) {
		t.Fatalf("RegisterSubmission = %#v, %v; want the Runner's error and no result", res, err)
	}

	cycle := &ledger.CycleError{Items: []ids.ItemID{unitX, unitU}}
	w, _ = writerOn(t, waitBook(nil), &fakeCycles{err: cycle})
	if _, err := w.StartWait(ctx, nil, waitInput(testEngine, "waits for unit-10")); !errors.Is(err, cycle) || !ledger.IsRecoverable(err) {
		t.Fatalf("StartWait = %v, want the cycle error, recoverable", err)
	}

	w, _ = writerOn(t, holdBook(nil), &fakeCycles{})
	_, err := w.PlaceHold(ctx, nil, edited(placeInput(), func(in *ledger.HoldInput) { in.Reason = " " }))
	if !errors.Is(err, ledger.ErrForm) || ledger.IsRecoverable(err) {
		t.Fatalf("PlaceHold with a blank reason = %v, want ErrForm, not recoverable", err)
	}
	_, err = w.ReleaseHold(ctx, nil, ledger.HoldReleaseInput{Hold: holdLive, By: ledger.By{
		Registrant: testEngine, Reason: "settled", Cause: ledger.Cause{Kind: ledger.CauseKindEvent, Event: "event-99"},
	}})
	if _, ok := errors.AsType[*ledger.TargetNotFoundError](err); !ok || !ledger.IsRecoverable(err) {
		t.Fatalf("ReleaseHold with a missing cause = %v, want *TargetNotFoundError, recoverable", err)
	}
}

// TestWriterNothingChanged checks that a call that writes nothing gives
// Applied false and no changed items.
func TestWriterNothingChanged(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		book func() *model.Book
		call func(*Writer) (ledger.Outcome, error)
	}{
		{"CancelWait cancelled", waitBook(cancelledWaitUX), func(w *Writer) (ledger.Outcome, error) {
			return w.CancelWait(ctx, nil, waitInput(testEngine, "no longer needed"))
		}},
		{"UpdateHold same", holdBook(nil), func(w *Writer) (ledger.Outcome, error) {
			return w.UpdateHold(ctx, nil, ledger.HoldUpdateInput{Hold: holdLive, Awaiting: ledger.HoldAwaiting{Pending: pendingOld}, By: ledger.By{Registrant: testEngine}})
		}},
		{"ReleaseHold released", holdBook(nil), func(w *Writer) (ledger.Outcome, error) {
			return w.ReleaseHold(ctx, nil, ledger.HoldReleaseInput{Hold: holdReleased, By: ledger.By{Registrant: testEngine, Reason: "settled"}})
		}},
		{"RepointSubmission same", submissionBook(nil), func(w *Writer) (ledger.Outcome, error) {
			in := repointInput()
			in.PlanVersion = repointCurrent(t)
			return w.RepointSubmission(ctx, nil, in)
		}},
		{"RecordSize same", sizeBook(nil), func(w *Writer) (ledger.Outcome, error) {
			return w.RecordSize(ctx, nil, edited(sizeInput(), func(in *ledger.SizeInput) { in.Event = landedWithSize }))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, _ := writerOn(t, tc.book, &fakeCycles{}, changedItems...)
			got, err := tc.call(w)
			if err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			if got.Applied || len(got.Changed) != 0 {
				t.Fatalf("Outcome = %#v, want Applied false and no Changed", got)
			}
		})
	}
}

// fixedRunner answers every Run with applied.
type fixedRunner struct{ applied model.Applied }

func (r *fixedRunner) Run(context.Context, *gorm.DB, model.Mutation) (model.Applied, error) {
	return r.applied, nil
}

// TestWriterAppliedFollowsChanges checks that Applied is decided by the
// changes appended, not by the items changed.
func TestWriterAppliedFollowsChanges(t *testing.T) {
	r := &fixedRunner{applied: model.Applied{Changed: changedItems}}
	w, err := New(Config{Runner: r, Derivation: &fakeDerivation{}, Cycles: &fakeCycles{}})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	in := ledger.HoldReleaseInput{Hold: holdLive, By: ledger.By{Registrant: testEngine, Reason: "settled"}}
	got, err := w.ReleaseHold(context.Background(), nil, in)
	if err != nil || got.Applied {
		t.Fatalf("no change appended: Outcome = %#v, error %v, want Applied false", got, err)
	}
	r.applied.Changes = []ledger.Change{{}}
	got, err = w.ReleaseHold(context.Background(), nil, in)
	if want := (ledger.Outcome{Applied: true, Changed: changedItems}); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("change appended: Outcome = %#v, error %v, want %#v", got, err, want)
	}
}

// repointCurrent returns the plan version submission-5 points at.
func repointCurrent(t *testing.T) int {
	t.Helper()
	s, ok := submissionBook(nil)().Submissions[submissionS]
	if !ok {
		t.Fatalf("the Book lacks %s", submissionS)
	}
	return s.PlanVersion
}

// TestNewRefusesNil checks that New refuses a Config with a nil member and
// accepts a complete one.
func TestNewRefusesNil(t *testing.T) {
	full := Config{Runner: &scriptRunner{}, Derivation: &fakeDerivation{}, Cycles: &fakeCycles{}}
	if w, err := New(full); err != nil || w == nil {
		t.Fatalf("New(full) = %v, %v", w, err)
	}
	for name, cfg := range map[string]Config{
		"Runner":     edited(full, func(c *Config) { c.Runner = nil }),
		"Derivation": edited(full, func(c *Config) { c.Derivation = nil }),
		"Cycles":     edited(full, func(c *Config) { c.Cycles = nil }),
	} {
		w, err := New(cfg)
		if err == nil || w != nil || !strings.Contains(err.Error(), name) {
			t.Fatalf("New without %s = %v, %v; want an error naming it", name, w, err)
		}
	}
}

// TestPackageImports checks that no file of the package imports another
// write-rule package of internal/ledger/ops.
func TestPackageImports(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil || len(files) == 0 {
		t.Fatalf("Glob = %v, %v", files, err)
	}
	for _, name := range files {
		f, err := parser.ParseFile(token.NewFileSet(), name, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		for _, imp := range f.Imports {
			path, _ := strconv.Unquote(imp.Path.Value)
			if strings.Contains(path, "/internal/ledger/ops") {
				t.Errorf("%s imports %s", name, path)
			}
		}
	}
}
