package items

import (
	"context"
	"errors"
	"go/parser"
	"go/token"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// itemWriter is the four methods of ledger.Writer this package implements.
type itemWriter interface {
	CreateItems(ctx context.Context, tx *gorm.DB, in ledger.CreateInput) (ledger.CreateResult, error)
	RecordEvent(ctx context.Context, tx *gorm.DB, in ledger.EventInput) (ledger.EventResult, error)
	ReportWorkItem(ctx context.Context, tx *gorm.DB, in ledger.WorkItemInput) (ledger.EventResult, error)
	UpdateItem(ctx context.Context, tx *gorm.DB, in ledger.UpdateInput) (ledger.Outcome, error)
}

var (
	_ itemWriter = (*Writer)(nil)
	_ itemWriter = ledger.Writer(nil)
)

// TestWriterSignatures checks that the four methods have the signatures of
// ledger.Writer, as the Writer interface names them.
func TestWriterSignatures(t *testing.T) {
	for _, name := range []string{"CreateItems", "RecordEvent", "ReportWorkItem", "UpdateItem"} {
		want, ok := reflect.TypeFor[ledger.Writer]().MethodByName(name)
		if !ok {
			t.Fatalf("ledger.Writer has no method %s", name)
		}
		got, ok := reflect.TypeFor[*Writer]().MethodByName(name)
		if !ok {
			t.Fatalf("Writer has no method %s", name)
		}
		// The receiver is the first parameter of a method taken from a type.
		if !reflect.DeepEqual(inTypes(got.Type)[1:], inTypes(want.Type)) ||
			!reflect.DeepEqual(outTypes(got.Type), outTypes(want.Type)) {
			t.Errorf("%s has type %v, want %v", name, got.Type, want.Type)
		}
	}
}

func inTypes(t reflect.Type) []reflect.Type {
	var out []reflect.Type
	for i := range t.NumIn() {
		out = append(out, t.In(i))
	}
	return out
}

func outTypes(t reflect.Type) []reflect.Type {
	var out []reflect.Type
	for i := range t.NumOut() {
		out = append(out, t.Out(i))
	}
	return out
}

// writerOn returns a Writer whose Runner runs on b.
func writerOn(b *model.Book, d Derivation, c Cycles) (*Writer, *fakeRunner) {
	r := &fakeRunner{book: b, env: testEnv()}
	w, err := New(Config{Runner: r, Derivation: d, Cycles: c})
	if err != nil {
		panic(err)
	}
	return w, r
}

func TestWriterMapsResults(t *testing.T) {
	ctx := context.Background()

	t.Run("CreateItems", func(t *testing.T) {
		f, d := createBook()
		w, _ := writerOn(f.book, d, &fakeCycles{})
		got, err := w.CreateItems(ctx, nil, batch())
		if err != nil {
			t.Fatal(err)
		}
		if len(got.Items) != 4 || len(got.Changed) != 4 {
			t.Fatalf("result %+v, want 4 items and 4 changed", got)
		}
		for _, ref := range []string{"t1", "u1", "u2", "w1"} {
			if got.Items[ref] == "" || !slices.Contains(got.Changed, got.Items[ref]) {
				t.Errorf("Ref %s maps to %q, changed %v", ref, got.Items[ref], got.Changed)
			}
		}
	})

	t.Run("RecordEvent", func(t *testing.T) {
		f, d := eventBook()
		w, _ := writerOn(f.book, d, &fakeCycles{})
		got, err := w.RecordEvent(ctx, nil, eventOn("unit-b", ledger.Started{}))
		if err != nil {
			t.Fatal(err)
		}
		want := ledger.EventResult{Event: "event-8", Changed: []ids.ItemID{"unit-b"}}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("result %+v, want %+v", got, want)
		}
	})

	t.Run("RecordEvent approved", func(t *testing.T) {
		f, d := eventBook()
		w, _ := writerOn(f.book, d, &fakeCycles{})
		got, err := w.RecordEvent(ctx, nil, eventOn("unit-b", ledger.Approved{Submission: "submission-s"}))
		if err != nil {
			t.Fatal(err)
		}
		want := ledger.EventResult{Event: "event-9", Approval: "approval-8", Changed: []ids.ItemID{"unit-b"}}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("result %+v, want %+v", got, want)
		}
	})

	t.Run("ReportWorkItem", func(t *testing.T) {
		f, d := reportBook()
		w, _ := writerOn(f.book, d, &fakeCycles{})
		got, err := w.ReportWorkItem(ctx, nil, reportOn("work-a", ledger.EventStarted))
		if err != nil {
			t.Fatal(err)
		}
		want := ledger.EventResult{Event: "event-8", Changed: []ids.ItemID{"work-a"}}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("result %+v, want %+v", got, want)
		}
	})

	t.Run("UpdateItem", func(t *testing.T) {
		b := updateBook()
		w, _ := writerOn(b, &fakeDerivation{}, &fakeCycles{})
		got, err := w.UpdateItem(ctx, nil, ledger.UpdateInput{Item: "work-a", Title: ptr("Another title"), By: engineBy})
		if err != nil {
			t.Fatal(err)
		}
		want := ledger.Outcome{Applied: true, Changed: []ids.ItemID{"work-a"}}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("outcome %+v, want %+v", got, want)
		}
	})
}

func TestWriterPassesErrors(t *testing.T) {
	ctx := context.Background()
	f, d := eventBook()
	sentinel := errors.New("runner failed")
	textErr := &ledger.TextError{Field: "CreateInput.Tasks[0].Title"}
	cycleErr := &ledger.CycleError{Items: []ids.ItemID{"unit-b", "unit-y"}}

	t.Run("runner error", func(t *testing.T) {
		w, r := writerOn(f.book, d, &fakeCycles{})
		r.err = sentinel
		calls := []func() error{
			func() error { _, err := w.CreateItems(ctx, nil, batch()); return err },
			func() error { _, err := w.RecordEvent(ctx, nil, eventOn("unit-b", ledger.Started{})); return err },
			func() error {
				_, err := w.ReportWorkItem(ctx, nil, reportOn("work-a", ledger.EventStarted))
				return err
			},
			func() error {
				_, err := w.UpdateItem(ctx, nil, ledger.UpdateInput{Item: "work-a", Title: ptr("x"), By: engineBy})
				return err
			},
		}
		for i, call := range calls {
			if err := call(); !errors.Is(err, sentinel) {
				t.Errorf("method %d returned %v, want the Runner's error", i, err)
			}
		}
	})

	t.Run("recoverable runner error", func(t *testing.T) {
		w, r := writerOn(f.book, d, &fakeCycles{})
		r.err = textErr
		_, err := w.RecordEvent(ctx, nil, eventOn("unit-b", ledger.Started{}))
		if !errors.Is(err, textErr) || !ledger.IsRecoverable(err) {
			t.Errorf("error %v, want the same *TextError, recoverable", err)
		}
	})

	t.Run("mutation errors", func(t *testing.T) {
		w, _ := writerOn(updateBook(), &fakeDerivation{}, &fakeCycles{err: cycleErr})
		_, err := w.UpdateItem(ctx, nil, ledger.UpdateInput{
			Item: "unit-b", AddDependencies: specs(spec("unit-e", ledger.UntilLanded, ledger.BlocksStart)), By: engineBy,
		})
		if !errors.Is(err, cycleErr) {
			t.Errorf("error %v, want the cycle error", err)
		}
		if !ledger.IsRecoverable(err) {
			t.Errorf("error %v is not recoverable", err)
		}

		_, err = w.UpdateItem(ctx, nil, ledger.UpdateInput{Item: "item-gone", Title: ptr("x"), By: engineBy})
		if _, ok := errors.AsType[*ledger.NotFoundError](err); !ok || ledger.IsRecoverable(err) {
			t.Errorf("error %v, want a *NotFoundError that is not recoverable", err)
		}

		_, err = w.RecordEvent(ctx, nil, eventOn("unit-b", ledger.Created{}))
		if !errors.Is(err, ledger.ErrForm) {
			t.Errorf("error %v, want ErrForm", err)
		}
	})
}

func TestWriterNothingChanged(t *testing.T) {
	b := updateBook()
	w, _ := writerOn(b, &fakeDerivation{}, &fakeCycles{})
	got, err := w.UpdateItem(context.Background(), nil, ledger.UpdateInput{
		Item: "work-a", Title: ptr(b.Items["work-a"].Title), By: engineBy,
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.Applied || len(got.Changed) != 0 {
		t.Errorf("outcome %+v, want not applied and nothing changed", got)
	}
}

// TestWriterAppliedFollowsChanges checks that Applied is decided by the changes
// appended, not by the items changed.
func TestWriterAppliedFollowsChanges(t *testing.T) {
	b := updateBook()
	r := &scriptedRunner{applied: model.Applied{Changed: []ids.ItemID{"work-a"}}}
	w, err := New(Config{Runner: r, Derivation: &fakeDerivation{}, Cycles: &fakeCycles{}})
	if err != nil {
		t.Fatal(err)
	}
	in := ledger.UpdateInput{Item: "work-a", Title: ptr(b.Items["work-a"].Title), By: engineBy}
	got, err := w.UpdateItem(context.Background(), nil, in)
	if err != nil || got.Applied {
		t.Errorf("no change appended: outcome %+v, error %v, want not applied", got, err)
	}
	r.applied.Changes = []ledger.Change{{Item: "work-a"}}
	got, err = w.UpdateItem(context.Background(), nil, in)
	if err != nil || !got.Applied || !reflect.DeepEqual(got.Changed, []ids.ItemID{"work-a"}) {
		t.Errorf("change appended: outcome %+v, error %v, want applied", got, err)
	}
}

// scriptedRunner answers every Run with applied.
type scriptedRunner struct{ applied model.Applied }

func (r *scriptedRunner) Run(context.Context, *gorm.DB, model.Mutation) (model.Applied, error) {
	return r.applied, nil
}

func TestWriterDuplicateReport(t *testing.T) {
	f, d := reportBook()
	w, _ := writerOn(f.book, d, &fakeCycles{})
	started := f.event("work-a", ledger.Started{})
	d.status["work-a"] = f.book.Events["work-a"][1]
	before := deepCopy(f.book)

	got, err := w.ReportWorkItem(context.Background(), nil, reportOn("work-a", ledger.EventStarted))
	if err != nil {
		t.Fatal(err)
	}
	want := ledger.EventResult{Event: started, Duplicate: true}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("result %+v, want %+v", got, want)
	}
	if !reflect.DeepEqual(f.book, before) {
		t.Error("the repeated report changed the Book")
	}
}

func TestNewRefusesNil(t *testing.T) {
	full := Config{Runner: &fakeRunner{}, Derivation: &fakeDerivation{}, Cycles: &fakeCycles{}}
	if w, err := New(full); err != nil || w == nil {
		t.Fatalf("New(full) = %v, %v", w, err)
	}
	for _, tt := range []struct {
		name string
		cfg  func(c *Config)
	}{
		{"Runner", func(c *Config) { c.Runner = nil }},
		{"Derivation", func(c *Config) { c.Derivation = nil }},
		{"Cycles", func(c *Config) { c.Cycles = nil }},
	} {
		c := full
		tt.cfg(&c)
		w, err := New(c)
		if err == nil || w != nil || !strings.Contains(err.Error(), tt.name) {
			t.Errorf("nil %s: New = %v, %v, want an error naming it and no Writer", tt.name, w, err)
		}
	}
}

// TestPackageImports checks that no file of the package, tests included,
// imports a package of the ledger besides the root, model and ledgertext.
func TestPackageImports(t *testing.T) {
	const prefix = "github.com/wangzw/deepflow/internal/ledger"
	allowed := []string{prefix, prefix + "/model", prefix + "/ledgertext"}
	files, err := filepath.Glob("*.go")
	if err != nil || len(files) == 0 {
		t.Fatalf("no source files: %v", err)
	}
	for _, name := range files {
		f, err := parser.ParseFile(token.NewFileSet(), name, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatal(err)
		}
		for _, spec := range f.Imports {
			path, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				t.Fatal(err)
			}
			if strings.HasPrefix(path, prefix) && !slices.Contains(allowed, path) {
				t.Errorf("%s imports %s", name, path)
			}
		}
	}
}
