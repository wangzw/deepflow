package records

import (
	"reflect"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

const (
	landedNoSize   ids.EventID = "unit-9/e2"
	landedWithSize ids.EventID = "unit-10/e2"
	startedEvent   ids.EventID = "unit-9/e3"
)

var (
	sizeA = ledger.ChangeSize{Files: 4, CodeAdded: 120, CodeDeleted: 7, TestAdded: 200, DocAdded: 30, GeneratedDeleted: 2}
	sizeB = ledger.ChangeSize{Files: 4, CodeAdded: 121, CodeDeleted: 7, TestAdded: 200, DocAdded: 30, GeneratedDeleted: 2}
)

// sizeBook holds a landed unit-9 without a size (e2) and a started event
// (e3), and a landed unit-10 whose payload carries sizeA (e2).
func sizeBook(add func(*bookBuilder)) func() *model.Book {
	return waitBook(func(f *bookBuilder) {
		f.event(unitU, ledger.Landed{})
		f.event(unitU, ledger.Started{})
		f.event(unitX, ledger.Landed{Size: &sizeA})
		if add != nil {
			add(f)
		}
	})
}

func sizeInput() ledger.SizeInput {
	return ledger.SizeInput{Event: landedNoSize, Size: sizeA, By: ledger.By{Registrant: testEngine, Reason: "computed after landing"}}
}

func applySize(in ledger.SizeInput, b *model.Book) (model.Writes, error) {
	return (&recordSize{in: in}).Apply(b, testEnv())
}

// TestRecordSize checks the first recording: one SizeWrite, Writes.By kept.
func TestRecordSize(t *testing.T) {
	in := sizeInput()
	build := sizeBook(nil)
	b := build()
	w, err := applySize(in, b)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	want := model.Writes{By: in.By, Sizes: []model.SizeWrite{{Event: landedNoSize, New: sizeA}}}
	if !reflect.DeepEqual(w, want) {
		t.Fatalf("Writes = %#v, want %#v", w, want)
	}
	sameBook(t, b, build)
}

// TestRecordSizeSame checks that the size a landing carries, given again,
// writes nothing.
func TestRecordSizeSame(t *testing.T) {
	build := sizeBook(nil)
	b := build()
	w, err := applySize(edited(sizeInput(), func(in *ledger.SizeInput) { in.Event = landedWithSize }), b)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if !reflect.DeepEqual(w, model.Writes{}) {
		t.Fatalf("Writes = %#v, want none", w)
	}
	sameBook(t, b, build)
}

// TestRecordSizeConflict checks that a different size is refused with the
// files of both named, and that the recorded value stays.
func TestRecordSizeConflict(t *testing.T) {
	in := edited(sizeInput(), func(in *ledger.SizeInput) { in.Event = landedWithSize; in.Size.Files = 9 })
	build := sizeBook(nil)
	b := build()
	w, err := applySize(in, b)
	assertError(t, err, ledger.ErrForm)
	if !strings.Contains(err.Error(), "9 files given, 4 recorded") {
		t.Fatalf("error %q names neither count", err)
	}
	if !reflect.DeepEqual(w, model.Writes{}) {
		t.Fatalf("Writes = %#v, want none", w)
	}
	sameBook(t, b, build)
	_, err = applySize(edited(in, func(in *ledger.SizeInput) { in.Size = sizeB }), b)
	assertError(t, err, ledger.ErrForm)
}

// TestRecordSizeRejects checks each refusal and the order of two defects.
func TestRecordSizeRejects(t *testing.T) {
	type edit = func(*ledger.SizeInput)
	var (
		badBy    = func(in *ledger.SizeInput) { in.By.Registrant = ledger.Registrant{Kind: ledger.RegistrantKindRun} }
		unknown  = func(in *ledger.SizeInput) { in.Event = "unit-9/e99" }
		notLand  = func(in *ledger.SizeInput) { in.Event = startedEvent }
		negative = func(in *ledger.SizeInput) { in.Size.TestDeleted = -1 }
		conflict = func(in *ledger.SizeInput) { in.Event = landedWithSize; in.Size = sizeB }
		noCause  = func(in *ledger.SizeInput) {
			in.By.Cause = ledger.Cause{Kind: ledger.CauseKindEvent, Event: "event-10"}
		}
		longText = func(in *ledger.SizeInput) { in.By.Reason = strings.Repeat("x", 201) }
	)
	for _, tc := range []struct {
		name  string
		edits []edit
		want  error
	}{
		{"malformed registrant", []edit{badBy}, ledger.ErrForm},
		{"unknown event", []edit{unknown}, &ledger.NotFoundError{Kind: ledger.RecordKindEvent, ID: "unit-9/e99"}},
		{"not a landed event", []edit{notLand}, ledger.ErrForm},
		{"negative count", []edit{negative}, ledger.ErrForm},
		{"different size", []edit{conflict}, ledger.ErrForm},
		{"cause missing", []edit{noCause}, &ledger.TargetNotFoundError{Role: ledger.TargetRoleCause, Kind: ledger.RecordKindEvent, ID: "event-10"}},
		{"reason too long", []edit{longText}, &ledger.TextError{Field: "By.Reason", Problem: ledger.TextProblemTooLong}},
		{"form before lookup", []edit{badBy, unknown}, ledger.ErrForm},
		{"unknown event before kind", []edit{unknown, negative}, &ledger.NotFoundError{Kind: ledger.RecordKindEvent, ID: "unit-9/e99"}},
		{"kind before negative", []edit{notLand, negative}, ledger.ErrForm},
		{"negative before cause", []edit{negative, noCause}, ledger.ErrForm},
		{"conflict before cause", []edit{conflict, noCause}, ledger.ErrForm},
		{"cause before text", []edit{noCause, longText}, &ledger.TargetNotFoundError{Role: ledger.TargetRoleCause, Kind: ledger.RecordKindEvent, ID: "event-10"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			build := sizeBook(nil)
			b := build()
			w, err := applySize(edited(sizeInput(), tc.edits...), b)
			assertError(t, err, tc.want)
			if !reflect.DeepEqual(w, model.Writes{}) {
				t.Fatalf("Writes = %#v, want none", w)
			}
			sameBook(t, b, build)
		})
	}
	t.Run("first defect names the field", func(t *testing.T) {
		_, err := applySize(edited(sizeInput(), negative), sizeBook(nil)())
		if err == nil || !strings.Contains(err.Error(), "Size.TestDeleted") {
			t.Fatalf("error = %v, want the field Size.TestDeleted", err)
		}
	})
}

// TestRecordSizeDeleted checks that a deleted event is missing like an
// unknown one, whatever its kind, and that the refusal writes nothing.
func TestRecordSizeDeleted(t *testing.T) {
	for _, tc := range []struct {
		name  string
		event ids.EventID
		index int
	}{
		{"landed", landedNoSize, 1},
		{"not landed", startedEvent, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			build := sizeBook(func(f *bookBuilder) {
				f.book.Events[unitU][tc.index].Deleted = &ledger.Deletion{At: testNow, By: testEngine, Reason: "registered twice"}
			})
			b := build()
			in := edited(sizeInput(), func(in *ledger.SizeInput) { in.Event = tc.event })
			w, err := applySize(in, b)
			assertError(t, err, &ledger.NotFoundError{Kind: ledger.RecordKindEvent, ID: string(tc.event)})
			if !reflect.DeepEqual(w, model.Writes{}) {
				t.Fatalf("Writes = %#v, want none", w)
			}
			sameBook(t, b, build)
		})
	}
}

// TestRecordSizeScope checks that the scope names the event, which loads its
// item with all the item's records, without the closure, and the cause.
func TestRecordSizeScope(t *testing.T) {
	in := edited(sizeInput(), func(in *ledger.SizeInput) {
		in.By.Cause = ledger.Cause{Kind: ledger.CauseKindPending, Pending: "pending-12"}
	})
	got := (&recordSize{in: in}).Scope()
	want := model.Scope{Events: []ids.EventID{landedNoSize}, Pendings: []ids.PendingID{"pending-12"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Scope = %#v, want %#v", got, want)
	}
}
