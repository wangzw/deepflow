package items

import (
	"errors"
	"reflect"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

const reportRun ids.RunID = "run-r"

var reportBy = ledger.By{Registrant: ledger.Registrant{Kind: ledger.RegistrantKindRun, Run: reportRun}}

// reportBook returns createBook() with the derivation saying that the latest
// status-changing event of every work item is its created event.
func reportBook() (*bookBuilder, *fakeDerivation) {
	f, d := createBook()
	d.status = map[ids.ItemID]ledger.EventRecord{"work-a": f.book.Events["work-a"][0]}
	return f, d
}

func reportOn(item ids.ItemID, k ledger.EventKind) ledger.WorkItemInput {
	return ledger.WorkItemInput{Item: item, Kind: k, Run: reportRun}
}

func report(b *model.Book, d Derivation, in ledger.WorkItemInput) (model.Writes, error) {
	return (&reportWorkItem{in: in, derivation: d}).Apply(b, testEnv())
}

func TestWorkItemDedup(t *testing.T) {
	f, d := reportBook()
	b := f.book

	w, err := report(b, d, reportOn("work-a", ledger.EventStarted))
	if err != nil {
		t.Fatal(err)
	}
	want := ledger.EventRecord{
		ID: "event-8", Item: "work-a", Seq: 2, Kind: ledger.EventStarted, Payload: ledger.Started{}, By: reportBy, At: testNow,
	}
	if !reflect.DeepEqual(w, model.Writes{By: reportBy, Events: []ledger.EventRecord{want}}) {
		t.Errorf("first report writes %+v, want one started event %+v", w, want)
	}

	started := f.event("work-a", ledger.Started{})
	d.status["work-a"] = b.Events["work-a"][1]
	w, err = report(b, d, reportOn("work-a", ledger.EventStarted))
	if err != nil {
		t.Fatal(err)
	}
	dup := ledger.RecordRef{Kind: ledger.RecordKindEvent, ID: string(started)}
	if !reflect.DeepEqual(w, model.Writes{By: reportBy, Duplicate: dup}) {
		t.Errorf("repeated report writes %+v, want only Duplicate %+v", w, dup)
	}

	w, err = report(b, d, reportOn("work-a", ledger.EventCompleted))
	if err != nil {
		t.Fatal(err)
	}
	if len(w.Events) != 1 || w.Events[0].Kind != ledger.EventCompleted || w.Events[0].Seq != 3 || w.Duplicate != (ledger.RecordRef{}) {
		t.Errorf("completed after started writes %+v, want one completed event with Seq 3", w)
	}

	f.event("work-a", ledger.Completed{})
	d.status["work-a"] = b.Events["work-a"][2]
	w, err = report(b, d, reportOn("work-a", ledger.EventStarted))
	if err != nil {
		t.Fatal(err)
	}
	if len(w.Events) != 1 || w.Events[0].Kind != ledger.EventStarted || w.Events[0].Seq != 4 || w.Duplicate != (ledger.RecordRef{}) {
		t.Errorf("started after completed writes %+v, want a new started event with Seq 4", w)
	}
}

func TestReportWorkItemRejects(t *testing.T) {
	f, d := reportBook()
	boom := errors.New("derivation failed")
	tests := []struct {
		name  string
		in    ledger.WorkItemInput
		deriv Derivation
		check func(*testing.T, error)
	}{
		{"no run", ledger.WorkItemInput{Item: "work-a", Kind: ledger.EventStarted}, d, wantErr{form: "WorkItemInput.Run"}.check},
		{"kind cancelled", reportOn("work-a", ledger.EventCancelled), d, wantErr{form: "WorkItemInput.Kind"}.check},
		{"kind empty", reportOn("work-a", ""), d, wantErr{form: "WorkItemInput.Kind"}.check},
		{
			"missing item", reportOn("work-q", ledger.EventStarted), d,
			wantErr{notFound: &ledger.NotFoundError{Kind: ledger.RecordKindItem, ID: "work-q"}}.check,
		},
		{"a unit", reportOn("unit-b", ledger.EventStarted), d, wantErr{form: "WorkItemInput.Item"}.check},
		{"a task", reportOn("task-c", ledger.EventCompleted), d, wantErr{form: "WorkItemInput.Item"}.check},
		{"derivation error", reportOn("work-a", ledger.EventStarted), &fakeDerivation{err: boom}, func(t *testing.T, err error) {
			if !errors.Is(err, boom) {
				t.Errorf("error = %v, want the derivation's error", err)
			}
		}},
		{"run before kind", ledger.WorkItemInput{Item: "work-q", Kind: ledger.EventCancelled}, d, wantErr{form: "WorkItemInput.Run"}.check},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := deepCopy(f.book)
			_, err := report(f.book, tt.deriv, tt.in)
			tt.check(t, err)
			if !reflect.DeepEqual(f.book, before) {
				t.Error("Apply changed the Book")
			}
		})
	}
}

func TestReportIgnoresDeletedEvents(t *testing.T) {
	f, d := reportBook()
	started := f.event("work-a", ledger.Started{})
	f.deleteEvent("work-a", started)
	// The derivation skips the deleted event, so the latest live one is the
	// created event again; the Seq still continues after the deleted one.
	w, err := report(f.book, d, reportOn("work-a", ledger.EventStarted))
	if err != nil {
		t.Fatal(err)
	}
	if len(w.Events) != 1 || w.Events[0].Seq != 3 || w.Duplicate != (ledger.RecordRef{}) {
		t.Errorf("report after the matching event was deleted writes %+v, want a new event with Seq 3", w)
	}

	none := &fakeDerivation{}
	w, err = report(f.book, none, reportOn("work-a", ledger.EventCompleted))
	if err != nil || len(w.Events) != 1 || w.Duplicate != (ledger.RecordRef{}) {
		t.Errorf("report without a live status event = %+v, %v, want one new event", w, err)
	}
}

func TestReportUnrestricted(t *testing.T) {
	f, d := reportBook()
	f.event("work-a", ledger.Cancelled{})
	d.status["work-a"] = f.book.Events["work-a"][1]
	d.ended["work-a"] = true
	if _, err := report(f.book, d, reportOn("work-a", ledger.EventStarted)); err != nil {
		t.Errorf("report on a cancelled work item: %v", err)
	}

	f, d = reportBook()
	d.ended["unit-b"] = true
	w, err := report(f.book, d, reportOn("work-a", ledger.EventCompleted))
	if err != nil || len(w.Events) != 1 {
		t.Errorf("report on a work item of an ended unit = %+v, %v, want one event", w, err)
	}
}

func TestReportScope(t *testing.T) {
	m := &reportWorkItem{in: reportOn("work-a", ledger.EventStarted)}
	want := model.Scope{Items: []ids.ItemID{"work-a"}, Closure: true}
	if got := m.Scope(); !reflect.DeepEqual(got, want) {
		t.Errorf("Scope = %+v, want %+v", got, want)
	}

	f, d := reportBook()
	before := deepCopy(f.book)
	w, err := report(f.book, d, reportOn("work-a", ledger.EventStarted))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range w.Events {
		if !reflect.DeepEqual([]ids.ItemID{e.Item}, want.Items) {
			t.Errorf("event on %s is outside the scope", e.Item)
		}
	}
	if !reflect.DeepEqual(f.book, before) {
		t.Error("Apply changed the Book")
	}
}
