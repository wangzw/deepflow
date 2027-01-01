package decisions

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// deletion returns the deletion of event e by fixBy.
func deletion(e ids.EventID) deleteEvent {
	return deleteEvent{ledger.DeleteInput{Event: e, By: fixBy}}
}

// deleted returns the writes of the deletion of event e by fixBy.
func deleted(e ids.EventID) model.Writes {
	return model.Writes{By: fixBy, Deletions: []model.EventDeletion{
		{Event: e, Deletion: ledger.Deletion{At: testNow, By: testControl, Reason: fixBy.Reason}},
	}}
}

// TestDeleteWrites checks that a deletion marks the event deleted at the
// clock's time, by the registrant, with the reason.
func TestDeleteWrites(t *testing.T) {
	b := amendBook().book
	if w, err := applyMutation(t, b, deletion(workDone)); err != nil || !reflect.DeepEqual(w, deleted(workDone)) {
		t.Errorf("Apply() = %+v, %v; want %+v", w, err, deleted(workDone))
	}
}

// TestDeleteRefusedReasons checks every event kind on every item kind: a
// creation, a unit's start and a landing are refused with their reason, every
// other event is deleted.
func TestDeleteRefusedReasons(t *testing.T) {
	for _, k := range ledger.ItemKind("").Values() {
		f := newBook()
		f.item("item-x", k, testProject, "")
		kinds := ledger.EventKind("").Values()
		for i, kind := range kinds {
			f.book.Events["item-x"] = append(f.book.Events["item-x"], ledger.EventRecord{
				ID: ids.EventID(fmt.Sprintf("item-x/e%d", i+2)), Item: "item-x", Seq: i + 2, Kind: kind, By: fixBy, At: f.tick(),
			})
		}
		for i, kind := range kinds {
			t.Run(string(k)+"/"+string(kind), func(t *testing.T) {
				var want ledger.DeleteRefusal
				switch {
				case kind == ledger.EventCreated:
					want = ledger.DeleteRefusalCreation
				case kind == ledger.EventLanded:
					want = ledger.DeleteRefusalLanding
				case kind == ledger.EventStarted && k == ledger.ItemUnit:
					want = ledger.DeleteRefusalUnitStart
				}
				if kind.Deletable(k) != (want == "") {
					t.Fatalf("Deletable(%s) = %t, want %t", k, kind.Deletable(k), want == "")
				}
				e := ids.EventID(fmt.Sprintf("item-x/e%d", i+2))
				w, err := applyMutation(t, f.book, deletion(e))
				if want == "" {
					if err != nil || !reflect.DeepEqual(w, deleted(e)) {
						t.Errorf("Apply() = %+v, %v; want %+v", w, err, deleted(e))
					}
					return
				}
				if re, ok := errors.AsType[*ledger.DeleteRefusedError](err); !ok || re.Refusal != want || !reflect.DeepEqual(w, model.Writes{}) {
					t.Errorf("Apply() = %+v, %#v; want refusal %s", w, err, want)
				}
			})
		}
	}
	b := amendBook().book
	b.Events["item-w"][1].Kind = "bogus"
	if _, err := applyMutation(t, b, deletion(workStarted)); err == nil || errors.Is(err, ledger.ErrForm) || ledger.IsRecoverable(err) {
		t.Errorf("Apply(event of an unknown kind) = %v, want a failure that is neither a form nor a recoverable error", err)
	}
}

// TestDeleteRepeatKeepsFirstReason checks that deleting a deleted event writes
// nothing, after the refusal and the reason's text are checked.
func TestDeleteRepeatKeepsFirstReason(t *testing.T) {
	b := amendBook().book
	first := &ledger.Deletion{At: testNow.Add(-time.Hour), By: testEngine, Reason: "reported twice"}
	b.Events["item-w"][2].Deleted = first
	if w, err := applyMutation(t, b, deletion(workDone)); err != nil || !reflect.DeepEqual(w, model.Writes{}) {
		t.Errorf("Apply(deleted event) = %+v, %v; want nothing written", w, err)
	}
	long := deleteEvent{ledger.DeleteInput{Event: workDone, By: ledger.By{Registrant: testControl, Reason: strings.Repeat("r", 301)}}}
	if _, err := applyMutation(t, b, long); !isTextAt(err, "By.Reason", 300) {
		t.Errorf("Apply(deleted event, reason too long) = %#v, want a text error at By.Reason", err)
	}
	b.Events["item-u"][0].Deleted = first
	if _, err := applyMutation(t, b, deletion("item-u/e1")); !errors.As(err, new(*ledger.DeleteRefusedError)) {
		t.Errorf("Apply(deleted creation) = %v, want *DeleteRefusedError", err)
	}
}

// TestDeleteAcceptsEndedItem checks that an event of an ended item, the
// ending event included, is deleted.
func TestDeleteAcceptsEndedItem(t *testing.T) {
	f := amendBook()
	cancelled := f.event("item-t", ledger.Cancelled{})
	for _, e := range []ids.EventID{workStarted, workDone, cancelled} {
		if w, err := applyMutation(t, f.book, deletion(e)); err != nil || !reflect.DeepEqual(w, deleted(e)) {
			t.Errorf("Apply(%s) = %+v, %v; want %+v", e, w, err, deleted(e))
		}
	}
}

// TestDeleteReasonRequired checks that a deletion gives its reason and that
// the reason has the format of a correction's reason, whoever deletes.
func TestDeleteReasonRequired(t *testing.T) {
	b := amendBook().book
	for _, reason := range []string{"", " "} {
		in := ledger.DeleteInput{Event: workDone, By: ledger.By{Registrant: testControl, Reason: reason}}
		if _, err := applyMutation(t, b, deleteEvent{in}); !isForm(err, "By.Reason") {
			t.Errorf("Apply(reason %q) = %v, want ErrForm naming By.Reason", reason, err)
		}
	}
	for _, r := range []ledger.Registrant{testEngine, testRun, testControl} {
		in := ledger.DeleteInput{Event: workDone, By: ledger.By{Registrant: r, Reason: strings.Repeat("r", 300)}}
		if _, err := applyMutation(t, b, deleteEvent{in}); err != nil {
			t.Errorf("Apply(reason of 300 by %s) = %v, want success", r.Kind, err)
		}
		in.By.Reason += "r"
		if _, err := applyMutation(t, b, deleteEvent{in}); !isTextAt(err, "By.Reason", 300) {
			t.Errorf("Apply(reason of 301 by %s) = %#v, want a text error at By.Reason", r.Kind, err)
		}
	}
}

// TestAmendNotFound checks that correcting or deleting an unknown event or
// decision fails with *ledger.NotFoundError before any form check, as does
// deleting an event whose item the Book lacks.
func TestAmendNotFound(t *testing.T) {
	b := amendBook().book
	tests := []struct {
		m    model.Mutation
		want ledger.NotFoundError
	}{
		{correct{ledger.CorrectionInput{Event: "item-u/e9"}}, ledger.NotFoundError{Kind: ledger.RecordKindEvent, ID: "item-u/e9"}},
		{correct{ledger.CorrectionInput{Decision: "decision-x"}}, ledger.NotFoundError{Kind: ledger.RecordKindDecision, ID: "decision-x"}},
		{deleteEvent{ledger.DeleteInput{Event: "item-u/e9"}}, ledger.NotFoundError{Kind: ledger.RecordKindEvent, ID: "item-u/e9"}},
	}
	for _, tt := range tests {
		if _, err := applyMutation(t, b, tt.m); asNotFound(err) == nil || *asNotFound(err) != tt.want {
			t.Errorf("Apply(%+v) = %#v, want %#v", tt.m, err, tt.want)
		}
	}
	delete(b.Items, "item-w")
	want := ledger.NotFoundError{Kind: ledger.RecordKindItem, ID: "item-w"}
	if _, err := applyMutation(t, b, deletion(workDone)); asNotFound(err) == nil || *asNotFound(err) != want {
		t.Errorf("Apply(event of an item not held) = %#v, want %#v", err, want)
	}
}

// TestAmendCallsCheckBy checks By on a correction and a deletion: its form,
// then its cause, before the reason's text.
func TestAmendCallsCheckBy(t *testing.T) {
	b := amendBook().book
	calls := []struct {
		name string
		call func(ledger.By) model.Mutation
	}{
		{"event", func(by ledger.By) model.Mutation {
			return correct{ledger.CorrectionInput{Event: unitStarted, EventFix: &ledger.EventFix{Reason: new("seen")}, By: by}}
		}},
		{"decision", func(by ledger.By) model.Mutation {
			return correct{ledger.CorrectionInput{Decision: "decision-s", DecisionFix: &ledger.DecisionFix{Undo: new("Revert it.")}, By: by}}
		}},
		{"delete", func(by ledger.By) model.Mutation { return deleteEvent{ledger.DeleteInput{Event: workDone, By: by}} }},
	}
	missing := ledger.TargetNotFoundError{Role: ledger.TargetRoleCause, Kind: ledger.RecordKindDecision, ID: "decision-x"}
	for _, c := range calls {
		t.Run(c.name, func(t *testing.T) {
			ok := ledger.By{Registrant: testRun, Cause: ledger.Cause{Kind: ledger.CauseKindPending, Pending: "pending-n"}, Reason: "the user asked"}
			if _, err := applyMutation(t, b, c.call(ok)); err != nil {
				t.Errorf("Apply(cause pending-n) = %v, want success", err)
			}
			bad := ok
			bad.Registrant.Run = ""
			if _, err := applyMutation(t, b, c.call(bad)); !isForm(err, "By.Registrant.Run") {
				t.Errorf("Apply(malformed registrant) = %v, want ErrForm naming By.Registrant.Run", err)
			}
			gone := ok
			gone.Cause, gone.Reason = ledger.Cause{Kind: ledger.CauseKindDecision, Decision: "decision-x"}, strings.Repeat("r", 301)
			if _, err := applyMutation(t, b, c.call(gone)); asTargetError(err) == nil || *asTargetError(err) != missing {
				t.Errorf("Apply(missing cause, reason too long) = %#v, want %#v", err, missing)
			}
		})
	}
}

// TestAmendScope checks what a correction and a deletion name: the event or
// decision, the records of the causes and the basis, and for a deletion the
// closure. The event's item comes with the named event.
func TestAmendScope(t *testing.T) {
	by := ledger.By{Registrant: testControl, Cause: ledger.Cause{Kind: ledger.CauseKindEvent, Event: unitStarted}, Reason: "asked"}
	pending := ledger.Cause{Kind: ledger.CauseKindPending, Pending: "pending-n"}
	itself := ledger.Cause{Kind: ledger.CauseKindEvent, Event: unitStarted}
	tests := []struct {
		name string
		m    model.Mutation
		want model.Scope
	}{
		{
			"event",
			correct{ledger.CorrectionInput{Event: unitReturned, EventFix: &ledger.EventFix{Cause: &pending}, By: by}},
			model.Scope{Events: []ids.EventID{unitReturned, unitStarted}, Pendings: []ids.PendingID{"pending-n"}},
		},
		{
			"event caused by itself",
			correct{ledger.CorrectionInput{Event: unitStarted, EventFix: &ledger.EventFix{Cause: &itself}, By: by}},
			model.Scope{Events: []ids.EventID{unitStarted}},
		},
		{"decision", correct{ledger.CorrectionInput{
			Decision: "decision-s", DecisionFix: &ledger.DecisionFix{Basis: &ledger.Basis{Pending: "pending-n"}}, By: by,
		}}, model.Scope{Events: []ids.EventID{unitStarted}, Decisions: []ids.DecisionID{"decision-s"}, Pendings: []ids.PendingID{"pending-n"}}},
		{
			"delete",
			deleteEvent{ledger.DeleteInput{Event: workDone, By: by}},
			model.Scope{Closure: true, Events: []ids.EventID{workDone, unitStarted}},
		},
	}
	for _, tt := range tests {
		if got := tt.m.Scope(); !reflect.DeepEqual(got, tt.want) {
			t.Errorf("Scope(%s) = %+v, want %+v", tt.name, got, tt.want)
		}
	}
}
