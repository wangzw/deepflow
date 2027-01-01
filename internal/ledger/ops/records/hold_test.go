package records

import (
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

const (
	holdLive     ids.HoldID    = "hold-21"
	holdReleased ids.HoldID    = "hold-3"
	pendingOld   ids.PendingID = "pending-12"
	pendingNew   ids.PendingID = "pending-9"
)

// pending adds a pending item about item.
func (f *bookBuilder) pending(id ids.PendingID, item ids.ItemID) {
	f.book.Pendings[id] = ledger.PendingRecord{
		ID: id, Subject: ledger.PendingSubject{Project: projectP, Item: item},
		Question: "which interface does " + string(item) + " keep?", RaisedAt: f.tick(), By: ledger.By{Registrant: testEngine},
	}
}

// hold adds a hold on unit-9 naming unit-10 that awaits a, released when
// released is set.
func (f *bookBuilder) hold(id ids.HoldID, a ledger.HoldAwaiting, released bool) {
	h := ledger.HoldRecord{
		ID: id, Item: unitU, Reason: "needs-interface", Detail: "waits for the interface of unit-10",
		Counterpart: unitX, Awaiting: a, PlacedAt: f.tick(), PlacedBy: testEngine,
	}
	if released {
		h.Released = &ledger.Removal{At: f.tick(), By: testEngine, Reason: "the interface is settled"}
	}
	f.book.Holds[id] = h
}

// holdBook returns a builder of the Book of waitBook with pending-12 and
// pending-9 about unit-9, hold-21 awaiting pending-12, the released hold-3,
// and what add adds.
func holdBook(add func(*bookBuilder)) func() *model.Book {
	return waitBook(func(f *bookBuilder) {
		f.pending(pendingOld, unitU)
		f.pending(pendingNew, unitU)
		f.hold(holdLive, ledger.HoldAwaiting{Pending: pendingOld}, false)
		f.hold(holdReleased, ledger.HoldAwaiting{Change: "the plan of unit-10"}, true)
		if add != nil {
			add(f)
		}
	})
}

func placeInput() ledger.HoldInput {
	return ledger.HoldInput{
		Item: unitU, Reason: "needs-interface", Detail: "waits for the interface of unit-10", Counterpart: unitX,
		Awaiting: ledger.HoldAwaiting{Pending: pendingNew},
		By:       ledger.By{Registrant: testRun, Reason: "the plan names an open interface"},
	}
}

// placed returns the hold that in places with identifier id at testNow.
func placed(in ledger.HoldInput, id ids.HoldID) ledger.HoldRecord {
	return ledger.HoldRecord{
		ID: id, Item: in.Item, Reason: in.Reason, Detail: in.Detail, Counterpart: in.Counterpart,
		Awaiting: in.Awaiting, PlacedAt: testNow, PlacedBy: in.By.Registrant,
	}
}

// edited returns in after the edits, in order.
func edited[T any](in T, edits ...func(*T)) T {
	for _, e := range edits {
		e(&in)
	}
	return in
}

// TestPlaceHold checks that a hold on a unit naming a unit of another project,
// one on a task awaiting a change and one awaiting nothing are each one hold
// record whose identifier comes from Env, and that the Book is left unchanged.
func TestPlaceHold(t *testing.T) {
	for _, tc := range []struct {
		name string
		in   ledger.HoldInput
	}{
		{"unit naming a unit of another project", placeInput()},
		{"task awaiting a change", ledger.HoldInput{
			Item: "task-3", Reason: "needs-branch", Awaiting: ledger.HoldAwaiting{Change: "the target branch"},
			By: ledger.By{Registrant: testControl},
		}},
		{"unit awaiting nothing", edited(placeInput(), func(in *ledger.HoldInput) { in.Awaiting = ledger.HoldAwaiting{} })},
	} {
		t.Run(tc.name, func(t *testing.T) {
			build := holdBook(nil)
			b := build()
			w, err := (&placeHold{in: tc.in, derivation: &fakeDerivation{}}).Apply(b, testEnv())
			if err != nil {
				t.Fatalf("Apply: %v", err)
			}
			if want := (model.Writes{By: tc.in.By, Holds: []ledger.HoldRecord{placed(tc.in, "hold-8")}}); !reflect.DeepEqual(w, want) {
				t.Fatalf("Writes = %#v, want %#v", w, want)
			}
			sameBook(t, b, build)
		})
	}
}

// TestPlaceHoldRejects checks each refusal of PlaceHold, its recoverability,
// and that of two defects the earlier check reports.
func TestPlaceHoldRejects(t *testing.T) {
	type edit = func(*ledger.HoldInput)
	var (
		controlWithout = func(in *ledger.HoldInput) { in.By.Registrant = ledger.Registrant{Kind: ledger.RegistrantKindControl} }
		blankReason    = func(in *ledger.HoldInput) { in.Reason = " " }
		twoAwaited     = func(in *ledger.HoldInput) { in.Awaiting.Change = "the plan of unit-10" }
		noItem         = func(in *ledger.HoldInput) { in.Item = "unit-77" }
		workItem       = func(in *ledger.HoldInput) { in.Item = "work-11" }
		noPending      = func(in *ledger.HoldInput) { in.Awaiting.Pending = "pending-30" }
		noCounter      = func(in *ledger.HoldInput) { in.Counterpart = "unit-78" }
		noCause        = func(in *ledger.HoldInput) { in.By.Cause = ledger.Cause{Kind: ledger.CauseKindEvent, Event: "event-10"} }
		badDetail      = func(in *ledger.HoldInput) { in.Detail = "waits\nfor unit-10" }
		longReason     = func(in *ledger.HoldInput) { in.By.Reason = strings.Repeat("x", 201) }
	)
	failure := errors.New("book lacks the item's events")
	itemMissing := &ledger.NotFoundError{Kind: ledger.RecordKindItem, ID: "unit-77"}
	pendingMissing := &ledger.NotFoundError{Kind: ledger.RecordKindPending, ID: "pending-30"}
	counterMissing := &ledger.TargetNotFoundError{Role: ledger.TargetRoleCounterpart, Kind: ledger.RecordKindItem, ID: "unit-78"}
	causeMissing := &ledger.TargetNotFoundError{Role: ledger.TargetRoleCause, Kind: ledger.RecordKindEvent, ID: "event-10"}
	detailText := &ledger.TextError{Field: "HoldInput.Detail", Problem: ledger.TextProblemNotOneLine}
	for _, tc := range []struct {
		name   string
		edits  []edit
		ended  bool
		derive error
		want   error
	}{
		{name: "control registrant without control", edits: []edit{controlWithout}, want: ledger.ErrForm},
		{name: "blank reason", edits: []edit{blankReason}, want: ledger.ErrForm},
		{name: "awaiting a pending item and a change", edits: []edit{twoAwaited}, want: ledger.ErrForm},
		{name: "item missing", edits: []edit{noItem}, want: itemMissing},
		{name: "item is a work item", edits: []edit{workItem}, want: ledger.ErrForm},
		{name: "item ended", ended: true, want: ledger.ErrEnded},
		{name: "derivation fails", derive: failure, want: failure},
		{name: "awaited pending item missing", edits: []edit{noPending}, want: pendingMissing},
		{name: "counterpart missing", edits: []edit{noCounter}, want: counterMissing},
		{name: "cause missing", edits: []edit{noCause}, want: causeMissing},
		{name: "detail on two lines", edits: []edit{badDetail}, want: detailText},
		{name: "reason too long", edits: []edit{longReason}, want: &ledger.TextError{Field: "By.Reason", Problem: ledger.TextProblemTooLong}},
		{name: "blank reason before missing item", edits: []edit{blankReason, noItem}, want: ledger.ErrForm},
		{name: "two awaited before missing item", edits: []edit{twoAwaited, noItem}, want: ledger.ErrForm},
		{name: "missing item before missing pending", edits: []edit{noItem, noPending}, want: itemMissing},
		{name: "work item before ended", edits: []edit{workItem}, ended: true, want: ledger.ErrForm},
		{name: "ended before missing pending", edits: []edit{noPending}, ended: true, want: ledger.ErrEnded},
		{name: "missing pending before missing counterpart", edits: []edit{noPending, noCounter}, want: pendingMissing},
		{name: "missing counterpart before missing cause", edits: []edit{noCounter, noCause}, want: counterMissing},
		{name: "missing cause before bad detail", edits: []edit{noCause, badDetail}, want: causeMissing},
		{name: "bad detail before bad reason", edits: []edit{badDetail, longReason}, want: detailText},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := edited(placeInput(), tc.edits...)
			d := &fakeDerivation{ended: map[ids.ItemID]bool{in.Item: tc.ended}, err: tc.derive}
			w, err := (&placeHold{in: in, derivation: d}).Apply(holdBook(nil)(), testEnv())
			assertError(t, err, tc.want)
			if !reflect.DeepEqual(w, model.Writes{}) {
				t.Fatalf("a refused call wrote %#v", w)
			}
		})
	}
}

// TestPlaceHoldTwiceMakesTwo checks that placing the same hold again, with the
// first one on the Book, gives a second hold with the next identifier.
func TestPlaceHoldTwiceMakesTwo(t *testing.T) {
	env := model.Env{Now: testNow, IDs: &testIDs{n: 1}}
	in := placeInput()
	first, err := (&placeHold{in: in, derivation: &fakeDerivation{}}).Apply(holdBook(nil)(), env)
	if err != nil || len(first.Holds) != 1 {
		t.Fatalf("first call = %#v, %v; want one hold", first, err)
	}
	b := holdBook(func(f *bookBuilder) { f.book.Holds[first.Holds[0].ID] = first.Holds[0] })()
	second, err := (&placeHold{in: in, derivation: &fakeDerivation{}}).Apply(b, env)
	if err != nil {
		t.Fatalf("second call: %v", err)
	}
	got := slices.Concat(first.Holds, second.Holds)
	if want := []ledger.HoldRecord{placed(in, "hold-9"), placed(in, "hold-10")}; !reflect.DeepEqual(got, want) {
		t.Fatalf("holds = %#v, want %#v", got, want)
	}
}

// TestUpdateHold checks that a different awaiting is one update of the hold
// with the old and the new value, that the same awaiting writes nothing, and
// that the Book is left unchanged.
func TestUpdateHold(t *testing.T) {
	for _, tc := range []struct {
		name     string
		awaiting ledger.HoldAwaiting
		reason   string
		writes   bool
	}{
		{"another pending item", ledger.HoldAwaiting{Pending: pendingNew}, "the question was asked again", true},
		{"a change", ledger.HoldAwaiting{Change: "the plan of unit-10"}, "", true},
		{"nothing", ledger.HoldAwaiting{}, "the answer came", true},
		{"the same pending item", ledger.HoldAwaiting{Pending: pendingOld}, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			build := holdBook(nil)
			b := build()
			in := ledger.HoldUpdateInput{Hold: holdLive, Awaiting: tc.awaiting, By: ledger.By{Registrant: testEngine, Reason: tc.reason}}
			w, err := (&updateHold{in: in}).Apply(b, testEnv())
			if err != nil {
				t.Fatalf("Apply: %v", err)
			}
			var want model.Writes
			if tc.writes {
				want = model.Writes{By: in.By, HoldUpdates: []model.HoldUpdate{{
					Hold: holdLive, Old: ledger.HoldAwaiting{Pending: pendingOld}, New: tc.awaiting,
				}}}
			}
			if !reflect.DeepEqual(w, want) {
				t.Fatalf("Writes = %#v, want %#v", w, want)
			}
			sameBook(t, b, build)
		})
	}
}

// TestUpdateHoldRejects checks each refusal of UpdateHold, its recoverability,
// and that of two defects the earlier check reports.
func TestUpdateHoldRejects(t *testing.T) {
	type edit = func(*ledger.HoldUpdateInput)
	cause := ledger.Cause{Kind: ledger.CauseKindDecision, Decision: "decision-10"}
	var (
		runWithout = func(in *ledger.HoldUpdateInput) { in.By.Registrant = ledger.Registrant{Kind: ledger.RegistrantKindRun} }
		twoAwaited = func(in *ledger.HoldUpdateInput) { in.Awaiting.Change = "the plan of unit-10" }
		noHold     = func(in *ledger.HoldUpdateInput) { in.Hold = "hold-77" }
		released   = func(in *ledger.HoldUpdateInput) { in.Hold = holdReleased }
		asReleased = func(in *ledger.HoldUpdateInput) { in.Awaiting = ledger.HoldAwaiting{Change: "the plan of unit-10"} }
		noPending  = func(in *ledger.HoldUpdateInput) { in.Awaiting.Pending = "pending-30" }
		noCause    = func(in *ledger.HoldUpdateInput) { in.By.Cause = cause }
		twoLines   = func(in *ledger.HoldUpdateInput) { in.By.Reason = "asked\nagain" }
		same       = func(in *ledger.HoldUpdateInput) { in.Awaiting.Pending = pendingOld }
	)
	valid := ledger.HoldUpdateInput{
		Hold: holdLive, Awaiting: ledger.HoldAwaiting{Pending: pendingNew}, By: ledger.By{Registrant: testEngine, Reason: "asked again"},
	}
	holdMissing := &ledger.NotFoundError{Kind: ledger.RecordKindHold, ID: "hold-77"}
	pendingMissing := &ledger.NotFoundError{Kind: ledger.RecordKindPending, ID: "pending-30"}
	causeMissing := &ledger.TargetNotFoundError{Role: ledger.TargetRoleCause, Kind: ledger.RecordKindDecision, ID: "decision-10"}
	badText := &ledger.TextError{Field: "By.Reason", Problem: ledger.TextProblemNotOneLine}
	for _, tc := range []struct {
		name  string
		edits []edit
		want  error
	}{
		{"run registrant without run", []edit{runWithout}, ledger.ErrForm},
		{"awaiting a pending item and a change", []edit{twoAwaited}, ledger.ErrForm},
		{"hold missing", []edit{noHold}, holdMissing},
		{"hold released", []edit{released}, ledger.ErrForm},
		{"released hold to the awaiting it has", []edit{released, asReleased}, ledger.ErrForm},
		{"awaited pending item missing", []edit{noPending}, pendingMissing},
		{"cause missing", []edit{noCause}, causeMissing},
		{"reason on two lines", []edit{twoLines}, badText},
		{"two awaited before missing hold", []edit{twoAwaited, noHold}, ledger.ErrForm},
		{"missing hold before missing pending", []edit{noHold, noPending}, holdMissing},
		{"released before missing pending", []edit{released, noPending}, ledger.ErrForm},
		{"missing pending before missing cause", []edit{noPending, noCause}, pendingMissing},
		{"missing cause before bad text", []edit{noCause, twoLines}, causeMissing},
		{"bad text before the same awaiting", []edit{same, twoLines}, badText},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, err := (&updateHold{in: edited(valid, tc.edits...)}).Apply(holdBook(nil)(), testEnv())
			assertError(t, err, tc.want)
			if !reflect.DeepEqual(w, model.Writes{}) {
				t.Fatalf("a refused call wrote %#v", w)
			}
		})
	}
}

// TestReleaseHold checks that releasing a hold writes its release with the
// time, the registrant and the reason of the call, and leaves the Book
// unchanged.
func TestReleaseHold(t *testing.T) {
	build := holdBook(nil)
	b := build()
	in := ledger.HoldReleaseInput{Hold: holdLive, By: ledger.By{Registrant: testControl, Reason: "the user settled the interface"}}
	w, err := (&releaseHold{in: in}).Apply(b, testEnv())
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	want := model.Writes{By: in.By, HoldReleases: []model.HoldRelease{{
		Hold: holdLive, Removal: ledger.Removal{At: testNow, By: testControl, Reason: in.By.Reason},
	}}}
	if !reflect.DeepEqual(w, want) {
		t.Fatalf("Writes = %#v, want %#v", w, want)
	}
	sameBook(t, b, build)
}

// TestReleaseHoldRejects checks each refusal of ReleaseHold, its
// recoverability, and that of two defects the earlier check reports.
func TestReleaseHoldRejects(t *testing.T) {
	type edit = func(*ledger.HoldReleaseInput)
	cause := ledger.Cause{Kind: ledger.CauseKindPending, Pending: "pending-30"}
	var (
		engineWithRun = func(in *ledger.HoldReleaseInput) { in.By.Registrant.Run = "run-5" }
		blankReason   = func(in *ledger.HoldReleaseInput) { in.By.Reason = "" }
		noHold        = func(in *ledger.HoldReleaseInput) { in.Hold = "hold-77" }
		noCause       = func(in *ledger.HoldReleaseInput) { in.By.Cause = cause }
		twoLines      = func(in *ledger.HoldReleaseInput) { in.By.Reason = "settled\nby the user" }
		released      = func(in *ledger.HoldReleaseInput) { in.Hold = holdReleased }
	)
	valid := ledger.HoldReleaseInput{Hold: holdLive, By: ledger.By{Registrant: testEngine, Reason: "settled"}}
	holdMissing := &ledger.NotFoundError{Kind: ledger.RecordKindHold, ID: "hold-77"}
	causeMissing := &ledger.TargetNotFoundError{Role: ledger.TargetRoleCause, Kind: ledger.RecordKindPending, ID: "pending-30"}
	badText := &ledger.TextError{Field: "By.Reason", Problem: ledger.TextProblemNotOneLine}
	for _, tc := range []struct {
		name  string
		edits []edit
		want  error
	}{
		{"engine registrant with a run", []edit{engineWithRun}, ledger.ErrForm},
		{"blank reason", []edit{blankReason}, ledger.ErrForm},
		{"hold missing", []edit{noHold}, holdMissing},
		{"cause missing", []edit{noCause}, causeMissing},
		{"reason on two lines", []edit{twoLines}, badText},
		{"blank reason before missing hold", []edit{blankReason, noHold}, ledger.ErrForm},
		{"missing hold before missing cause", []edit{noHold, noCause}, holdMissing},
		{"missing cause before bad text", []edit{noCause, twoLines}, causeMissing},
		{"bad text before released again", []edit{released, twoLines}, badText},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, err := (&releaseHold{in: edited(valid, tc.edits...)}).Apply(holdBook(nil)(), testEnv())
			assertError(t, err, tc.want)
			if !reflect.DeepEqual(w, model.Writes{}) {
				t.Fatalf("a refused call wrote %#v", w)
			}
		})
	}
}

// TestReleaseHoldTwice checks that releasing a hold again, with the first
// release on the Book, writes nothing and keeps the first release.
func TestReleaseHoldTwice(t *testing.T) {
	in := ledger.HoldReleaseInput{Hold: holdLive, By: ledger.By{Registrant: testEngine, Reason: "settled"}}
	first, err := (&releaseHold{in: in}).Apply(holdBook(nil)(), testEnv())
	if err != nil || len(first.HoldReleases) != 1 {
		t.Fatalf("first call = %#v, %v; want one release", first, err)
	}
	build := holdBook(func(f *bookBuilder) {
		h := f.book.Holds[holdLive]
		h.Released = &first.HoldReleases[0].Removal
		f.book.Holds[holdLive] = h
	})
	b := build()
	again := edited(in, func(in *ledger.HoldReleaseInput) { in.By.Reason = "settled a second time" })
	w, err := (&releaseHold{in: again}).Apply(b, testEnv())
	if err != nil {
		t.Fatalf("second call: %v", err)
	}
	if !reflect.DeepEqual(w, model.Writes{}) {
		t.Fatalf("Writes = %#v, want none", w)
	}
	sameBook(t, b, build)
}

// TestHoldsOnEndedItem checks that no hold is placed on an ended item, and that
// a hold of an ended item is still updated and released.
func TestHoldsOnEndedItem(t *testing.T) {
	build := holdBook(func(f *bookBuilder) { f.event(unitU, ledger.Cancelled{}) })
	ended := &fakeDerivation{ended: map[ids.ItemID]bool{unitU: true}}
	if _, err := (&placeHold{in: placeInput(), derivation: ended}).Apply(build(), testEnv()); !errors.Is(err, ledger.ErrEnded) {
		t.Fatalf("PlaceHold error = %v, want ErrEnded", err)
	}
	update := ledger.HoldUpdateInput{Hold: holdLive, By: ledger.By{Registrant: testEngine}}
	if w, err := (&updateHold{in: update}).Apply(build(), testEnv()); err != nil || len(w.HoldUpdates) != 1 {
		t.Fatalf("UpdateHold = %#v, %v; want one update", w, err)
	}
	release := ledger.HoldReleaseInput{Hold: holdLive, By: ledger.By{Registrant: testEngine, Reason: "unit-9 was cancelled"}}
	if w, err := (&releaseHold{in: release}).Apply(build(), testEnv()); err != nil || len(w.HoldReleases) != 1 {
		t.Fatalf("ReleaseHold = %#v, %v; want one release", w, err)
	}
}

// TestHoldScope checks what each hold mutation names. PlaceHold names the item
// and the counterpart, with the closure. UpdateHold and ReleaseHold know only
// the hold; naming it brings its item and counterpart with their records, all
// that their writes need, so they go without the closure. Each also names the
// awaited pending item and the cause's record.
func TestHoldScope(t *testing.T) {
	by := func(c ledger.Cause) ledger.By { return ledger.By{Registrant: testEngine, Reason: "why", Cause: c} }
	holds := []ids.HoldID{holdLive}
	for _, tc := range []struct {
		name string
		m    model.Mutation
		want model.Scope
	}{
		{"place", &placeHold{in: placeInput()}, model.Scope{
			Items: []ids.ItemID{unitU, unitX}, Closure: true, Pendings: []ids.PendingID{pendingNew},
		}},
		{"place on a task, caused by an event", &placeHold{in: ledger.HoldInput{
			Item: "task-3", Reason: "needs-branch", By: by(ledger.Cause{Kind: ledger.CauseKindEvent, Event: "event-10"}),
		}}, model.Scope{Items: []ids.ItemID{"task-3"}, Closure: true, Events: []ids.EventID{"event-10"}}},
		{"update", &updateHold{in: ledger.HoldUpdateInput{Hold: holdLive, Awaiting: ledger.HoldAwaiting{Pending: pendingNew}}}, model.Scope{
			Holds: holds, Pendings: []ids.PendingID{pendingNew},
		}},
		{"update to a change, caused by a decision", &updateHold{in: ledger.HoldUpdateInput{
			Hold: holdLive, Awaiting: ledger.HoldAwaiting{Change: "the plan of unit-10"},
			By: by(ledger.Cause{Kind: ledger.CauseKindDecision, Decision: "decision-12"}),
		}}, model.Scope{Holds: holds, Decisions: []ids.DecisionID{"decision-12"}}},
		{"release", &releaseHold{in: ledger.HoldReleaseInput{Hold: holdLive}}, model.Scope{Holds: holds}},
		{"release caused by a pending item", &releaseHold{in: ledger.HoldReleaseInput{
			Hold: holdLive, By: by(ledger.Cause{Kind: ledger.CauseKindPending, Pending: "pending-30"}),
		}}, model.Scope{Holds: holds, Pendings: []ids.PendingID{"pending-30"}}},
		{"release caused by a run", &releaseHold{in: ledger.HoldReleaseInput{
			Hold: holdLive, By: by(ledger.Cause{Kind: ledger.CauseKindRun, Run: "run-7"}),
		}}, model.Scope{Holds: holds}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.m.Scope(); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("Scope = %#v, want %#v", got, tc.want)
			}
		})
	}
}
