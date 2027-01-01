package reads_test

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"

	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/internal/reads"
	. "github.com/wangzw/deepflow/internal/ledger/internal/reads/readstest"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// recordRecorder is a Mem that records every Load scope and every decision and
// pending query.
type recordRecorder struct {
	*Mem
	scopes    []model.Scope
	decisions []model.DecisionQuery
	pendings  []model.PendingQuery
}

func (m *recordRecorder) Load(ctx context.Context, tx *gorm.DB, s model.Scope) (*model.Book, error) {
	m.scopes = append(m.scopes, s)
	return m.Mem.Load(ctx, tx, s)
}

func (m *recordRecorder) Decisions(ctx context.Context, tx *gorm.DB, q model.DecisionQuery) ([]ids.DecisionID, error) {
	m.decisions = append(m.decisions, q)
	return m.Mem.Decisions(ctx, tx, q)
}

func (m *recordRecorder) Pendings(ctx context.Context, tx *gorm.DB, q model.PendingQuery) ([]ids.PendingID, error) {
	m.pendings = append(m.pendings, q)
	return m.Mem.Pendings(ctx, tx, q)
}

func newRecordReader(t *testing.T, book *model.Book) (*reads.Reader, *recordRecorder) {
	t.Helper()
	rec := &recordRecorder{Mem: NewMem(book)}
	r, err := reads.New(reads.Config{DB: sqlitetest.Open(t).DB(), Store: rec, Lookup: rec})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return r, rec
}

func decisionIDs(t *testing.T, r *reads.Reader, f ledger.DecisionFilter) []ids.DecisionID {
	t.Helper()
	f.Limit = 1000
	page, err := r.Decisions(tenantContext(t), nil, f)
	if err != nil {
		t.Fatalf("Decisions(%+v): %v", f, err)
	}
	out := []ids.DecisionID{}
	for _, d := range page.Decisions {
		out = append(out, d.ID)
	}
	return out
}

func pendingIDs(t *testing.T, r *reads.Reader, f ledger.PendingFilter) []ids.PendingID {
	t.Helper()
	f.Limit = 1000
	page, err := r.Pendings(tenantContext(t), nil, f)
	if err != nil {
		t.Fatalf("Pendings(%+v): %v", f, err)
	}
	out := []ids.PendingID{}
	for _, p := range page.Pendings {
		out = append(out, p.ID)
	}
	return out
}

// TestDecisionsFilters checks that each field reaches the port, that the item
// becomes a one-element list and that unknown identifiers select nothing.
func TestDecisionsFilters(t *testing.T) {
	r, rec := newRecordReader(t, Fixture())
	if got := decisionIDs(t, r, ledger.DecisionFilter{Item: UnitBlocked}); !slices.Equal(got, []ids.DecisionID{DecisionUser}) {
		t.Errorf("Decisions(item) = %v, want [%s]", got, DecisionUser)
	}
	q := rec.decisions[0]
	if !slices.Equal(q.Items, []ids.ItemID{UnitBlocked}) {
		t.Errorf("port asked for items %v, want [%s]", q.Items, UnitBlocked)
	}
	if got := decisionIDs(t, r, ledger.DecisionFilter{Project: ProjectA, Source: ledger.DecisionSourceSession}); !slices.Equal(
		got, []ids.DecisionID{DecisionRejects, DecisionProject}) {
		t.Errorf("Decisions(project, source) = %v, want [%s %s]", got, DecisionRejects, DecisionProject)
	}
	got := decisionIDs(t, r, ledger.DecisionFilter{IDs: []ids.DecisionID{"00000000-0000-7000-8000-09ffffffffff", DecisionB}})
	if !slices.Equal(got, []ids.DecisionID{DecisionB}) {
		t.Errorf("Decisions(unknown identifier) = %v, want what exists", got)
	}
	if got := decisionIDs(t, r, ledger.DecisionFilter{Item: UnknownItem}); len(got) != 0 {
		t.Errorf("Decisions(unknown item) = %v, want none", got)
	}
	none, err := r.Decisions(tenantContext(t), nil, ledger.DecisionFilter{Project: ProjectB, Source: ledger.DecisionSourceUser, Limit: 5})
	if err != nil || none.Decisions == nil || len(none.Decisions) != 0 || none.Total != 0 {
		t.Errorf("Decisions(nothing) = %+v, %v, want an empty page", none, err)
	}
}

// TestDecisionsPaging checks that pages follow one another without gaps and
// that only the records of the page are loaded.
func TestDecisionsPaging(t *testing.T) {
	r, rec := newRecordReader(t, Fixture())
	var all []ids.DecisionID
	cursor := ""
	for pages := 0; ; pages++ {
		page, err := r.Decisions(tenantContext(t), nil, ledger.DecisionFilter{Limit: 1, Cursor: cursor})
		if err != nil {
			t.Fatalf("Decisions: %v", err)
		}
		if page.Total != 4 || len(page.Decisions) != 1 {
			t.Fatalf("page %d = %d decisions, total %d, want 1 and 4", pages, len(page.Decisions), page.Total)
		}
		all = append(all, page.Decisions[0].ID)
		if cursor = page.Next; cursor == "" {
			break
		}
		if pages > 4 {
			t.Fatal("paging does not end")
		}
	}
	if !slices.Equal(all, []ids.DecisionID{DecisionRejects, DecisionUser, DecisionProject, DecisionB}) {
		t.Errorf("paging gave %v, want every decision once in order", all)
	}
	for _, s := range rec.scopes {
		if len(s.Decisions) != 1 || len(s.Items) != 0 {
			t.Errorf("Load scope %+v, want one decision", s)
		}
	}
}

// TestPendingsFilters checks the answered and withdrawn filters, including
// that nil does not filter, and that the fields reach the port.
func TestPendingsFilters(t *testing.T) {
	r, rec := newRecordReader(t, Fixture())
	yes, no := true, false
	for _, c := range []struct {
		name string
		f    ledger.PendingFilter
		want []ids.PendingID
	}{
		{"nil flags", ledger.PendingFilter{}, []ids.PendingID{PendingBlocker, PendingAnswered, PendingWithdrawn, PendingProject}},
		{"answered", ledger.PendingFilter{Answered: &yes}, []ids.PendingID{PendingAnswered}},
		{"not withdrawn", ledger.PendingFilter{Withdrawn: &no}, []ids.PendingID{PendingBlocker, PendingAnswered, PendingProject}},
		{"withdrawn and answered", ledger.PendingFilter{Withdrawn: &yes, Answered: &yes}, []ids.PendingID{}},
		{"item", ledger.PendingFilter{Item: UnitStartableB}, []ids.PendingID{PendingWithdrawn}},
		{"unknown identifier", ledger.PendingFilter{IDs: []ids.PendingID{"00000000-0000-7000-8000-0affffffffff", PendingBlocker}}, []ids.PendingID{PendingBlocker}},
	} {
		if got := pendingIDs(t, r, c.f); !slices.Equal(got, c.want) {
			t.Errorf("Pendings(%s) = %v, want %v", c.name, got, c.want)
		}
	}
	q := rec.pendings[1]
	if q.Answered == nil || !*q.Answered || q.Withdrawn != nil {
		t.Errorf("port asked %+v, want Answered set and Withdrawn nil", q)
	}
}

// TestPendingsPaging checks that pages follow one another without gaps and
// that the records of a page come with their answer, withdrawal and notes.
func TestPendingsPaging(t *testing.T) {
	r, rec := newRecordReader(t, Fixture())
	var all []ledger.PendingRecord
	cursor := ""
	for pages := 0; ; pages++ {
		page, err := r.Pendings(tenantContext(t), nil, ledger.PendingFilter{Limit: 2, Cursor: cursor})
		if err != nil {
			t.Fatalf("Pendings: %v", err)
		}
		if page.Total != 4 {
			t.Fatalf("page %d total %d, want 4", pages, page.Total)
		}
		all = append(all, page.Pendings...)
		if cursor = page.Next; cursor == "" {
			break
		}
		if pages > 4 {
			t.Fatal("paging does not end")
		}
	}
	if len(all) != 4 || all[0].ID != PendingBlocker || all[3].ID != PendingProject {
		t.Fatalf("paging gave %d records, want the four in order", len(all))
	}
	if all[1].Answer == nil || all[2].Withdrawn == nil || len(all[3].Notes) != 1 {
		t.Errorf("records lost the answer, the withdrawal or the note: %+v", all)
	}
	if len(rec.scopes) != 2 {
		t.Errorf("made %d Load rounds for two pages, want 2", len(rec.scopes))
	}
}

// TestPendingsProjectIncludesItems checks that a pending item whose subject is
// an item and names no project is selected by the project of the item.
func TestPendingsProjectIncludesItems(t *testing.T) {
	book := Fixture()
	const about ids.PendingID = "00000000-0000-7000-8000-0a0000000009"
	p := book.Pendings[PendingBlocker]
	p.ID, p.Subject = about, ledger.PendingSubject{Item: UnitStartedB}
	book.Pendings[about] = p
	r, _ := newRecordReader(t, book)
	if got := pendingIDs(t, r, ledger.PendingFilter{Project: ProjectB}); !slices.Equal(got, []ids.PendingID{PendingWithdrawn, about}) {
		t.Errorf("Pendings(project B) = %v, want [%s %s]", got, PendingWithdrawn, about)
	}
	if got := pendingIDs(t, r, ledger.PendingFilter{Project: ProjectA}); slices.Contains(got, about) {
		t.Errorf("Pendings(project A) = %v, must not hold %s", got, about)
	}
}

// TestRecordListInvalidQuery checks that a limit out of range and a cursor that
// another method gave fail both listings without reading.
func TestRecordListInvalidQuery(t *testing.T) {
	r, rec := newRecordReader(t, Fixture())
	ctx := tenantContext(t)
	items, err := r.ListItems(ctx, nil, ledger.ItemFilter{Limit: 1})
	if err != nil || items.Next == "" {
		t.Fatalf("ListItems = %+v, %v, want a cursor", items, err)
	}
	for _, limit := range []int{0, -1, 1001} {
		if _, err := r.Decisions(ctx, nil, ledger.DecisionFilter{Limit: limit}); !errors.Is(err, ledger.ErrInvalidQuery) {
			t.Errorf("Decisions(limit %d) error = %v, want ErrInvalidQuery", limit, err)
		}
		if _, err := r.Pendings(ctx, nil, ledger.PendingFilter{Limit: limit}); !errors.Is(err, ledger.ErrInvalidQuery) {
			t.Errorf("Pendings(limit %d) error = %v, want ErrInvalidQuery", limit, err)
		}
	}
	for _, cursor := range []string{"not a cursor", items.Next} {
		if _, err := r.Decisions(ctx, nil, ledger.DecisionFilter{Limit: 1, Cursor: cursor}); !errors.Is(err, ledger.ErrInvalidQuery) {
			t.Errorf("Decisions(cursor %q) error = %v, want ErrInvalidQuery", cursor, err)
		}
		if _, err := r.Pendings(ctx, nil, ledger.PendingFilter{Limit: 1, Cursor: cursor}); !errors.Is(err, ledger.ErrInvalidQuery) {
			t.Errorf("Pendings(cursor %q) error = %v, want ErrInvalidQuery", cursor, err)
		}
	}
	if len(rec.decisions)+len(rec.pendings) != 0 {
		t.Errorf("port asked %d times for an invalid query, want none", len(rec.decisions)+len(rec.pendings))
	}
}

// TestEventsHistory checks that the events of each item come in Seq order, in
// the order the items are given, with a repeated item repeating its group, and
// that deleted events and corrections are kept.
func TestEventsHistory(t *testing.T) {
	r, rec := newRecordReader(t, Fixture())
	got, err := r.Events(tenantContext(t), nil, []ids.ItemID{UnitLanded, UnitReturned, UnitLanded})
	if err != nil {
		t.Fatalf("Events: %v", err)
	}
	fixture := Fixture()
	want := slices.Concat(fixture.Events[UnitLanded], fixture.Events[UnitReturned], fixture.Events[UnitLanded])
	if len(got) != len(want) {
		t.Fatalf("Events returned %d events, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].ID != want[i].ID || got[i].Seq != want[i].Seq {
			t.Errorf("event %d is %s seq %d, want %s seq %d", i, got[i].ID, got[i].Seq, want[i].ID, want[i].Seq)
		}
	}
	var deleted, corrected []ids.EventID
	for _, e := range got {
		if e.Deleted != nil {
			deleted = append(deleted, e.ID)
		}
		if len(e.Corrections) > 0 && e.Corrections[0].Event != nil && e.Corrections[0].Event.Reason != nil {
			corrected = append(corrected, e.ID)
		}
	}
	if len(deleted) != 2 || deleted[0] != deleted[1] || len(corrected) != 1 {
		t.Errorf("deleted %v corrected %v, want the deleted event of %s twice and one correction with the reason before", deleted, corrected, UnitLanded)
	}
	if len(rec.scopes) != 1 || !slices.Equal(rec.scopes[0].Items, []ids.ItemID{UnitReturned, UnitLanded}) {
		t.Errorf("Load scopes %+v, want one round naming each item once", rec.scopes)
	}
	none, err := r.Events(tenantContext(t), nil, nil)
	if err != nil || none == nil || len(none) != 0 {
		t.Errorf("Events(nil) = %v, %v, want an empty list", none, err)
	}
}

// TestEventsCauseDeleted checks that an event whose cause was deleted says so,
// whether the cause is in the same item or in another, and that one whose cause
// stands does not.
func TestEventsCauseDeleted(t *testing.T) {
	book := Fixture()
	same := book.Events[UnitLanded][1]
	for _, e := range book.Events[UnitLanded] {
		if e.Deleted != nil {
			same = e
		}
	}
	book.Events[UnitLanded][len(book.Events[UnitLanded])-1].By.Cause = ledger.Cause{Kind: ledger.CauseKindEvent, Event: same.ID}
	r, _ := newRecordReader(t, book)

	landed, err := r.Events(tenantContext(t), nil, []ids.ItemID{UnitLanded})
	if err != nil {
		t.Fatalf("Events(%s): %v", UnitLanded, err)
	}
	for i, e := range landed {
		if want := i == len(landed)-1; e.CauseDeleted != want {
			t.Errorf("%s event %d CauseDeleted = %v, want %v", UnitLanded, e.Seq, e.CauseDeleted, want)
		}
	}
	other, err := r.Events(tenantContext(t), nil, []ids.ItemID{UnitStartableB})
	if err != nil {
		t.Fatalf("Events(%s): %v", UnitStartableB, err)
	}
	marked := 0
	for _, e := range other {
		if e.CauseDeleted {
			marked++
		}
	}
	if marked != 1 {
		t.Errorf("%s has %d events with a deleted cause in another item, want 1", UnitStartableB, marked)
	}
}

// TestEventsUnknown checks that the first unknown item fails the query before
// any event is loaded.
func TestEventsUnknown(t *testing.T) {
	r, rec := newRecordReader(t, Fixture())
	const other ids.ItemID = "00000000-0000-7000-8000-04fffffffffe"
	_, err := r.Events(tenantContext(t), nil, []ids.ItemID{UnitLanded, other, UnknownItem})
	var nf *ledger.NotFoundError
	if !errors.As(err, &nf) || nf.Kind != ledger.RecordKindItem || nf.ID != string(other) {
		t.Errorf("Events error = %v, want *NotFoundError for %s", err, other)
	}
	if len(rec.scopes) != 0 {
		t.Errorf("Events loaded %d scopes before failing, want none", len(rec.scopes))
	}
}

// eventTxRecorder is a Mem that records the handle of every Load.
type eventTxRecorder struct {
	*Mem
	txs []*gorm.DB
}

func (m *eventTxRecorder) Load(ctx context.Context, tx *gorm.DB, s model.Scope) (*model.Book, error) {
	m.txs = append(m.txs, tx)
	return m.Mem.Load(ctx, tx, s)
}

// TestReaderEvent checks that Event returns the event as Events gives it,
// deleted events included, by loading only that event, and refuses an unknown
// identifier, a missing tenant and runs in the caller's transaction.
func TestReaderEvent(t *testing.T) {
	fixture := Fixture()
	var live, deleted ledger.EventRecord
	for _, e := range fixture.Events[UnitLanded] {
		if e.Deleted != nil {
			deleted = e
		} else {
			live = e
		}
	}
	if deleted.ID == "" || live.ID == "" {
		t.Fatalf("Fixture lacks a live and a deleted event on %s", UnitLanded)
	}

	t.Run("found and deleted", func(t *testing.T) {
		r, rec := newRecordReader(t, Fixture())
		for _, want := range []ledger.EventRecord{live, deleted} {
			got, err := r.Event(tenantContext(t), nil, want.ID)
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Errorf("Event(%s) = %+v, %v, want %+v", want.ID, got, err, want)
			}
		}
		if len(rec.scopes) != 2 || !reflect.DeepEqual(rec.scopes[0], model.Scope{Events: []ids.EventID{live.ID}}) {
			t.Errorf("Event loaded %+v, want one scope naming the event each time", rec.scopes)
		}
	})
	t.Run("unknown", func(t *testing.T) {
		r, _ := newRecordReader(t, Fixture())
		const unknown ids.EventID = "00000000-0000-7000-8000-05ffffffffff"
		got, err := r.Event(tenantContext(t), nil, unknown)
		var nf *ledger.NotFoundError
		if !errors.As(err, &nf) || *nf != (ledger.NotFoundError{Kind: ledger.RecordKindEvent, ID: string(unknown)}) {
			t.Errorf("Event(unknown) error = %v, want *NotFoundError of kind event for %s", err, unknown)
		}
		if !reflect.DeepEqual(got, ledger.EventRecord{}) {
			t.Errorf("Event(unknown) = %+v, want the zero record", got)
		}
	})
	t.Run("no tenant", func(t *testing.T) {
		r, rec := newRecordReader(t, Fixture())
		_, err := r.Event(context.Background(), nil, live.ID)
		if !errors.Is(err, tenant.ErrNoTenantInContext) || len(rec.scopes) != 0 {
			t.Errorf("Event without a tenant = %v with %d loads, want ErrNoTenantInContext and none", err, len(rec.scopes))
		}
	})
	t.Run("caller's transaction", func(t *testing.T) {
		handle := sqlitetest.Open(t).DB()
		rec := &eventTxRecorder{Mem: NewMem(Fixture())}
		r, err := reads.New(reads.Config{DB: handle, Store: rec, Lookup: rec})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		ctx := tenantContext(t)
		err = db.Transact(ctx, handle, func(ctx context.Context, tx *gorm.DB) error {
			got, eventErr := r.Event(ctx, tx, live.ID)
			if eventErr != nil || got.ID != live.ID {
				t.Errorf("Event = %+v, %v", got, eventErr)
			}
			if len(rec.txs) != 1 || rec.txs[0].Statement.ConnPool != tx.Statement.ConnPool {
				t.Error("Event did not load in the caller's transaction")
			}
			return nil
		})
		if err != nil {
			t.Fatalf("Transact: %v", err)
		}
	})
}

// TestRecordQueriesRequireTenant checks that all three queries fail without a
// tenant and read nothing.
func TestRecordQueriesRequireTenant(t *testing.T) {
	r, rec := newRecordReader(t, Fixture())
	ctx := context.Background()
	_, err := r.Decisions(ctx, nil, ledger.DecisionFilter{Limit: 1})
	if !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("Decisions error = %v, want ErrNoTenantInContext", err)
	}
	_, err = r.Pendings(ctx, nil, ledger.PendingFilter{Limit: 1})
	if !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("Pendings error = %v, want ErrNoTenantInContext", err)
	}
	_, err = r.Events(ctx, nil, nil)
	if !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("Events error = %v, want ErrNoTenantInContext", err)
	}
	if len(rec.scopes)+len(rec.decisions)+len(rec.pendings) != 0 {
		t.Errorf("ports called %d times, want none", len(rec.scopes)+len(rec.decisions)+len(rec.pendings))
	}
}
