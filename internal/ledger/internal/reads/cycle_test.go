package reads_test

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"

	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/derive"
	"github.com/wangzw/deepflow/internal/ledger/internal/cycle"
	"github.com/wangzw/deepflow/internal/ledger/internal/reads"
	. "github.com/wangzw/deepflow/internal/ledger/internal/reads/readstest"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// changes declares the methods of ledger.Reader that reads.Queries lacks.
type changes interface {
	changeseq.Waiter
	Changes(ctx context.Context, tx *gorm.DB, q ledger.ChangeQuery) (ledger.ChangePage, error)
	Change(ctx context.Context, tx *gorm.DB, number int64) (ledger.Change, error)
	RecentChanges(ctx context.Context, tx *gorm.DB, q ledger.RecentQuery) ([]ledger.Change, error)
	LatestChange(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (int64, error)
}

type composite struct {
	*reads.Reader
	changes
}

var (
	_ reads.Queries = (*reads.Reader)(nil)
	_ ledger.Reader = composite{}
)

// newCycleReader returns a Reader over book, on a database without tables.
func newCycleReader(t *testing.T, book *model.Book) (*reads.Reader, *recorder) {
	t.Helper()
	rec := &recorder{Mem: NewMem(book)}
	r, err := reads.New(reads.Config{DB: sqlitetest.Open(t).DB(), Store: rec, Lookup: rec})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return r, rec
}

func proposeDependency(waiting, counterpart ids.ItemID) ledger.CycleProposal {
	return ledger.CycleProposal{Constraints: []ledger.ProposedConstraint{DependsOn(Existing(waiting), Existing(counterpart))}}
}

// deleteEvent marks the item's events of the given kind deleted.
func deleteEvent(b *model.Book, item ids.ItemID, kind ledger.EventKind) {
	for i, e := range b.Events[item] {
		if e.Kind == kind {
			b.Events[item][i].Deleted = &ledger.Deletion{At: e.At, Reason: "deleted by the test"}
		}
	}
}

// TestReaderCoversLedgerReader checks that Reader and the change reads make up
// ledger.Reader, whose queries Reader answers.
func TestReaderCoversLedgerReader(t *testing.T) {
	r, _ := newMemReader(t)
	var full ledger.Reader = composite{Reader: r}
	got, err := full.CheckCycle(tenantContext(t), nil, ledger.CycleProposal{})
	if err != nil || got.Cycle {
		t.Errorf("CheckCycle through ledger.Reader = %+v, %v, want no cycle", got, err)
	}
}

// TestCheckCycleFindsCycle checks that a dependency closing a cycle across
// projects is found, with the answer the check gives over the whole ledger.
func TestCheckCycleFindsCycle(t *testing.T) {
	r, _ := newMemReader(t)
	p := proposeDependency(UnitStartedB, UnitBlocked)
	got, err := r.CheckCycle(tenantContext(t), nil, p)
	if err != nil {
		t.Fatalf("CheckCycle: %v", err)
	}
	whole := Fixture()
	want, err := cycle.CheckProposal(whole, func(id ids.ItemID) bool {
		s, sErr := derive.Status(whole, id)
		return sErr == nil && !s.Ended()
	}, p)
	if err != nil || !want.Cycle {
		t.Fatalf("CheckProposal over the whole fixture = %+v, %v, want a cycle", want, err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("CheckCycle = %+v, want %+v", got, want)
	}
	projects := map[ids.ProjectID]bool{}
	for _, id := range got.Items {
		projects[whole.Items[id].Project] = true
	}
	if !projects[ProjectA] || !projects[ProjectB] {
		t.Errorf("items on the cycle %v come from projects %v, want both %s and %s", got.Items, projects, ProjectA, ProjectB)
	}
}

// TestCheckCycleNoCycle checks that a proposal closing no cycle, and an empty
// one, give no cycle and no items.
func TestCheckCycleNoCycle(t *testing.T) {
	r, _ := newMemReader(t)
	for name, p := range map[string]ledger.CycleProposal{
		"dependency": proposeDependency(UnitStartableB, UnitBlocked),
		"empty":      {},
	} {
		got, err := r.CheckCycle(tenantContext(t), nil, p)
		if err != nil || !reflect.DeepEqual(got, ledger.CycleResult{}) {
			t.Errorf("CheckCycle(%s) = %+v, %v, want no cycle", name, got, err)
		}
	}
}

// TestCheckCycleEndedItemsTakeNoPart checks that an ended counterpart closes
// no cycle that it would close while open.
func TestCheckCycleEndedItemsTakeNoPart(t *testing.T) {
	p := proposeDependency(UnitLanded, UnitBlocked)
	r, _ := newCycleReader(t, Fixture())
	got, err := r.CheckCycle(tenantContext(t), nil, p)
	if err != nil || got.Cycle {
		t.Errorf("CheckCycle with %s landed = %+v, %v, want no cycle", UnitLanded, got, err)
	}
	reopened := Fixture()
	deleteEvent(reopened, UnitLanded, ledger.EventLanded)
	r, _ = newCycleReader(t, reopened)
	got, err = r.CheckCycle(tenantContext(t), nil, p)
	want := []ids.ItemID{UnitLanded, UnitBlocked}
	if err != nil || !got.Cycle || !slices.Equal(slices.Sorted(slices.Values(got.Items)), want) {
		t.Errorf("CheckCycle with %s open = %+v, %v, want a cycle through %v", UnitLanded, got, err, want)
	}
}

// TestCheckCycleLoadsOpenGraph checks that the query loads the open graph and
// the existing items the proposal names, once each, in one load.
func TestCheckCycleLoadsOpenGraph(t *testing.T) {
	r, rec := newMemReader(t)
	newUnit := ledger.ItemRef{Ref: "new-unit"}
	p := ledger.CycleProposal{
		Items: []ledger.ProposedItem{{Ref: newUnit.Ref, Kind: ledger.ItemUnit, Parent: Existing(TaskB)}},
		Constraints: []ledger.ProposedConstraint{
			DependsOn(newUnit, Existing(UnitBlocked)),
			DependsOn(Existing(UnitStartedB), newUnit),
			DependsOn(Existing(UnitStartedB), Existing(UnitBlocked)),
		},
	}
	if _, err := r.CheckCycle(tenantContext(t), nil, p); err != nil {
		t.Fatalf("CheckCycle: %v", err)
	}
	want := []model.Scope{{Items: []ids.ItemID{UnitBlocked, TaskB, UnitStartedB}, OpenGraph: true}}
	if !reflect.DeepEqual(rec.scopes, want) {
		t.Errorf("Load scopes = %+v, want %+v", rec.scopes, want)
	}
}

// TestCheckCyclePassesErrors checks that the check's errors for a malformed
// proposal and an unknown item, and the derivation's errors, are returned.
func TestCheckCyclePassesErrors(t *testing.T) {
	r, _ := newMemReader(t)
	for name, p := range map[string]ledger.CycleProposal{
		"empty ref": {Items: []ledger.ProposedItem{{Kind: ledger.ItemUnit, Parent: Existing(TaskA)}}},
		"no waiting item": {Constraints: []ledger.ProposedConstraint{
			DependsOn(ledger.ItemRef{}, Existing(UnitBlocked)),
		}},
	} {
		if _, err := r.CheckCycle(tenantContext(t), nil, p); !errors.Is(err, ledger.ErrInvalidQuery) {
			t.Errorf("CheckCycle(%s) error = %v, want ErrInvalidQuery", name, err)
		}
	}
	_, err := r.CheckCycle(tenantContext(t), nil, proposeDependency(UnitBlocked, UnknownItem))
	var nf *ledger.NotFoundError
	if !errors.As(err, &nf) || nf.Kind != ledger.RecordKindItem || nf.ID != string(UnknownItem) {
		t.Errorf("CheckCycle(unknown) error = %v, want *NotFoundError for %s", err, UnknownItem)
	}
	broken := Fixture()
	deleteEvent(broken, UnitBlocked, ledger.EventCreated)
	r, _ = newCycleReader(t, broken)
	if _, err := r.CheckCycle(tenantContext(t), nil, proposeDependency(UnitStartedB, UnitBlocked)); !errors.Is(err, derive.ErrIncomplete) {
		t.Errorf("CheckCycle(item without a status event) error = %v, want derive.ErrIncomplete", err)
	}
}

// TestCheckCycleRequiresTenant checks that the query fails without a tenant
// and loads nothing.
func TestCheckCycleRequiresTenant(t *testing.T) {
	r, rec := newMemReader(t)
	_, err := r.CheckCycle(context.Background(), nil, proposeDependency(UnitStartedB, UnitBlocked))
	if !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("CheckCycle error = %v, want ErrNoTenantInContext", err)
	}
	if len(rec.scopes)+len(rec.queries) != 0 {
		t.Errorf("ports called %d times, want none", len(rec.scopes)+len(rec.queries))
	}
}
