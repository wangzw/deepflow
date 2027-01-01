package reads

import (
	"errors"
	"maps"
	"slices"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// family returns a Book of task 1 with units 2 and 3 and work item 4 under
// unit 2, where unit 3 depends on unit 2; items named in absent are left out.
func family(absent ...int) *model.Book {
	b := newBook()
	add := func(n int, kind ledger.ItemKind, parent ids.ItemID) {
		if !slices.Contains(absent, n) {
			b.Items[itemID(n)] = ledger.ItemRecord{ID: itemID(n), Kind: kind, Parent: parent}
		}
	}
	add(1, ledger.ItemTask, "")
	add(2, ledger.ItemUnit, itemID(1))
	add(3, ledger.ItemUnit, itemID(1))
	add(4, ledger.ItemWorkItem, itemID(2))
	b.Constraints = []ledger.ConstraintRecord{{Key: ledger.ConstraintKey{
		Kind: ledger.ConstraintDependency, Waiting: itemID(3), Counterpart: itemID(2),
		Until: ledger.UntilLanded, Blocks: ledger.BlocksStart,
	}}}
	return b
}

func newFamilyReader(t *testing.T, absent ...int) (*Reader, *probe) {
	t.Helper()
	p := &probe{book: family(absent...)}
	r, err := New(Config{DB: new(gorm.DB), Store: p, Lookup: p})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return r, p
}

func scopeItems(p *probe) [][]ids.ItemID {
	out := make([][]ids.ItemID, len(p.scopes))
	for i, s := range p.scopes {
		out[i] = s.Items
	}
	return out
}

func sortedItems(b *model.Book) []ids.ItemID { return slices.Sorted(maps.Keys(b.Items)) }

// TestLoadItemsWithAncestors checks that items are loaded with their parents
// and their parents' parents, one round per generation, that each record is
// loaded once and that items the Book holds are not loaded again.
func TestLoadItemsWithAncestors(t *testing.T) {
	ctx, tx := tenantContext(t), new(gorm.DB)

	r, p := newFamilyReader(t)
	b := newBook()
	if err := r.loadItems(ctx, tx, b, itemIDs(4)); err != nil {
		t.Fatalf("loadItems: %v", err)
	}
	if got, want := scopeItems(p), [][]ids.ItemID{itemIDs(4), itemIDs(2), itemIDs(1)}; !slices.EqualFunc(got, want, slices.Equal) {
		t.Errorf("rounds = %v, want %v", got, want)
	}
	if got := sortedItems(b); !slices.Equal(got, itemIDs(1, 2, 4)) {
		t.Errorf("items = %v, want %v", got, itemIDs(1, 2, 4))
	}

	r, p = newFamilyReader(t)
	b = newBook()
	if err := r.loadItems(ctx, tx, b, itemIDs(4, 3, 1, 4)); err != nil {
		t.Fatalf("loadItems: %v", err)
	}
	if got, want := scopeItems(p), [][]ids.ItemID{itemIDs(4, 3, 1), itemIDs(2)}; !slices.EqualFunc(got, want, slices.Equal) {
		t.Errorf("rounds = %v, want %v", got, want)
	}
	if got := sortedItems(b); !slices.Equal(got, itemIDs(1, 2, 3, 4)) || len(b.Constraints) != 1 {
		t.Errorf("items = %v with %d constraints, want %v with 1", got, len(b.Constraints), itemIDs(1, 2, 3, 4))
	}
	if err := r.loadItems(ctx, tx, b, itemIDs(3, 2)); err != nil || len(p.scopes) != 2 {
		t.Errorf("loading items the Book holds: %v, %d rounds in all; want no new round", err, len(p.scopes))
	}

	second := newBook()
	merge(second, b)
	merge(second, b)
	if got := sortedItems(second); !slices.Equal(got, itemIDs(1, 2, 3, 4)) || len(second.Constraints) != 1 {
		t.Errorf("merged twice: items %v with %d constraints, want %v with 1", got, len(second.Constraints), itemIDs(1, 2, 3, 4))
	}
}

// TestLoadItemsMissingParent checks that a parent or an item that does not
// exist is asked for once and stays absent without an error.
func TestLoadItemsMissingParent(t *testing.T) {
	ctx, tx := tenantContext(t), new(gorm.DB)
	r, p := newFamilyReader(t, 2)
	b := newBook()
	if err := r.loadItems(ctx, tx, b, itemIDs(4, 9)); err != nil {
		t.Fatalf("loadItems: %v", err)
	}
	if got, want := scopeItems(p), [][]ids.ItemID{itemIDs(4, 9), itemIDs(2)}; !slices.EqualFunc(got, want, slices.Equal) {
		t.Errorf("rounds = %v, want %v", got, want)
	}
	if got := sortedItems(b); !slices.Equal(got, itemIDs(4)) {
		t.Errorf("items = %v, want %v", got, itemIDs(4))
	}
}

// TestCheckItemsFirstUnknown checks that the existence check names the first
// unknown item in the order given and reads nothing for no items.
func TestCheckItemsFirstUnknown(t *testing.T) {
	ctx, tx := tenantContext(t), new(gorm.DB)
	r, p := newFamilyReader(t)
	err := r.checkItems(ctx, tx, []ids.ItemID{itemID(2), itemID(9), itemID(8), itemID(1)})
	var nf *ledger.NotFoundError
	if !errors.As(err, &nf) || *nf != (ledger.NotFoundError{Kind: ledger.RecordKindItem, ID: string(itemID(9))}) {
		t.Fatalf("error = %v, want item %s not found", err, itemID(9))
	}
	if err := r.checkItems(ctx, tx, itemIDs(1, 4, 1)); err != nil {
		t.Fatalf("known items: %v", err)
	}
	calls := len(p.txs)
	if err := r.checkItems(ctx, tx, nil); err != nil || len(p.txs) != calls {
		t.Fatalf("no items: %v after %d lookups; want nil and none", err, len(p.txs)-calls)
	}
}
