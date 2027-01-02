package querykinds_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/querykinds"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// kindsReader scripts the durations of projectA and an empty view.
func kindsReader() train.Reader {
	fake := durationsFake(nil)
	fake.TrainViewFunc = func(context.Context, *gorm.DB, ids.ProjectID) (train.TrainView, error) { return train.TrainView{}, nil }
	return fake
}

// trainKinds are train's nine kinds over f's store and kindsReader.
func trainKinds(t *testing.T, f *fixture) []querykind.Kind {
	t.Helper()
	kinds := querykinds.Kinds(f.store, kindsReader())
	if len(kinds) != 9 {
		t.Fatalf("Kinds returned %d kinds, want 9", len(kinds))
	}
	return kinds
}

// knownIDs holds, by kind, the id of a record of the fixture.
func knownIDs() map[string]string {
	return map[string]string{
		"train.action":     recID(projectA, "build/5/basic-check"),
		"train.base_check": recID(projectA, string(commit('e'))+"/digest-2"),
		"train.entry":      recID(projectA, "1"),
		"train.event":      recID(projectA, "1"),
		"train.period":     recID(projectA, "1"),
		"train.project":    string(projectA),
		"train.report":     recID(projectA, "1"),
		"train.segment":    recID(projectA, "2"),
		"train.view":       string(projectA),
	}
}

func TestEveryTrainTableHasKind(t *testing.T) {
	f := newFixture(t)
	kinds := trainKinds(t, f)
	if err := querykind.Coverage(store.Tables(), kinds); err != nil {
		t.Errorf("Coverage of store.Tables(): %v", err)
	}
	tables, err := f.db.Migrator().GetTables()
	if err != nil {
		t.Fatalf("GetTables: %v", err)
	}
	var migrated []string
	for _, name := range tables {
		if strings.HasPrefix(name, "train_") {
			migrated = append(migrated, name)
		}
	}
	if err := querykind.Coverage(migrated, kinds); err != nil {
		t.Errorf("Coverage of the migrated train_ tables %v: %v", migrated, err)
	}
	if len(migrated) != len(store.Tables()) {
		t.Errorf("the migrations create %d train_ tables, store.Tables() lists %d", len(migrated), len(store.Tables()))
	}
}

func TestKindsSortedAndValid(t *testing.T) {
	kinds := trainKinds(t, newFixture(t))
	var names []string
	for _, k := range kinds {
		d := k.Descriptor()
		names = append(names, d.Name)
		if err := querykind.Validate(d); err != nil {
			t.Errorf("Validate(%s): %v", d.Name, err)
		}
		if d.Module != train.ModuleName {
			t.Errorf("%s: module %q, want %q", d.Name, d.Module, train.ModuleName)
		}
		if d.OwnTransaction {
			t.Errorf("%s sets OwnTransaction", d.Name)
		}
	}
	want := []string{
		"train.action", "train.base_check", "train.entry", "train.event", "train.period",
		"train.project", "train.report", "train.segment", "train.view",
	}
	if !slices.Equal(names, want) {
		t.Errorf("kinds = %v, want %v", names, want)
	}
}

func TestKindsDeclaredFiltersServed(t *testing.T) {
	f := newFixture(t)
	for _, k := range trainKinds(t, f) {
		d := k.Descriptor()
		for _, fl := range d.Filters {
			var value any
			switch fl.Type {
			case querykind.FieldID:
				value = string(projectA)
			case querykind.FieldBoolean:
				value = true
			case querykind.FieldTime:
				value = timeText(at(0))
			default:
				value = "main"
				if len(fl.Values) > 0 {
					value = fl.Values[0]
				}
			}
			filter := map[string]any{fl.Name: value}
			if err := querykind.CheckFilter(d, filter); err != nil {
				t.Errorf("%s: CheckFilter refuses its declared filter %q: %v", d.Name, fl.Name, err)
				continue
			}
			if _, err := k.List(f.ctx, nil, querykind.ListRequest{Filter: filter, Limit: 5}); err != nil {
				t.Errorf("%s: List refuses its declared filter %q: %v", d.Name, fl.Name, err)
			}
		}
		if _, err := k.List(f.ctx, nil, querykind.ListRequest{Filter: map[string]any{"no_such_filter": 1}, Limit: 5}); !errors.Is(err, querykind.ErrInvalidFilter) {
			t.Errorf("%s: an unknown filter key gave %v, want ErrInvalidFilter", d.Name, err)
		}
	}
}

func TestKindsRecordKeysMatchFields(t *testing.T) {
	f := newFixture(t)
	known := knownIDs()
	for _, k := range trainKinds(t, f) {
		name := k.Descriptor().Name
		id, ok := known[name]
		if !ok {
			t.Errorf("no known id for %s", name)
			continue
		}
		rec, err := k.Get(f.ctx, nil, id)
		if err != nil {
			t.Errorf("%s: Get(%q): %v", name, id, err)
			continue
		}
		wantDeclaredKeys(t, k, rec)
		if _, err := json.Marshal(rec); err != nil {
			t.Errorf("%s: the record does not encode: %v", name, err)
		}
	}
}

// countingReads counts the read-only transactions its store opens.
type countingReads struct {
	store.ReadRepository
	opened int
}

func (r *countingReads) ReadOnly(ctx context.Context, fn func(tx *gorm.DB) error) error {
	r.opened++
	return r.ReadRepository.ReadOnly(ctx, fn)
}

// rowCounts returns the number of rows of every train table in ctx's tenant.
func rowCounts(t *testing.T, f *fixture, ctx context.Context) map[string]int64 {
	t.Helper()
	counts := map[string]int64{}
	for _, table := range store.Tables() {
		var n int64
		// The tenant plugin scopes only a statement whose model embeds
		// tenant.Model.
		if err := f.db.WithContext(ctx).Model(&struct{ tenant.Model }{}).Table(table).Count(&n).Error; err != nil {
			t.Fatalf("counting %s: %v", table, err)
		}
		counts[table] = n
	}
	return counts
}

func TestKindsTenantAndTransaction(t *testing.T) {
	f := newFixture(t)
	known := knownIDs()

	t.Run("no tenant is an error", func(t *testing.T) {
		for _, k := range trainKinds(t, f) {
			name := k.Descriptor().Name
			if _, err := k.List(t.Context(), nil, querykind.ListRequest{Limit: 5}); !errors.Is(err, tenant.ErrNoTenantInContext) {
				t.Errorf("%s: List without a tenant = %v, want ErrNoTenantInContext", name, err)
			}
			if _, err := k.Get(t.Context(), nil, known[name]); !errors.Is(err, tenant.ErrNoTenantInContext) {
				t.Errorf("%s: Get without a tenant = %v, want ErrNoTenantInContext", name, err)
			}
		}
	})

	t.Run("another tenant's ids are not found", func(t *testing.T) {
		for _, k := range trainKinds(t, f) {
			name := k.Descriptor().Name
			if _, err := k.Get(f.other, nil, known[name]); !errors.Is(err, querykind.ErrNotFound) {
				t.Errorf("%s: Get of tenant-a's record as tenant-b = %v, want ErrNotFound", name, err)
			}
		}
	})

	t.Run("the caller's transaction is used, else one is opened", func(t *testing.T) {
		counting := &countingReads{ReadRepository: f.store}
		kinds := querykinds.Kinds(counting, kindsReader())
		if len(kinds) != 9 {
			t.Fatalf("Kinds returned %d kinds, want 9", len(kinds))
		}
		err := f.store.ReadOnly(f.ctx, func(tx *gorm.DB) error {
			for _, k := range kinds {
				name := k.Descriptor().Name
				if _, err := k.List(f.ctx, tx, querykind.ListRequest{Limit: 5}); err != nil {
					t.Errorf("%s: List in the caller's tx: %v", name, err)
				}
				if _, err := k.Get(f.ctx, tx, known[name]); err != nil {
					t.Errorf("%s: Get in the caller's tx: %v", name, err)
				}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("ReadOnly: %v", err)
		}
		if counting.opened != 0 {
			t.Errorf("with the caller's tx the kinds opened %d transactions, want 0", counting.opened)
		}
		for _, k := range kinds {
			name := k.Descriptor().Name
			before := counting.opened
			if _, err := k.List(f.ctx, nil, querykind.ListRequest{Limit: 5}); err != nil {
				t.Errorf("%s: List: %v", name, err)
			}
			if got := counting.opened - before; got != 1 {
				t.Errorf("%s: List without a tx opened %d transactions, want 1", name, got)
			}
			before = counting.opened
			if _, err := k.Get(f.ctx, nil, known[name]); err != nil {
				t.Errorf("%s: Get: %v", name, err)
			}
			if got := counting.opened - before; got != 1 {
				t.Errorf("%s: Get without a tx opened %d transactions, want 1", name, got)
			}
		}
	})

	t.Run("nothing is written", func(t *testing.T) {
		seqBefore, rowsBefore := f.seq.ChangeSeq(), rowCounts(t, f, f.ctx)
		for _, k := range trainKinds(t, f) {
			name := k.Descriptor().Name
			if _, err := k.List(f.ctx, nil, querykind.ListRequest{Limit: 2}); err != nil {
				t.Errorf("%s: List: %v", name, err)
			}
			if _, err := k.Get(f.ctx, nil, known[name]); err != nil {
				t.Errorf("%s: Get: %v", name, err)
			}
		}
		if seq := f.seq.ChangeSeq(); seq != seqBefore {
			t.Errorf("the change sequence moved from %d to %d", seqBefore, seq)
		}
		rowsAfter := rowCounts(t, f, f.ctx)
		for table, n := range rowsBefore {
			if n == 0 || rowsAfter[table] != n {
				t.Errorf("%s: %d rows before, %d after (want equal and not 0)", table, n, rowsAfter[table])
			}
		}
	})
}

// TestKindsRefuseNonPositiveLimit checks that every kind refuses a limit
// below 1 with an error naming the limit, and does not panic on a store
// that has matching records.
func TestKindsRefuseNonPositiveLimit(t *testing.T) {
	f := newFixture(t)
	for _, k := range trainKinds(t, f) {
		for _, limit := range []int{0, -1} {
			_, err := k.List(f.ctx, nil, querykind.ListRequest{Limit: limit})
			if !errors.Is(err, querykind.ErrInvalidFilter) || !strings.Contains(err.Error(), "limit") {
				t.Errorf("%s with limit %d: error %v, want ErrInvalidFilter naming the limit", k.Descriptor().Name, limit, err)
			}
		}
	}
}
