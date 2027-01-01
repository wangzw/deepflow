package querykinds

import (
	"context"
	"slices"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/reconcile"
)

var reconcileTables = []string{anomalyTable, checkResultsTable, checkStateTable, excludedPeriodsTable}

// seedKind stores records of the kind k for the tenant in ctx.
func (f *fixture) seedKind(t *testing.T, ctx context.Context, k querykind.Kind) {
	t.Helper()
	switch k.Descriptor().Name {
	case anomalyKindName:
		f.seedAnomalies(t, ctx)
	case waitingUnitKindName:
		f.seedUnits(t, ctx)
	case periodKindName, checkKindName:
		f.seedPeriods(t, ctx)
	default:
		t.Fatalf("no seed for the kind %s", k.Descriptor().Name)
	}
}

// TestEveryReconcileTableHasKind checks that the kinds cover exactly the
// four reconcile tables, both as named here and as found in the migrated
// database, so that a table added later without a kind fails the test.
func TestEveryReconcileTableHasKind(t *testing.T) {
	if err := querykind.Coverage(reconcileTables, Kinds()); err != nil {
		t.Errorf("Coverage of the named tables: %v", err)
	}

	f := newFixture(t)
	var migrated []string
	err := f.read(f.ctx, func(tx *gorm.DB) error {
		return tx.Raw("SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'reconcile\\_%' ESCAPE '\\' ORDER BY name").Scan(&migrated).Error
	})
	if err != nil {
		t.Fatalf("reading the table names: %v", err)
	}
	if !slices.Equal(migrated, reconcileTables) {
		t.Errorf("migrated reconcile tables = %v, want %v", migrated, reconcileTables)
	}
	if err := querykind.Coverage(migrated, Kinds()); err != nil {
		t.Errorf("Coverage of the migrated tables: %v", err)
	}
}

// TestReconcileKindDescriptorsValid checks the kinds' names, order, module
// and descriptors against querykind.Validate.
func TestReconcileKindDescriptorsValid(t *testing.T) {
	kinds := Kinds()
	var names []string
	for _, k := range kinds {
		d := k.Descriptor()
		names = append(names, d.Name)
		if d.Module != reconcile.ModuleName {
			t.Errorf("%s has module %q, want %q", d.Name, d.Module, reconcile.ModuleName)
		}
		if err := querykind.Validate(d); err != nil {
			t.Errorf("Validate(%s): %v", d.Name, err)
		}
		for _, table := range d.Tables {
			if !slices.Contains(reconcileTables, table) {
				t.Errorf("%s claims the table %q, which is not a reconcile table", d.Name, table)
			}
		}
	}
	want := []string{"reconcile.anomaly", "reconcile.check", "reconcile.period", "reconcile.waiting_unit"}
	if !slices.Equal(names, want) {
		t.Errorf("kind names = %v, want %v", names, want)
	}
}

// filterSample returns a value of the filter's type that its kind accepts.
func filterSample(fl querykind.Filter) any {
	switch fl.Type {
	case querykind.FieldBoolean:
		return true
	case querykind.FieldInteger:
		return float64(1)
	case querykind.FieldTime:
		return t0.Format(time.RFC3339Nano)
	case querykind.FieldID:
		return string(projectID(1))
	}
	if len(fl.Values) > 0 {
		return fl.Values[0]
	}
	return "sample"
}

// TestDeclaredFiltersAreServed checks, for every kind, that each declared
// filter (as a scalar and, when it allows several, as an array) passes
// CheckFilter and is served by List, and that every declared field is in a
// seeded record.
func TestDeclaredFiltersAreServed(t *testing.T) {
	for _, k := range Kinds() {
		d := k.Descriptor()
		t.Run(d.Name, func(t *testing.T) {
			f := newFixture(t)
			f.seedKind(t, f.ctx, k)
			for _, fl := range d.Filters {
				values := []any{filterSample(fl)}
				if fl.Multiple {
					values = append(values, []any{filterSample(fl)})
				}
				for _, v := range values {
					filter := map[string]any{fl.Name: v}
					if err := querykind.CheckFilter(d, filter); err != nil {
						t.Errorf("CheckFilter(%v): %v", filter, err)
						continue
					}
					if _, err := f.kindList(f.ctx, k, filter, "", 10); err != nil {
						t.Errorf("List(%v): %v", filter, err)
					}
				}
			}

			page, err := f.kindList(f.ctx, k, nil, "", 10)
			if err != nil || len(page.Items) == 0 {
				t.Fatalf("List = %d items, %v; want seeded records", len(page.Items), err)
			}
			rec, err := f.kindGet(f.ctx, k, page.Items[0].ID)
			if err != nil {
				t.Fatalf("Get(%s): %v", page.Items[0].ID, err)
			}
			wantDeclaredKeys(t, k, rec)
		})
	}
}
