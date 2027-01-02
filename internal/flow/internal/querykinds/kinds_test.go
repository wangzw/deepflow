package querykinds_test

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/internal/querykinds"
	"github.com/wangzw/deepflow/internal/flow/internal/store/storetest"
)

// TestKindDescriptorsValid checks every kind of Kinds(): a valid descriptor
// of module flow over flow's tables in the caller's transaction, each filter
// accepted by CheckFilter and by List, and the names, sorted and unique.
func TestKindDescriptorsValid(t *testing.T) {
	f := newFixture(t)
	var names []string
	for _, k := range querykinds.Kinds() {
		d := k.Descriptor()
		names = append(names, d.Name)
		if err := querykind.Validate(d); err != nil {
			t.Errorf("%s: %v", d.Name, err)
		}
		if d.Module != flow.ModuleName || d.OwnTransaction {
			t.Errorf("%s: module %q, own transaction %v", d.Name, d.Module, d.OwnTransaction)
		}
		for _, table := range d.Tables {
			if !strings.HasPrefix(table, "flow_") {
				t.Errorf("%s: table %q lacks the flow_ prefix", d.Name, table)
			}
		}
		for _, flt := range d.Filters {
			value := sampleFilterValue(flt)
			values := []any{value}
			if flt.Multiple {
				values = append(values, []any{value})
			}
			for _, v := range values {
				filter := map[string]any{flt.Name: v}
				if err := querykind.CheckFilter(d, filter); err != nil {
					t.Errorf("%s: CheckFilter refuses filter %q: %v", d.Name, flt.Name, err)
					continue
				}
				if _, err := f.list(t, f.ctxA, k, querykind.ListRequest{Filter: filter, Limit: 10}); err != nil {
					t.Errorf("%s: List refuses filter %q: %v", d.Name, flt.Name, err)
				}
			}
		}
	}
	if !slices.IsSorted(names) || len(slices.Compact(slices.Clone(names))) != len(names) {
		t.Errorf("kind names %v are not sorted and unique", names)
	}
	if want := []string{
		"flow.action", "flow.branch_fault", "flow.control", "flow.delivery", "flow.dispatch_entry",
		"flow.dispatch_stop", "flow.grant", "flow.input", "flow.instruction", "flow.pause", "flow.plan_batch",
		"flow.policy", "flow.position", "flow.queue_item", "flow.report", "flow.requirement", "flow.stall",
		"flow.task_record", "flow.timer", "flow.train_unit", "flow.unit_record", "flow.worktree",
	}; !slices.Equal(names, want) {
		t.Errorf("kind names = %v, want %v", names, want)
	}
}

func sampleFilterValue(f querykind.Filter) any {
	switch f.Type {
	case querykind.FieldInteger:
		return float64(0)
	case querykind.FieldBoolean:
		return true
	case querykind.FieldTime:
		return t0.Format(time.RFC3339)
	}
	if len(f.Values) > 0 {
		return f.Values[0]
	}
	return "x"
}

// TestKindsCoverFlowTables checks that the kinds of Kinds() cover every flow
// table of the migrated database, each once.
func TestKindsCoverFlowTables(t *testing.T) {
	var stored []string
	err := storetest.Open(t).Raw(
		`SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'flow\_%' ESCAPE '\'`,
	).Scan(&stored).Error
	if err != nil {
		t.Fatalf("list tables: %v", err)
	}
	if len(stored) == 0 {
		t.Fatal("no flow tables in the migrated database")
	}
	if err := querykind.Coverage(stored, querykinds.Kinds()); err != nil {
		t.Error(err)
	}
}
