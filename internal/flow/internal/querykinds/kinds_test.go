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

// notCovered lists the flow tables no kind of Kinds() covers yet.
var notCovered = []string{
	"flow_action_sequences", "flow_actions", "flow_branch_faults", "flow_control_records",
	"flow_control_results", "flow_deliveries", "flow_directives", "flow_dispatch_queue",
	"flow_dispatch_stops", "flow_grants", "flow_hold_marks", "flow_inputs",
	"flow_plan_batch_members", "flow_plan_batches", "flow_policies", "flow_positions",
	"flow_project_pauses", "flow_queue_items", "flow_reports", "flow_requirements",
	"flow_stalls", "flow_task_records", "flow_timers", "flow_train_reports",
	"flow_train_units", "flow_unit_records", "flow_worktrees",
}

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
	if want := []string{}; !slices.Equal(names, want) {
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
// table of the migrated database except those of notCovered, which are all
// flow tables that no kind covers.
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
	kinds := querykinds.Kinds()
	for _, table := range notCovered {
		if !slices.Contains(stored, table) {
			t.Errorf("%s is listed as not covered but is not a flow table", table)
		}
		for _, k := range kinds {
			if slices.Contains(k.Descriptor().Tables, table) {
				t.Errorf("%s is listed as not covered but %s covers it", table, k.Descriptor().Name)
			}
		}
	}
	covered := slices.DeleteFunc(stored, func(table string) bool { return slices.Contains(notCovered, table) })
	if err := querykind.Coverage(covered, kinds); err != nil {
		t.Error(err)
	}
}
