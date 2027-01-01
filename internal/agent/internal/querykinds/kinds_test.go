package querykinds

import (
	"slices"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/internal/store"
	"github.com/wangzw/deepflow/internal/base/querykind"
)

func TestEveryAgentTableHasKind(t *testing.T) {
	f := newFixture(t)
	if err := querykind.Coverage(store.Tables(), Kinds()); err != nil {
		t.Fatalf("coverage of store.Tables(): %v", err)
	}
	var stored []string
	err := f.handle.Raw(
		`SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'agent\_%' ESCAPE '\'`,
	).Scan(&stored).Error
	if err != nil {
		t.Fatalf("list tables: %v", err)
	}
	if len(stored) == 0 {
		t.Fatal("no agent tables found in the migrated database")
	}
	if err := querykind.Coverage(stored, Kinds()); err != nil {
		t.Fatalf("coverage of migrated tables: %v", err)
	}
}

func TestAgentKindDescriptorsValid(t *testing.T) {
	f := newFixture(t)
	kinds := Kinds()
	var names []string
	for _, k := range kinds {
		d := k.Descriptor()
		names = append(names, d.Name)
		if d.Module != agent.ModuleName {
			t.Errorf("%s: module %q", d.Name, d.Module)
		}
		if err := querykind.Validate(d); err != nil {
			t.Errorf("%s: %v", d.Name, err)
		}
		for _, table := range d.Tables {
			if !strings.HasPrefix(table, "agent_") {
				t.Errorf("%s: table %q lacks the agent_ prefix", d.Name, table)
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
				f.read(t, f.ctxA, func(tx *gorm.DB) {
					_, err := k.List(f.ctxA, tx, querykind.ListRequest{Filter: filter, Limit: 10})
					if err != nil {
						t.Errorf("%s: List refuses filter %q: %v", d.Name, flt.Name, err)
					}
				})
			}
		}
	}
	want := []string{"agent.change", "agent.message", "agent.question", "agent.run", "agent.session"}
	if !slices.Equal(names, want) {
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
