package intake

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/querykind"
)

// queryDescriptorKind is a kind that only describes itself.
type queryDescriptorKind struct {
	desc querykind.Descriptor
}

func (k *queryDescriptorKind) Descriptor() querykind.Descriptor { return k.desc }

func (k *queryDescriptorKind) List(context.Context, *gorm.DB, querykind.ListRequest) (querykind.Page, error) {
	return querykind.Page{}, errors.New("not listable")
}

func (k *queryDescriptorKind) Get(context.Context, *gorm.DB, string) (querykind.Record, error) {
	return nil, querykind.ErrNotFound
}

// queryValidKind returns a kind whose descriptor passes querykind.Validate.
func queryValidKind(module, name string) *queryDescriptorKind {
	return &queryDescriptorKind{desc: querykind.Descriptor{
		Name:        module + "." + name,
		Module:      module,
		Description: "The " + name + " of " + module + ".",
		Fields:      []querykind.Field{{Name: "id", Type: querykind.FieldID, Description: "Identifier."}},
	}}
}

func TestQueryKindRegistryRejectsDuplicates(t *testing.T) {
	t.Run("same module twice", func(t *testing.T) {
		_, err := newQueryKindRegistry(queryValidKind("ledger", "items"), queryValidKind("ledger", "items"))
		want := `kind "ledger.items" is registered by module "ledger" and by module "ledger"`
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("got %v, want an error containing %s", err, want)
		}
	})

	t.Run("two modules", func(t *testing.T) {
		other := queryValidKind("ledger", "items")
		other.desc.Module = "flow"
		reg, err := newQueryKindRegistry(queryValidKind("ledger", "items"), other)
		want := `kind "ledger.items" is registered by module "ledger" and by module "flow"`
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("got %v, want an error containing %s", err, want)
		}
		if reg != nil {
			t.Fatal("a registry came back with the error")
		}
	})

	t.Run("distinct names", func(t *testing.T) {
		kinds := []*queryDescriptorKind{
			queryValidKind("reconcile", "anomalies"),
			queryValidKind("flow", "units"),
			queryValidKind("ledger", "items"),
		}
		reg, err := newQueryKindRegistry(kinds[0], kinds[1], kinds[2])
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		for _, d := range reg.descriptors() {
			names = append(names, d.Name)
		}
		if want := []string{"flow.units", "ledger.items", "reconcile.anomalies"}; !slices.Equal(names, want) {
			t.Fatalf("listed %v, want %v", names, want)
		}
		for _, k := range kinds {
			got, desc, err := reg.lookup(k.desc.Name)
			if err != nil || got != querykind.Kind(k) || desc.Name != k.desc.Name {
				t.Fatalf("lookup %q: %v %+v %v", k.desc.Name, got, desc, err)
			}
		}
		if _, _, err := reg.lookup("flow.missing"); !errors.Is(err, querykind.ErrUnknownKind) {
			t.Fatalf("unknown name: %v", err)
		}
	})
}

func TestQueryKindRegistryRejectsInvalidDescriptor(t *testing.T) {
	noDescription := queryValidKind("ledger", "items")
	noDescription.desc.Description = ""
	listFilter := queryValidKind("flow", "units")
	listFilter.desc.Filters = []querykind.Filter{{Name: "tags", Type: querykind.FieldList, Description: "Tags."}}
	wrongTable := queryValidKind("exec", "commands")
	wrongTable.desc.Tables = []string{"agent_runs"}

	t.Run("one", func(t *testing.T) {
		_, err := newQueryKindRegistry(queryValidKind("reconcile", "anomalies"), noDescription)
		want := querykind.Validate(noDescription.desc)
		if want == nil {
			t.Fatal("the test descriptor passes querykind.Validate")
		}
		if err == nil || !strings.Contains(err.Error(), want.Error()) {
			t.Fatalf("got %v, want an error containing %q", err, want)
		}
	})

	t.Run("several", func(t *testing.T) {
		reg, err := newQueryKindRegistry(noDescription, queryValidKind("reconcile", "anomalies"), listFilter, nil, wrongTable)
		if err == nil || reg != nil {
			t.Fatalf("got %v %v, want only an error", reg, err)
		}
		for _, k := range []*queryDescriptorKind{noDescription, listFilter, wrongTable} {
			want := querykind.Validate(k.desc)
			if want == nil {
				t.Fatalf("test descriptor %q passes querykind.Validate", k.desc.Name)
			}
			if !strings.Contains(err.Error(), want.Error()) {
				t.Fatalf("error %q does not report %q", err, want)
			}
		}
		if !strings.Contains(err.Error(), "kind 3 is nil") {
			t.Fatalf("error %q does not report the nil kind", err)
		}
	})
}

func TestQueryKindsListsDescriptors(t *testing.T) {
	items := &queryDescriptorKind{desc: querykind.Descriptor{
		Name:        "ledger.items",
		Module:      "ledger",
		Description: "Tasks, units and work items.",
		Fields: []querykind.Field{
			{Name: "id", Type: querykind.FieldID, Description: "Identifier."},
			{Name: "body", Type: querykind.FieldText, Description: "Description."},
		},
		Filters: []querykind.Filter{
			{Name: "state", Type: querykind.FieldString, Description: "State.", Values: []string{"open", "done"}, Multiple: true},
			{Name: "project", Type: querykind.FieldID, Description: "Project."},
		},
		Tables: []string{"ledger_items"},
	}}
	usage := &queryDescriptorKind{desc: querykind.Descriptor{
		Name:        "stats.usage",
		Module:      "stats",
		Description: "Usage, computed on each call.",
		Fields:      []querykind.Field{{Name: "cost", Type: querykind.FieldObject, Description: "Cost."}},
	}}
	reg, err := newQueryKindRegistry(usage, items)
	if err != nil {
		t.Fatal(err)
	}

	g := &fakeGuard{}
	rec := serveTool(newTool(g, queryKindsOperation(), AudienceAll, queryKindsHandler(reg)))
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d body %s", rec.Code, rec.Body)
	}
	const want = `{"kinds": [
		{"name": "ledger.items", "module": "ledger", "description": "Tasks, units and work items.",
		 "fields": [
			{"name": "id", "type": "id", "description": "Identifier."},
			{"name": "body", "type": "text", "description": "Description."}],
		 "filters": [
			{"name": "state", "type": "string", "description": "State.", "values": ["open", "done"], "multiple": true},
			{"name": "project", "type": "id", "description": "Project.", "multiple": false}]},
		{"name": "stats.usage", "module": "stats", "description": "Usage, computed on each call.",
		 "fields": [{"name": "cost", "type": "object", "description": "Cost."}],
		 "filters": []}]}`
	var gotJSON, wantJSON any
	if err := json.Unmarshal(rec.Body.Bytes(), &gotJSON); err != nil {
		t.Fatalf("body %s: %v", rec.Body, err)
	}
	if err := json.Unmarshal([]byte(want), &wantJSON); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(gotJSON, wantJSON) {
		t.Fatalf("body %s\nwant %s", rec.Body, want)
	}
	if !slices.Equal(g.admitted, []string{"query_kinds"}) {
		t.Fatalf("admitted %v", g.admitted)
	}
	if f := g.finishCalls(); len(f) != 1 || f[0].ToolID != "query_kinds" || f[0].Err != nil {
		t.Fatalf("finishes %+v", f)
	}
}
