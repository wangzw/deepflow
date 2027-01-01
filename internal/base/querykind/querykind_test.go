package querykind

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"gorm.io/gorm"
)

func validDescriptor() Descriptor {
	return Descriptor{
		Name:        "ledger.items",
		Module:      "ledger",
		Description: "work items",
		Fields: []Field{
			{Name: "id", Type: FieldID, Description: "identifier"},
			{Name: "body", Type: FieldText, Description: "text"},
		},
		Filters: []Filter{
			{Name: "status", Type: FieldString, Description: "state", Values: []string{"open", "done"}, Multiple: true},
			{Name: "count", Type: FieldInteger, Description: "n"},
			{Name: "flag", Type: FieldBoolean, Description: "b"},
			{Name: "since", Type: FieldTime, Description: "t"},
			{Name: "item", Type: FieldID, Description: "i"},
		},
		Tables: []string{"ledger_items", "ledger_events"},
	}
}

func TestValidateDescriptor(t *testing.T) {
	if err := Validate(validDescriptor()); err != nil {
		t.Fatalf("valid descriptor: %v", err)
	}
	if err := Validate(Descriptor{Name: "stats.files", Module: "stats", Description: "files"}); err != nil {
		t.Fatalf("descriptor without tables: %v", err)
	}

	cases := []struct {
		name   string
		mutate func(d *Descriptor)
		want   string
	}{
		{"name without dot", func(d *Descriptor) { d.Name = "ledgeritems" }, "not <module>.<kind>"},
		{"name uppercase", func(d *Descriptor) { d.Name = "ledger.Items" }, "not <module>.<kind>"},
		{"name of other module", func(d *Descriptor) { d.Name = "flow.items" }, "does not start with module"},
		{"empty module", func(d *Descriptor) { d.Module = "" }, "module is empty"},
		{"empty description", func(d *Descriptor) { d.Description = " " }, "description is empty"},
		{"empty field name", func(d *Descriptor) { d.Fields[0].Name = "" }, "field name is empty"},
		{"duplicate field", func(d *Descriptor) { d.Fields[1].Name = "id" }, `field "id" is listed twice`},
		{"unknown field type", func(d *Descriptor) { d.Fields[0].Type = "blob" }, `field "id" has unknown type`},
		{"empty filter name", func(d *Descriptor) { d.Filters[0].Name = "" }, "filter name is empty"},
		{"duplicate filter", func(d *Descriptor) { d.Filters[1].Name = "status" }, `filter "status" is listed twice`},
		{"unknown filter type", func(d *Descriptor) { d.Filters[1].Type = "blob" }, `filter "count" has unknown type`},
		{"non-scalar filter", func(d *Descriptor) { d.Filters[1].Type = FieldList }, `filter "count" has non-scalar type`},
		{"values on non-string filter", func(d *Descriptor) { d.Filters[1].Values = []string{"1"} }, `filter "count" has values`},
		{"table without prefix", func(d *Descriptor) { d.Tables[0] = "items" }, `table "items" does not start with`},
		{"duplicate table", func(d *Descriptor) { d.Tables[1] = "ledger_items" }, `table "ledger_items" is listed twice`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			d := validDescriptor()
			c.mutate(&d)
			err := Validate(d)
			if err == nil {
				t.Fatal("want an error")
			}
			if !strings.Contains(err.Error(), c.want) {
				t.Fatalf("error %q lacks %q", err, c.want)
			}
			if strings.Contains(err.Error(), "\n") {
				t.Fatalf("want exactly one problem, got:\n%v", err)
			}
		})
	}

	t.Run("reports every problem", func(t *testing.T) {
		d := validDescriptor()
		d.Description = ""
		d.Tables = []string{"items"}
		d.Filters[1].Type = FieldObject
		err := Validate(d)
		for _, want := range []string{"description is empty", "does not start with", "non-scalar"} {
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("error %v lacks %q", err, want)
			}
		}
	})
}

func TestCheckFilter(t *testing.T) {
	d := validDescriptor()
	valid := map[string]any{
		"status": []any{"open", "done"},
		"count":  float64(3),
		"flag":   true,
		"since":  "2027-01-01T00:00:00Z",
		"item":   "abc",
	}
	if err := CheckFilter(d, valid); err != nil {
		t.Fatalf("valid filter: %v", err)
	}
	if err := CheckFilter(d, nil); err != nil {
		t.Fatalf("nil filter: %v", err)
	}
	if err := CheckFilter(d, map[string]any{"status": "open"}); err != nil {
		t.Fatalf("single value of a multiple filter: %v", err)
	}

	cases := []struct {
		name   string
		filter map[string]any
		key    string
	}{
		{"unknown key", map[string]any{"nope": "x"}, "nope"},
		{"string given a number", map[string]any{"item": float64(1)}, "item"},
		{"value outside Values", map[string]any{"status": "bogus"}, "status"},
		{"array element outside Values", map[string]any{"status": []any{"open", "bogus"}}, "status"},
		{"integer given text", map[string]any{"count": "3"}, "count"},
		{"integer given fraction", map[string]any{"count": 1.5}, "count"},
		{"boolean given text", map[string]any{"flag": "true"}, "flag"},
		{"time given number", map[string]any{"since": float64(1)}, "since"},
		{"time not RFC 3339", map[string]any{"since": "2027-01-01"}, "since"},
		{"array where not Multiple", map[string]any{"count": []any{float64(1)}}, "count"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := CheckFilter(d, c.filter)
			if !errors.Is(err, ErrInvalidFilter) {
				t.Fatalf("want ErrInvalidFilter, got %v", err)
			}
			if !strings.Contains(err.Error(), `"`+c.key+`"`) {
				t.Fatalf("error %q does not name key %q", err, c.key)
			}
		})
	}
}

type fakeKind struct{ d Descriptor }

func (k fakeKind) Descriptor() Descriptor { return k.d }
func (fakeKind) List(context.Context, *gorm.DB, ListRequest) (Page, error) {
	return Page{}, nil
}
func (fakeKind) Get(context.Context, *gorm.DB, string) (Record, error) { return nil, ErrNotFound }

func TestCoverageReportsMissingAndUnknownTables(t *testing.T) {
	kinds := []Kind{
		fakeKind{Descriptor{Name: "ledger.a", Module: "ledger", Tables: []string{"ledger_a", "ledger_shared"}}},
		fakeKind{Descriptor{Name: "ledger.b", Module: "ledger", Tables: []string{"ledger_shared"}}},
		fakeKind{Descriptor{Name: "stats.files", Module: "stats"}},
	}

	if err := Coverage([]string{"ledger_shared", "ledger_a"}, kinds); err != nil {
		t.Fatalf("matching tables, one covered twice: %v", err)
	}

	err := Coverage([]string{"ledger_z", "ledger_a", "ledger_shared", "ledger_m"}, append(kinds,
		fakeKind{Descriptor{Name: "flow.x", Module: "flow", Tables: []string{"flow_y", "flow_b"}}}))
	var ce *CoverageError
	if !errors.As(err, &ce) {
		t.Fatalf("want *CoverageError, got %v", err)
	}
	if want := []string{"ledger_m", "ledger_z"}; !reflect.DeepEqual(ce.Missing, want) {
		t.Fatalf("Missing = %v, want %v", ce.Missing, want)
	}
	if want := []string{"flow_b", "flow_y"}; !reflect.DeepEqual(ce.Unknown, want) {
		t.Fatalf("Unknown = %v, want %v", ce.Unknown, want)
	}
}
