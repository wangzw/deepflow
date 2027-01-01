package host

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/querykind"
)

func lifecycleKindTime(clock string) time.Time {
	at, err := time.Parse(time.RFC3339Nano, "2027-01-02T"+clock+"Z")
	if err != nil {
		panic(err)
	}
	return at
}

// lifecycleKindRow writes one row of the tenant with a fixed id.
func lifecycleKindRow(t *testing.T, ctx context.Context, roster tenant.Catalog, handle *gorm.DB, owner, id string, kind LifecycleKind, at time.Time, version string) {
	t.Helper()
	entered, err := roster.Enter(ctx, tenant.ID(owner))
	if err != nil {
		t.Fatal(err)
	}
	row := LifecycleRecord{ID: id, Kind: kind, RecordedAt: at.UTC(), Version: version}
	if err := handle.WithContext(entered).Create(&row).Error; err != nil {
		t.Fatal(err)
	}
}

// lifecycleKindSeed creates tenant t_one with five rows: r4 and r3 share a
// time, r1 has a fraction of a second.
func lifecycleKindSeed(t *testing.T, ctx context.Context, roster tenant.Catalog, handle *gorm.DB) context.Context {
	t.Helper()
	lifecycleCreate(t, ctx, roster, "t_one", tenant.StatusActive)
	lifecycleKindRow(t, ctx, roster, handle, "t_one", "r1", LifecycleStart, lifecycleKindTime("10:00:00.5"), "v1")
	lifecycleKindRow(t, ctx, roster, handle, "t_one", "r2", LifecycleStop, lifecycleKindTime("11:00:00"), "v1")
	lifecycleKindRow(t, ctx, roster, handle, "t_one", "r3", LifecycleStart, lifecycleKindTime("12:00:00"), "v2")
	lifecycleKindRow(t, ctx, roster, handle, "t_one", "r4", LifecycleStop, lifecycleKindTime("12:00:00"), "v2")
	lifecycleKindRow(t, ctx, roster, handle, "t_one", "r5", LifecycleStart, lifecycleKindTime("13:00:00"), "v3")
	entered, err := roster.Enter(ctx, "t_one")
	if err != nil {
		t.Fatal(err)
	}
	return entered
}

func lifecycleKindIDs(page querykind.Page) []string {
	var ids []string
	for _, item := range page.Items {
		ids = append(ids, item.ID)
	}
	return ids
}

func TestLifecycleKindDescriptor(t *testing.T) {
	kind := NewLifecycleKind(nil)
	d := kind.Descriptor()
	if err := querykind.Validate(d); err != nil {
		t.Fatal(err)
	}
	if err := querykind.Coverage([]string{LifecycleTable}, []querykind.Kind{kind}); err != nil {
		t.Fatal(err)
	}
	if d.Name != "host.lifecycle" || d.Module != ModuleName || ModuleName != "host" || d.OwnTransaction {
		t.Errorf("descriptor %+v", d)
	}
	if !slices.Equal(d.Tables, []string{"host_lifecycle_records"}) {
		t.Errorf("tables %v", d.Tables)
	}
	types := map[string]querykind.FieldType{}
	for _, f := range d.Fields {
		types[f.Name] = f.Type
	}
	wantFields := map[string]querykind.FieldType{"id": querykind.FieldID, "kind": querykind.FieldString, "recorded_at": querykind.FieldTime, "version": querykind.FieldString}
	if len(types) != len(wantFields) {
		t.Errorf("fields %v, want %v", types, wantFields)
	}
	for name, want := range wantFields {
		if types[name] != want {
			t.Errorf("field %s has type %q, want %q", name, types[name], want)
		}
	}
	filters := map[string]querykind.FieldType{}
	for _, f := range d.Filters {
		filters[f.Name] = f.Type
		if f.Name == "kind" && !slices.Equal(f.Values, []string{"start", "stop"}) {
			t.Errorf("kind values %v", f.Values)
		}
	}
	wantFilters := map[string]querykind.FieldType{"kind": querykind.FieldString, "from": querykind.FieldTime, "to": querykind.FieldTime}
	if len(filters) != len(wantFilters) {
		t.Errorf("filters %v, want %v", filters, wantFilters)
	}
	for name, want := range wantFilters {
		if filters[name] != want {
			t.Errorf("filter %s has type %q, want %q", name, filters[name], want)
		}
	}
}

func TestLifecycleKindList(t *testing.T) {
	lifecycleDrive(t, func(ctx context.Context, reg *core.Registry, handle *gorm.DB, roster tenant.Catalog) error {
		entered := lifecycleKindSeed(t, ctx, roster, handle)
		kind := NewLifecycleKind(handle)
		list := func(filter map[string]any, cursor string, limit int) (querykind.Page, error) {
			return kind.List(entered, nil, querykind.ListRequest{Filter: filter, Cursor: cursor, Limit: limit})
		}

		page, err := list(nil, "", 10)
		if err != nil {
			t.Fatal(err)
		}
		if got := lifecycleKindIDs(page); !slices.Equal(got, []string{"r5", "r4", "r3", "r2", "r1"}) || page.Total != 5 || page.Next != "" {
			t.Errorf("unfiltered: ids %v total %d next %q", got, page.Total, page.Next)
		}
		first := page.Items[0]
		if first.Title != "start v3" || first.Status != "start" || !first.Time.Equal(lifecycleKindTime("13:00:00")) {
			t.Errorf("summary %+v", first)
		}

		cases := []struct {
			name   string
			filter map[string]any
			want   []string
		}{
			{"kind", map[string]any{"kind": "stop"}, []string{"r4", "r2"}},
			{"from inclusive", map[string]any{"from": "2027-01-02T12:00:00Z"}, []string{"r5", "r4", "r3"}},
			{"from before a fraction", map[string]any{"from": "2027-01-02T10:00:00Z"}, []string{"r5", "r4", "r3", "r2", "r1"}},
			{"from after a fraction", map[string]any{"from": "2027-01-02T10:00:01Z"}, []string{"r5", "r4", "r3", "r2"}},
			{"to exclusive", map[string]any{"to": "2027-01-02T12:00:00Z"}, []string{"r2", "r1"}},
			{"to after a fraction", map[string]any{"to": "2027-01-02T10:00:01Z"}, []string{"r1"}},
			{"combined", map[string]any{"kind": "start", "from": "2027-01-02T11:00:00Z", "to": "2027-01-02T13:00:00Z"}, []string{"r3"}},
			{"offset zone", map[string]any{"from": "2027-01-02T20:00:00+08:00", "to": "2027-01-02T21:00:00+08:00"}, []string{"r4", "r3"}},
			{"empty", map[string]any{"kind": "stop", "from": "2027-01-02T13:00:00Z"}, nil},
		}
		for _, c := range cases {
			got, listErr := list(c.filter, "", 10)
			if listErr != nil {
				t.Errorf("%s: %v", c.name, listErr)
				continue
			}
			if ids := lifecycleKindIDs(got); !slices.Equal(ids, c.want) || got.Total != len(c.want) {
				t.Errorf("%s: ids %v total %d, want %v", c.name, ids, got.Total, c.want)
			}
		}

		var seen []string
		cursor := ""
		for pages := 0; ; pages++ {
			if pages > 5 {
				t.Fatal("paging does not end")
			}
			one, listErr := list(nil, cursor, 1)
			if listErr != nil {
				t.Fatal(listErr)
			}
			if one.Total != 5 {
				t.Errorf("page %d total %d, want 5", pages, one.Total)
			}
			seen = append(seen, lifecycleKindIDs(one)...)
			if cursor = one.Next; cursor == "" {
				break
			}
		}
		if !slices.Equal(seen, []string{"r5", "r4", "r3", "r2", "r1"}) {
			t.Errorf("paged ids %v", seen)
		}

		page, err = list(nil, "", 2)
		if err != nil {
			t.Fatal(err)
		}
		lifecycleKindRow(t, ctx, roster, handle, "t_one", "r6", LifecycleStop, lifecycleKindTime("14:00:00"), "v3")
		rest, err := list(nil, page.Next, 10)
		if err != nil {
			t.Fatal(err)
		}
		if got := lifecycleKindIDs(rest); !slices.Equal(got, []string{"r3", "r2", "r1"}) {
			t.Errorf("after a row was added, the rest is %v, want [r3 r2 r1]", got)
		}
		if rest.Total != 6 {
			t.Errorf("total after the addition %d, want 6", rest.Total)
		}

		bad := []struct {
			name   string
			filter map[string]any
			cursor string
		}{
			{"unknown key", map[string]any{"colour": "red"}, ""},
			{"bad kind", map[string]any{"kind": "crash"}, ""},
			{"bad type", map[string]any{"kind": 1.0}, ""},
			{"bad time", map[string]any{"from": "yesterday"}, ""},
			{"array", map[string]any{"kind": []any{"start"}}, ""},
			{"cursor not base64", nil, "!!"},
			{"cursor without a key", nil, "cjE"},
			{"cursor with a bad time", nil, "bm90LWEtdGltZQpyMQ"},
		}
		for _, c := range bad {
			if _, err := list(c.filter, c.cursor, 10); !errors.Is(err, querykind.ErrInvalidFilter) {
				t.Errorf("%s: err = %v, want ErrInvalidFilter", c.name, err)
			}
		}
		return nil
	})
}

func TestLifecycleKindGet(t *testing.T) {
	lifecycleDrive(t, func(ctx context.Context, reg *core.Registry, handle *gorm.DB, roster tenant.Catalog) error {
		entered := lifecycleKindSeed(t, ctx, roster, handle)
		kind := NewLifecycleKind(handle)
		lifecycleKindRow(t, ctx, roster, handle, "t_one", "r7", LifecycleStop, time.Date(2027, 1, 2, 20, 0, 0, 0, time.FixedZone("x", 8*3600)), "v9")
		record, err := kind.Get(entered, nil, "r7")
		if err != nil {
			t.Fatal(err)
		}
		want := querykind.Record{"id": "r7", "kind": "stop", "recorded_at": "2027-01-02T12:00:00Z", "version": "v9"}
		if len(record) != len(want) {
			t.Errorf("record %v, want %v", record, want)
		}
		for key, value := range want {
			if record[key] != value {
				t.Errorf("record[%s] = %v, want %v", key, record[key], value)
			}
		}
		for _, id := range []string{"missing", "", "r1' OR '1'='1", "%"} {
			if _, err := kind.Get(entered, nil, id); !errors.Is(err, querykind.ErrNotFound) {
				t.Errorf("Get(%q) err = %v, want ErrNotFound", id, err)
			}
		}
		return nil
	})
}

func TestLifecycleKindTenants(t *testing.T) {
	lifecycleDrive(t, func(ctx context.Context, reg *core.Registry, handle *gorm.DB, roster tenant.Catalog) error {
		one := lifecycleKindSeed(t, ctx, roster, handle)
		lifecycleCreate(t, ctx, roster, "t_two", tenant.StatusActive)
		lifecycleKindRow(t, ctx, roster, handle, "t_two", "q1", LifecycleStart, lifecycleKindTime("09:00:00"), "w1")
		lifecycleKindRow(t, ctx, roster, handle, "t_two", "q2", LifecycleStop, lifecycleKindTime("09:30:00"), "w1")
		two, err := roster.Enter(ctx, "t_two")
		if err != nil {
			t.Fatal(err)
		}
		kind := NewLifecycleKind(handle)
		for _, c := range []struct {
			name  string
			ctx   context.Context
			ids   []string
			total int
			other string
		}{
			{"t_one", one, []string{"r5", "r4", "r3", "r2", "r1"}, 5, "q1"},
			{"t_two", two, []string{"q2", "q1"}, 2, "r1"},
		} {
			page, err := kind.List(c.ctx, nil, querykind.ListRequest{Limit: 10})
			if err != nil {
				t.Fatal(err)
			}
			if got := lifecycleKindIDs(page); !slices.Equal(got, c.ids) || page.Total != c.total {
				t.Errorf("%s: ids %v total %d, want %v %d", c.name, got, page.Total, c.ids, c.total)
			}
			if _, err := kind.Get(c.ctx, nil, c.other); !errors.Is(err, querykind.ErrNotFound) {
				t.Errorf("%s reads another tenant's %s: err = %v", c.name, c.other, err)
			}
		}
		if _, err := kind.List(ctx, nil, querykind.ListRequest{Limit: 10}); !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("List without a tenant: err = %v, want ErrNoTenantInContext", err)
		}
		return nil
	})
}

func TestLifecycleKindCallerTx(t *testing.T) {
	lifecycleDrive(t, func(ctx context.Context, reg *core.Registry, handle *gorm.DB, roster tenant.Catalog) error {
		entered := lifecycleKindSeed(t, ctx, roster, handle)

		// The kind has no handle of its own, so a result proves the caller's transaction was used.
		err := dbtx.ReadOnly(entered, handle, nil, func(tx *gorm.DB) error {
			kind := NewLifecycleKind(nil)
			page, err := kind.List(entered, tx, querykind.ListRequest{Limit: 2})
			if err != nil {
				return err
			}
			if len(page.Items) != 2 || page.Total != 5 {
				t.Errorf("in the caller's transaction: %d items, total %d", len(page.Items), page.Total)
			}
			record, err := kind.Get(entered, tx, "r1")
			if err != nil {
				return err
			}
			if record["version"] != "v1" {
				t.Errorf("record %v", record)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}

		kind := NewLifecycleKind(handle)
		page, err := kind.List(entered, nil, querykind.ListRequest{Limit: 10})
		if err != nil || page.Total != 5 {
			t.Errorf("nil tx: total %d, err %v", page.Total, err)
		}

		if _, err := kind.List(entered, handle, querykind.ListRequest{Limit: 10}); !errors.Is(err, dbtx.ErrNotTransaction) {
			t.Errorf("List with a handle that is not a transaction: err = %v, want ErrNotTransaction", err)
		}
		if _, err := kind.Get(entered, handle, "r1"); !errors.Is(err, dbtx.ErrNotTransaction) {
			t.Errorf("Get with a handle that is not a transaction: err = %v, want ErrNotTransaction", err)
		}
		return nil
	})
}
