package migrations_test

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/reconcile"
	"github.com/wangzw/deepflow/internal/reconcile/internal/store"
	"github.com/wangzw/deepflow/internal/reconcile/migrations"
)

func open(t *testing.T) *gorm.DB {
	t.Helper()
	module := core.Module{
		Name:      reconcile.ModuleName,
		Resources: []any{db.Migrations{FS: migrations.FS}},
	}
	return dbtest.OpenWith(t, sqlitetest.Options{DeclarationsOnly: true}, catalog.Module(), module).DB()
}

type column struct {
	Name    string
	NotNull bool
	PK      int
}

func tableColumns(t *testing.T, handle *gorm.DB, table string) []column {
	t.Helper()
	var cols []column
	err := handle.Raw(`SELECT name, "notnull" AS not_null, pk FROM pragma_table_info(?) ORDER BY cid`, table).
		Scan(&cols).Error
	if err != nil {
		t.Fatalf("reading the columns of %s: %v", table, err)
	}
	return cols
}

type index struct {
	Name    string
	Unique  bool
	Partial bool
}

func tableIndexes(t *testing.T, handle *gorm.DB, table string) []index {
	t.Helper()
	var idx []index
	if err := handle.Raw(`SELECT name, "unique", partial FROM pragma_index_list(?)`, table).Scan(&idx).Error; err != nil {
		t.Fatalf("reading the indexes of %s: %v", table, err)
	}
	return idx
}

func indexColumns(t *testing.T, handle *gorm.DB, name string) []string {
	t.Helper()
	var cols []string
	if err := handle.Raw(`SELECT name FROM pragma_index_info(?) ORDER BY seqno`, name).Scan(&cols).Error; err != nil {
		t.Fatalf("reading the columns of index %s: %v", name, err)
	}
	return cols
}

func indexSQL(t *testing.T, handle *gorm.DB, name string) string {
	t.Helper()
	var sql string
	if err := handle.Raw(`SELECT sql FROM sqlite_master WHERE type = 'index' AND name = ?`, name).Scan(&sql).Error; err != nil {
		t.Fatalf("reading the statement of index %s: %v", name, err)
	}
	return strings.Join(strings.Fields(sql), " ")
}

var tableKeys = map[string][]string{
	"reconcile_anomaly_records":  {"tenant_id", "appeared_pos"},
	"reconcile_check_results":    {"tenant_id", "kind", "ref"},
	"reconcile_check_state":      {"tenant_id"},
	"reconcile_excluded_periods": {"tenant_id", "kind", "scope_project", "scope_kind", "scope_id", "start_at"},
}

// TestMigrationsApply checks that the migration creates the four tables with
// their primary keys and the two partial unique indexes, every index led by
// tenant_id.
func TestMigrationsApply(t *testing.T) {
	handle := open(t)

	type partialUnique struct {
		columns []string
		where   string
	}
	wantPartial := map[string]partialUnique{
		"reconcile_anomaly_records_present": {
			columns: []string{"tenant_id", "cause_key"},
			where:   "WHERE cleared_pos IS NULL",
		},
		"reconcile_excluded_periods_open": {
			columns: []string{"tenant_id", "kind", "scope_project", "scope_kind", "scope_id"},
			where:   "WHERE end_at IS NULL",
		},
	}

	gotPartial := map[string]bool{}
	for table, wantKey := range tableKeys {
		cols := tableColumns(t, handle, table)
		if len(cols) == 0 {
			t.Errorf("table %s does not exist", table)
			continue
		}
		var key []column
		for _, c := range cols {
			if c.PK > 0 {
				key = append(key, c)
			}
		}
		slices.SortFunc(key, func(a, b column) int { return a.PK - b.PK })
		var keyNames []string
		for _, c := range key {
			keyNames = append(keyNames, c.Name)
		}
		if !slices.Equal(keyNames, wantKey) {
			t.Errorf("primary key of %s = %v, want %v", table, keyNames, wantKey)
		}

		for _, idx := range tableIndexes(t, handle, table) {
			cols := indexColumns(t, handle, idx.Name)
			if len(cols) == 0 || cols[0] != "tenant_id" {
				t.Errorf("index %s of %s has columns %v, want tenant_id first", idx.Name, table, cols)
			}
			if !idx.Unique || !idx.Partial {
				continue
			}
			gotPartial[idx.Name] = true
			want, ok := wantPartial[idx.Name]
			if !ok {
				t.Errorf("unexpected partial unique index %s on %s", idx.Name, table)
				continue
			}
			if !slices.Equal(cols, want.columns) {
				t.Errorf("index %s has columns %v, want %v", idx.Name, cols, want.columns)
			}
			if sql := indexSQL(t, handle, idx.Name); !strings.HasSuffix(sql, want.where) {
				t.Errorf("index %s is %q, want it to end with %q", idx.Name, sql, want.where)
			}
		}
	}
	for name := range wantPartial {
		if !gotPartial[name] {
			t.Errorf("partial unique index %s is missing", name)
		}
	}
}

// TestModelsMatchTables checks that each model of the store maps exactly to
// the columns of its table, with the same primary key columns and a pointer
// field exactly where the column admits NULL.
func TestModelsMatchTables(t *testing.T) {
	handle := open(t)

	models := []any{&store.AnomalyRecordRow{}, &store.CheckResultRow{}, &store.CheckStateRow{}, &store.ExcludedPeriodRow{}}
	tables := map[string]bool{}
	for _, model := range models {
		stmt := &gorm.Statement{DB: handle}
		if err := stmt.Parse(model); err != nil {
			t.Fatalf("parsing %T: %v", model, err)
		}
		table := stmt.Schema.Table
		tables[table] = true

		cols := map[string]column{}
		for _, c := range tableColumns(t, handle, table) {
			cols[c.Name] = c
		}
		if len(cols) == 0 {
			t.Errorf("%T: table %s does not exist", model, table)
			continue
		}
		fields := map[string]bool{}
		for _, f := range stmt.Schema.Fields {
			if f.DBName == "" {
				continue
			}
			fields[f.DBName] = true
			c, ok := cols[f.DBName]
			if !ok {
				t.Errorf("%T: field %s maps to %s.%s, which does not exist", model, f.Name, table, f.DBName)
				continue
			}
			if f.PrimaryKey != (c.PK > 0) {
				t.Errorf("%T: field %s is primary key %t, column %s.%s is %t", model, f.Name, f.PrimaryKey, table, c.Name, c.PK > 0)
			}
			if nullable := f.FieldType.Kind() == reflect.Pointer; nullable == c.NotNull {
				t.Errorf("%T: field %s is nullable %t, column %s.%s is NOT NULL %t", model, f.Name, nullable, table, c.Name, c.NotNull)
			}
		}
		for name := range cols {
			if !fields[name] {
				t.Errorf("%T: column %s.%s has no field", model, table, name)
			}
		}
	}
	for table := range tableKeys {
		if !tables[table] {
			t.Errorf("table %s has no model", table)
		}
	}
}
