package migrations_test

import (
	"maps"
	"reflect"
	"slices"
	"testing"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"gorm.io/gorm"
	"gorm.io/gorm/schema"

	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/telemetry"
	"github.com/wangzw/deepflow/internal/telemetry/internal/store"
	"github.com/wangzw/deepflow/internal/telemetry/migrations"
)

// openDB returns a handle on a fresh database with telemetry's migrations
// applied and speed's tenant plugin installed.
func openDB(t *testing.T) *gorm.DB {
	t.Helper()
	tables := core.Module{Name: telemetry.ModuleName, Resources: []any{db.Migrations{FS: migrations.FS}}}
	return dbtest.OpenWith(t, sqlitetest.Options{DeclarationsOnly: true}, catalog.Module(), tables).DB()
}

func query(t *testing.T, handle *gorm.DB, dest any, sql string, args ...any) {
	t.Helper()
	if err := handle.Raw(sql, args...).Scan(dest).Error; err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

// telemetryTables returns the names of the telemetry_ tables, sorted.
func telemetryTables(t *testing.T, handle *gorm.DB) []string {
	t.Helper()
	var names []string
	query(t, handle, &names,
		`SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'telemetry\_%' ESCAPE '\' ORDER BY name`)
	return names
}

type column struct {
	Name    string
	Type    string
	NotNull bool
	Pk      int
}

func tableColumns(t *testing.T, handle *gorm.DB, table string) []column {
	t.Helper()
	var cols []column
	query(t, handle, &cols, `SELECT name, type, "notnull" AS not_null, pk FROM pragma_table_info(?) ORDER BY cid`, table)
	return cols
}

// primaryKey returns the primary key columns in key order.
func primaryKey(cols []column) []string {
	var key []string
	for pk := 1; ; pk++ {
		i := slices.IndexFunc(cols, func(c column) bool { return c.Pk == pk })
		if i < 0 {
			return key
		}
		key = append(key, cols[i].Name)
	}
}

func columnNames(cols []column) []string {
	names := make([]string, 0, len(cols))
	for _, c := range cols {
		names = append(names, c.Name)
	}
	return names
}

type index struct {
	Name    string
	Unique  bool
	Columns []string
}

// secondaryIndexes returns the indexes of table other than its primary key,
// sorted by name.
func secondaryIndexes(t *testing.T, handle *gorm.DB, table string) []index {
	t.Helper()
	var list []struct {
		Name   string
		Unique bool
		Origin string
	}
	query(t, handle, &list, `SELECT name, "unique", origin FROM pragma_index_list(?) ORDER BY name`, table)
	var out []index
	for _, l := range list {
		if l.Origin == "pk" {
			continue
		}
		ix := index{Name: l.Name, Unique: l.Unique}
		query(t, handle, &ix.Columns, "SELECT name FROM pragma_index_info(?) ORDER BY seqno", l.Name)
		out = append(out, ix)
	}
	return out
}

// TestMigrationsApply checks that the migration applies on a fresh database
// and creates the six tables with their primary keys and indexes, each led by
// tenant_id.
func TestMigrationsApply(t *testing.T) {
	handle := openDB(t)

	var applied int64
	query(t, handle, &applied, "SELECT count(*) FROM db_migrations WHERE module = ? AND file = ?",
		telemetry.ModuleName, "0001_telemetry_tables.sql")
	if applied != 1 {
		t.Fatalf("db_migrations holds %d records of 0001_telemetry_tables.sql, want 1", applied)
	}

	cases := []struct {
		table   string
		primary []string
		indexes []index
	}{
		{"telemetry_commands", []string{"tenant_id", "run_id", "tool_use_id"}, []index{
			{Name: "telemetry_commands_run_at", Columns: []string{"tenant_id", "run_id", "at"}},
		}},
		{"telemetry_drop_counts", []string{"tenant_id", "day", "reason"}, nil},
		{"telemetry_model_usage", []string{"tenant_id", "run_id", "model", "executor"}, nil},
		{"telemetry_raw_events", []string{"tenant_id", "run_id", "sequence"}, []index{
			{Name: "telemetry_raw_events_at", Columns: []string{"tenant_id", "at"}},
		}},
		{"telemetry_runs", []string{"tenant_id", "run_id"}, nil},
		{"telemetry_tool_usage", []string{"tenant_id", "run_id", "tool"}, nil},
	}

	want := make([]string, 0, len(cases))
	for _, c := range cases {
		want = append(want, c.table)
	}
	if got := telemetryTables(t, handle); !slices.Equal(got, want) {
		t.Fatalf("telemetry tables = %q, want %q", got, want)
	}

	for _, c := range cases {
		t.Run(c.table, func(t *testing.T) {
			if got := primaryKey(tableColumns(t, handle, c.table)); !slices.Equal(got, c.primary) {
				t.Errorf("primary key = %q, want %q", got, c.primary)
			}
			got := secondaryIndexes(t, handle, c.table)
			if !slices.EqualFunc(got, c.indexes, func(a, b index) bool {
				return a.Name == b.Name && a.Unique == b.Unique && slices.Equal(a.Columns, b.Columns)
			}) {
				t.Errorf("indexes = %+v, want %+v", got, c.indexes)
			}
		})
	}
}

// whitelist is every column telemetry may store, per table: what
// design-telemetry's whitelist and core data structures allow, and nothing
// else.
var whitelist = map[string][]string{
	"telemetry_runs": {
		"tenant_id", "run_id", "state", "possibly_incomplete", "events_expired", "last_event_at",
	},
	"telemetry_raw_events": {
		"tenant_id", "run_id", "sequence", "kind", "at", "executor", "model",
		"input_tokens", "output_tokens", "cache_read_tokens", "cache_write_tokens",
		"cost_micro_usd", "duration_ms", "status_code", "attempt",
		"tool", "tool_use_id", "result", "error_class",
	},
	"telemetry_commands": {
		"tenant_id", "run_id", "tool_use_id", "at", "text", "full_length", "result", "executor", "source",
	},
	"telemetry_model_usage": {
		"tenant_id", "run_id", "model", "executor",
		"input_tokens", "output_tokens", "cache_read_tokens", "cache_write_tokens",
		"cost_micro_usd", "requests", "errors",
	},
	"telemetry_tool_usage": {
		"tenant_id", "run_id", "tool", "calls", "failures", "total_duration_ms",
	},
	"telemetry_drop_counts": {
		"tenant_id", "day", "reason", "count",
	},
}

// TestColumnsWithinWhitelist checks that the columns of every telemetry_
// table are exactly those on the whitelist, so no attribute outside it can be
// stored.
func TestColumnsWithinWhitelist(t *testing.T) {
	handle := openDB(t)

	tables := telemetryTables(t, handle)
	for table := range whitelist {
		if !slices.Contains(tables, table) {
			t.Errorf("table %s on the whitelist does not exist", table)
		}
	}
	for _, table := range tables {
		allowed, ok := whitelist[table]
		if !ok {
			t.Errorf("table %s is not on the whitelist", table)
			continue
		}
		names := columnNames(tableColumns(t, handle, table))
		for _, name := range names {
			if !slices.Contains(allowed, name) {
				t.Errorf("column %s.%s is not on the whitelist", table, name)
			}
		}
		for _, name := range allowed {
			if !slices.Contains(names, name) {
				t.Errorf("column %s.%s on the whitelist does not exist", table, name)
			}
		}
	}
}

// affinity is the declared column type each GORM data type is stored in.
var affinity = map[schema.DataType]string{
	schema.Bool:   "INTEGER",
	schema.Int:    "INTEGER",
	schema.Uint:   "INTEGER",
	schema.String: "TEXT",
	schema.Time:   "TIMESTAMP",
}

// TestModelsMatchTables checks that each telemetry_ table has one row model
// whose fields map onto exactly the table's columns, with the table's primary
// key, a matching column type, and a pointer field for a nullable column.
func TestModelsMatchTables(t *testing.T) {
	handle := openDB(t)

	models := []any{
		&store.RunRow{},
		&store.RawEventRow{},
		&store.CommandRow{},
		&store.ModelUsageRow{},
		&store.ToolUsageRow{},
		&store.DropCountRow{},
	}

	parsed := make(map[string]*schema.Schema, len(models))
	for _, model := range models {
		stmt := &gorm.Statement{DB: handle}
		if err := stmt.Parse(model); err != nil {
			t.Fatalf("parse %T: %v", model, err)
		}
		if _, dup := parsed[stmt.Schema.Table]; dup {
			t.Fatalf("two models map to table %s", stmt.Schema.Table)
		}
		parsed[stmt.Schema.Table] = stmt.Schema
	}
	modelTables := slices.Sorted(maps.Keys(parsed))
	if tables := telemetryTables(t, handle); !slices.Equal(modelTables, tables) {
		t.Fatalf("model tables = %q, telemetry tables = %q", modelTables, tables)
	}

	for _, table := range modelTables {
		s := parsed[table]
		t.Run(table, func(t *testing.T) {
			cols := tableColumns(t, handle, table)
			names := slices.Sorted(slices.Values(columnNames(cols)))
			if fields := slices.Sorted(slices.Values(s.DBNames)); !slices.Equal(fields, names) {
				t.Fatalf("model %s columns = %q, table columns = %q", s.Name, fields, names)
			}
			if want := primaryKey(cols); !slices.Equal(s.PrimaryFieldDBNames, want) {
				t.Errorf("model %s primary key = %q, table primary key = %q", s.Name, s.PrimaryFieldDBNames, want)
			}
			for _, c := range cols {
				f := s.LookUpField(c.Name)
				if got := affinity[f.GORMDataType]; got != c.Type {
					t.Errorf("field %s.%s has GORM type %q stored as %q, column type is %q",
						s.Name, f.Name, f.GORMDataType, got, c.Type)
				}
				if pointer := f.FieldType.Kind() == reflect.Pointer; pointer == c.NotNull {
					t.Errorf("field %s.%s: pointer %t, column NOT NULL %t", s.Name, f.Name, pointer, c.NotNull)
				}
			}
		})
	}
}
