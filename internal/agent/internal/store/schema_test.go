package store

import (
	"cmp"
	"slices"
	"strings"
	"testing"

	"gorm.io/gorm"
)

type indexSpec struct {
	Name    string
	Unique  bool
	Columns []string
	Where   string
}

type foreignSpec struct {
	Table string
	From  []string
	To    []string
}

func query(t *testing.T, handle *gorm.DB, dest any, sql string, args ...any) {
	t.Helper()
	if err := handle.Raw(sql, args...).Scan(dest).Error; err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

func tableIndexes(t *testing.T, handle *gorm.DB, table string) []indexSpec {
	t.Helper()
	var list []struct {
		Name    string
		Unique  bool
		Origin  string
		Partial bool
	}
	query(t, handle, &list, `SELECT name, "unique", origin, partial FROM pragma_index_list(?)`, table)
	var out []indexSpec
	for _, l := range list {
		if l.Origin == "pk" {
			continue
		}
		spec := indexSpec{Name: l.Name, Unique: l.Unique}
		query(t, handle, &spec.Columns, "SELECT name FROM pragma_index_info(?) ORDER BY seqno", l.Name)
		if l.Partial {
			var sql string
			query(t, handle, &sql, "SELECT sql FROM sqlite_master WHERE type = 'index' AND name = ?", l.Name)
			_, spec.Where, _ = strings.Cut(strings.Join(strings.Fields(sql), " "), " WHERE ")
		}
		out = append(out, spec)
	}
	slices.SortFunc(out, func(a, b indexSpec) int { return cmp.Compare(a.Name, b.Name) })
	return out
}

func tableForeignKeys(t *testing.T, handle *gorm.DB, table string) []foreignSpec {
	t.Helper()
	var list []struct {
		ID    int
		Table string
		From  string
		To    string
	}
	query(t, handle, &list, `SELECT id, "table", "from", "to" FROM pragma_foreign_key_list(?) ORDER BY id, seq`, table)
	var out []foreignSpec
	for i, l := range list {
		if i == 0 || l.ID != list[i-1].ID {
			out = append(out, foreignSpec{Table: l.Table})
		}
		last := &out[len(out)-1]
		last.From, last.To = append(last.From, l.From), append(last.To, l.To)
	}
	return out
}

// TestMigrationSchema checks that the migration applies on a fresh database and
// gives each table its primary key led by tenant_id, its unique, partial unique
// and plain indexes, including those that serve the two cross-tenant reads, and
// its foreign keys, and that each row model maps onto exactly its table's
// columns and primary key. It needs no tenant context.
func TestMigrationSchema(t *testing.T) {
	handle := openDB(t)

	var foreignKeys bool
	query(t, handle, &foreignKeys, "PRAGMA foreign_keys")
	if !foreignKeys {
		t.Fatal("foreign keys are off")
	}

	toSessions := []foreignSpec{{Table: "agent_sessions", From: []string{"tenant_id", "session_id"}, To: []string{"tenant_id", "id"}}}
	toRuns := []foreignSpec{{Table: "agent_runs", From: []string{"tenant_id", "run_id"}, To: []string{"tenant_id", "id"}}}
	cases := []struct {
		model   any
		table   string
		primary []string
		indexes []indexSpec
		foreign []foreignSpec
	}{
		{&SessionRow{}, "agent_sessions", []string{"tenant_id", "id"}, []indexSpec{
			{Name: "agent_sessions_project", Columns: []string{"tenant_id", "project_id", "item_id"}},
			{Name: "agent_sessions_start_key", Unique: true, Columns: []string{"tenant_id", "start_key"}, Where: "start_key <> ''"},
		}, nil},
		{&RunRow{}, "agent_runs", []string{"tenant_id", "id"}, []indexSpec{
			{Name: "agent_runs_id", Columns: []string{"id"}},
			{Name: "agent_runs_idempotency_key", Unique: true, Columns: []string{"tenant_id", "idempotency_key"}, Where: "idempotency_key <> ''"},
			{Name: "agent_runs_outcome_kind", Columns: []string{"tenant_id", "outcome_kind"}},
			{Name: "agent_runs_session", Columns: []string{"tenant_id", "session_id", "started_at", "id"}},
			{Name: "agent_runs_token_digest", Columns: []string{"token_digest"}},
		}, toSessions},
		{&RunModelUsageRow{}, "agent_run_model_usage", []string{"tenant_id", "run_id", "role", "model"}, nil, toRuns},
		{&InputMessageRow{}, "agent_input_messages", []string{"tenant_id", "run_id", "id"}, []indexSpec{
			{Name: "agent_input_messages_seq", Unique: true, Columns: []string{"tenant_id", "run_id", "seq"}},
		}, toRuns},
		{&QuestionRow{}, "agent_questions", []string{"tenant_id", "id"}, nil, toRuns},
		{&RunChangeRow{}, "agent_run_changes", []string{"tenant_id", "stream", "seq"}, nil, nil},
	}

	for _, c := range cases {
		t.Run(c.table, func(t *testing.T) {
			var columns []struct {
				Name string
				Pk   int
			}
			query(t, handle, &columns, "SELECT name, pk FROM pragma_table_info(?)", c.table)
			var names []string
			primary := make([]string, len(c.primary))
			for _, col := range columns {
				names = append(names, col.Name)
				if col.Pk > 0 && col.Pk <= len(primary) {
					primary[col.Pk-1] = col.Name
				} else if col.Pk > 0 {
					t.Errorf("primary key has more columns than %q", c.primary)
				}
			}
			if !slices.Equal(primary, c.primary) {
				t.Errorf("primary key = %q, want %q", primary, c.primary)
			}

			stmt := &gorm.Statement{DB: handle}
			if err := stmt.Parse(c.model); err != nil {
				t.Fatalf("parse model: %v", err)
			}
			if stmt.Schema.Table != c.table {
				t.Errorf("model table = %q, want %q", stmt.Schema.Table, c.table)
			}
			modelColumns := slices.Sorted(slices.Values(stmt.Schema.DBNames))
			if slices.Sort(names); !slices.Equal(modelColumns, names) {
				t.Errorf("model columns = %q, table columns = %q", modelColumns, names)
			}
			if !slices.Equal(stmt.Schema.PrimaryFieldDBNames, c.primary) {
				t.Errorf("model primary key = %q, want %q", stmt.Schema.PrimaryFieldDBNames, c.primary)
			}

			if got := tableIndexes(t, handle, c.table); !slices.EqualFunc(got, c.indexes, func(a, b indexSpec) bool {
				return a.Name == b.Name && a.Unique == b.Unique && slices.Equal(a.Columns, b.Columns) && a.Where == b.Where
			}) {
				t.Errorf("indexes = %+v, want %+v", got, c.indexes)
			}
			if got := tableForeignKeys(t, handle, c.table); !slices.EqualFunc(got, c.foreign, func(a, b foreignSpec) bool {
				return a.Table == b.Table && slices.Equal(a.From, b.From) && slices.Equal(a.To, b.To)
			}) {
				t.Errorf("foreign keys = %+v, want %+v", got, c.foreign)
			}
		})
	}
}

// TestTablesMatchMigration checks that Tables lists exactly the agent tables of
// the migrated database, sorted.
func TestTablesMatchMigration(t *testing.T) {
	handle := openDB(t)
	var tables []string
	query(t, handle, &tables, "SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'agent\\_%' ESCAPE '\\' ORDER BY name")
	if got := Tables(); !slices.Equal(got, tables) {
		t.Fatalf("Tables() = %q, migrated tables = %q", got, tables)
	}
}
