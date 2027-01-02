package migrations_test

import (
	"context"
	"slices"
	"testing"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/migrations"
)

func tableNames(t *testing.T, h *gorm.DB) []string {
	t.Helper()
	var names []string
	if err := h.Raw("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name").Scan(&names).Error; err != nil {
		t.Fatalf("list tables: %v", err)
	}
	return names
}

// TestMigrationsCreateTables checks that speed's migration run applies the
// migration set and that it creates exactly the ten tables, each keyed by
// tenant first, with the unique keys the registrations and issues rely on.
func TestMigrationsCreateTables(t *testing.T) {
	baseline := tableNames(t, dbtest.Open(t).DB())
	declared := core.Module{Name: external.ModuleName, Resources: []any{migrations.Migrations()}}
	h := dbtest.OpenWith(t, sqlitetest.Options{DeclarationsOnly: true}, declared).DB()

	keys := map[string][]string{
		"external_changes":               {"tenant_id", "number"},
		"external_comments":              {"tenant_id", "project_id", "comment_id"},
		"external_forge_credentials":     {"tenant_id", "forge_url"},
		"external_issues":                {"tenant_id", "project_id", "item_id"},
		"external_observation_progress":  {"tenant_id", "project_id"},
		"external_pending_registrations": {"tenant_id", "project_id"},
		"external_projects":              {"tenant_id", "id"},
		"external_target_branches":       {"tenant_id", "project_id", "branch"},
		"external_token_states":          {"tenant_id", "forge_url"},
		"external_write_records":         {"tenant_id", "idempotency_key"},
	}

	var created []string
	for _, name := range tableNames(t, h) {
		if !slices.Contains(baseline, name) {
			created = append(created, name)
		}
	}
	var want []string
	for name := range keys {
		want = append(want, name)
	}
	slices.Sort(want)
	if !slices.Equal(created, want) {
		t.Fatalf("tables created = %v, want %v", created, want)
	}

	for table, wantKey := range keys {
		var key []string
		if err := h.Raw("SELECT name FROM pragma_table_info(?) WHERE pk > 0 ORDER BY pk", table).Scan(&key).Error; err != nil {
			t.Fatalf("read key of %s: %v", table, err)
		}
		if !slices.Equal(key, wantKey) {
			t.Errorf("primary key of %s = %v, want %v", table, key, wantKey)
		}
	}

	unique := map[string][]string{
		"external_projects_repo":              {"tenant_id", "forge_url", "repo_id"},
		"external_pending_registrations_repo": {"tenant_id", "forge_url", "repo_id"},
		"external_issues_ref":                 {"tenant_id", "project_id", "issue_ref"},
	}
	for index, wantCols := range unique {
		var isUnique []int
		if err := h.Raw(`SELECT "unique" FROM pragma_index_list((SELECT tbl_name FROM sqlite_master WHERE type = 'index' AND name = ?)) WHERE name = ?`, index, index).Scan(&isUnique).Error; err != nil {
			t.Fatalf("read index %s: %v", index, err)
		}
		if !slices.Equal(isUnique, []int{1}) {
			t.Errorf("index %s unique flags = %v, want [1]", index, isUnique)
		}
		var cols []string
		if err := h.Raw("SELECT name FROM pragma_index_info(?) ORDER BY seqno", index).Scan(&cols).Error; err != nil {
			t.Fatalf("read columns of index %s: %v", index, err)
		}
		if !slices.Equal(cols, wantCols) {
			t.Errorf("columns of index %s = %v, want %v", index, cols, wantCols)
		}
	}

	applied, err := db.AppliedMigrations(context.Background(), h)
	if err != nil {
		t.Fatalf("applied migrations: %v", err)
	}
	var files []string
	for _, m := range applied {
		if m.Module == external.ModuleName {
			files = append(files, m.File)
		}
	}
	if !slices.Equal(files, []string{"0001_external_tables.sql"}) {
		t.Errorf("applied migrations of %s = %v, want [0001_external_tables.sql]", external.ModuleName, files)
	}
}
