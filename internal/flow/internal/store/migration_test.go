package store

import (
	"errors"
	"io/fs"
	"net/url"
	"slices"
	"testing"
	"testing/fstest"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/internal/store/storetest"
	"github.com/wangzw/deepflow/internal/flow/migrations"
)

// openBefore returns a handle on a fresh database opened as storetest.Open
// opens one, with only those of flow's migrations applied whose names sort
// before file.
func openBefore(t *testing.T, file string) *gorm.DB {
	t.Helper()
	entries, err := fs.ReadDir(migrations.FS, "sqlite")
	if err != nil {
		t.Fatalf("reading flow's migrations: %v", err)
	}
	earlier := fstest.MapFS{}
	for _, e := range entries {
		if e.Name() >= file {
			continue
		}
		body, err := fs.ReadFile(migrations.FS, "sqlite/"+e.Name())
		if err != nil {
			t.Fatalf("reading migration %s: %v", e.Name(), err)
		}
		earlier["sqlite/"+e.Name()] = &fstest.MapFile{Data: body}
	}
	tables := core.Module{Name: "flow-tables", Resources: []any{db.Migrations{FS: earlier}}}
	return dbtest.OpenWith(t, sqlitetest.Options{
		Query:            url.Values{"_pragma": {"foreign_keys(1)"}},
		DeclarationsOnly: true,
		Log:              t,
	}, catalog.Module(), tables).DB()
}

// flowColumns returns every column of flow's tables with its type, NOT NULL,
// default and place in the primary key, in table and column order.
func flowColumns(t *testing.T, handle *gorm.DB) []string {
	t.Helper()
	var out []string
	query(t, handle, &out, `SELECT m.name || '.' || p.name || ' ' || p.type || ' ' || p."notnull" || ' ' ||
		ifnull(p.dflt_value, 'NULL') || ' ' || p.pk
		FROM sqlite_master m, pragma_table_info(m.name) p
		WHERE m.type = 'table' AND m.name LIKE 'flow\_%' ESCAPE '\' ORDER BY m.name, p.cid`)
	return out
}

// TestMigration0003ConvertsRows checks that migration 0003 turns the basis of
// a report and the requester of a train unit's unboarding, written in the
// earlier shape, into a list of that value, and an empty one into none; that
// train reports read back without a reason and unrelated; and that the
// converted tables, with the later migrations applied, have the columns of a
// fresh database.
func TestMigration0003ConvertsRows(t *testing.T) {
	const file = "0003_report_and_train_record_shapes.sql"
	handle := openBefore(t, file)
	inserts := []struct {
		sql  string
		args []any
	}{
		{
			`INSERT INTO flow_reports (tenant_id, id, basis_id, received_at, updated_at)
			VALUES ('tenant-one', 'rep-b', 'dec-a', ?, ?), ('tenant-one', 'rep-a', '', ?, ?)`,
			[]any{at(1), at(1), at(2), at(2)},
		},
		{
			`INSERT INTO flow_train_units (tenant_id, unit_id, unboard_by, handed_at, updated_at)
			VALUES ('tenant-one', 'unit-b', 'user', ?, ?), ('tenant-one', 'unit-a', '', ?, ?)`,
			[]any{at(1), at(1), at(2), at(2)},
		},
		{
			`INSERT INTO flow_train_reports (tenant_id, no, unit_id, kind, received_at)
			VALUES ('tenant-one', 1, 'unit-b', 'conflict', ?)`,
			[]any{at(1)},
		},
	}
	for _, in := range inserts {
		if err := handle.Exec(in.sql, in.args...).Error; err != nil {
			t.Fatalf("%s: %v", in.sql, err)
		}
	}
	applyFrom(t, handle, file)

	h := handle.WithContext(tenanttest.Enter(t, t.Context(), "tenant-one"))
	var reports []reportRow
	if err := h.Order("id").Find(&reports).Error; err != nil || len(reports) != 2 ||
		reports[0].Basis != nil || !slices.Equal(reports[1].Basis, []ids.DecisionID{"dec-a"}) {
		t.Errorf("reports: %+v, %v; want no basis for rep-a and [dec-a] for rep-b", reports, err)
	}
	var units []trainUnitRow
	if err := h.Order("unit_id").Find(&units).Error; err != nil || len(units) != 2 ||
		units[0].UnboardBy != nil || !slices.Equal(units[1].UnboardBy, []string{"user"}) {
		t.Errorf("train units: %+v, %v; want no requester for unit-a and [user] for unit-b", units, err)
	}
	var trainReports []trainReportRow
	if err := h.Find(&trainReports).Error; err != nil || len(trainReports) != 1 ||
		trainReports[0].Kind != "conflict" || trainReports[0].Reason != "" || trainReports[0].Related {
		t.Errorf("train reports: %+v, %v; want report 1 without a reason and unrelated", trainReports, err)
	}

	if got, want := flowColumns(t, handle), flowColumns(t, storetest.Open(t)); !slices.Equal(got, want) {
		t.Errorf("columns after converting:\n%q\nwant those of a fresh database:\n%q", got, want)
	}
}

// applyFrom runs on handle, in name order, every one of flow's migrations
// whose name sorts at or after file.
func applyFrom(t *testing.T, handle *gorm.DB, file string) {
	t.Helper()
	entries, err := fs.ReadDir(migrations.FS, "sqlite")
	if err != nil {
		t.Fatalf("reading flow's migrations: %v", err)
	}
	for _, e := range entries {
		if e.Name() < file {
			continue
		}
		body, err := fs.ReadFile(migrations.FS, "sqlite/"+e.Name())
		if err != nil {
			t.Fatalf("reading migration %s: %v", e.Name(), err)
		}
		if err := handle.Exec(string(body)).Error; err != nil {
			t.Fatalf("migration %s: %v", e.Name(), err)
		}
	}
}

// TestMigrationTrialAndCredentialMarks checks that migration 0007, with the
// later migrations, applies to a dispatch stop, a unit record and a hold mark
// stored before it, which read back without a trial, withheld credentials or
// credential names, and gives the new columns their types and defaults.
func TestMigrationTrialAndCredentialMarks(t *testing.T) {
	const file = "0007_dispatch_trial_and_credential_marks.sql"
	handle := openBefore(t, file)
	inserts := []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO flow_dispatch_stops (tenant_id, project_id, no, reason, started_at)
			VALUES ('tenant-one', 'project-a', 1, 'sandbox-backend', ?)`, []any{at(1)}},
		{`INSERT INTO flow_unit_records (tenant_id, unit_id, project_id, updated_at)
			VALUES ('tenant-one', 'unit-a', 'project-a', ?)`, []any{at(1)}},
		{`INSERT INTO flow_hold_marks (tenant_id, hold_id, project_id, unit_id)
			VALUES ('tenant-one', 'hold-a', 'project-a', 'unit-a')`, nil},
	}
	for _, in := range inserts {
		if err := handle.Exec(in.sql, in.args...).Error; err != nil {
			t.Fatalf("%s: %v", in.sql, err)
		}
	}
	applyFrom(t, handle, file)

	for sql, want := range map[string]string{
		`SELECT trial_kind || '|' || trial_id || '|' || ifnull(trial_at, 'NULL') FROM flow_dispatch_stops`: "||NULL",
		`SELECT ifnull(withheld_credentials, 'NULL') FROM flow_unit_records`:                               "NULL",
		`SELECT ifnull(credentials, 'NULL') FROM flow_hold_marks`:                                          "NULL",
	} {
		var got []string
		query(t, handle, &got, sql)
		if !slices.Equal(got, []string{want}) {
			t.Errorf("%s = %q, want [%q]", sql, got, want)
		}
	}
	columns := flowColumns(t, handle)
	for _, c := range []string{
		"flow_dispatch_stops.trial_kind TEXT 1 '' 0", "flow_dispatch_stops.trial_id TEXT 1 '' 0",
		"flow_dispatch_stops.trial_at TIMESTAMP 0 NULL 0", "flow_unit_records.withheld_credentials TEXT 0 NULL 0",
		"flow_hold_marks.credentials TEXT 0 NULL 0",
	} {
		if !slices.Contains(columns, c) {
			t.Errorf("no column %q after migrating", c)
		}
	}
	if want := flowColumns(t, storetest.Open(t)); !slices.Equal(columns, want) {
		t.Errorf("columns after migrating:\n%q\nwant those of a fresh database:\n%q", columns, want)
	}
}

// TestMigration0005KeepsRowsWithoutIDs checks that migration 0005, with the
// later migrations, applies to grants and directives stored before it, leaves
// them without an ID, and from then on refuses a repeated ID in a tenant.
func TestMigration0005KeepsRowsWithoutIDs(t *testing.T) {
	const file = "0005_grant_and_directive_ids.sql"
	handle := openBefore(t, file)
	for _, insert := range []string{
		`INSERT INTO flow_grants (tenant_id, project_id, no, granted_at)
		VALUES ('tenant-one', 'project-a', 1, ?), ('tenant-one', 'project-a', 2, ?)`,
		`INSERT INTO flow_directives (tenant_id, project_id, no, added_at)
		VALUES ('tenant-one', 'project-a', 1, ?), ('tenant-one', 'project-a', 2, ?)`,
	} {
		if err := handle.Exec(insert, at(1), at(2)).Error; err != nil {
			t.Fatalf("%s: %v", insert, err)
		}
	}
	applyFrom(t, handle, file)

	h := handle.WithContext(tenanttest.Enter(t, t.Context(), "tenant-one"))
	var grants []grantRow
	var directives []directiveRow
	if err := h.Find(&grants).Error; err != nil || len(grants) != 2 || grants[0].ID != "" || grants[1].ID != "" {
		t.Errorf("grants: %+v, %v; want two without an ID", grants, err)
	}
	if err := h.Find(&directives).Error; err != nil || len(directives) != 2 || directives[0].ID != "" || directives[1].ID != "" {
		t.Errorf("directives: %+v, %v; want two without an ID", directives, err)
	}
	for _, rows := range [][]any{
		{&grantRow{Grant: Grant{ID: "g", Project: "project-a", No: 3}}, &grantRow{Grant: Grant{ID: "g", Project: "project-a", No: 4}}},
		{&directiveRow{Directive: Directive{ID: "d", Project: "project-a", No: 3}}, &directiveRow{Directive: Directive{ID: "d", Project: "project-a", No: 4}}},
	} {
		if err := h.Create(rows[0]).Error; err != nil {
			t.Errorf("first %T with an ID: %v", rows[0], err)
		}
		if err := h.Create(rows[1]).Error; !errors.Is(err, gorm.ErrDuplicatedKey) {
			t.Errorf("%T with a repeated ID: error %v, want gorm.ErrDuplicatedKey", rows[1], err)
		}
	}
}

// TestMigrationUnitRevisit checks that migration 0008, applied to a database
// holding unit records, leaves each record without a revisit and without a
// concluded review session, that a record then stores both, and that the
// columns are those of a fresh database.
func TestMigrationUnitRevisit(t *testing.T) {
	const file = "0008_unit_revisit.sql"
	handle := openBefore(t, file)
	insert := `INSERT INTO flow_unit_records (tenant_id, unit_id, project_id, handed_plan_version, updated_at)
		VALUES ('tenant-one', 'unit-a', 'project-a', 2, ?)`
	if err := handle.Exec(insert, at(1)).Error; err != nil {
		t.Fatalf("%s: %v", insert, err)
	}
	applyFrom(t, handle, file)

	h := handle.WithContext(tenanttest.Enter(t, t.Context(), "tenant-one"))
	var rows []unitRecordRow
	if err := h.Find(&rows).Error; err != nil || len(rows) != 1 || rows[0].Revisit != nil || rows[0].Concluded != "" || rows[0].HandedPlanVersion != 2 {
		t.Fatalf("unit records: %+v, %v; want the one stored before, without a revisit or a concluded session", rows, err)
	}
	rows[0].Revisit = &Revisit{Key: "revisit/unit-a", At: at(2), Resumes: 1}
	rows[0].Concluded = "session-a"
	if err := h.Save(&rows[0]).Error; err != nil {
		t.Fatalf("saving a revisit and a concluded session: %v", err)
	}
	var again []unitRecordRow
	if err := h.Find(&again).Error; err != nil || len(again) != 1 || !sameRecord(again[0].Revisit, rows[0].Revisit) || again[0].Concluded != "session-a" {
		t.Errorf("unit records after: %+v, %v; want the revisit and the concluded session back", again, err)
	}
	if got, want := flowColumns(t, handle), flowColumns(t, storetest.Open(t)); !slices.Equal(got, want) {
		t.Errorf("columns after the migration:\n%q\nwant those of a fresh database:\n%q", got, want)
	}
}
