package host

import (
	"context"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/catalog"
)

const lifecycleModuleName = "dbtest.host"

// lifecycleModule declares host's migrations the way the bootstrap module does.
func lifecycleModule() core.Module {
	return core.Module{
		Name:      lifecycleModuleName,
		Requires:  []core.Requirement{{Token: (*db.Database)(nil)}},
		Resources: []any{Migrations()},
	}
}

// lifecycleDrive runs action on a registry driven through Init with the
// tenant catalog and host's migrations.
func lifecycleDrive(t *testing.T, action func(ctx context.Context, reg *core.Registry, handle *gorm.DB, roster tenant.Catalog) error) {
	t.Helper()
	dir := t.TempDir()
	setup, err := PrepareDatabase(dir+"/data", dir+"/data/encryption.key")
	if err != nil {
		t.Fatal(err)
	}
	h := newDBHarness(dir, setup)
	h.modules = []core.Module{catalog.Module(), lifecycleModule()}
	err = h.drive(context.Background(), func(ctx context.Context, reg *core.Registry) error {
		database, resolveErr := core.Resolve[db.Database](reg)
		if resolveErr != nil {
			return resolveErr
		}
		roster, resolveErr := core.Resolve[tenant.Catalog](reg)
		if resolveErr != nil {
			return resolveErr
		}
		return action(ctx, reg, database.DB(), roster)
	})
	if err != nil {
		t.Fatal(err)
	}
}

func lifecycleCreate(t *testing.T, ctx context.Context, roster tenant.Catalog, id string, status tenant.Status) {
	t.Helper()
	if err := roster.Create(ctx, tenant.Tenant{ID: tenant.ID(id), Name: strings.ReplaceAll(id, "_", "-"), Status: tenant.StatusActive, OwnerAccount: "owner-" + id}); err != nil {
		t.Fatalf("creating tenant %s: %v", id, err)
	}
	switch status {
	case tenant.StatusDisabled:
		err := roster.SetStatus(ctx, tenant.ID(id), tenant.StatusDisabled)
		if err != nil {
			t.Fatalf("disabling tenant %s: %v", id, err)
		}
	case tenant.StatusDeleted:
		if err := roster.Delete(ctx, tenant.ID(id)); err != nil {
			t.Fatalf("deleting tenant %s: %v", id, err)
		}
	}
}

func lifecycleRows(t *testing.T, ctx context.Context, handle *gorm.DB) []LifecycleRecord {
	t.Helper()
	var rows []LifecycleRecord
	if err := handle.WithContext(tenant.CrossTenant(ctx)).Order("recorded_at, id").Find(&rows).Error; err != nil {
		t.Fatal(err)
	}
	return rows
}

// TestLifecycleRecords checks host's migration and the rows RecordLifecycle
// writes.
func TestLifecycleRecords(t *testing.T) {
	t.Run("migration", func(t *testing.T) {
		lifecycleDrive(t, func(ctx context.Context, reg *core.Registry, handle *gorm.DB, _ tenant.Catalog) error {
			type column struct {
				Name    string
				Type    string
				NotNull int
				PK      int
			}
			var cols []column
			if err := handle.Raw("SELECT name, type, \"notnull\" AS not_null, pk FROM pragma_table_info(?)", LifecycleTable).Scan(&cols).Error; err != nil {
				return err
			}
			want := []column{
				{"tenant_id", "TEXT", 1, 1},
				{"id", "TEXT", 1, 2},
				{"kind", "TEXT", 1, 0},
				{"recorded_at", "TIMESTAMP", 1, 0},
				{"version", "TEXT", 1, 0},
			}
			if !slices.Equal(cols, want) {
				t.Errorf("columns = %+v, want %+v", cols, want)
			}
			var indexed []string
			if err := handle.Raw("SELECT name FROM pragma_index_info('host_lifecycle_records_recorded_at') ORDER BY seqno").Scan(&indexed).Error; err != nil {
				return err
			}
			if !slices.Equal(indexed, []string{"tenant_id", "recorded_at"}) {
				t.Errorf("index columns = %v, want [tenant_id recorded_at]", indexed)
			}
			applied, err := db.AppliedMigrations(ctx, handle)
			if err != nil {
				return err
			}
			found := false
			for _, m := range applied {
				if m.Module == lifecycleModuleName && strings.HasSuffix(m.File, "0001_host_lifecycle_records.sql") {
					found = true
				}
			}
			if !found {
				t.Errorf("no applied record for the lifecycle migration in %+v", applied)
			}
			return nil
		})
	})

	t.Run("records", func(t *testing.T) {
		lifecycleDrive(t, func(ctx context.Context, reg *core.Registry, handle *gorm.DB, roster tenant.Catalog) error {
			lifecycleCreate(t, ctx, roster, "t_active", tenant.StatusActive)
			lifecycleCreate(t, ctx, roster, "t_disabled", tenant.StatusDisabled)
			lifecycleCreate(t, ctx, roster, "t_deleted", tenant.StatusDeleted)
			tenants, err := roster.List(ctx)
			if err != nil {
				return err
			}
			var live []string
			for _, tn := range tenants {
				if tn.Status != tenant.StatusDeleted {
					live = append(live, string(tn.ID))
				}
			}
			slices.Sort(live)
			if !slices.Contains(live, "t_active") || !slices.Contains(live, "t_disabled") || slices.Contains(live, "t_deleted") {
				t.Fatalf("roster fixture: non-deleted tenants %v", live)
			}

			at := time.Date(2027, 1, 2, 10, 0, 0, 123, time.FixedZone("x", 8*3600))
			if err = RecordLifecycle(ctx, handle, roster, LifecycleStart, at, "v1.2.3"); err != nil {
				return err
			}
			rows := lifecycleRows(t, ctx, handle)
			if len(rows) != len(live) {
				t.Fatalf("start wrote %d rows, want %d", len(rows), len(live))
			}
			v7 := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
			seen := map[string]bool{}
			var owners []string
			for _, r := range rows {
				owners = append(owners, string(r.TenantID))
				if r.Kind != LifecycleStart || r.Version != "v1.2.3" || !r.RecordedAt.Equal(at) {
					t.Errorf("row %+v, want kind start, version v1.2.3, time %v", r, at)
				}
				if _, off := r.RecordedAt.Zone(); off != 0 {
					t.Errorf("recorded_at %v is not UTC", r.RecordedAt)
				}
				if _, parseErr := uuid.Parse(r.ID); parseErr != nil || !v7.MatchString(r.ID) {
					t.Errorf("id %q is not a canonical version 7 UUID", r.ID)
				}
				if seen[r.ID] {
					t.Errorf("duplicate id %q", r.ID)
				}
				seen[r.ID] = true
			}
			slices.Sort(owners)
			if !slices.Equal(owners, live) {
				t.Errorf("rows belong to %v, want %v", owners, live)
			}

			if err = RecordLifecycle(ctx, handle, roster, LifecycleStop, at.Add(time.Hour), "v1.2.3"); err != nil {
				return err
			}
			if n := len(lifecycleRows(t, ctx, handle)); n != 2*len(live) {
				t.Errorf("after a stop there are %d rows, want %d", n, 2*len(live))
			}

			entered, err := roster.EnterRegistered(ctx, "t_disabled")
			if err != nil {
				return err
			}
			var own []LifecycleRecord
			if err := handle.WithContext(entered).Find(&own).Error; err != nil {
				return err
			}
			if len(own) != 2 {
				t.Errorf("t_disabled sees %d rows, want its 2", len(own))
			}
			for _, r := range own {
				if r.TenantID != "t_disabled" {
					t.Errorf("t_disabled sees a row of %s", r.TenantID)
				}
			}
			return nil
		})
	})

	t.Run("refusals", func(t *testing.T) {
		lifecycleDrive(t, func(ctx context.Context, reg *core.Registry, handle *gorm.DB, roster tenant.Catalog) error {
			at := time.Now()
			if err := RecordLifecycle(ctx, handle, roster, "crash", at, "v1"); err == nil {
				t.Error("an unknown kind was accepted")
			}
			if err := RecordLifecycle(ctx, handle, roster, LifecycleStart, at, ""); err == nil {
				t.Error("an empty version was accepted")
			}
			tenants, err := roster.List(ctx)
			if err != nil {
				return err
			}
			for _, tn := range tenants {
				if tn.Status != tenant.StatusDeleted {
					t.Skipf("the roster already holds tenant %s; the empty roster case needs none", tn.ID)
				}
			}
			if err := RecordLifecycle(ctx, handle, roster, LifecycleStart, at, "v1"); err == nil {
				t.Error("an empty roster was accepted")
			}
			if n := len(lifecycleRows(t, ctx, handle)); n != 0 {
				t.Errorf("refused calls wrote %d rows", n)
			}
			return nil
		})
	})

	t.Run("check constraint", func(t *testing.T) {
		lifecycleDrive(t, func(ctx context.Context, reg *core.Registry, handle *gorm.DB, roster tenant.Catalog) error {
			lifecycleCreate(t, ctx, roster, "t_one", tenant.StatusActive)
			entered, err := roster.Enter(ctx, "t_one")
			if err != nil {
				return err
			}
			row := LifecycleRecord{ID: "x", Kind: "pause", RecordedAt: time.Now().UTC(), Version: "v1"}
			err = handle.WithContext(entered).Create(&row).Error
			if err == nil || !strings.Contains(err.Error(), "CHECK") {
				t.Errorf("a row of another kind: err = %v, want a CHECK constraint failure", err)
			}
			return nil
		})
	})
}
