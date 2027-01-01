package line

import (
	"cmp"
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train/core"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// roster answers List and EnterRegistered; any other method panics on the
// nil Catalog.
type roster struct {
	tenant.Catalog
	t       *testing.T
	tenants []tenant.Tenant
	err     error
}

func (r *roster) List(context.Context) ([]tenant.Tenant, error) {
	return slices.Clone(r.tenants), r.err
}

func (r *roster) EnterRegistered(ctx context.Context, id tenant.ID) (context.Context, error) {
	return tenanttest.Enter(r.t, ctx, id), nil
}

// TestStartProcessesEveryProject checks that Start processes every project of
// every tenant of the roster that is not deleted, that it fails when the
// roster cannot be read, and that New names each missing field.
func TestStartProcessesEveryProject(t *testing.T) {
	_, err := New(Config{})
	for _, field := range []string{"Store", "Projects", "Roster", "Clock", "Actions"} {
		if err == nil || !strings.Contains(err.Error(), field) {
			t.Errorf("New(Config{}) = %v, want an error naming %s", err, field)
		}
	}
	b := newBench(t)
	b.roster.tenants = []tenant.Tenant{
		{ID: tenantOne, Status: tenant.StatusActive},
		{ID: "tenant-two", Status: tenant.StatusDisabled},
		{ID: "tenant-gone", Status: tenant.StatusDeleted},
	}
	for _, v := range []visit{{tenantOne, "proj-one"}, {"tenant-two", "proj-two"}, {"tenant-gone", "proj-gone"}} {
		err = b.store.Transact(tenanttest.Enter(t, t.Context(), v.tenant), func(ctx context.Context, tx *gorm.DB) error {
			return b.store.PutTarget(ctx, tx, store.TargetRecord{Project: v.project, Target: "main", TargetExists: true})
		})
		if err != nil {
			t.Fatalf("seed %v: %v", v, err)
		}
	}
	rec := &recorder{seen: make(chan call, 8)}
	lines := b.newLines(rec)
	if err = lines.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	var got []visit
	for range 2 {
		c := rec.next(t)
		got = append(got, visit{c.tenant, c.project})
	}
	if err = lines.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	slices.SortFunc(got, func(v, w visit) int { return cmp.Compare(v.project, w.project) })
	want := []visit{{tenantOne, "proj-one"}, {"tenant-two", "proj-two"}}
	if !reflect.DeepEqual(got, want) || len(rec.since(0)) != 2 {
		t.Errorf("processed %v (%d decisions), want %v with one decision each", got, len(rec.since(0)), want)
	}

	b.roster.err = errors.New("roster unavailable")
	if err = b.newLines(&recorder{}).Start(context.Background()); !errors.Is(err, b.roster.err) {
		t.Errorf("Start with the roster failing = %v, want %v", err, b.roster.err)
	}
}

// TestTargetWrittenWithFirstEntry checks that a submit to a new target branch
// writes its row, so new Lines on the same database process that branch.
func TestTargetWrittenWithFirstEntry(t *testing.T) {
	b := newBench(t)
	b.mustSubmit("release", "x")
	targets, err := b.store.Targets(b.ctx, nil, store.TargetFilter{Projects: []ids.ProjectID{benchProject}})
	if err != nil || len(targets) != 1 || targets[0].Target != "release" || !targets[0].TargetExists {
		t.Fatalf("targets = %+v, %v; want release, existing", targets, err)
	}
	rec := &recorder{seen: make(chan call, 8)}
	if err = b.newLines(rec).Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if c := rec.next(t); c.target != "release" || c.before == nil || entryOf(t, *c.before, "x").Status != core.EntryBuilding {
		t.Errorf("new Lines processed %s from %+v, want release with x building", c.target, c.before)
	}
}
