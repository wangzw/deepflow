package porttest_test

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/stats/port"
	"github.com/wangzw/deepflow/internal/stats/port/porttest"
	"github.com/wangzw/deepflow/internal/stats/tally"
)

func tenantCtx(t *testing.T) context.Context {
	t.Helper()
	return tenanttest.Enter(t, context.Background(), tenant.ID("t1"))
}

func day(d int) time.Time { return time.Date(2026, 3, d, 10, 0, 0, 0, time.UTC) }

func runIDs(rs []tally.RunFact) []ids.RunID {
	var out []ids.RunID
	for _, r := range rs {
		out = append(out, r.ID)
	}
	return out
}

func TestFakeScriptedFacts(t *testing.T) {
	t.Parallel()
	ctx := tenantCtx(t)
	f := &porttest.Fake{}
	f.AddProject(tally.ProjectFact{ID: "p1", Name: "one"})
	f.AddProject(tally.ProjectFact{ID: "p2", Name: "two"})
	f.AddItem(tally.ItemFact{ID: "t1", Kind: tally.ItemTask, Project: "p1"})
	f.AddItem(tally.ItemFact{ID: "u1", Kind: tally.ItemUnit, Project: "p1", Task: "t1"})
	f.AddItem(tally.ItemFact{ID: "u2", Kind: tally.ItemUnit, Project: "p2", Task: "t2"})
	f.AddRun(tally.RunFact{ID: "r1", Project: "p1", Item: "u1", EndedAt: day(1)})
	f.AddRun(tally.RunFact{ID: "r2", Project: "p1", Item: "u1", EndedAt: day(2)})
	f.AddRun(tally.RunFact{ID: "r3", Project: "p2", Item: "u2", EndedAt: day(3)})
	f.AddRun(tally.RunFact{ID: "r4", Project: "p2", Item: "u2"})
	detail := port.RunDetail{Total: tally.Amount{Cost: 5}, Complete: true}
	f.SetDetail("r1", detail)

	ps, err := f.Projects(ctx, nil)
	if err != nil || len(ps) != 2 {
		t.Fatalf("Projects = %v, %v", ps, err)
	}
	if p, perr := f.Project(ctx, nil, "p2"); perr != nil || p.Name != "two" {
		t.Fatalf("Project = %v, %v", p, perr)
	}
	if it, ierr := f.Item(ctx, nil, "u1"); ierr != nil || it.Task != "t1" {
		t.Fatalf("Item = %v, %v", it, ierr)
	}
	if items, xerr := f.ProjectItems(ctx, nil, "p1"); xerr != nil || len(items) != 2 {
		t.Fatalf("ProjectItems = %v, %v", items, xerr)
	}
	if units, uerr := f.UnitsOf(ctx, nil, "t1"); uerr != nil || len(units) != 1 || units[0].ID != "u1" {
		t.Fatalf("UnitsOf = %v, %v", units, uerr)
	}

	runs := func(sel port.RunSelect) []ids.RunID {
		t.Helper()
		rs, rerr := f.Runs(ctx, nil, sel)
		if rerr != nil {
			t.Fatalf("Runs(%+v): %v", sel, rerr)
		}
		return runIDs(rs)
	}
	cases := []struct {
		name string
		sel  port.RunSelect
		want []ids.RunID
	}{
		{"no restriction skips running", port.RunSelect{}, []ids.RunID{"r1", "r2", "r3"}},
		{"running added", port.RunSelect{Running: true}, []ids.RunID{"r1", "r2", "r3", "r4"}},
		{"project", port.RunSelect{Projects: []ids.ProjectID{"p2"}}, []ids.RunID{"r3"}},
		{"project with running", port.RunSelect{Projects: []ids.ProjectID{"p2"}, Running: true}, []ids.RunID{"r3", "r4"}},
		{"item", port.RunSelect{Items: []ids.ItemID{"u1"}, Running: true}, []ids.RunID{"r1", "r2"}},
		{"from is inclusive", port.RunSelect{EndedFrom: day(2)}, []ids.RunID{"r2", "r3"}},
		{"to is exclusive", port.RunSelect{EndedTo: day(2)}, []ids.RunID{"r1"}},
		{"half open range", port.RunSelect{EndedFrom: day(2), EndedTo: day(3)}, []ids.RunID{"r2"}},
		{"range keeps running when asked", port.RunSelect{EndedFrom: day(2), EndedTo: day(3), Running: true}, []ids.RunID{"r2", "r4"}},
	}
	for _, c := range cases {
		if got := runs(c.sel); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: runs = %v, want %v", c.name, got, c.want)
		}
	}

	ds, err := f.RunDetails(ctx, nil, []ids.RunID{"r1", "r2"})
	if err != nil || !reflect.DeepEqual(ds, map[ids.RunID]port.RunDetail{"r1": detail}) {
		t.Fatalf("RunDetails = %v, %v", ds, err)
	}
}

func TestFakeRecordsCalls(t *testing.T) {
	t.Parallel()
	ctx := tenantCtx(t)
	f := &porttest.Fake{}
	tx := &gorm.DB{}

	_, _ = f.Projects(ctx, tx)
	_, _ = f.Runs(ctx, nil, port.RunSelect{})
	_, _ = f.RunDetails(context.Background(), tx, nil)

	got := f.Calls()
	want := []porttest.Call{
		{Method: "Projects", Tx: tx, HasTenant: true, Tenant: "t1"},
		{Method: "Runs", Tx: nil, HasTenant: true, Tenant: "t1"},
		{Method: "RunDetails", Tx: tx, HasTenant: false},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("calls = %+v, want %+v", got, want)
	}
}

func TestFakeFailAndNotFound(t *testing.T) {
	t.Parallel()
	ctx := tenantCtx(t)
	f := &porttest.Fake{}
	boom := errors.New("boom")

	if _, err := f.Project(ctx, nil, "nope"); !errors.Is(err, port.ErrNotFound) {
		t.Errorf("Project err = %v, want ErrNotFound", err)
	}
	if _, err := f.Item(ctx, nil, "nope"); !errors.Is(err, port.ErrNotFound) {
		t.Errorf("Item err = %v, want ErrNotFound", err)
	}

	f.Fail("Runs", boom)
	if _, err := f.Runs(ctx, nil, port.RunSelect{}); !errors.Is(err, boom) {
		t.Errorf("Runs err = %v, want boom", err)
	}
	if _, err := f.Projects(ctx, nil); err != nil {
		t.Errorf("Projects err = %v, want nil: the failure is per method", err)
	}
	f.Fail("Runs", nil)
	if _, err := f.Runs(ctx, nil, port.RunSelect{}); err != nil {
		t.Errorf("Runs err after clearing = %v", err)
	}

	bare := context.Background()
	checks := map[string]error{}
	_, checks["Project"] = f.Project(bare, nil, "p")
	_, checks["Projects"] = f.Projects(bare, nil)
	_, checks["Item"] = f.Item(bare, nil, "i")
	_, checks["ProjectItems"] = f.ProjectItems(bare, nil, "p")
	_, checks["UnitsOf"] = f.UnitsOf(bare, nil, "i")
	_, checks["Runs"] = f.Runs(bare, nil, port.RunSelect{})
	_, checks["RunDetails"] = f.RunDetails(bare, nil, nil)
	for m, err := range checks {
		if !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("%s without tenant: err = %v, want ErrNoTenantInContext", m, err)
		}
	}
}
