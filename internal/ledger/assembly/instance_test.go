package assembly_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/changelog"
	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/assembly"
	"github.com/wangzw/deepflow/internal/ledger/internal/ledgerdbtest"
	"github.com/wangzw/deepflow/internal/ledger/internal/pipeline"
	"github.com/wangzw/deepflow/internal/ledger/migrations"
)

const (
	projectP ids.ProjectID = "project-p"
	tenantA  tenant.ID     = "tenant-a"
	tenantB  tenant.ID     = "tenant-b"
)

var (
	writeTime = time.Date(2027, 1, 2, 3, 4, 5, 6, time.FixedZone("UTC+8", 8*3600))
	engineBy  = ledger.By{Registrant: ledger.Registrant{Kind: ledger.RegistrantKindEngine}}
)

type registeredProjects struct{ ok map[ids.ProjectID]bool }

func (p registeredProjects) Registered(_ context.Context, _ *gorm.DB, project ids.ProjectID) (bool, error) {
	return p.ok[project], nil
}

// open returns the database fixture with the ledger's tables and stream.
func open(t testing.TB) ledgerdbtest.Fixture {
	t.Helper()
	tables := core.Module{Name: "ledger-tables", Resources: []any{db.Migrations{FS: migrations.FS}}}
	return ledgerdbtest.Open(t, []changelog.Stream{pipeline.Stream()}, catalog.Module(), tables)
}

func config(f ledgerdbtest.Fixture) assembly.Config {
	return assembly.Config{
		DB: f.DB, Projects: registeredProjects{ok: map[ids.ProjectID]bool{projectP: true}},
		Clock: clocktest.New(writeTime), Log: f.Log, Keys: f.Keys,
	}
}

func newInstance(t testing.TB) (*assembly.Instance, ledgerdbtest.Fixture) {
	t.Helper()
	f := open(t)
	inst, err := assembly.Assemble(config(f))
	if err != nil {
		t.Fatalf("Assemble: %v", err)
	}
	return inst, f
}

func enter(t testing.TB, id tenant.ID) context.Context {
	return tenanttest.Enter(t, context.Background(), id)
}

func createTaskAndUnit(ctx context.Context, f ledgerdbtest.Fixture, w ledger.Writer, project ids.ProjectID) (ledger.CreateResult, error) {
	var res ledger.CreateResult
	err := db.Transact(ctx, f.DB, func(ctx context.Context, tx *gorm.DB) error {
		var err error
		res, err = w.CreateItems(ctx, tx, ledger.CreateInput{
			Project: project,
			Tasks: []ledger.NewTask{{
				Ref: "t", Title: "Assemble the ledger", Origin: ledger.Origin{Requirement: "REQ-ledger-001"},
				Scope: "compose the parts", DoneCriteria: "the parts run as one", TargetBranch: "main",
			}},
			Units: []ledger.NewUnit{{Ref: "u", Task: ledger.ItemRef{Ref: "t"}, Title: "Compose"}},
			By:    engineBy,
		})
		return err
	})
	return res, err
}

func TestAssembleNeedsEveryPart(t *testing.T) {
	f := open(t)
	full := config(f)
	parts := map[string]func(*assembly.Config){
		"DB":       func(c *assembly.Config) { c.DB = nil },
		"Projects": func(c *assembly.Config) { c.Projects = nil },
		"Clock":    func(c *assembly.Config) { c.Clock = nil },
		"Log":      func(c *assembly.Config) { c.Log = nil },
		"Keys":     func(c *assembly.Config) { c.Keys = nil },
	}
	for name, drop := range parts {
		c := full
		drop(&c)
		inst, err := assembly.Assemble(c)
		if err == nil || inst != nil || !strings.Contains(err.Error(), name) {
			t.Errorf("without %s: Assemble = %v, %v; want an error naming it", name, inst, err)
		}
	}
	inst, err := assembly.Assemble(assembly.Config{})
	if inst != nil || err == nil {
		t.Fatalf("Assemble(Config{}) = %v, %v; want an error", inst, err)
	}
	for name := range parts {
		if !strings.Contains(err.Error(), name) {
			t.Errorf("error %q does not name %s", err, name)
		}
	}
}

func TestAssembleWritesAndReadsBack(t *testing.T) {
	inst, f := newInstance(t)
	ctx := enter(t, tenantA)
	res, err := createTaskAndUnit(ctx, f, inst, projectP)
	if err != nil {
		t.Fatalf("CreateItems: %v", err)
	}
	task, unit := res.Items["t"], res.Items["u"]
	if task == "" || unit == "" {
		t.Fatalf("CreateItems gave %v", res.Items)
	}

	items, err := inst.Items(ctx, nil, []ids.ItemID{task, unit})
	if err != nil || len(items) != 2 {
		t.Fatalf("Items = %v, %v; want two", items, err)
	}
	if items[0].Kind != ledger.ItemTask || items[1].Kind != ledger.ItemUnit || items[1].Parent != task ||
		items[0].Status != ledger.StatusRegistered || items[1].Status != ledger.StatusRegistered {
		t.Errorf("Items = %+v", items)
	}
	events, err := inst.Events(ctx, nil, []ids.ItemID{task, unit})
	if err != nil || len(events) != 2 {
		t.Fatalf("Events = %v, %v; want two created events", events, err)
	}
	for _, e := range events {
		if e.Kind != ledger.EventCreated || !e.At.Equal(writeTime) {
			t.Errorf("event = %+v, want created at %v", e, writeTime)
		}
	}
	plans, err := inst.Plans(ctx, nil, []ids.ItemID{unit})
	if err != nil || len(plans) != 1 || plans[0].Item != unit {
		t.Errorf("Plans = %+v, %v; want one entry for %s", plans, err, unit)
	}
	page, err := inst.Changes(ctx, nil, ledger.ChangeQuery{Project: projectP, Limit: 10})
	if err != nil || len(page.Changes) == 0 {
		t.Fatalf("Changes = %+v, %v; want the writes' changes", page, err)
	}
	for i, c := range page.Changes {
		if c.Number != int64(i+1) || c.Project != projectP {
			t.Errorf("change %d = %+v", i, c)
		}
	}

	if _, err := inst.Items(context.Background(), nil, []ids.ItemID{task}); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("Items without a tenant: error = %v, want one wrapping ErrNoTenantInContext", err)
	}
	if _, err := createTaskAndUnit(context.Background(), f, inst, projectP); err == nil {
		t.Error("CreateItems without a tenant succeeded")
	}
}

func TestAssembleSharesChangeSequence(t *testing.T) {
	inst, f := newInstance(t)
	ctx := enter(t, tenantA)
	seen := inst.ChangeSeq()
	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	woke := make(chan uint64, 1)
	go func() {
		got, err := inst.WaitChange(waitCtx, seen)
		if err != nil {
			got = 0
		}
		woke <- got
	}()
	if _, err := createTaskAndUnit(ctx, f, inst, projectP); err != nil {
		t.Fatalf("CreateItems: %v", err)
	}
	if got := <-woke; got <= seen {
		t.Errorf("WaitChange returned %d, want more than %d", got, seen)
	}
	if now := inst.ChangeSeq(); now <= seen {
		t.Errorf("ChangeSeq = %d after the commit, want more than %d", now, seen)
	}
}

func TestAssembleRefusesUnregisteredProject(t *testing.T) {
	inst, f := newInstance(t)
	ctx := enter(t, tenantA)
	_, err := createTaskAndUnit(ctx, f, inst, "project-unknown")
	var nf *ledger.NotFoundError
	if !errors.As(err, &nf) || nf.Kind != ledger.RecordKindProject || nf.ID != "project-unknown" {
		t.Fatalf("CreateItems error = %v, want *ledger.NotFoundError of kind project", err)
	}
	page, err := inst.ListItems(ctx, nil, ledger.ItemFilter{Limit: 10})
	if err != nil || page.Total != 0 {
		t.Errorf("ListItems = %+v, %v; want none", page, err)
	}
	changes, err := inst.Changes(ctx, nil, ledger.ChangeQuery{Project: "project-unknown", Limit: 10})
	if err != nil || len(changes.Changes) != 0 {
		t.Errorf("Changes = %+v, %v; want none", changes, err)
	}
	if n := inst.ChangeSeq(); n != 0 {
		t.Errorf("ChangeSeq = %d after a refused write, want 0", n)
	}
}

func TestAssembleTenantIsolation(t *testing.T) {
	inst, f := newInstance(t)
	res, err := createTaskAndUnit(enter(t, tenantA), f, inst, projectP)
	if err != nil {
		t.Fatalf("CreateItems: %v", err)
	}
	other := enter(t, tenantB)
	page, err := inst.ListItems(other, nil, ledger.ItemFilter{Limit: 10})
	if err != nil || page.Total != 0 || len(page.Items) != 0 {
		t.Errorf("second tenant ListItems = %+v, %v; want none", page, err)
	}
	if _, err = inst.Items(other, nil, []ids.ItemID{res.Items["t"]}); !errors.Is(err, ledger.ErrNotFound) {
		t.Errorf("second tenant Items error = %v, want one wrapping ErrNotFound", err)
	}
	changes, err := inst.Changes(other, nil, ledger.ChangeQuery{Project: projectP, Limit: 10})
	if err != nil || len(changes.Changes) != 0 {
		t.Errorf("second tenant Changes = %+v, %v; want none", changes, err)
	}
}

// BenchmarkOpenGraphWrite measures one UpdateItem that adds a dependency in a
// tenant with n open items: the write loads the open graph and runs the cycle
// check over it.
func BenchmarkOpenGraphWrite(b *testing.B) {
	for _, n := range []int{750, 10000} {
		b.Run(fmt.Sprintf("open=%d", n), func(b *testing.B) {
			inst, f := newInstance(b)
			ctx := enter(b, tenantA)
			units := make([]ledger.NewUnit, n)
			for i := range units {
				units[i] = ledger.NewUnit{Ref: fmt.Sprintf("u%d", i), Task: ledger.ItemRef{Ref: "t"}, Title: fmt.Sprintf("Unit %d", i)}
			}
			var res ledger.CreateResult
			err := db.Transact(ctx, f.DB, func(ctx context.Context, tx *gorm.DB) error {
				var err error
				res, err = inst.CreateItems(ctx, tx, ledger.CreateInput{
					Project: projectP,
					Tasks: []ledger.NewTask{{
						Ref: "t", Title: "Open graph", Origin: ledger.Origin{Requirement: "REQ-ledger-001"},
						Scope: "many open units", DoneCriteria: "measured", TargetBranch: "main",
					}},
					Units: units, By: engineBy,
				})
				return err
			})
			if err != nil {
				b.Fatalf("CreateItems: %v", err)
			}
			on := res.Items["u0"]
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				waiting := res.Items[fmt.Sprintf("u%d", 1+i%(n-1))]
				err := db.Transact(ctx, f.DB, func(ctx context.Context, tx *gorm.DB) error {
					_, err := inst.UpdateItem(ctx, tx, ledger.UpdateInput{
						Item: waiting, By: engineBy,
						AddDependencies: []ledger.DependencySpec{{
							On: on, Until: ledger.UntilStarted, Blocks: ledger.BlocksStart, Reason: fmt.Sprintf("reason %d", i),
						}},
					})
					return err
				})
				if err != nil {
					b.Fatalf("UpdateItem: %v", err)
				}
			}
		})
	}
}
