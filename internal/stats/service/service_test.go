package service_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/money"
	"github.com/wangzw/deepflow/internal/stats"
	"github.com/wangzw/deepflow/internal/stats/port"
	"github.com/wangzw/deepflow/internal/stats/port/porttest"
	"github.com/wangzw/deepflow/internal/stats/service"
	"github.com/wangzw/deepflow/internal/stats/tally"
)

const testTenant tenant.ID = "t1"

var (
	d1    = time.Date(2026, 3, 11, 10, 0, 0, 0, time.UTC)
	today = time.Date(2026, 3, 12, 18, 0, 0, 0, time.UTC)
)

func tenantCtx(tb testing.TB) context.Context {
	tb.Helper()
	return tenanttest.Enter(tb, context.Background(), testTenant)
}

func date(y int, m time.Month, d int) stats.Date { return stats.Date{Year: y, Month: m, Day: d} }

// amt is n of each token kind and 10n micro-USD, so amounts add like their n.
func amt(n int64) tally.Amount {
	return tally.Amount{Tokens: stats.TokenCounts{Input: n, Output: n, CacheRead: n, CacheWrite: n}, Cost: money.MicroUSD(10 * n)}
}

func usage(n int64) *tally.Amount {
	a := amt(n)
	return &a
}

func of(u stats.Usage) tally.Amount { return tally.Amount{Tokens: u.Tokens, Cost: u.Cost} }

func finished(id ids.RunID, kind tally.SessionKind, project ids.ProjectID, item ids.ItemID, ended time.Time, n int64) tally.RunFact {
	return tally.RunFact{ID: id, Kind: kind, Project: project, Item: item, StartedAt: ended.Add(-time.Hour), EndedAt: ended, Usage: usage(n)}
}

func live(id ids.RunID, kind tally.SessionKind, project ids.ProjectID, item ids.ItemID, started time.Time) tally.RunFact {
	return tally.RunFact{ID: id, Kind: kind, Project: project, Item: item, StartedAt: started}
}

// recorder is the double plus the arguments it does not record: the select of
// each Runs call and the ids of each RunDetails call.
type recorder struct {
	*porttest.Fake
	selects []port.RunSelect
	asked   [][]ids.RunID
}

func (r *recorder) Runs(ctx context.Context, tx *gorm.DB, sel port.RunSelect) ([]tally.RunFact, error) {
	r.selects = append(r.selects, sel)
	return r.Fake.Runs(ctx, tx, sel)
}

func (r *recorder) RunDetails(ctx context.Context, tx *gorm.DB, runs []ids.RunID) (map[ids.RunID]port.RunDetail, error) {
	r.asked = append(r.asked, slices.Clone(runs))
	return r.Fake.RunDetails(ctx, tx, runs)
}

type rig struct {
	*recorder
	db  *gorm.DB
	now time.Time
	svc *service.Service
}

func newRig(tb testing.TB, now time.Time) *rig {
	tb.Helper()
	return newRigOn(tb, now, dbtest.Open(tb).DB())
}

func newRigOn(tb testing.TB, now time.Time, db *gorm.DB) *rig {
	tb.Helper()
	r := &rig{recorder: &recorder{Fake: &porttest.Fake{}}, db: db, now: now}
	svc, err := service.New(r.config())
	if err != nil {
		tb.Fatalf("New: %v", err)
	}
	r.svc = svc
	return r
}

func (r *rig) config() service.Config {
	return service.Config{
		DB: r.db, Clock: clocktest.New(r.now), Location: r.now.Location(),
		Projects: r.recorder, Items: r.recorder, Runs: r.recorder, Details: r.recorder,
	}
}

func methods(calls []porttest.Call) []string {
	out := make([]string, len(calls))
	for i, c := range calls {
		out[i] = c.Method
	}
	return out
}

// addSmall scripts one project with a task and a unit, a finished and a
// running engineer run of the unit, and the running run's detail.
func addSmall(f *porttest.Fake) {
	f.AddProject(tally.ProjectFact{ID: "p1", Name: "one"})
	f.AddItem(tally.ItemFact{ID: "t1", Kind: tally.ItemTask, Project: "p1", Title: "task"})
	f.AddItem(tally.ItemFact{ID: "u1", Kind: tally.ItemUnit, Project: "p1", Task: "t1", Title: "unit"})
	f.AddRun(finished("r1", tally.KindEngineer, "p1", "u1", d1, 1))
	f.AddRun(live("r2", tally.KindEngineer, "p1", "u1", today.Add(-time.Hour)))
	f.SetDetail("r2", port.RunDetail{Total: amt(2)})
}

var smallScopes = []stats.Scope{stats.ServiceScope(), stats.ProjectScope("p1"), stats.TaskScope("t1"), stats.UnitScope("u1")}

// TestNewRequiresEveryField checks that New refuses a configuration missing any
// field and names it.
func TestNewRequiresEveryField(t *testing.T) {
	t.Parallel()
	full := newRig(t, today).config()
	drops := map[string]func(*service.Config){
		"DB":       func(c *service.Config) { c.DB = nil },
		"Clock":    func(c *service.Config) { c.Clock = nil },
		"Location": func(c *service.Config) { c.Location = nil },
		"Projects": func(c *service.Config) { c.Projects = nil },
		"Items":    func(c *service.Config) { c.Items = nil },
		"Runs":     func(c *service.Config) { c.Runs = nil },
		"Details":  func(c *service.Config) { c.Details = nil },
	}
	for name, drop := range drops {
		c := full
		drop(&c)
		if svc, err := service.New(c); err == nil || svc != nil || !strings.Contains(err.Error(), name) {
			t.Errorf("New without %s = %v, %v; want an error naming it", name, svc, err)
		}
	}
}

// TestUsageRequiresTenant checks that a context without a tenant fails before
// anything is read, ahead of scope validation.
func TestUsageRequiresTenant(t *testing.T) {
	t.Parallel()
	r := newRig(t, today)
	addSmall(r.Fake)
	for _, scope := range append(slices.Clone(smallScopes), stats.Scope{Kind: "week"}) {
		res, err := r.svc.Usage(context.Background(), nil, scope, nil)
		if !errors.Is(err, tenant.ErrNoTenantInContext) || errors.Is(err, stats.ErrInvalid) {
			t.Errorf("Usage(%v) without a tenant = %v, want tenant.ErrNoTenantInContext", scope, err)
		}
		if !reflect.DeepEqual(res, stats.Result{}) {
			t.Errorf("Usage(%v) without a tenant returned %+v", scope, res)
		}
	}
	if calls := r.Calls(); len(calls) != 0 {
		t.Errorf("port calls without a tenant = %v, want none", methods(calls))
	}
	if _, err := r.svc.Usage(tenantCtx(t), nil, stats.ServiceScope(), nil); err != nil {
		t.Errorf("Usage with a tenant = %v", err)
	}
}

// TestUsageInvalidBeforeRead checks that an invalid scope or range gives
// stats.ErrInvalid without a port call.
func TestUsageInvalidBeforeRead(t *testing.T) {
	t.Parallel()
	r := newRig(t, today)
	addSmall(r.Fake)
	ctx := tenantCtx(t)
	cases := []struct {
		name  string
		scope stats.Scope
		dates *stats.DateRange
	}{
		{"unknown kind", stats.Scope{Kind: "week"}, nil},
		{"project without id", stats.ProjectScope(""), nil},
		{"task without id", stats.TaskScope(""), nil},
		{"unit without id", stats.UnitScope(""), nil},
		{"service with an item", stats.Scope{Kind: stats.ScopeService, Item: "t1"}, nil},
		{"reversed range", stats.ServiceScope(), &stats.DateRange{From: date(2026, 3, 12), To: date(2026, 3, 11)}},
		{"impossible date", stats.UnitScope("u1"), &stats.DateRange{From: date(2026, 2, 30), To: date(2026, 3, 1)}},
	}
	for _, c := range cases {
		res, err := r.svc.Usage(ctx, nil, c.scope, c.dates)
		if !errors.Is(err, stats.ErrInvalid) || errors.Is(err, stats.ErrNotFound) {
			t.Errorf("%s: error %v, want stats.ErrInvalid", c.name, err)
		}
		if !reflect.DeepEqual(res, stats.Result{}) {
			t.Errorf("%s: returned %+v", c.name, res)
		}
	}
	if calls := r.Calls(); len(calls) != 0 {
		t.Errorf("port calls after validation failures = %v, want none", methods(calls))
	}
}

// TestUsageUsesCallerTx checks that every port call of every scope receives
// the caller's transaction itself and the caller's tenant.
func TestUsageUsesCallerTx(t *testing.T) {
	t.Parallel()
	r := newRig(t, today)
	addSmall(r.Fake)
	ctx := tenantCtx(t)
	var caller *gorm.DB
	err := dbtx.ReadOnly(ctx, r.db, nil, func(tx *gorm.DB) error {
		caller = tx
		for _, scope := range smallScopes {
			if _, err := r.svc.Usage(ctx, tx, scope, nil); err != nil {
				return fmt.Errorf("%s: %w", scope.Kind, err)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Usage in the caller's transaction: %v", err)
	}
	seen := map[string]bool{}
	for _, c := range r.Calls() {
		seen[c.Method] = true
		if c.Tx != caller {
			t.Errorf("%s got tx %p, want the caller's %p", c.Method, c.Tx, caller)
		}
		if !c.HasTenant || c.Tenant != testTenant {
			t.Errorf("%s got tenant %q (present %v), want %q", c.Method, c.Tenant, c.HasTenant, testTenant)
		}
	}
	for _, m := range []string{"Project", "Projects", "Item", "ProjectItems", "UnitsOf", "Runs", "RunDetails"} {
		if !seen[m] {
			t.Errorf("port method %s was not called", m)
		}
	}
}

// writeProbe is a Projects port that tries a write in the handle it is given.
type writeProbe struct {
	next     port.Projects
	writeErr error
}

func (w *writeProbe) Project(ctx context.Context, tx *gorm.DB, id ids.ProjectID) (tally.ProjectFact, error) {
	return w.next.Project(ctx, tx, id)
}

func (w *writeProbe) Projects(ctx context.Context, tx *gorm.DB) ([]tally.ProjectFact, error) {
	w.writeErr = tx.Exec("CREATE TABLE stats_write_probe (id INTEGER)").Error
	return w.next.Projects(ctx, tx)
}

// TestUsageOpensReadOnlyTx checks that without a caller's transaction every
// port call of one Usage receives the same read-only transaction.
func TestUsageOpensReadOnlyTx(t *testing.T) {
	t.Parallel()
	r := newRigOn(t, today, dbtest.OpenWith(t, sqlitetest.Options{Log: t}).DB())
	addSmall(r.Fake)
	probe := &writeProbe{next: r.recorder}
	cfg := r.config()
	cfg.Projects = probe
	svc, err := service.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx := tenantCtx(t)
	for _, scope := range smallScopes {
		before := len(r.Calls())
		if _, err := svc.Usage(ctx, nil, scope, nil); err != nil {
			t.Fatalf("Usage(%v): %v", scope, err)
		}
		calls := r.Calls()[before:]
		tx := calls[0].Tx
		if tx == nil {
			t.Fatalf("%s scope: %s got a nil tx", scope.Kind, calls[0].Method)
		}
		if _, ok := tx.Statement.ConnPool.(gorm.TxCommitter); !ok {
			t.Errorf("%s scope: the handle is not a transaction", scope.Kind)
		}
		for _, c := range calls {
			if c.Tx != tx {
				t.Errorf("%s scope: %s got tx %p, want %p as the first call", scope.Kind, c.Method, c.Tx, tx)
			}
		}
	}
	if probe.writeErr == nil {
		t.Error("a write in the transaction Usage opened succeeded")
	}
}

// TestUsageNotFound checks that a missing project, task or unit, an item of the
// other kind and a work item give stats.ErrNotFound and stop the call.
func TestUsageNotFound(t *testing.T) {
	t.Parallel()
	db := dbtest.Open(t).DB()
	ctx := tenantCtx(t)
	workItem := fmt.Errorf("item w1 is a work item: %w", port.ErrNotFound)
	cases := []struct {
		name  string
		scope stats.Scope
		fail  error
		call  string
	}{
		{"missing project", stats.ProjectScope("p9"), nil, "Project"},
		{"missing task", stats.TaskScope("t9"), nil, "Item"},
		{"missing unit", stats.UnitScope("u9"), nil, "Item"},
		{"unit as task", stats.TaskScope("u1"), nil, "Item"},
		{"task as unit", stats.UnitScope("t1"), nil, "Item"},
		{"work item as task", stats.TaskScope("w1"), workItem, "Item"},
		{"work item as unit", stats.UnitScope("w1"), workItem, "Item"},
	}
	for _, c := range cases {
		r := newRigOn(t, today, db)
		addSmall(r.Fake)
		if c.fail != nil {
			r.Fail(c.call, c.fail)
		}
		res, err := r.svc.Usage(ctx, nil, c.scope, nil)
		if !errors.Is(err, stats.ErrNotFound) || errors.Is(err, stats.ErrInvalid) {
			t.Errorf("%s: error %v, want stats.ErrNotFound", c.name, err)
		}
		if !reflect.DeepEqual(res, stats.Result{}) {
			t.Errorf("%s: returned %+v", c.name, res)
		}
		if got := methods(r.Calls()); !slices.Equal(got, []string{c.call}) {
			t.Errorf("%s: port calls %v, want only %s", c.name, got, c.call)
		}
	}
}

// TestUsageReadFailure checks that a failure of any port a scope reads fails
// the whole call with an error that is neither not found nor invalid.
func TestUsageReadFailure(t *testing.T) {
	t.Parallel()
	db := dbtest.Open(t).DB()
	ctx := tenantCtx(t)
	reads := map[stats.ScopeKind][]string{
		stats.ScopeService: {"Projects", "Runs", "RunDetails"},
		stats.ScopeProject: {"Project", "ProjectItems", "Runs", "RunDetails"},
		stats.ScopeTask:    {"Item", "UnitsOf", "Runs", "RunDetails"},
		stats.ScopeUnit:    {"Item", "Runs", "RunDetails"},
	}
	boom := errors.New("boom")
	for _, scope := range smallScopes {
		r := newRigOn(t, today, db)
		addSmall(r.Fake)
		if _, err := r.svc.Usage(ctx, nil, scope, nil); err != nil {
			t.Fatalf("Usage(%v): %v", scope, err)
		}
		if got := methods(r.Calls()); !slices.Equal(got, reads[scope.Kind]) {
			t.Fatalf("%s scope reads %v, want %v", scope.Kind, got, reads[scope.Kind])
		}
		for _, m := range reads[scope.Kind] {
			r := newRigOn(t, today, db)
			addSmall(r.Fake)
			r.Fail(m, boom)
			res, err := r.svc.Usage(ctx, nil, scope, nil)
			if !errors.Is(err, boom) || errors.Is(err, stats.ErrNotFound) || errors.Is(err, stats.ErrInvalid) {
				t.Errorf("%s scope, %s failing: error %v, want a failed read wrapping the cause", scope.Kind, m, err)
			}
			if !reflect.DeepEqual(res, stats.Result{}) {
				t.Errorf("%s scope, %s failing: returned %+v", scope.Kind, m, res)
			}
		}
	}
}

// TestInconsistentFactsFail checks that facts contradicting each other fail
// the whole call as a failed read.
func TestInconsistentFactsFail(t *testing.T) {
	t.Parallel()
	db := dbtest.Open(t).DB()
	ctx := tenantCtx(t)
	cases := []struct {
		name  string
		scope stats.Scope
		run   tally.RunFact
	}{
		{"run names a missing unit", stats.ProjectScope("p1"), finished("r9", tally.KindEngineer, "p1", "ghost", d1, 1)},
		{"run names a missing project", stats.ServiceScope(), finished("r9", tally.KindDispatcher, "p9", "", d1, 1)},
	}
	for _, c := range cases {
		r := newRigOn(t, today, db)
		addSmall(r.Fake)
		r.AddRun(c.run)
		res, err := r.svc.Usage(ctx, nil, c.scope, nil)
		if !errors.Is(err, tally.ErrInconsistent) || errors.Is(err, stats.ErrNotFound) || errors.Is(err, stats.ErrInvalid) {
			t.Errorf("%s: error %v, want a failed read wrapping tally.ErrInconsistent", c.name, err)
		}
		if !reflect.DeepEqual(res, stats.Result{}) {
			t.Errorf("%s: returned %+v", c.name, res)
		}
	}
}
