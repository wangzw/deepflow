package assembly

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/agenttest"
	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/telemetry"
	"github.com/wangzw/deepflow/internal/telemetry/migrations"
)

const (
	tenantA   tenant.ID = "tenant-a"
	endpoint            = "sessions"
	waitLimit           = 10 * time.Second
)

// t0 is shortly after the events of the receive samples, which are dated
// 2026-01-01 00:05 to 00:29 UTC.
var t0 = time.Date(2026, 1, 1, 0, 10, 0, 0, time.UTC)

func settings() telemetry.Options {
	return telemetry.Options{
		RawEventRetention: time.Hour, CommandTextLimit: 1000, QueueLimit: 1000, RequestSizeLimit: 1 << 20,
	}
}

// fakeTenants lists tenant A and enters any tenant with tenanttest; err, when
// set, fails List.
type fakeTenants struct {
	t *testing.T

	mu  sync.Mutex
	err error
}

func (f *fakeTenants) List(context.Context) ([]tenant.Tenant, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	return []tenant.Tenant{{ID: tenantA, Name: string(tenantA)}}, nil
}

func (f *fakeTenants) EnterRegistered(ctx context.Context, id tenant.ID) (context.Context, error) {
	return tenanttest.Enter(f.t, ctx, id), nil
}

// pauseless is a manual clock on which a timer shorter than a second, the
// writer's pause between rounds, fires at once; the loops' intervals are a
// second and longer and wait for Advance.
type pauseless struct {
	*clocktest.Manual
}

func (c pauseless) NewTimer(d time.Duration) clock.Timer {
	if d < time.Second {
		d = 0
	}
	return c.Manual.NewTimer(d)
}

// testLog writes log lines to the test's log.
type testLog struct {
	t *testing.T
}

func (l testLog) Write(p []byte) (int, error) {
	l.t.Log(strings.TrimSuffix(string(p), "\n"))
	return len(p), nil
}

type rig struct {
	t       *testing.T
	db      *gorm.DB
	clk     *clocktest.Manual
	agent   *agenttest.Fake
	tenants *fakeTenants
	inst    *instance
}

// newRig builds the module's parts over a fresh database migrated from the
// module's own declaration, with agenttest.Fake as agent, tenant A listed and
// a manual clock at t0. Nothing is started.
func newRig(t *testing.T) *rig {
	t.Helper()
	m := Module(Options{Settings: settings(), Endpoint: endpoint})
	r := &rig{
		t:       t,
		db:      dbtest.OpenWith(t, sqlitetest.Options{DeclarationsOnly: true}, catalog.Module(), m).DB(),
		clk:     clocktest.New(t0),
		agent:   agenttest.New(),
		tenants: &fakeTenants{t: t},
	}
	r.build()
	return r
}

// build replaces the instance with new parts over the same database, agent
// and clock, as a restarted service has.
func (r *rig) build() {
	r.t.Helper()
	inst, err := build(settings(), deps{
		db: r.db, tenants: r.tenants, runs: r.agent, transcripts: r.agent, backfill: r.agent, callers: r.agent,
		clock: pauseless{r.clk},
	})
	if err != nil {
		r.t.Fatalf("build: %v", err)
	}
	r.inst = inst
}

func (r *rig) logger() *slog.Logger { return slog.New(slog.NewTextHandler(testLog{r.t}, nil)) }

// logCtx returns a context without cancellation or tenant that logs to the
// test.
func (r *rig) logCtx() context.Context {
	return log.WithLogger(context.WithoutCancel(r.t.Context()), r.logger())
}

// ctx returns the test's context entered into tenant A, logging to the test.
func (r *rig) ctx() context.Context {
	return tenanttest.Enter(r.t, log.WithLogger(r.t.Context(), r.logger()), tenantA)
}

// start starts the instance as the module's Start does and stops it when the
// test ends.
func (r *rig) start() error {
	inst := r.inst
	r.t.Cleanup(func() {
		if err := r.stopInstance(inst); err != nil {
			r.t.Errorf("stop: %v", err)
		}
	})
	return inst.start(r.logCtx())
}

func (r *rig) mustStart() {
	r.t.Helper()
	if err := r.start(); err != nil {
		r.t.Fatalf("start: %v", err)
	}
}

func (r *rig) stop() error { return r.stopInstance(r.inst) }

func (r *rig) stopInstance(inst *instance) error {
	ctx, cancel := context.WithTimeout(r.logCtx(), waitLimit)
	defer cancel()
	return inst.stop(ctx)
}

func (r *rig) flush() {
	r.t.Helper()
	ctx, cancel := context.WithTimeout(r.ctx(), waitLimit)
	defer cancel()
	if err := r.inst.writer.Flush(ctx, ""); err != nil {
		r.t.Fatalf("Flush: %v", err)
	}
}

// post sends the receive sample named sample to the handler as a request of
// run under tenant A.
func (r *rig) post(run ids.RunID, sample string) {
	r.t.Helper()
	rec := serve(r.t, r.inst.Handler(), agenttest.WithCaller(r.ctx(), agent.Caller{Tenant: tenantA, Run: run}), sample)
	if rec.Code != http.StatusOK {
		r.t.Fatalf("POST %s for %s: %d %s", sample, run, rec.Code, rec.Body.String())
	}
}

func serve(t *testing.T, h http.Handler, ctx context.Context, sample string) *httptest.ResponseRecorder {
	t.Helper()
	body, err := os.ReadFile(filepath.Join("..", "receive", "testdata", sample))
	if err != nil {
		t.Fatalf("read sample: %v", err)
	}
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, telemetry.ReceivePath, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/x-protobuf")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func (r *rig) details(runs ...ids.RunID) map[ids.RunID]telemetry.RunDetail {
	r.t.Helper()
	got, err := r.inst.RunDetails(r.ctx(), nil, runs)
	if err != nil {
		r.t.Fatalf("RunDetails: %v", err)
	}
	return got
}

// waitFinal waits on telemetry's change sequence until each of runs is in a
// final state and returns their details.
func (r *rig) waitFinal(runs ...ids.RunID) map[ids.RunID]telemetry.RunDetail {
	r.t.Helper()
	ctx, cancel := context.WithTimeout(r.ctx(), waitLimit)
	defer cancel()
	for {
		seen := r.inst.ChangeSeq()
		got := r.details(runs...)
		final := true
		for _, run := range runs {
			final = final && got[run].State.Final()
		}
		if final {
			return got
		}
		if _, err := r.inst.WaitChange(ctx, seen); err != nil {
			r.t.Fatalf("waiting for %v to be completed: %v (details %+v)", runs, err, got)
		}
	}
}

func (r *rig) commandRecords(run ids.RunID) telemetry.RunCommands {
	r.t.Helper()
	got, err := r.inst.CommandRecords(r.ctx(), []ids.RunID{run})
	if err != nil {
		r.t.Fatalf("CommandRecords(%s): %v", run, err)
	}
	rc, ok := got[run]
	if !ok {
		r.t.Fatalf("CommandRecords(%s): absent", run)
	}
	return rc
}

// fakeRouter hands out the endpoints it holds.
type fakeRouter map[string]*fakeEndpoint

func (f fakeRouter) Endpoint(name string) (speedhttp.Endpoint, error) {
	ep, ok := f[name]
	if !ok {
		return nil, errors.New("fake router: undeclared endpoint " + name)
	}
	return ep, nil
}

func (f fakeRouter) Endpoints() []string {
	var out []string
	for name := range f {
		out = append(out, name)
	}
	slices.Sort(out)
	return out
}

type route struct {
	method, path string
	handlers     []gin.HandlerFunc
}

// fakeEndpoint records the routes and counts the layers registered on it.
type fakeEndpoint struct {
	routes []route
	layers int
}

func (e *fakeEndpoint) Route(method, path string, handlers ...gin.HandlerFunc) {
	e.routes = append(e.routes, route{method, path, handlers})
}

func (e *fakeEndpoint) Use(speedhttp.Middleware) { e.layers++ }

func (e *fakeEndpoint) Accepting() bool { return false }

// TestModuleDescriptor checks the descriptor's name, requirements, resources
// and provisions, that New refuses invalid options and takes its capabilities
// from the registry, and that the instance mounts only its receive route on
// the named endpoint.
func TestModuleDescriptor(t *testing.T) {
	m := Module(Options{Settings: settings(), Endpoint: endpoint})
	if m.Name != telemetry.ModuleName {
		t.Errorf("Name = %q, want %q", m.Name, telemetry.ModuleName)
	}
	wantRequires := []core.Requirement{
		{Token: (*db.Database)(nil)},
		{Token: (*tenant.Catalog)(nil)},
		{Token: (*speedhttp.Router)(nil)},
		{Token: (*agent.Reads)(nil)},
		{Token: (*agent.TelemetrySupport)(nil)},
		{Token: (*agent.Callers)(nil)},
		{Token: (*clock.Clock)(nil), Optional: true},
		{Token: (*log.Logger)(nil), Optional: true},
	}
	if !reflect.DeepEqual(m.Requires, wantRequires) {
		t.Errorf("Requires = %#v, want %#v", m.Requires, wantRequires)
	}
	wantProvides := []core.Provision{
		{Token: (*telemetry.Reads)(nil)},
		{Token: (*telemetry.Receiver)(nil)},
		{Token: (*querykind.Source)(nil)},
	}
	if !reflect.DeepEqual(m.Provides, wantProvides) {
		t.Errorf("Provides = %#v, want %#v, none exclusive", m.Provides, wantProvides)
	}
	if len(m.Resources) != 1 {
		t.Fatalf("Resources = %#v, want one db.Migrations", m.Resources)
	}
	if mig, ok := m.Resources[0].(db.Migrations); !ok || mig.FS != fs.FS(migrations.FS) {
		t.Errorf("Resources[0] = %#v, want db.Migrations with telemetry's FS", m.Resources[0])
	}

	bad := settings()
	bad.QueueLimit = 0
	for _, tc := range []struct {
		name string
		o    Options
		want []string
	}{
		{"invalid setting", Options{Settings: bad, Endpoint: endpoint}, []string{"QueueLimit"}},
		{"empty endpoint", Options{Settings: settings()}, []string{"Endpoint"}},
		{"both", Options{Settings: bad}, []string{"QueueLimit", "Endpoint"}},
	} {
		inst, err := Module(tc.o).New(t.Context(), core.New())
		if err == nil || inst != nil {
			t.Errorf("%s: New = %v, %v; want an error", tc.name, inst, err)
			continue
		}
		for _, w := range tc.want {
			if !strings.Contains(err.Error(), w) {
				t.Errorf("%s: New error %q does not name %s", tc.name, err, w)
			}
		}
		if errors.Is(err, core.ErrMissingProvider) {
			t.Errorf("%s: New looked at the registry before checking the options: %v", tc.name, err)
		}
	}
	if _, err := m.New(t.Context(), core.New()); !errors.Is(err, core.ErrMissingProvider) {
		t.Errorf("New on an empty registry = %v, want ErrMissingProvider", err)
	}

	r := newRig(t)
	if err := r.inst.mount(fakeRouter{}, endpoint); err == nil {
		t.Error("mount on an undeclared endpoint = nil, want an error")
	}
	ep := &fakeEndpoint{}
	if err := r.inst.mount(fakeRouter{"other": &fakeEndpoint{}, endpoint: ep}, endpoint); err != nil {
		t.Fatalf("mount: %v", err)
	}
	if len(ep.routes) != 1 || ep.routes[0].method != http.MethodPost || ep.routes[0].path != telemetry.ReceivePath || ep.layers != 0 {
		t.Fatalf("endpoint routes = %+v, layers %d; want only POST %s", ep.routes, ep.layers, telemetry.ReceivePath)
	}
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	engine.Handle(ep.routes[0].method, ep.routes[0].path, ep.routes[0].handlers...)
	if rec := serve(t, engine, r.ctx(), "logs-main-tools-1.pb"); rec.Code != http.StatusOK ||
		rec.Header().Get("Content-Type") != "application/x-protobuf" {
		t.Errorf("POST through the route = %d %q, want the receiver's 200", rec.Code, rec.Header().Get("Content-Type"))
	}
}
