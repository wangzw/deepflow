package assembly

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/mcp"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/agenttest"
	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/exectest"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/externaltest"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/flowtest"
	"github.com/wangzw/deepflow/internal/intake"
	"github.com/wangzw/deepflow/internal/intake/migrations"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertest"
	"github.com/wangzw/deepflow/internal/reconcile"
	"github.com/wangzw/deepflow/internal/reconcile/reconciletest"
)

const moduleTenant tenant.ID = "tenant-a"

const (
	toolsEndpoint = "sessions"
	otherEndpoint = "browser"
	toolCount     = 32
)

func moduleOptions(open <-chan struct{}) Options {
	return Options{Intake: intake.Options{GlobalLimit: 3}, ToolsEndpoint: toolsEndpoint, ListenersOpen: open}
}

// provider is a test module whose instance delivers the capabilities of
// tokens.
func provider(name string, instance any, tokens ...core.Token) core.Module {
	m := core.Module{Name: name, New: func(context.Context, *core.Registry) (any, error) { return instance, nil }}
	for _, tk := range tokens {
		m.Provides = append(m.Provides, core.Provision{Token: tk})
	}
	return m
}

// roster lists one active tenant and enters a tenant with tenanttest.
type roster struct {
	tenant.Catalog
	t *testing.T
}

func (roster) List(context.Context) ([]tenant.Tenant, error) {
	return []tenant.Tenant{{ID: moduleTenant, Name: string(moduleTenant), Status: tenant.StatusActive}}, nil
}

func (r roster) EnterRegistered(ctx context.Context, id tenant.ID) (context.Context, error) {
	return tenanttest.Enter(r.t, ctx, id), nil
}

// kindSource delivers one kind per name, of the module its name starts with.
type kindSource []string

func (s kindSource) Kinds() []querykind.Kind {
	out := make([]querykind.Kind, len(s))
	for i, name := range s {
		out[i] = kindStub(name)
	}
	return out
}

type kindStub string

func (k kindStub) Descriptor() querykind.Descriptor {
	module, _, _ := strings.Cut(string(k), ".")
	return querykind.Descriptor{Name: string(k), Module: module, Description: "A kind of another module."}
}

func (kindStub) List(context.Context, *gorm.DB, querykind.ListRequest) (querykind.Page, error) {
	return querykind.Page{}, nil
}

func (kindStub) Get(context.Context, *gorm.DB, string) (querykind.Record, error) {
	return nil, querykind.ErrNotFound
}

// logBuffer holds the JSON records written to it.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) records(t *testing.T) []map[string]any {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []map[string]any
	for line := range strings.Lines(b.buf.String()) {
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("log line %q: %v", line, err)
		}
		out = append(out, rec)
	}
	return out
}

// logSink is the logging capability; each logger it names writes to buf.
type logSink struct{ buf *logBuffer }

func (s logSink) Named(name string) *slog.Logger {
	return slog.New(slog.NewJSONHandler(s.buf, nil)).With(log.ModuleAttrKey, name)
}

func (logSink) Redaction() log.Redaction { return nil }

// fakeRouter hands out the endpoints it holds.
type fakeRouter map[string]*fakeEndpoint

func (r fakeRouter) Endpoint(name string) (speedhttp.Endpoint, error) {
	ep, ok := r[name]
	if !ok {
		return nil, fmt.Errorf("fake router: undeclared endpoint %q", name)
	}
	return ep, nil
}

func (r fakeRouter) Endpoints() []string { return slices.Sorted(maps.Keys(r)) }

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

func (*fakeEndpoint) Accepting() bool { return false }

// doubles are the providers' instances a test inspects.
type doubles struct {
	agent  *agenttest.Fake
	flow   *flowtest.Fake
	router fakeRouter
	logs   *logBuffer
}

// newRegistry registers intake's module for o, one provider of every
// capability it takes up and the modules of extra. The database is migrated
// from the module's declaration and hands out one connection; the roster
// lists one active tenant; the lower modules are their doubles; the one
// other query kind is "other.things"; the clock is manual and the logging
// capability writes to the doubles' logs. It returns the participants' names.
func newRegistry(t *testing.T, o Options, extra ...core.Module) (*core.Registry, *doubles, []string) {
	t.Helper()
	m := Module(o)
	database := dbtest.OpenWith(t, sqlitetest.Options{DeclarationsOnly: true}, catalog.Module(), m)
	pool, err := database.DB().DB()
	if err != nil {
		t.Fatalf("connection pool: %v", err)
	}
	pool.SetMaxOpenConns(1)
	d := &doubles{
		agent:  agenttest.New(),
		flow:   &flowtest.Fake{},
		router: fakeRouter{toolsEndpoint: {}, otherEndpoint: {}},
		logs:   &logBuffer{},
	}
	sandboxes := exectest.New()
	mods := append([]core.Module{
		m,
		provider("test.db", database, (*db.Database)(nil)),
		provider("test.tenants", roster{t: t}, (*tenant.Catalog)(nil)),
		provider("test.router", d.router, (*speedhttp.Router)(nil)),
		provider("test.agent", d.agent, (*agent.Reads)(nil), (*agent.Callers)(nil)),
		provider("test.assistant", d.agent.AssistantView(), (*agent.AssistantSessions)(nil)),
		provider("test.flow", d.flow, (*flow.Service)(nil)),
		provider("test.reconcile", &reconciletest.FakeService{}, (*reconcile.Service)(nil)),
		provider("test.ledger", &ledgertest.Fake{}, (*ledger.Reader)(nil)),
		provider("test.commands", sandboxes.Commands(), (*exec.Commands)(nil)),
		provider("test.files", sandboxes.Files(), (*exec.Files)(nil)),
		provider("test.external", externaltest.New(), (*external.Projects)(nil)),
		provider("test.servicelog", struct{ intake.ServiceLog }{}, (*intake.ServiceLog)(nil)),
		provider("test.kinds", kindSource{"other.things"}, (*querykind.Source)(nil)),
		provider("test.clock", clocktest.New(time.Date(2027, 1, 1, 9, 0, 0, 0, time.UTC)), (*clock.Clock)(nil)),
		provider("test.log", logSink{d.logs}, (*log.Logger)(nil)),
	}, extra...)
	reg := core.New()
	names := make([]string, len(mods))
	for i, mod := range mods {
		reg.Register(mod)
		names[i] = mod.Name
	}
	return reg, d, names
}

// changeReads counts the reads of agent's assistant stream, which only the
// dispatch makes.
func changeReads(f *agenttest.Fake) int {
	n := 0
	for _, c := range f.Calls() {
		if c.Method == "RunChanges" && len(c.Args) > 0 && c.Args[0] == agent.AssistantStream {
			n++
		}
	}
	return n
}

// TestModuleDescriptor checks the descriptor's name, requirements,
// provisions, resources and callbacks.
func TestModuleDescriptor(t *testing.T) {
	m := Module(moduleOptions(make(chan struct{})))
	if m.Name != intake.ModuleName {
		t.Errorf("Name = %q, want %q", m.Name, intake.ModuleName)
	}
	wantRequires := []core.Requirement{
		{Token: (*db.Database)(nil)},
		{Token: (*tenant.Catalog)(nil)},
		{Token: (*speedhttp.Router)(nil)},
		{Token: (*agent.AssistantSessions)(nil)},
		{Token: (*agent.Reads)(nil)},
		{Token: (*agent.Callers)(nil)},
		{Token: (*flow.Service)(nil)},
		{Token: (*reconcile.Service)(nil)},
		{Token: (*ledger.Reader)(nil)},
		{Token: (*exec.Commands)(nil)},
		{Token: (*exec.Files)(nil)},
		{Token: (*external.Projects)(nil)},
		{Token: (*intake.ServiceLog)(nil)},
		{Token: (*querykind.Source)(nil)},
		{Token: (*clock.Clock)(nil), Optional: true},
		{Token: (*log.Logger)(nil), Optional: true},
	}
	if !reflect.DeepEqual(m.Requires, wantRequires) {
		t.Errorf("Requires = %#v, want %#v", m.Requires, wantRequires)
	}
	wantProvides := []core.Provision{
		{Token: (*intake.Conversations)(nil)},
		{Token: (*intake.KindCatalog)(nil)},
	}
	if !reflect.DeepEqual(m.Provides, wantProvides) {
		t.Errorf("Provides = %#v, want %#v, none exclusive", m.Provides, wantProvides)
	}
	if len(m.Resources) != 3 {
		t.Fatalf("Resources = %#v, want the migrations, the spec and the instructions", m.Resources)
	}
	if mig, ok := m.Resources[0].(db.Migrations); !ok || mig.FS != fs.FS(migrations.FS) {
		t.Errorf("Resources[0] = %#v, want db.Migrations with intake's FS", m.Resources[0])
	}
	if spec, ok := m.Resources[1].(speedhttp.Spec); !ok || spec.Endpoint != toolsEndpoint || spec.APIRoot() != "" {
		t.Errorf("Resources[1] = %#v, want a speedhttp.Spec of endpoint %q with an empty API root", m.Resources[1], toolsEndpoint)
	}
	wantInstructions := mcp.Instructions{Server: intake.MCPServerName, Text: (*intake.Assembly)(nil).Instructions()}
	if got, ok := m.Resources[2].(mcp.Instructions); !ok || got != wantInstructions || got.Text == "" {
		t.Errorf("Resources[2] = %#v, want %#v", m.Resources[2], wantInstructions)
	}
	if m.New == nil || m.Init == nil || m.Start == nil || m.Stop == nil {
		t.Error("New, Init, Start or Stop is missing")
	}
	if m.Prepare != nil || m.Migrate != nil || m.Serve != nil || m.Close != nil {
		t.Error("the descriptor declares Prepare, Migrate, Serve or Close")
	}
}

// TestModuleNewResolvesAndFails checks that New names every invalid option
// before it looks at the registry, names every capability it cannot take up,
// builds intake over the capabilities with the kinds of every query source,
// and fails with Assemble's error.
func TestModuleNewResolvesAndFails(t *testing.T) {
	valid := moduleOptions(make(chan struct{}))
	for _, tc := range []struct {
		name string
		edit func(*Options)
		want []string
	}{
		{"zero limit", func(o *Options) { o.Intake.GlobalLimit = 0 }, []string{"GlobalLimit"}},
		{"no endpoint", func(o *Options) { o.ToolsEndpoint = "" }, []string{"ToolsEndpoint"}},
		{"no listeners", func(o *Options) { o.ListenersOpen = nil }, []string{"ListenersOpen"}},
		{"none", func(o *Options) { *o = Options{} }, []string{"GlobalLimit", "ToolsEndpoint", "ListenersOpen"}},
	} {
		o := valid
		tc.edit(&o)
		inst, err := Module(o).New(t.Context(), core.New())
		if err == nil || inst != nil {
			t.Errorf("%s: New = %v, %v; want an error", tc.name, inst, err)
			continue
		}
		for _, w := range tc.want {
			if !strings.Contains(err.Error(), w) {
				t.Errorf("%s: New's error %q does not name %s", tc.name, err, w)
			}
		}
		if errors.Is(err, core.ErrMissingProvider) {
			t.Errorf("%s: New looked at the registry before checking the options: %v", tc.name, err)
		}
	}

	m := Module(valid)
	_, missing := m.New(t.Context(), core.New())
	if !errors.Is(missing, core.ErrMissingProvider) {
		t.Fatalf("New on an empty registry = %v, want ErrMissingProvider", missing)
	}
	for _, r := range m.Requires {
		ct := reflect.TypeOf(r.Token).Elem()
		name := ct.PkgPath() + "." + ct.Name()
		collected := ct == reflect.TypeFor[querykind.Source]()
		if named, want := strings.Contains(missing.Error(), name), !r.Optional && !collected; named != want {
			t.Errorf("New's error names %s: %v, want %v", name, named, want)
		}
	}

	reg, _, names := newRegistry(t, valid)
	err := reg.Drive(t.Context(), core.Drive{
		Depth: core.StageNew, Participants: names,
		Action: func(_ context.Context, reg *core.Registry) error {
			if _, err := core.Resolve[intake.Conversations](reg); err != nil {
				return err
			}
			kinds, err := core.Resolve[intake.KindCatalog](reg)
			if err != nil {
				return err
			}
			var got []string
			for _, k := range kinds.Kinds() {
				got = append(got, k.Descriptor().Name)
			}
			for _, w := range []string{"intake.conversations", "other.things"} {
				if !slices.Contains(got, w) {
					t.Errorf("kinds %v, want %s among them", got, w)
				}
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("drive: %v", err)
	}

	reg, _, names = newRegistry(t, valid, provider("test.clash", kindSource{"intake.conversations"}, (*querykind.Source)(nil)))
	if err := reg.Drive(t.Context(), core.Drive{Depth: core.StageNew, Participants: names}); err == nil ||
		!strings.Contains(err.Error(), "intake.conversations") {
		t.Errorf("drive with a kind named like intake's own = %v, want Assemble's error naming it", err)
	}
}

// TestModuleMountsToolsOnEndpoint checks that Init routes every tool at its
// full path on the named endpoint and nothing else, and fails on an endpoint
// the router does not declare.
func TestModuleMountsToolsOnEndpoint(t *testing.T) {
	reg, d, names := newRegistry(t, moduleOptions(make(chan struct{})))
	err := reg.Drive(t.Context(), core.Drive{
		Depth: core.StageInit, Participants: names,
		Action: func(_ context.Context, reg *core.Registry) error {
			kinds, err := core.Resolve[intake.KindCatalog](reg)
			if err != nil {
				return err
			}
			inst, ok := kinds.(*instance)
			if !ok {
				return fmt.Errorf("the instance is %T, not the module's", kinds)
			}
			tools := inst.asm.Tools()
			ep := d.router[toolsEndpoint]
			if len(tools) != toolCount || len(ep.routes) != len(tools) {
				t.Fatalf("%d routes for %d tools, want %d", len(ep.routes), len(tools), toolCount)
			}
			seen := map[string]bool{}
			for i, r := range ep.routes {
				if w := tools[i]; r.method != w.Method || r.path != w.Path || len(r.handlers) != 1 || r.handlers[0] == nil {
					t.Errorf("route %d = %s %s with %d handlers, want %s %s with its handler", i, r.method, r.path, len(r.handlers), w.Method, w.Path)
				}
				if !strings.HasPrefix(r.path, "/api/tools/intake/") {
					t.Errorf("route %d path %q is not a full tool path", i, r.path)
				}
				seen[r.method+" "+r.path] = true
			}
			if len(seen) != toolCount {
				t.Errorf("%d distinct routes, want %d", len(seen), toolCount)
			}
			if ep.layers != 0 {
				t.Errorf("%d layers on %s, want none", ep.layers, toolsEndpoint)
			}
			if other := d.router[otherEndpoint]; len(other.routes) != 0 || other.layers != 0 {
				t.Errorf("%s has routes %+v and %d layers, want none", otherEndpoint, other.routes, other.layers)
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("drive: %v", err)
	}

	o := moduleOptions(make(chan struct{}))
	o.ToolsEndpoint = "undeclared"
	reg, _, names = newRegistry(t, o)
	if err := reg.Drive(t.Context(), core.Drive{Depth: core.StageInit, Participants: names}); err == nil ||
		!strings.Contains(err.Error(), `"undeclared"`) {
		t.Errorf("drive with an undeclared endpoint = %v, want an error naming it", err)
	}
}

// TestModuleStartsDispatchWhenListenersOpen checks that Start leaves the
// dispatch to the closing of ListenersOpen and that the dispatch starts then.
func TestModuleStartsDispatchWhenListenersOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		open := make(chan struct{})
		reg, d, names := newRegistry(t, moduleOptions(open))
		err := reg.Drive(t.Context(), core.Drive{
			Depth: core.StageStart, Participants: names,
			Action: func(context.Context, *core.Registry) error {
				synctest.Wait()
				if n := changeReads(d.agent); n != 0 {
					t.Errorf("the assistant stream was read %d times before the listeners opened, want none", n)
				}
				close(open)
				synctest.Wait()
				if changeReads(d.agent) == 0 {
					t.Error("the assistant stream was not read after the listeners opened")
				}
				return nil
			},
		})
		if err != nil {
			t.Fatalf("drive: %v", err)
		}
	})
}

// TestModuleStopWithoutListeners checks that Stop before ListenersOpen closes
// returns, ends the wait for it and leaves no goroutine behind; the bubble
// fails on a goroutine still blocked when it ends.
func TestModuleStopWithoutListeners(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		open := make(chan struct{})
		reg, d, names := newRegistry(t, moduleOptions(open))
		err := reg.Drive(t.Context(), core.Drive{
			Depth: core.StageStart, Participants: names,
			Action: func(context.Context, *core.Registry) error {
				synctest.Wait()
				return nil
			},
		})
		if err != nil {
			t.Fatalf("drive: %v", err)
		}
		close(open)
		synctest.Wait()
		if n := changeReads(d.agent); n != 0 {
			t.Errorf("the assistant stream was read %d times after Stop, want none", n)
		}
	})
}

// TestModuleLogsThroughModuleLogger checks that what intake's start work logs
// goes through the logger the logging capability names after the module.
func TestModuleLogsThroughModuleLogger(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg, d, names := newRegistry(t, moduleOptions(make(chan struct{})))
		d.flow.FailMethod("Replies", errors.New("flow: database is locked"))
		err := reg.Drive(t.Context(), core.Drive{
			Depth: core.StageStart, Participants: names,
			Action: func(context.Context, *core.Registry) error {
				synctest.Wait()
				recs := d.logs.records(t)
				warned := false
				for _, r := range recs {
					if r[log.ModuleAttrKey] != intake.ModuleName {
						t.Errorf("record %v does not carry module %q", r, intake.ModuleName)
					}
					warned = warned || r[slog.LevelKey] == slog.LevelWarn.String()
				}
				if !warned {
					t.Errorf("records %v, want the warning of the failed read of flow's replies", recs)
				}
				return nil
			},
		})
		if err != nil {
			t.Fatalf("drive: %v", err)
		}
	})
}

// TestMCPServerNameMatchesAgent checks that intake's tools are on the MCP
// server agent configures sessions with, and that New's check refuses two
// different names.
func TestMCPServerNameMatchesAgent(t *testing.T) {
	if intake.MCPServerName != agent.MCPServerName {
		t.Errorf("intake's server %q, agent's %q", intake.MCPServerName, agent.MCPServerName)
	}
	if err := sameServer(intake.MCPServerName, agent.MCPServerName); err != nil {
		t.Errorf("sameServer(%q, %q) = %v, want nil", intake.MCPServerName, agent.MCPServerName, err)
	}
	if err := sameServer("deepflow", "other"); err == nil || !strings.Contains(err.Error(), `"other"`) {
		t.Errorf("sameServer of two names = %v, want an error naming both", err)
	}
}
