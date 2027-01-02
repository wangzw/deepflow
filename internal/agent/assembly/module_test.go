package assembly_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/vislake/speed/pkg/authn"
	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/credential"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/mcp/manifest"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/assembly"
	"github.com/wangzw/deepflow/internal/agent/internal/store"
	"github.com/wangzw/deepflow/internal/agent/migrations"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/agent/runtoken"
	"github.com/wangzw/deepflow/internal/agent/tools"
	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/exectest"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/externaltest"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertest"
)

const (
	tenantA       tenant.ID = "tenant-a"
	tenantB       tenant.ID = "tenant-b"
	tenantGone    tenant.ID = "tenant-gone"
	toolsEndpoint           = "tools"
	waitLimit               = 10 * time.Second
	declaredEvent           = "declare variables of agent, in a tenant: false"
)

var t0 = time.Date(2027, 1, 1, 8, 0, 0, 0, time.UTC)

// options are valid options naming toolsEndpoint.
func options() assembly.Options {
	return assembly.Options{
		MCPURL: "http://192.0.2.1:8700/mcp", TelemetryURL: "http://192.0.2.1:8700/otel",
		ClaudeConfigDir: "/srv/deepflow/claude", ServiceDir: "/srv/deepflow/data/service",
		ServiceMemoryDir: "/srv/deepflow/memory/service", DefaultImage: "deepflow/session:1",
		CleanupPeriodDays: 30, ToolsEndpoint: toolsEndpoint,
	}
}

// journal is the order in which the doubles saw the calls a test checks.
type journal struct {
	mu     sync.Mutex
	events []string
}

func (j *journal) add(e string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.events = append(j.events, e)
}

func (j *journal) list() []string {
	j.mu.Lock()
	defer j.mu.Unlock()
	return slices.Clone(j.events)
}

// roster lists its tenants and enters any with tenanttest; any other method
// panics on the nil Catalog.
type roster struct {
	tenant.Catalog
	t       *testing.T
	tenants []tenant.Tenant
	listErr error
}

func (r *roster) List(context.Context) ([]tenant.Tenant, error) {
	return slices.Clone(r.tenants), r.listErr
}

func (r *roster) EnterRegistered(ctx context.Context, id tenant.ID) (context.Context, error) {
	return tenanttest.Enter(r.t, ctx, id), nil
}

// credFake holds each tenant's credentials for List and Delete, journals
// both, and fails List in the tenants of failing; any other method panics on
// the nil Credentials.
type credFake struct {
	credential.Credentials
	j       *journal
	mu      sync.Mutex
	held    map[tenant.ID][]credential.Credential
	failing map[tenant.ID]bool
}

func (f *credFake) List(ctx context.Context, _ credential.ListQuery) ([]credential.Credential, error) {
	id, _ := tenant.FromContext(ctx)
	f.j.add("list credentials in " + string(id))
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failing[id] {
		return nil, errors.New("credential store unavailable")
	}
	return slices.Clone(f.held[id]), nil
}

func (f *credFake) Delete(ctx context.Context, cred string, _ credential.DeleteOptions) error {
	id, _ := tenant.FromContext(ctx)
	f.j.add("delete credential " + cred + " in " + string(id))
	f.mu.Lock()
	defer f.mu.Unlock()
	i := slices.IndexFunc(f.held[id], func(c credential.Credential) bool { return c.ID == cred })
	if i < 0 {
		return credential.ErrNotFound
	}
	f.held[id] = slices.Delete(f.held[id], i, i+1)
	return nil
}

func (f *credFake) ids(id tenant.ID) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, c := range f.held[id] {
		out = append(out, c.ID)
	}
	return out
}

// staleToken is a run-token credential of a run no tenant has.
func staleToken(id string) credential.Credential {
	hex := strings.ReplaceAll(string(ids.New[ids.RunID]()), "-", "")
	return credential.Credential{ID: id, Name: "named:" + agent.RunTokenVariablePrefix + hex, Kind: "static"}
}

// declareRecorder journals whether exec's DeclareVariables is called in a
// tenant.
type declareRecorder struct {
	exec.Credentials
	j *journal
}

func (d declareRecorder) DeclareVariables(ctx context.Context, module string, names, prefixes []string) error {
	_, inTenant := tenant.FromContext(ctx)
	d.j.add(fmt.Sprintf("declare variables of %s, in a tenant: %t", module, inTenant))
	return d.Credentials.DeclareVariables(ctx, module, names, prefixes)
}

// logSink is speed's logging capability writing every record as text to one
// buffer; it journals the loggers taken and the redaction rules registered.
type logSink struct {
	j   *journal
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *logSink) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}

func (s *logSink) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.String()
}

func (s *logSink) Named(name string) *slog.Logger {
	s.j.add("logger for " + name)
	return slog.New(slog.NewTextHandler(s, nil)).With(log.ModuleAttrKey, name)
}

func (s *logSink) Redaction() log.Redaction { return redactions{s.j} }

type redactions struct{ j *journal }

func (r redactions) AddKeys(keys ...string) { r.j.add("redact keys " + strings.Join(keys, ",")) }

func (r redactions) AddPattern(name string, _ log.Matcher) { r.j.add("redact pattern " + name) }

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

// hookClock is a manual clock whose timers report when one is made and when
// one is stopped.
type hookClock struct {
	*clocktest.Manual
	made, stopped chan struct{}
}

func newHookClock(m *clocktest.Manual) hookClock {
	return hookClock{Manual: m, made: make(chan struct{}, 1), stopped: make(chan struct{}, 1)}
}

func (c hookClock) NewTimer(d time.Duration) clock.Timer {
	t := c.Manual.NewTimer(d)
	signal(c.made)
	return hookTimer{Timer: t, stopped: c.stopped}
}

type hookTimer struct {
	clock.Timer
	stopped chan struct{}
}

func (t hookTimer) Stop() bool {
	signal(t.stopped)
	return t.Timer.Stop()
}

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// harness is a database with agent's tables, doubles of every capability
// agent requires and the options agent is built from.
type harness struct {
	o       assembly.Options
	db      db.Database
	journal *journal
	roster  *roster
	exec    *exectest.Fake
	creds   *credFake
	logs    *logSink
	manual  *clocktest.Manual
	clock   clock.Clock
	router  fakeRouter
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	j := &journal{}
	manual := clocktest.New(t0)
	modules := append([]core.Module{catalog.Module()}, assembly.Modules(options())...)
	return &harness{
		o:       options(),
		db:      dbtest.OpenWith(t, sqlitetest.Options{DeclarationsOnly: true}, modules...),
		journal: j,
		roster: &roster{t: t, tenants: []tenant.Tenant{
			{ID: tenantGone, Status: tenant.StatusDeleted},
			{ID: tenantA, Status: tenant.StatusActive},
			{ID: tenantB, Status: tenant.StatusActive},
		}},
		exec:   exectest.New(exectest.WithClock(manual.Now)),
		creds:  &credFake{j: j, held: map[tenant.ID][]credential.Credential{}, failing: map[tenant.ID]bool{}},
		logs:   &logSink{j: j},
		manual: manual,
		clock:  manual,
		router: fakeRouter{toolsEndpoint: &fakeEndpoint{}},
	}
}

// drive registers agent's descriptors beside modules that supply h's doubles
// and drives them all to depth, running action there.
func (h *harness) drive(t *testing.T, depth core.Stage, action func(context.Context, *core.Registry) error) error {
	t.Helper()
	reg := core.New()
	var names []string
	supply := func(name string, instance any, tokens ...core.Token) {
		var provides []core.Provision
		for _, token := range tokens {
			provides = append(provides, core.Provision{Token: token})
		}
		reg.Register(core.Module{Name: name, Provides: provides})
		reg.Supply(instance, name)
		names = append(names, name)
	}
	supply("test.db", h.db, (*db.Database)(nil))
	supply("test.roster", h.roster, (*tenant.Catalog)(nil))
	supply("test.router", h.router, (*speedhttp.Router)(nil))
	supply("test.credentials", h.creds, (*credential.Credentials)(nil))
	supply("test.sandboxes", h.exec.Sandboxes(), (*exec.Sandboxes)(nil))
	supply("test.commands", h.exec.Commands(), (*exec.Commands)(nil))
	supply("test.files", h.exec.Files(), (*exec.Files)(nil))
	supply("test.exec-credentials", declareRecorder{h.exec.Credentials(), h.journal}, (*exec.Credentials)(nil))
	supply("test.ledger", &ledgertest.Fake{}, (*ledger.SessionWriter)(nil), (*ledger.Reader)(nil))
	supply("test.external", externaltest.New(), (*external.Projects)(nil), (*external.Materials)(nil))
	supply("test.log", h.logs, (*log.Logger)(nil))
	supply("test.clock", h.clock, (*clock.Clock)(nil))
	for _, m := range assembly.Modules(h.o) {
		reg.Register(m)
		names = append(names, m.Name)
	}
	return reg.Drive(t.Context(), core.Drive{Depth: depth, Participants: names, Action: action})
}

func enter(t *testing.T, id tenant.ID) context.Context {
	t.Helper()
	return tenanttest.Enter(t, t.Context(), id)
}

// assistantStart registers, in a store of its own over h's database, a new
// assistant session and its first run with the given token digest.
func (h *harness) assistantStart(ctx context.Context, digest string) (port.BegunRun, agent.Owner, error) {
	owner := agent.Owner{Conversation: ids.ConversationID("conversation-" + ids.New[ids.RunID]())}
	b, err := store.New(h.db.DB(), changeseq.New(), nil, h.manual).BeginRun(ctx, port.BeginRun{
		Key: ids.IdempotencyKey("start-" + ids.New[ids.RunID]()), Session: ids.New[ids.SessionID](), Run: ids.New[ids.RunID](),
		New: &port.NewSession{
			Kind: agent.KindAssistant, Owner: owner,
			Launch: port.LaunchConfig{Image: "deepflow/session:1", WorkDir: "/srv/deepflow/data/service"},
		},
		AllowedKinds: []string{"assistant.reply"}, Message: "help", CommandLine: []string{"claude"},
		FirstInput: "first-input", TokenDigest: digest,
	})
	return b, owner, err
}

// openRun records, in tenant id, a running assistant run whose command is
// cmd, and returns the run.
func (h *harness) openRun(t *testing.T, id tenant.ID, cmd ids.CommandID) ids.RunID {
	t.Helper()
	ctx := enter(t, id)
	b, _, err := h.assistantStart(ctx, "")
	if err != nil {
		t.Fatalf("BeginRun in %s: %v", id, err)
	}
	if err := store.New(h.db.DB(), changeseq.New(), nil, h.manual).RecordCommand(ctx, b.Run, cmd, ""); err != nil {
		t.Fatalf("RecordCommand in %s: %v", id, err)
	}
	return b.Run
}

// runningCommand starts a command in a new session sandbox of the exec double
// and returns it.
func (h *harness) runningCommand(t *testing.T) ids.CommandID {
	t.Helper()
	key := string(ids.New[ids.RunID]())
	sandbox, err := h.exec.Sandboxes().Create(t.Context(), exec.CreateRequest{
		Key: ids.IdempotencyKey("sandbox-" + key), Kind: exec.KindSession, Labels: map[string]string{"session": key},
		Declaration: exec.Declaration{Image: "deepflow/session:1"},
	})
	if err != nil {
		t.Fatalf("create a sandbox: %v", err)
	}
	res, err := h.exec.Commands().Start(t.Context(), exec.StartRequest{
		Sandbox: exec.ByID(sandbox), Key: ids.IdempotencyKey("command-" + key), Origin: exec.OriginID(key),
		Argv: []string{"claude"}, Dir: "/srv/p",
	})
	if err != nil {
		t.Fatalf("start a command: %v", err)
	}
	return res.ID
}

// waitOutcome waits on agent's change sequence until run has an outcome in
// the tenant of ctx and returns it.
func waitOutcome(ctx context.Context, reads agent.Reads, run ids.RunID) (agent.Outcome, error) {
	ctx, cancel := context.WithTimeout(ctx, waitLimit)
	defer cancel()
	for {
		seen := reads.ChangeSeq()
		rec, err := reads.Run(ctx, nil, run)
		if err != nil {
			return agent.Outcome{}, err
		}
		if rec.Outcome != nil {
			return *rec.Outcome, nil
		}
		if _, err := reads.WaitChange(ctx, seen); err != nil {
			return agent.Outcome{}, fmt.Errorf("waiting for the outcome of run %s: %w", run, err)
		}
	}
}

// TestOptionsValidate checks that Validate names every invalid setting, each
// wrapping agent.ErrInvalidRequest, and that New refuses invalid options
// before it looks at the registry.
func TestOptionsValidate(t *testing.T) {
	if err := options().Validate(); err != nil {
		t.Fatalf("Validate of valid options = %v", err)
	}
	for _, c := range []struct {
		field string
		edit  func(*assembly.Options)
	}{
		{"MCPURL", func(o *assembly.Options) { o.MCPURL = "192.0.2.1:8700/mcp" }},
		{"TelemetryURL", func(o *assembly.Options) { o.TelemetryURL = "ftp://192.0.2.1/otel" }},
		{"ClaudeConfigDir", func(o *assembly.Options) { o.ClaudeConfigDir = "claude" }},
		{"ServiceDir", func(o *assembly.Options) { o.ServiceDir = "/srv/deepflow/../service" }},
		{"ServiceMemoryDir", func(o *assembly.Options) { o.ServiceMemoryDir = "" }},
		{"DefaultImage", func(o *assembly.Options) { o.DefaultImage = " " }},
		{"CleanupPeriodDays", func(o *assembly.Options) { o.CleanupPeriodDays = 0 }},
		{"ToolsEndpoint", func(o *assembly.Options) { o.ToolsEndpoint = "" }},
	} {
		o := options()
		c.edit(&o)
		if err := o.Validate(); !errors.Is(err, agent.ErrInvalidRequest) || !strings.Contains(err.Error(), c.field) {
			t.Errorf("Validate with a bad %s = %v, want an invalid request naming it", c.field, err)
		}
	}
	err := assembly.Options{}.Validate()
	for _, field := range []string{"MCPURL", "TelemetryURL", "ClaudeConfigDir", "ServiceDir", "ServiceMemoryDir", "DefaultImage", "CleanupPeriodDays", "ToolsEndpoint"} {
		if err == nil || !strings.Contains(err.Error(), field) {
			t.Errorf("Validate of empty options = %v, want it to name %s", err, field)
		}
	}
	bad := options()
	bad.ToolsEndpoint = ""
	ms := assembly.Modules(bad)
	if len(ms) == 0 {
		t.Fatal("Modules returned no descriptor")
	}
	if inst, err := ms[0].New(t.Context(), core.New()); inst != nil || !errors.Is(err, agent.ErrInvalidRequest) || errors.Is(err, core.ErrMissingProvider) {
		t.Errorf("New with invalid options = %v, %v; want an invalid request before the registry is read", inst, err)
	}
}

// TestModulesDescriptors checks the names, requirements, provisions and
// resources of agent's three descriptors: every provision is not exclusive,
// the assistant view and the verifier take agent's implementations from the
// main descriptor, and the verifier is enabled.
func TestModulesDescriptors(t *testing.T) {
	ms := assembly.Modules(options())
	var names []string
	for _, m := range ms {
		names = append(names, m.Name)
	}
	if want := []string{agent.ModuleName, "agent.assistant", "agent.verifier"}; !slices.Equal(names, want) {
		t.Fatalf("descriptors %v, want %v", names, want)
	}
	main, assistant, verifier := ms[0], ms[1], ms[2]
	wantRequires := []core.Requirement{
		{Token: (*db.Database)(nil)},
		{Token: (*tenant.Catalog)(nil)},
		{Token: (*speedhttp.Router)(nil)},
		{Token: (*credential.Credentials)(nil)},
		{Token: (*exec.Sandboxes)(nil)},
		{Token: (*exec.Commands)(nil)},
		{Token: (*exec.Files)(nil)},
		{Token: (*exec.Credentials)(nil)},
		{Token: (*ledger.SessionWriter)(nil)},
		{Token: (*ledger.Reader)(nil)},
		{Token: (*external.Projects)(nil)},
		{Token: (*external.Materials)(nil)},
		{Token: (*log.Logger)(nil), Optional: true},
		{Token: (*clock.Clock)(nil), Optional: true},
	}
	if !reflect.DeepEqual(main.Requires, wantRequires) {
		t.Errorf("agent requires %#v, want %#v", main.Requires, wantRequires)
	}
	wantProvides := []core.Provision{
		{Token: (*agent.Sessions)(nil)},
		{Token: (*agent.Reads)(nil)},
		{Token: (*agent.TelemetrySupport)(nil)},
		{Token: (*agent.Callers)(nil)},
		{Token: (*querykind.Source)(nil)},
	}
	if len(main.Provides) != len(wantProvides)+1 || !reflect.DeepEqual(main.Provides[:len(wantProvides)], wantProvides) {
		t.Fatalf("agent provides %#v, want %#v and agent's implementations", main.Provides, wantProvides)
	}
	parts := main.Provides[len(wantProvides)].Token
	if want := []core.Requirement{{Token: parts}}; !reflect.DeepEqual(assistant.Requires, want) {
		t.Errorf("agent.assistant requires %#v, want only agent's implementations", assistant.Requires)
	}
	if want := []core.Provision{{Token: (*agent.AssistantSessions)(nil)}}; !reflect.DeepEqual(assistant.Provides, want) {
		t.Errorf("agent.assistant provides %#v, want %#v", assistant.Provides, want)
	}
	if want := []core.Requirement{{Token: parts}, {Token: (*log.Logger)(nil), Optional: true}}; !reflect.DeepEqual(verifier.Requires, want) {
		t.Errorf("agent.verifier requires %#v, want agent's implementations and the optional logging capability", verifier.Requires)
	}
	if want := []core.Provision{{Token: (*authn.Verifier)(nil)}}; !reflect.DeepEqual(verifier.Provides, want) {
		t.Errorf("agent.verifier provides %#v, want %#v", verifier.Provides, want)
	}
	if verifier.Prepare == nil {
		t.Error("agent.verifier has no Prepare")
	} else if e, err := verifier.Prepare(t.Context(), core.New()); err != nil || e.State != core.StateEnabled {
		t.Errorf("agent.verifier Prepare = %+v, %v; want enabled", e, err)
	}
	for _, m := range ms {
		for _, p := range m.Provides {
			if p.Exclusive {
				t.Errorf("%s provides %T exclusively", m.Name, p.Token)
			}
		}
	}

	fragment, err := os.ReadFile("openapi/tools.json")
	if err != nil {
		t.Fatal(err)
	}
	if len(main.Resources) != 2 {
		t.Fatalf("agent resources %#v, want the migrations and the tools' Spec", main.Resources)
	}
	if mig, ok := main.Resources[0].(db.Migrations); !ok || mig.FS != fs.FS(migrations.FS) {
		t.Errorf("resource 0 is %#v, want agent's migrations", main.Resources[0])
	}
	spec, ok := main.Resources[1].(speedhttp.Spec)
	if !ok || spec.Endpoint != toolsEndpoint || spec.Prefix != "" || spec.Version != "" || spec.Scope != "" || !bytes.Equal(spec.Document, fragment) {
		t.Errorf("resource 1 is %#v, want a Spec of the committed fragment on %q with no API root", main.Resources[1], toolsEndpoint)
	}
}

// TestModuleStartSweepsAndRecovers checks that Start declares agent's
// variables outside any tenant, then in each tenant of the roster that is not
// deleted, in roster order, deletes the left-over run-token credentials and
// takes up the open runs; a sweep that fails is left for the next start and
// the tenant's runs are still taken up; and a roster that cannot be listed
// fails Start.
func TestModuleStartSweepsAndRecovers(t *testing.T) {
	h := newHarness(t)
	runs := map[tenant.ID]ids.RunID{}
	for _, id := range []tenant.ID{tenantA, tenantB} {
		runs[id] = h.openRun(t, id, ids.New[ids.CommandID]())
		h.creds.held[id] = []credential.Credential{staleToken("stale-" + string(id))}
	}
	h.creds.failing[tenantB] = true
	err := h.drive(t, core.StageStart, func(ctx context.Context, reg *core.Registry) error {
		reads, err := core.Resolve[agent.Reads](reg)
		if err != nil {
			return err
		}
		for _, id := range []tenant.ID{tenantA, tenantB} {
			got, err := waitOutcome(enter(t, id), reads, runs[id])
			if err != nil {
				return err
			}
			if got.Kind != agent.OutcomeLost {
				return fmt.Errorf("run of %s ended %s, want lost: exec has no record of its command", id, got.Kind)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("drive: %v", err)
	}
	events := h.journal.list()
	declared := slices.Index(events, declaredEvent)
	listA := slices.Index(events, "list credentials in tenant-a")
	deletedA := slices.Index(events, "delete credential stale-tenant-a in tenant-a")
	listB := slices.Index(events, "list credentials in tenant-b")
	if declared < 0 || listA < declared || deletedA < listA || listB < deletedA {
		t.Errorf("journal %q: want the declaration outside a tenant, then tenant A's sweep, then tenant B's", events)
	}
	if slices.ContainsFunc(events, func(e string) bool { return strings.HasSuffix(e, string(tenantGone)) }) {
		t.Errorf("journal %q: the deleted tenant was entered", events)
	}
	if got := h.creds.ids(tenantA); len(got) != 0 {
		t.Errorf("tenant A keeps %v, want the stale token deleted", got)
	}
	if got := h.creds.ids(tenantB); !slices.Equal(got, []string{"stale-tenant-b"}) {
		t.Errorf("tenant B keeps %v, want the stale token left for the next start", got)
	}

	h = newHarness(t)
	h.roster.listErr = errors.New("roster unavailable")
	if err := h.drive(t, core.StageStart, nil); err == nil || !strings.Contains(err.Error(), "listing the tenants") {
		t.Errorf("Start with a roster that cannot be listed = %v, want it to fail naming the listing", err)
	}
}

// TestModuleStopClosesRunner checks that Stop closes the runner: a running
// command whose sandbox backend cannot be reached waits on the runner's
// goroutines to be asked about again, and Stop ends that wait before it
// returns.
func TestModuleStopClosesRunner(t *testing.T) {
	h := newHarness(t)
	hooks := newHookClock(h.manual)
	h.clock = hooks
	h.roster.tenants = []tenant.Tenant{{ID: tenantA, Status: tenant.StatusActive}}
	h.openRun(t, tenantA, h.runningCommand(t))
	h.exec.SetBackendUnreachable(true)
	err := h.drive(t, core.StageStart, func(ctx context.Context, _ *core.Registry) error {
		ctx, cancel := context.WithTimeout(ctx, waitLimit)
		defer cancel()
		select {
		case <-hooks.made:
			return nil
		case <-ctx.Done():
			return errors.New("the runner did not wait to ask exec again")
		}
	})
	if err != nil {
		t.Fatalf("drive: %v", err)
	}
	select {
	case <-hooks.stopped:
	default:
		t.Fatal("Stop returned while the runner still waited to ask exec again")
	}
}

// TestAssistantViewModule checks that the AssistantSessions agent.assistant
// provides refuses a session of another kind.
func TestAssistantViewModule(t *testing.T) {
	h := newHarness(t)
	err := h.drive(t, core.StageNew, func(_ context.Context, reg *core.Registry) error {
		view, err := core.Resolve[agent.AssistantSessions](reg)
		if err != nil {
			return err
		}
		req := agent.StartRequest{
			Key: "start-engineer", Kind: agent.KindEngineer,
			Owner:   agent.Owner{Project: ids.New[ids.ProjectID](), Item: ids.New[ids.ItemID]()},
			Message: "build it", AllowedKinds: []string{"engineer.submit"},
		}
		if _, err := view.Start(enter(t, tenantA), req); !errors.Is(err, agent.ErrKindNotAllowed) {
			return fmt.Errorf("start of an engineer session through AssistantSessions = %w, want ErrKindNotAllowed", err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// fixedLookup answers IdentifyToken with one caller.
type fixedLookup struct{ caller agent.Caller }

func (l fixedLookup) IdentifyToken(context.Context, string) (agent.Caller, error) {
	return l.caller, nil
}

// sameVerdict compares the printed forms, because speed has no reader of a
// verdict outside its authn directory; causes compare by identity.
func sameVerdict(a, b authn.Verdict) bool { return fmt.Sprintf("%#v", a) == fmt.Sprintf("%#v", b) }

// TestVerifierModule checks that agent.verifier registers the token
// redaction before the modules start, taking no logger of its own, and that
// its verifier authenticates a token whose digest is stored on a live run and
// denies it once the run has ended, as runtoken's verifier does for that
// caller.
func TestVerifierModule(t *testing.T) {
	h := newHarness(t)
	h.roster.tenants = []tenant.Tenant{{ID: tenantA, Status: tenant.StatusActive}}
	err := h.drive(t, core.StageStart, func(ctx context.Context, reg *core.Registry) error {
		v, err := core.Resolve[authn.Verifier](reg)
		if err != nil {
			return err
		}
		if v.Name() != runtoken.VerifierName {
			return fmt.Errorf("verifier %q, want %q", v.Name(), runtoken.VerifierName)
		}
		tok, err := runtoken.Issue()
		if err != nil {
			return err
		}
		tctx := enter(t, tenantA)
		b, owner, err := h.assistantStart(tctx, runtoken.Digest(tok.Reveal()))
		if err != nil {
			return err
		}
		cred := authn.Credential{Scheme: strings.ToLower(agent.RunScheme), Value: tok.Reveal()}
		caller := agent.Caller{Tenant: tenantA, Run: b.Run, Session: b.Session, Kind: agent.KindAssistant, Owner: owner, Live: true}
		if got, want := v.Verify(ctx, cred), runtoken.NewVerifier(fixedLookup{caller}, h.clock).Verify(ctx, cred); !sameVerdict(got, want) {
			return fmt.Errorf("verdict on a live run's token %#v, want %#v", got, want)
		}
		end := port.OutcomeInput{
			Run: b.Run, Outcome: agent.Outcome{Kind: agent.OutcomeNoResult}, EndedAt: t0,
			EndValueMissing: port.EndValueNotLeft, SessionAfter: agent.SessionIdle,
		}
		if err := store.New(h.db.DB(), changeseq.New(), nil, h.manual).RecordOutcome(tctx, end); err != nil {
			return err
		}
		caller.Live = false
		if got, want := v.Verify(ctx, cred), runtoken.NewVerifier(fixedLookup{caller}, h.clock).Verify(ctx, cred); !sameVerdict(got, want) {
			return fmt.Errorf("verdict on an ended run's token %#v, want %#v", got, want)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	events := h.journal.list()
	registered := slices.Index(events, "redact pattern agent.run-token")
	if declared := slices.Index(events, declaredEvent); registered < 0 || declared < registered {
		t.Errorf("journal %q: want the token redaction registered before agent starts", events)
	}
	if slices.Contains(events, "logger for agent.verifier") {
		t.Errorf("journal %q: agent.verifier took a logger", events)
	}
}

// TestToolsRoutedAndExported checks that Init routes each tool on the tools
// endpoint at /api/tools/agent/<name>, where the tool answers a request
// without a caller, and that speed's manifest builds the four tools on
// agent.MCPServerName from the Spec agent declares.
func TestToolsRoutedAndExported(t *testing.T) {
	h := newHarness(t)
	var specs []core.Resource[speedhttp.Spec]
	err := h.drive(t, core.StageInit, func(_ context.Context, reg *core.Registry) error {
		specs = core.Resources[speedhttp.Spec](reg)
		return nil
	})
	if err != nil {
		t.Fatalf("drive: %v", err)
	}
	ep := h.router[toolsEndpoint]
	var paths []string
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	for _, r := range ep.routes {
		paths = append(paths, r.method+" "+r.path)
		engine.Handle(r.method, r.path, r.handlers...)
	}
	want := []string{
		"POST /api/tools/agent/ask_question", "POST /api/tools/agent/correct_decision",
		"POST /api/tools/agent/record_decision", "POST /api/tools/agent/report_work_item",
	}
	if !slices.Equal(paths, want) || ep.layers != 0 {
		t.Fatalf("routes %q with %d layers, want %q and no layer", paths, ep.layers, want)
	}
	for _, p := range want {
		path := strings.TrimPrefix(p, "POST ")
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader("{}"))
		req.Header.Set("Content-Type", "application/json")
		engine.ServeHTTP(rec, req)
		var problem struct {
			Type string `json:"type"`
		}
		decodeErr := json.Unmarshal(rec.Body.Bytes(), &problem)
		if decodeErr != nil || rec.Code != http.StatusUnauthorized || problem.Type != runtoken.ProblemNoCaller {
			t.Errorf("POST %s without a caller = %d %s, want 401 %s", path, rec.Code, rec.Body, runtoken.ProblemNoCaller)
		}
	}

	servers, err := manifest.Build(specs, manifest.Options{DeclaredEndpoints: []string{toolsEndpoint}, Servers: []string{agent.MCPServerName}})
	if err != nil {
		t.Fatalf("manifest.Build: %v", err)
	}
	var built, catalogIDs []string
	for _, s := range servers {
		for _, tl := range s.Tools {
			built = append(built, s.Name+"/"+tl.Definition.Name)
		}
	}
	for _, e := range tools.Catalog() {
		catalogIDs = append(catalogIDs, agent.MCPServerName+"/"+e.ID)
	}
	if !slices.Equal(built, catalogIDs) {
		t.Errorf("manifest tools %q, want %q", built, catalogIDs)
	}
}
