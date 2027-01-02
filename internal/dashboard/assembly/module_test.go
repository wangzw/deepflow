package assembly

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	nethttp "net/http"
	"net/url"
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
	"github.com/vislake/speed/pkg/config"
	jsonformat "github.com/vislake/speed/pkg/config/format/json"
	filesource "github.com/vislake/speed/pkg/config/source/file"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/agenttest"
	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/dashboard"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/externaltest"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/flowtest"
	"github.com/wangzw/deepflow/internal/intake"
	"github.com/wangzw/deepflow/internal/intake/intaketest"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertest"
	"github.com/wangzw/deepflow/internal/reconcile"
	"github.com/wangzw/deepflow/internal/reconcile/reconciletest"
	"github.com/wangzw/deepflow/internal/stats"
	"github.com/wangzw/deepflow/internal/telemetry"
	"github.com/wangzw/deepflow/internal/telemetry/telemetrytest"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/traintest"
)

const (
	moduleEndpoint = "test-api"
	moduleListener = "test"
	moduleTenant   = "t_acme"
	moduleGuard    = 10 * time.Second
)

var moduleNow = time.Date(2027, 1, 1, 9, 0, 0, 0, time.UTC)

// zeroStats is a stats.Service that answers the service and every project as
// stats answers a scope with no runs: the four categories at zero.
type zeroStats struct{}

func (zeroStats) Usage(_ context.Context, _ *gorm.DB, scope stats.Scope, dates *stats.DateRange) (stats.Result, error) {
	res := stats.Result{Scope: scope, Dates: dates}
	for _, c := range stats.Categories() {
		res.Summary.Categories = append(res.Summary.Categories, stats.CategoryUsage{Category: c})
	}
	switch scope.Kind {
	case stats.ScopeService:
		res.Service = &stats.ServiceDetail{}
	case stats.ScopeProject:
		res.Project = &stats.ProjectDetail{}
	default:
		return stats.Result{}, fmt.Errorf("zeroStats: no answer for the scope %q", scope.Kind)
	}
	return res, nil
}

// unknownProjectStats answers the service as zeroStats does and every project
// with stats.ErrNotFound, as stats answers a project it has not seen.
type unknownProjectStats struct{ zeroStats }

func (u unknownProjectStats) Usage(ctx context.Context, tx *gorm.DB, scope stats.Scope, dates *stats.DateRange) (stats.Result, error) {
	if scope.Kind == stats.ScopeProject {
		return stats.Result{}, stats.ErrNotFound
	}
	return u.zeroStats.Usage(ctx, tx, scope, dates)
}

// lowerDoubles are the doubles of the capabilities the module takes up. The
// ledger double answers the reads of an empty ledger.
type lowerDoubles struct {
	conversations *intaketest.FakeConversations
	projects      *externaltest.Fake
	ledger        *ledgertest.Fake
	agent         *agenttest.Fake
	stats         stats.Service
	reconcile     *reconciletest.FakeService
	flow          *flowtest.Fake
	train         *traintest.Fake
	telemetry     *telemetrytest.Fake
}

func newLowerDoubles() *lowerDoubles {
	return &lowerDoubles{
		conversations: intaketest.NewFakeConversations(),
		projects:      externaltest.New(),
		ledger: &ledgertest.Fake{
			PendingsFunc: func(context.Context, *gorm.DB, ledger.PendingFilter) (ledger.PendingPage, error) {
				return ledger.PendingPage{}, nil
			},
			HoldsFunc: func(context.Context, *gorm.DB, ledger.HoldFilter) ([]ledger.HoldRecord, error) { return nil, nil },
			RecentChangesFunc: func(context.Context, *gorm.DB, ledger.RecentQuery) ([]ledger.Change, error) {
				return nil, nil
			},
		},
		agent:     agenttest.New(),
		stats:     zeroStats{},
		reconcile: &reconciletest.FakeService{},
		flow:      &flowtest.Fake{},
		train:     &traintest.Fake{},
		telemetry: telemetrytest.NewFake(),
	}
}

func (d *lowerDoubles) lower() lower {
	return lower{
		conversations: d.conversations, projects: d.projects, ledger: d.ledger, agent: d.agent, stats: d.stats,
		reconcile: d.reconcile, flow: d.flow, train: d.train, telemetry: d.telemetry,
	}
}

// providers returns one test module per double, providing its capability.
func (d *lowerDoubles) providers() []core.Module {
	return []core.Module{
		provider("test.intake", d.conversations, (*intake.Conversations)(nil)),
		provider("test.external", d.projects, (*external.Projects)(nil)),
		provider("test.ledger", d.ledger, (*ledger.Reader)(nil)),
		provider("test.agent", d.agent, (*agent.Reads)(nil)),
		provider("test.stats", d.stats, (*stats.Service)(nil)),
		provider("test.reconcile", d.reconcile, (*reconcile.Service)(nil)),
		provider("test.flow", d.flow, (*flow.Service)(nil)),
		provider("test.train", d.train, (*train.Reader)(nil)),
		provider("test.telemetry", d.telemetry, (*telemetry.Reads)(nil)),
	}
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

// logBuffer holds what the loggers of logSink write.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// logSink is the logging capability; each logger it names writes JSON
// records to buf.
type logSink struct{ buf *logBuffer }

func (s logSink) Named(name string) *slog.Logger {
	return slog.New(slog.NewJSONHandler(s.buf, nil)).With(log.ModuleAttrKey, name)
}

func (logSink) Redaction() log.Redaction { return nil }

// tenantLayer is a test module that puts every request on moduleEndpoint in
// the tenant moduleTenant.
func tenantLayer(t *testing.T) core.Module {
	return core.Module{
		Name:     "test.tenant",
		Requires: []core.Requirement{{Token: (*speedhttp.Router)(nil)}},
		New:      func(context.Context, *core.Registry) (any, error) { return struct{}{}, nil },
		Init: func(_ context.Context, reg *core.Registry, _ any) error {
			router, err := core.Resolve[speedhttp.Router](reg)
			if err != nil {
				return err
			}
			ep, err := router.Endpoint(moduleEndpoint)
			if err != nil {
				return err
			}
			ep.Use(speedhttp.Middleware{Name: "test tenant", Stage: speedhttp.StageIdentify, Handler: func(c *gin.Context) {
				c.Request = c.Request.WithContext(tenanttest.Enter(t, c.Request.Context(), moduleTenant))
				c.Next()
			}})
			return nil
		},
	}
}

// moduleRegistry registers the module on moduleEndpoint, speed's HTTP module
// with that endpoint under the prefix /api on a loopback listener, an empty
// test database, tenantLayer, a logging capability writing to the returned
// buffer and the providers of d. It returns the names of the registered
// modules.
func moduleRegistry(t *testing.T, d *lowerDoubles) (*core.Registry, []string, *logBuffer) {
	t.Helper()
	raw, err := json.Marshal(map[string]any{"http": map[string]any{
		"listeners": map[string]any{moduleListener: map[string]any{"address": "127.0.0.1:0"}},
		"endpoints": map[string]any{moduleEndpoint: map[string]any{"listener": moduleListener, "prefixes": []string{"/api"}}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	document := filepath.Join(t.TempDir(), "speed.json")
	if err = os.WriteFile(document, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	logs := &logBuffer{}
	mods := append([]core.Module{
		config.Module(), jsonformat.Module(), filesource.Module(), speedhttp.Module(),
		Module(Options{Endpoint: moduleEndpoint}),
		provider("test.db", dbtest.Open(t), (*db.Database)(nil)),
		provider("test.log", logSink{logs}, (*log.Logger)(nil)),
		tenantLayer(t),
	}, d.providers()...)
	reg := core.New()
	names := make([]string, len(mods))
	for i, m := range mods {
		reg.Register(m)
		names[i] = m.Name
	}
	var diag bytes.Buffer
	reader, err := config.LoadWith(t.Context(), reg, []string{"--config=file://" + document}, config.LoadOptions{Stderr: &diag})
	if err != nil {
		t.Fatalf("loading the configuration: %v\n%s", err, diag.String())
	}
	reg.Supply(reader, config.ModuleName)
	return reg, names, logs
}

// TestModuleDescriptor checks the descriptor's name, requirements, provisions,
// resource and callbacks.
func TestModuleDescriptor(t *testing.T) {
	m := Module(Options{Endpoint: moduleEndpoint})
	if m.Name != dashboard.ModuleName {
		t.Errorf("Name = %q, want %q", m.Name, dashboard.ModuleName)
	}
	wantRequires := []core.Requirement{
		{Token: (*db.Database)(nil)},
		{Token: (*speedhttp.Router)(nil)},
		{Token: (*intake.Conversations)(nil)},
		{Token: (*external.Projects)(nil)},
		{Token: (*ledger.Reader)(nil)},
		{Token: (*agent.Reads)(nil)},
		{Token: (*stats.Service)(nil)},
		{Token: (*reconcile.Service)(nil)},
		{Token: (*flow.Service)(nil)},
		{Token: (*train.Reader)(nil)},
		{Token: (*telemetry.Reads)(nil)},
		{Token: (*clock.Clock)(nil), Optional: true},
	}
	if !reflect.DeepEqual(m.Requires, wantRequires) {
		t.Errorf("Requires = %#v, want %#v", m.Requires, wantRequires)
	}
	if len(m.Provides) != 0 {
		t.Errorf("Provides = %#v, want none", m.Provides)
	}
	file, err := os.ReadFile(fragmentPath)
	if err != nil {
		t.Fatal(err)
	}
	want := speedhttp.Spec{Endpoint: moduleEndpoint, Prefix: dashboard.APIPrefix, Version: dashboard.APIVersion, Document: file}
	if len(m.Resources) != 1 {
		t.Fatalf("Resources = %#v, want the Spec of the routes", m.Resources)
	}
	if spec, ok := m.Resources[0].(speedhttp.Spec); !ok || !reflect.DeepEqual(spec, want) || spec.APIRoot() != "/api/v1" {
		t.Errorf("Resources[0] = %#v, want %#v with the API root /api/v1", m.Resources[0], want)
	}
	if m.New == nil || m.Init == nil {
		t.Error("New or Init is missing")
	}
	if m.Prepare != nil || m.Migrate != nil || m.Start != nil || m.Serve != nil || m.Stop != nil || m.Close != nil {
		t.Error("the descriptor declares Prepare, Migrate, Start, Serve, Stop or Close")
	}
}

// TestModuleOptions checks that an empty endpoint is refused by Validate and
// by New before New looks at the registry.
func TestModuleOptions(t *testing.T) {
	if err := (Options{}).Validate(); err == nil || !strings.Contains(err.Error(), "Endpoint") {
		t.Errorf("Validate of the zero Options = %v, want an error naming Endpoint", err)
	}
	if err := (Options{Endpoint: moduleEndpoint}).Validate(); err != nil {
		t.Errorf("Validate with an endpoint = %v, want nil", err)
	}
	for _, o := range []Options{{}, {Endpoint: moduleEndpoint}} {
		m := Module(o)
		if m.New == nil {
			t.Fatal("the descriptor has no New")
		}
		inst, err := m.New(t.Context(), core.New())
		if inst != nil || err == nil {
			t.Errorf("New for %+v on an empty registry = %v, %v; want an error", o, inst, err)
			continue
		}
		if missing := errors.Is(err, core.ErrMissingProvider); missing != (o.Endpoint != "") {
			t.Errorf("New for %+v: %v; want a missing provider only with an endpoint", o, err)
		}
	}
}

// TestModuleMountsRoutes checks that, over speed's HTTP module and the lower
// doubles, the five operations answer under /api/v1 on the endpoint, that the
// stream starts with a snapshot of the ten blocks and that a change behind a
// source's sequence is followed by an update.
func TestModuleMountsRoutes(t *testing.T) {
	d := newLowerDoubles()
	reg, names, logs := moduleRegistry(t, d)
	err := reg.Drive(t.Context(), core.Drive{
		Depth: core.StageServe, Participants: names,
		Action: func(ctx context.Context, reg *core.Registry) error {
			router, err := core.Resolve[speedhttp.Router](reg)
			if err != nil {
				return err
			}
			addrs, ok := router.(speedhttp.ListenerAddresses)
			if !ok {
				return fmt.Errorf("the router %T reports no listener address", router)
			}
			addr, err := addrs.ListenAddr(moduleListener)
			if err != nil {
				return err
			}
			root := "http://" + addr + "/api/v1"
			if err := checkStream(ctx, root+dashboard.PathStream, "pr-1", d); err != nil {
				return fmt.Errorf("%w; the log holds:\n%s", err, logs)
			}
			return checkConversationRoutes(ctx, root)
		},
	})
	if err != nil {
		t.Fatalf("drive: %v", err)
	}
}

const unknownProject ids.ProjectID = "0b9c7d1e-2f4a-4c53-9a60-5d8e1f3b7a42"

// TestModuleUsageOfUnknownProject checks that the stream of a project stats
// does not know keeps its usage block and stays open for updates.
func TestModuleUsageOfUnknownProject(t *testing.T) {
	d := newLowerDoubles()
	d.stats = unknownProjectStats{}
	d.train.TrainViewFunc = func(context.Context, *gorm.DB, ids.ProjectID) (train.TrainView, error) {
		return train.TrainView{}, nil
	}
	reg, names, logs := moduleRegistry(t, d)
	err := reg.Drive(t.Context(), core.Drive{
		Depth: core.StageServe, Participants: names,
		Action: func(ctx context.Context, reg *core.Registry) error {
			router, err := core.Resolve[speedhttp.Router](reg)
			if err != nil {
				return err
			}
			addrs, ok := router.(speedhttp.ListenerAddresses)
			if !ok {
				return fmt.Errorf("the router %T reports no listener address", router)
			}
			addr, err := addrs.ListenAddr(moduleListener)
			if err != nil {
				return err
			}
			if err := checkStream(ctx, "http://"+addr+"/api/v1"+dashboard.PathStream+"?project="+string(unknownProject), unknownProject, d); err != nil {
				return fmt.Errorf("%w; the log holds:\n%s", err, logs)
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("drive: %v", err)
	}
}

// checkStream opens the stream at url and checks its snapshot, then makes
// flow's project show a stop of dispatch and checks the update.
func checkStream(ctx context.Context, url string, project ids.ProjectID, d *lowerDoubles) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	req, err := nethttp.NewRequestWithContext(ctx, nethttp.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := nethttp.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != nethttp.StatusOK {
		return fmt.Errorf("the stream answered %d, want 200", resp.StatusCode)
	}
	events := sseEvents(ctx, resp.Body)
	var snap dashboard.SnapshotEvent
	if err := nextEvent(events, "snapshot", &snap); err != nil {
		return err
	}
	got := slices.Sorted(maps.Keys(snap.Blocks))
	if want := slices.Sorted(slices.Values(dashboard.BlockNames())); !slices.Equal(got, want) {
		return fmt.Errorf("the snapshot has the blocks %v, want %v", got, want)
	}
	if snap.PageVersion != dashboard.PageVersion() {
		return fmt.Errorf("the snapshot's page version is %q, want %q", snap.PageVersion, dashboard.PageVersion())
	}
	d.flow.SetProjects([]flow.ProjectView{{Project: project, DispatchStops: []flow.DispatchStopView{
		{Reason: flow.DispatchStopSandboxBackend, Since: moduleNow},
	}}})
	var up dashboard.UpdateEvent
	if err := nextEvent(events, "update", &up); err != nil {
		return err
	}
	if _, ok := up.Blocks[dashboard.BlockDispatchStop]; !ok {
		return fmt.Errorf("the update carries the blocks %v, want %s among them", slices.Sorted(maps.Keys(up.Blocks)), dashboard.BlockDispatchStop)
	}
	return nil
}

// checkConversationRoutes creates a conversation under root, reads its earlier
// entries, says something in it and discards it.
func checkConversationRoutes(ctx context.Context, root string) error {
	var created dashboard.CreatedConversation
	if err := call(ctx, nethttp.MethodPost, root+dashboard.PathConversations, dashboard.CreateConversationBody{Key: "key-create"}, &created); err != nil {
		return err
	}
	if created.ID == "" {
		return errors.New("the created conversation has no identifier")
	}
	conv := root + "/conversations/" + url.PathEscape(string(created.ID))
	var earlier dashboard.EarlierEntries
	if err := call(ctx, nethttp.MethodGet, conv+"/messages?before=1", nil, &earlier); err != nil {
		return err
	}
	var said dashboard.SaidEntry
	if err := call(ctx, nethttp.MethodPost, conv+"/messages", dashboard.SayBody{Key: "key-say", Text: "hello"}, &said); err != nil {
		return err
	}
	if said.Entry.Text != "hello" {
		return fmt.Errorf("the said entry is %+v, want the text hello", said.Entry)
	}
	var discarded dashboard.DiscardedConversation
	if err := call(ctx, nethttp.MethodPost, conv+"/discard", dashboard.DiscardBody{Key: "key-discard"}, &discarded); err != nil {
		return err
	}
	if discarded.State == "" {
		return errors.New("the discarded conversation has no state")
	}
	return nil
}

// call sends body, when not nil, as JSON to method and target, requires the
// answer 200 and decodes its body into out.
func call(ctx context.Context, method, target string, body, out any) error {
	var r io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return err
		}
		r = bytes.NewReader(raw)
	}
	req, err := nethttp.NewRequestWithContext(ctx, method, target, r)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := nethttp.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode != nethttp.StatusOK {
		return fmt.Errorf("%s %s answered %d: %s", method, target, resp.StatusCode, raw)
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("%s %s: decoding %s: %w", method, target, raw, err)
	}
	return nil
}

type sseEvent struct{ name, data string }

// sseEvents delivers the events read from body until it ends or ctx ends.
func sseEvents(ctx context.Context, body io.Reader) <-chan sseEvent {
	out := make(chan sseEvent)
	go func() {
		defer close(out)
		var ev sseEvent
		var data []string
		scanner := bufio.NewScanner(body)
		scanner.Buffer(nil, 1<<22)
		for scanner.Scan() {
			line := scanner.Text()
			switch {
			case line == "":
				if ev.name == "" && len(data) == 0 {
					continue
				}
				ev.data = strings.Join(data, "\n")
				select {
				case out <- ev:
				case <-ctx.Done():
					return
				}
				ev, data = sseEvent{}, nil
			case strings.HasPrefix(line, "event:"):
				ev.name = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
			case strings.HasPrefix(line, "data:"):
				data = append(data, strings.TrimPrefix(strings.TrimPrefix(line, "data:"), " "))
			}
		}
	}()
	return out
}

// nextEvent decodes the next event of events, which must be named name, into
// v.
func nextEvent(events <-chan sseEvent, name string, v any) error {
	guard := time.NewTimer(moduleGuard)
	defer guard.Stop()
	select {
	case ev, ok := <-events:
		if !ok {
			return fmt.Errorf("the stream ended before a %s", name)
		}
		if ev.name != name {
			return fmt.Errorf("the next event is %q, want %q", ev.name, name)
		}
		return json.Unmarshal([]byte(ev.data), v)
	case <-guard.C:
		return fmt.Errorf("no %s arrived", name)
	}
}
