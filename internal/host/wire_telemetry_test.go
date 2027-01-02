package host

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/agenttest"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/telemetry"
	telemetryassembly "github.com/wangzw/deepflow/internal/telemetry/assembly"
)

// telemetrySample is a recorded OTLP logs request of telemetry's receive
// tests.
const telemetrySample = "../telemetry/receive/testdata/logs-main-tools-1.pb"

// telemetryReads returns a wiring entry whose module sends the registry's
// telemetry.Reads on the returned channel when it starts.
func telemetryReads() (wiringEntry, <-chan telemetry.Reads) {
	got := make(chan telemetry.Reads, 1)
	return asmEntry("telemetrytest-reads", core.Module{
		Name:     "telemetrytest.reads",
		Requires: []core.Requirement{{Token: (*telemetry.Reads)(nil)}},
		Start: func(_ context.Context, reg *core.Registry, _ any) error {
			reads, err := core.Resolve[telemetry.Reads](reg)
			if err != nil {
				return err
			}
			got <- reads
			return nil
		},
	}), got
}

// telemetryEntry returns the production wiring entry of telemetry and its
// position in the list.
func telemetryEntry(t *testing.T) (wiringEntry, int) {
	t.Helper()
	at := slices.IndexFunc(wiring, func(e wiringEntry) bool { return e.module == telemetry.ModuleName })
	if at < 0 {
		t.Fatalf("no wiring entry is for module %s", telemetry.ModuleName)
	}
	return wiring[at], at
}

// TestTelemetryWiringEntry checks telemetry's wiring entry: its place in the
// module order, the one module it returns with the configured settings on the
// telemetry endpoint, and a setting that is not positive refused before the
// data directory is touched.
func TestTelemetryWiringEntry(t *testing.T) {
	entry, _ := telemetryEntry(t)
	var ranks []int
	for _, e := range wiring {
		rank := -1
		for i, b := range orderGraph {
			if b.module == e.module {
				rank = i
			}
		}
		if rank < 0 {
			t.Errorf("wiring entry %q is not for a business module", e.module)
		}
		ranks = append(ranks, rank)
	}
	if !slices.IsSorted(ranks) {
		t.Errorf("wiring entries at module ranks %v, want the architecture's module order", ranks)
	}

	cfg := asmConfig(t)
	cfg.Telemetry = TelemetryConfig{RawEventRetention: 7 * time.Hour, CommandTextLimit: 1001, QueueLimit: 1002, RequestSizeLimit: 1003}
	modules, err := entry.build(wireInput{cfg: cfg})
	if err != nil || len(modules) != 1 || modules[0].Name != telemetry.ModuleName {
		t.Fatalf("build: modules %v, error %v; want the module %s only", asmModuleNames(modules), err, telemetry.ModuleName)
	}
	want := telemetryassembly.Options{
		Settings: telemetry.Options{RawEventRetention: 7 * time.Hour, CommandTextLimit: 1001, QueueLimit: 1002, RequestSizeLimit: 1003},
		Endpoint: "telemetry",
	}
	if got := telemetryOptions(cfg.Telemetry); got != want {
		t.Errorf("options %+v, want %+v", got, want)
	}

	zero := Config{Telemetry: TelemetryConfig{RawEventRetention: time.Hour, CommandTextLimit: 1, RequestSizeLimit: 1}}
	if _, err := entry.build(wireInput{cfg: zero}); err == nil || !strings.Contains(err.Error(), "QueueLimit") {
		t.Errorf("build with a zero queue limit: %v, want an error naming QueueLimit", err)
	}
	bad := asmConfig(t)
	bad.Telemetry.QueueLimit = 0
	if _, err := asmAssemble(t, bad); err == nil || !strings.Contains(err.Error(), "QueueLimit") {
		t.Errorf("assembly with a zero queue limit: %v, want an error naming QueueLimit", err)
	}
	if _, err := os.Stat(bad.Paths.DataDir); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the data directory was touched: %v", err)
	}
}

// TestTelemetryWired checks that an assembly of the production wiring list
// with the stand-in for agent delivers telemetry's capabilities and query
// kinds under a module name nothing else holds, and that a wired provider of
// agent's capabilities replaces the stand-in.
func TestTelemetryWired(t *testing.T) {
	cfg := asmConfig(t)
	var kinds, participants []string
	err := asmStart(t, cfg, func(_ context.Context, a *assembly) error {
		participants = a.participants
		_, readsErr := core.Resolve[telemetry.Reads](a.reg)
		_, receiverErr := core.Resolve[telemetry.Receiver](a.reg)
		for _, s := range core.ResolveAll[querykind.Source](a.reg) {
			for _, k := range s.Kinds() {
				if name := k.Descriptor().Name; strings.HasPrefix(name, telemetry.ModuleName+".") {
					kinds = append(kinds, name)
				}
			}
		}
		a.markStopping()
		return errors.Join(readsErr, receiverErr)
	})
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(kinds)
	if want := []string{"telemetry.command", "telemetry.drop", "telemetry.event", "telemetry.run"}; !slices.Equal(kinds, want) {
		t.Errorf("query kinds %v, want %v", kinds, want)
	}
	if !slices.Contains(participants, asmStubPrefix+agent.ModuleName) {
		t.Errorf("participants %v, want the stand-in for agent", participants)
	}
	for _, m := range speedModules(nil, asmBackend(t)) {
		if m.Name == telemetry.ModuleName {
			t.Errorf("speed's module %s has telemetry's name", m.Name)
		}
	}
	for _, e := range wiring {
		if e.module == telemetry.ModuleName {
			continue
		}
		built, err := e.build(wireInput{cfg: cfg})
		if err != nil {
			t.Fatal(err)
		}
		if slices.Contains(asmModuleNames(built), telemetry.ModuleName) {
			t.Errorf("wiring entry %q returns a module named %s", e.module, telemetry.ModuleName)
		}
	}
	asmHealthy(t, cfg)

	t.Run("agent wired", func(t *testing.T) {
		cfg := asmConfig(t)
		f := agenttest.New()
		provider := asmEntry("telemetrytest-agent", core.Module{
			Name:     "telemetrytest.agent",
			Provides: []core.Provision{{Token: (*agent.Reads)(nil)}, {Token: (*agent.RecordReads)(nil)}, {Token: (*agent.TelemetrySupport)(nil)}, {Token: (*agent.Callers)(nil)}, {Token: (*agent.AssistantSessions)(nil)}},
			New:      func(context.Context, *core.Registry) (any, error) { return f, nil },
		})
		var participants []string
		err := asmStart(t, cfg, func(_ context.Context, a *assembly) error {
			participants = a.participants
			a.markStopping()
			return nil
		}, provider)
		if err != nil {
			t.Fatal(err)
		}
		if slices.Contains(participants, asmStubPrefix+agent.ModuleName) {
			t.Errorf("participants %v, want no stand-in for agent although its capabilities are wired", participants)
		}
		if !slices.ContainsFunc(f.Calls(), func(c agenttest.Call) bool { return c.Method == "Runs" }) {
			t.Errorf("the wired agent's calls %v, want telemetry's marking to read its runs", f.Calls())
		}
		asmHealthy(t, cfg)
	})
}

// TestTelemetryReceiveRoute checks telemetry's receive route on a running
// service: behind the gate on the sessions listener, for POST only, absent
// from the browser listener, and a batch without a caller counted as
// unknown_run.
func TestTelemetryReceiveRoute(t *testing.T) {
	cfg := asmConfig(t)
	endpoints, _ := speedHTTP(cfg.Network)["endpoints"].(map[string]any)
	endpoint, _ := endpoints[endpointTelemetry].(map[string]any)
	maxBody, _ := endpoint["max-body-bytes"].(int)
	_, encodings := endpoint["request-encodings"]
	if endpoint["listener"] != listenerSessions || !reflect.DeepEqual(endpoint["prefixes"], []string{prefixTelemetry}) ||
		(maxBody != 0 && int64(maxBody) <= cfg.Telemetry.RequestSizeLimit) || encodings || !slices.Contains(gatedEndpoints, endpointTelemetry) {
		t.Errorf("endpoint %s: %v, gated endpoints %v; want the sessions listener, prefix %s, the gate, "+
			"no body limit at or below the request size limit and no request encodings", endpointTelemetry, endpoint, gatedEndpoints, prefixTelemetry)
	}

	body, err := os.ReadFile(telemetrySample)
	if err != nil {
		t.Fatal(err)
	}
	v := newAsmVerifier()
	token := v.issue("22222222-2222-4222-8222-222222222222")
	readsEntry, readsReady := telemetryReads()
	run := serveStart(t, cfg, v, readsEntry)
	open := run.waitOpen(t)
	reads := <-readsReady

	protobuf := map[string]string{"Content-Type": "application/x-protobuf"}
	authorized := map[string]string{"Content-Type": "application/x-protobuf", "Authorization": asmRunScheme + " " + token}
	if r := serveDo(t, http.MethodPost, open.sessions, telemetry.ReceivePath, "", protobuf, string(body)); r.status != http.StatusUnauthorized {
		t.Errorf("POST %s without a token: status %d, want 401", telemetry.ReceivePath, r.status)
	}
	seen := reads.ChangeSeq()
	r := serveDo(t, http.MethodPost, open.sessions, telemetry.ReceivePath, "", authorized, string(body))
	if r.status != http.StatusOK || r.header.Get("Content-Type") != "application/x-protobuf" || r.body != "" {
		t.Errorf("POST %s with a token: status %d, content type %q, body %q; want 200 with an empty protobuf body",
			telemetry.ReceivePath, r.status, r.header.Get("Content-Type"), r.body)
	}
	if r := serveDo(t, http.MethodGet, open.sessions, telemetry.ReceivePath, "", authorized, ""); r.status != http.StatusMethodNotAllowed {
		t.Errorf("GET %s with a token: status %d, want 405", telemetry.ReceivePath, r.status)
	}
	if r := serveDo(t, http.MethodPost, open.browser, telemetry.ReceivePath, "", protobuf, string(body)); r.status != http.StatusMethodNotAllowed {
		t.Errorf("POST %s on the browser listener: status %d, want the page endpoint's 405", telemetry.ReceivePath, r.status)
	}

	ctx := tenanttest.Enter(t, t.Context(), singleTenantID)
	wait, cancel := context.WithTimeout(ctx, serveWait)
	defer cancel()
	now := time.Now()
	for {
		counts, err := reads.DropCounts(ctx, nil, now.Add(-24*time.Hour), now.Add(24*time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		if slices.ContainsFunc(counts, func(c telemetry.DropCount) bool { return c.Reason == telemetry.DropUnknownRun && c.Count > 0 }) {
			break
		}
		if seen, err = reads.WaitChange(wait, seen); err != nil {
			t.Fatalf("drop counts %+v, want an unknown_run count: %v", counts, err)
		}
	}

	if err := run.stop(t); err != nil {
		t.Fatalf("stop: %v", err)
	}
	problems := asmLogProblems(t, cfg)
	if len(problems) == 0 {
		t.Error("the service log has no record of the dropped batch")
	}
	for _, line := range problems {
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil || record["msg"] != "telemetry dropped" || record["reason"] != string(telemetry.DropUnknownRun) {
			t.Errorf("service log: %s; want only the record of the unknown_run drop", line)
		}
	}
}

// TestTelemetryStartOrder checks in a recorded start that telemetry starts
// after the stand-in for agent and before the listeners open, and that its
// marking of a run agent reports running is in the database by then.
func TestTelemetryStartOrder(t *testing.T) {
	cfg := asmConfig(t)
	tenantCtx := tenanttest.Enter(t, context.Background(), singleTenantID)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	type marked struct {
		detail telemetry.RunDetail
		err    error
	}
	tr, result := &orderTrace{}, make(chan marked, 1)
	var run ids.RunID
	seed := wiringEntry{module: "telemetrytest-seed", build: func(in wireInput) ([]core.Module, error) {
		return []core.Module{{
			Name:     "telemetrytest.seed",
			Requires: []core.Requirement{{Token: (*agent.Reads)(nil)}, {Token: (*telemetry.Reads)(nil)}},
			Init: func(ctx context.Context, reg *core.Registry, _ any) error {
				reads, err := core.Resolve[agent.Reads](reg)
				if err != nil {
					return err
				}
				f, ok := reads.(*agenttest.Fake)
				if !ok {
					return fmt.Errorf("agent's Reads is %T, not the stand-in's double", reads)
				}
				started, err := f.Start(ctx, agent.StartRequest{
					Key:          ids.IdempotencyKey("telemetrytest-" + string(ids.New[ids.ItemID]())),
					Kind:         agent.KindEngineer,
					Owner:        agent.Owner{Project: ids.New[ids.ProjectID](), Item: ids.New[ids.ItemID]()},
					Message:      "# Work",
					AllowedKinds: []string{"work_item_done"},
				})
				run = started.Run
				return err
			},
			Start: func(ctx context.Context, reg *core.Registry, _ any) error {
				reads, err := core.Resolve[telemetry.Reads](reg)
				if err != nil {
					return err
				}
				go func() {
					select {
					case <-in.listenersOpen:
					case <-ctx.Done():
						return
					}
					tr.add("Open " + orderListeners)
					d, err := reads.RunDetail(tenantCtx, nil, run)
					result <- marked{detail: d, err: err}
					cancel()
				}()
				return nil
			},
		}}, nil
	}}
	entries := serveEntries(newAsmVerifier(), seed)
	for i := range entries {
		build := entries[i].build
		entries[i].build = func(in wireInput) ([]core.Module, error) {
			modules, err := build(in)
			for j := range modules {
				modules[j] = tr.wrap(modules[j])
			}
			return modules, err
		}
	}

	if err := serve(ctx, cfg, asmBackend(t), entries, io.Discard); err != nil {
		t.Fatalf("serve: %v", err)
	}
	var got marked
	select {
	case got = <-result:
	default:
		t.Fatalf("the listeners did not open; trace:\n%s", strings.Join(tr.events, "\n"))
	}
	stub, started, opened := tr.at("Start", asmStubPrefix+agent.ModuleName), tr.at("Start", telemetry.ModuleName), tr.at("Open", orderListeners)
	if stub < 0 || started < stub || opened < started {
		t.Errorf("want the stand-in for agent started, then telemetry, then the listeners open; trace:\n%s", strings.Join(tr.events, "\n"))
	}
	if got.err != nil || !got.detail.PossiblyIncomplete || got.detail.State != telemetry.StatePending {
		t.Errorf("run %s when the listeners opened: %+v, error %v; want marked possibly incomplete and pending", run, got.detail, got.err)
	}
	asmHealthy(t, cfg)
}
