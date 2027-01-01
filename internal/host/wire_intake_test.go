package host

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/core"
	speedhttp "github.com/vislake/speed/pkg/http"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/agenttest"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/flowtest"
	"github.com/wangzw/deepflow/internal/intake"
	"github.com/wangzw/deepflow/internal/reconcile"
)

// intakeKindsPath is the path of intake's tool that lists the query kinds.
const intakeKindsPath = "/api/tools/intake/query/kinds"

// intakeEntry returns the production wiring entry of intake.
func intakeEntry(t *testing.T) wiringEntry {
	t.Helper()
	at := slices.IndexFunc(wiring, func(e wiringEntry) bool { return e.module == intake.ModuleName })
	if at < 0 {
		t.Fatalf("no wiring entry is for module %s", intake.ModuleName)
	}
	return wiring[at]
}

// intakeAgent is agent's double that reports, at the first read of the
// assistant stream, which only intake's dispatch makes, whether the listeners
// were open.
type intakeAgent struct {
	*agenttest.Fake
	open     <-chan struct{}
	once     sync.Once
	dispatch chan bool
}

func (a *intakeAgent) RunChanges(ctx context.Context, tx *gorm.DB, stream agent.ChangeStream, after uint64, limit int) ([]agent.RunChange, error) {
	if stream == agent.AssistantStream {
		a.once.Do(func() {
			select {
			case <-a.open:
				a.dispatch <- true
			default:
				a.dispatch <- false
			}
		})
	}
	return a.Fake.RunChanges(ctx, tx, stream, after, limit)
}

// intakeFlow is flow's double that signals its first WaitChange.
type intakeFlow struct {
	*flowtest.Fake
	once   sync.Once
	waited chan struct{}
}

func (f *intakeFlow) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	f.once.Do(func() { close(f.waited) })
	return f.Fake.WaitChange(ctx, seen)
}

// TestIntakeWiringEntry checks intake's wiring entry: the module and the two
// glue modules it returns, the options taken from the configuration, and a
// limit that is not positive refused, naming its setting, before the data
// directory is touched.
func TestIntakeWiringEntry(t *testing.T) {
	entry := intakeEntry(t)
	cfg := asmConfig(t)
	cfg.Sessions.AssistantInvalidResultLimit = 7
	open := make(chan struct{})
	in := wireInput{cfg: cfg, listenersOpen: open}
	modules, err := entry.build(in)
	if names := asmModuleNames(modules); err != nil || !slices.Equal(names, []string{intakeKindsModule, intakeServiceLogModule, intake.ModuleName}) {
		t.Fatalf("build: modules %v, error %v; want intake and its two glue modules", names, err)
	}
	provides := map[string]core.Token{}
	for _, m := range modules {
		if len(m.Provides) == 1 {
			provides[m.Name] = m.Provides[0].Token
		}
	}
	if provides[intakeKindsModule] != (*querykind.Source)(nil) || provides[intakeServiceLogModule] != (*intake.ServiceLog)(nil) {
		t.Errorf("glue provisions %v, want the query source and intake's service log", provides)
	}
	o := intakeOptions(in)
	if o.Intake != (intake.Options{GlobalLimit: 7}) || o.ToolsEndpoint != endpointTools || o.ListenersOpen != open {
		t.Errorf("options %+v, want limit 7, endpoint %s and the listeners-open signal", o, endpointTools)
	}

	bad := asmConfig(t)
	bad.Sessions.AssistantInvalidResultLimit = 0
	if _, err := entry.build(wireInput{cfg: bad, listenersOpen: open}); err == nil || !strings.Contains(err.Error(), keyAssistantInvalidResultLimit) {
		t.Errorf("build with a zero limit: %v, want an error naming %s", err, keyAssistantInvalidResultLimit)
	}
	if _, err := asmAssemble(t, bad); err == nil || !strings.Contains(err.Error(), keyAssistantInvalidResultLimit) {
		t.Errorf("assembly with a zero limit: %v, want an error naming %s", err, keyAssistantInvalidResultLimit)
	}
	if _, err := os.Stat(bad.Paths.DataDir); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the data directory was touched: %v", err)
	}
}

// TestIntakeWired checks that an assembly of the production wiring list with
// the stand-ins delivers intake's capabilities and host's service log reader,
// and that intake reaches host's lifecycle kind, its own kinds and those of
// the other wired modules.
func TestIntakeWired(t *testing.T) {
	cfg := asmConfig(t)
	var kinds, participants []string
	var reader intake.ServiceLog
	err := asmStart(t, cfg, func(_ context.Context, a *assembly) error {
		defer a.markStopping()
		participants = a.participants
		if _, err := core.Resolve[intake.Conversations](a.reg); err != nil {
			return err
		}
		catalog, err := core.Resolve[intake.KindCatalog](a.reg)
		if err != nil {
			return err
		}
		for _, k := range catalog.Kinds() {
			kinds = append(kinds, k.Descriptor().Name)
		}
		reader, err = core.Resolve[intake.ServiceLog](a.reg)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{lifecycleKindName, "intake.conversations", "stats.usage", "telemetry.run", "exec.credential_fetch"} {
		if !slices.Contains(kinds, want) {
			t.Errorf("intake's kinds %v, want %s among them", kinds, want)
		}
	}
	if _, ok := reader.(intakeServiceLog); !ok {
		t.Errorf("intake's service log is %T, want host's adapter", reader)
	}
	for _, name := range []string{intake.ModuleName, intakeKindsModule, intakeServiceLogModule, asmStubPrefix + flow.ModuleName, asmStubPrefix + reconcile.ModuleName} {
		if !slices.Contains(participants, name) {
			t.Errorf("participants %v, want %s among them", participants, name)
		}
	}
	asmHealthy(t, cfg)
}

// TestIntakeToolRoutes checks a tool of intake on a running service: behind
// the gate on the sessions listener, refused by intake when agent knows no
// caller, and absent from the browser listener.
func TestIntakeToolRoutes(t *testing.T) {
	cfg := asmConfig(t)
	v := newAsmVerifier()
	token := v.issue("33333333-3333-4333-8333-333333333333")
	run := serveStart(t, cfg, v)
	open := run.waitOpen(t)

	r := serveDo(t, http.MethodGet, open.sessions, intakeKindsPath, "", nil, "")
	scheme, _, _ := strings.Cut(r.header.Get("WWW-Authenticate"), " ")
	if r.status != http.StatusUnauthorized || !strings.EqualFold(scheme, asmRunScheme) || strings.Contains(r.body, "intake.no-caller") {
		t.Errorf("GET %s without a token: status %d, WWW-Authenticate %q, body %s; want the gate's 401",
			intakeKindsPath, r.status, r.header.Get("WWW-Authenticate"), r.body)
	}
	r = serveDo(t, http.MethodGet, open.sessions, intakeKindsPath, "", map[string]string{"Authorization": asmRunScheme + " " + token}, "")
	if r.status != http.StatusUnauthorized || !strings.Contains(r.body, "intake.no-caller") {
		t.Errorf("GET %s with a token: status %d, body %s; want intake's 401 intake.no-caller", intakeKindsPath, r.status, r.body)
	}
	if r := serveDo(t, http.MethodGet, open.browser, intakeKindsPath, "", nil, ""); r.status != http.StatusNotFound {
		t.Errorf("GET %s on the browser listener: status %d, want 404", intakeKindsPath, r.status)
	}
	if err := run.stop(t); err != nil {
		t.Fatalf("stop: %v", err)
	}
}

// TestIntakeMCPListsTools checks that host's MCP server, with no tool but
// intake's, lists every operation of intake's spec and logs no warning, and
// that intake exports its tools to that server.
func TestIntakeMCPListsTools(t *testing.T) {
	if intake.MCPServerName != mcpServerName {
		t.Errorf("intake's MCP server %q, host's %q", intake.MCPServerName, mcpServerName)
	}
	cfg := asmConfig(t)
	modules, err := intakeEntry(t).build(wireInput{cfg: cfg, listenersOpen: make(chan struct{})})
	if err != nil {
		t.Fatal(err)
	}
	var want []string
	for _, m := range modules {
		for _, res := range m.Resources {
			spec, ok := res.(speedhttp.Spec)
			if !ok {
				continue
			}
			var doc struct {
				Paths map[string]map[string]struct {
					OperationID string `json:"operationId"`
				} `json:"paths"`
			}
			if err := json.Unmarshal(spec.Document, &doc); err != nil {
				t.Fatal(err)
			}
			for _, ops := range doc.Paths {
				for _, op := range ops {
					want = append(want, op.OperationID)
				}
			}
		}
	}
	slices.Sort(want)
	if len(want) != 32 {
		t.Fatalf("intake's spec has %d operations, want 32", len(want))
	}

	v := newAsmVerifier()
	token := v.issue("44444444-4444-4444-8444-444444444444")
	ctx, cancel := context.WithCancel(context.Background())
	run := &serveRun{watch: newServeWatch(), cancel: cancel, done: make(chan error, 1)}
	entries := asmStubs(append(slices.Clone(wiring), asmVerifierWiring(v), run.watch.entry()))
	backend := asmBackend(t)
	go func() { run.done <- serve(ctx, cfg, backend, entries, io.Discard) }()
	t.Cleanup(func() { run.stop(t) })
	open := run.waitOpen(t)

	r := serveRPC(t, open.sessions, token, `{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}`)
	var listed struct {
		Result struct{ Tools []struct{ Name string } }
	}
	if err := json.Unmarshal([]byte(r.body), &listed); r.status != http.StatusOK || err != nil {
		t.Fatalf("tools/list: status %d, body %s", r.status, r.body)
	}
	var got []string
	for _, tool := range listed.Result.Tools {
		got = append(got, tool.Name)
	}
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Errorf("tools/list names %v, want intake's operations %v", got, want)
	}
	if err := run.stop(t); err != nil {
		t.Fatalf("stop: %v", err)
	}
	asmHealthy(t, cfg)
}

// TestIntakeStartOrder checks in a recorded start that intake starts after
// every wired module that provides what it requires, and that its dispatch
// first reads agent's assistant stream after the listeners opened.
func TestIntakeStartOrder(t *testing.T) {
	cfg := asmConfig(t)
	a := &intakeAgent{Fake: agenttest.New(), dispatch: make(chan bool, 1)}
	agentEntry := wiringEntry{module: "intaketest-agent", build: func(in wireInput) ([]core.Module, error) {
		a.open = in.listenersOpen
		return []core.Module{{
			Name:     "intaketest.agent",
			Provides: []core.Provision{{Token: (*agent.AssistantSessions)(nil)}, {Token: (*agent.Reads)(nil)}, {Token: (*agent.Callers)(nil)}},
			New:      func(context.Context, *core.Registry) (any, error) { return a, nil },
			Start:    func(context.Context, *core.Registry, any) error { return nil },
		}}, nil
	}}
	tr := &orderTrace{}
	built := map[string]core.Module{}
	entries := serveEntries(newAsmVerifier(), agentEntry)
	for i := range entries {
		build := entries[i].build
		entries[i].build = func(in wireInput) ([]core.Module, error) {
			modules, err := build(in)
			for j := range modules {
				built[modules[j].Name] = modules[j]
				modules[j] = tr.wrap(modules[j])
			}
			return modules, err
		}
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	backend := asmBackend(t)
	go func() { done <- serve(ctx, cfg, backend, entries, io.Discard) }()
	select {
	case open := <-a.dispatch:
		if !open {
			t.Error("intake's dispatch read agent's assistant stream before the listeners opened")
		}
	case err := <-done:
		t.Fatalf("the service ended before intake's dispatch read agent's assistant stream: %v", err)
	case <-time.After(serveWait):
		t.Fatal("intake's dispatch did not read agent's assistant stream")
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("serve: %v", err)
		}
	case <-time.After(serveWait):
		t.Fatal("the service did not stop")
	}

	for _, need := range built[intake.ModuleName].Requires {
		for name, m := range built {
			if !slices.ContainsFunc(m.Provides, func(p core.Provision) bool { return reflect.TypeOf(p.Token) == reflect.TypeOf(need.Token) }) {
				continue
			}
			if ok, seen := tr.before(name, intake.ModuleName); !ok || !seen {
				t.Errorf("%s provides %T and does not come before intake; trace:\n%s", name, need.Token, strings.Join(tr.events, "\n"))
			}
		}
	}
	asmHealthy(t, cfg)
}

// TestEveryTableHasAKind checks that every table of the modules wired into
// the assembly, host's included, is covered by a kind intake reaches, and that
// every table such a kind claims exists.
func TestEveryTableHasAKind(t *testing.T) {
	cfg := asmConfig(t)
	var kinds []querykind.Kind
	err := asmStart(t, cfg, func(_ context.Context, a *assembly) error {
		defer a.markStopping()
		catalog, err := core.Resolve[intake.KindCatalog](a.reg)
		if err != nil {
			return err
		}
		kinds = catalog.Kinds()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	prefixes := []string{ModuleName + "_"}
	for _, b := range orderGraph {
		prefixes = append(prefixes, b.module+"_")
	}
	var tables []string
	for _, name := range dbQuery(t, asmDatabase(cfg), "SELECT name FROM sqlite_master WHERE type = 'table'") {
		if slices.ContainsFunc(prefixes, func(p string) bool { return strings.HasPrefix(name, p) }) {
			tables = append(tables, name)
		}
	}
	if !slices.ContainsFunc(tables, func(name string) bool { return strings.HasPrefix(name, intake.ModuleName+"_") }) {
		t.Fatalf("tables %v, want intake's among them", tables)
	}
	if err := querykind.Coverage(tables, kinds); err != nil {
		t.Error(err)
	}
}

// TestIntakeServiceLogAdapter checks host's reader of the service log for
// intake: requests, positions and items pass through, a refused request or
// position matches intake.ErrQueryBadOffset, and any other failure has a text
// that names no file.
func TestIntakeServiceLogAdapter(t *testing.T) {
	ctx := serviceLogContext(t)
	dataDir, logDir := serviceLogSetup(t)
	serviceLogWrite(t, logDir, "deepflow.log", time.Time{},
		serviceLogRecord(1, ""), serviceLogRecord(2, `,"tag":"x"`), serviceLogRecord(3, `,"tag":"x"`), serviceLogRecord(4, `,"tag":"x"`))
	reader := intakeServiceLog{log: NewServiceLog(dataDir)}
	numbers := func(page intake.QueryLogPage) []int {
		items := make([]LogItem, len(page.Items))
		for i, item := range page.Items {
			items[i] = LogItem{Record: item.Record, Gap: item.Gap}
		}
		return serviceLogNumbers(t, items)
	}

	filtered, err := reader.Read(ctx, intake.QueryLogRequest{
		Limit: 1 << 20, Module: "test", Contains: `"tag":"x"`,
		Since: serviceLogBase0.Add(2 * time.Second), Until: serviceLogBase0.Add(4 * time.Second),
	})
	if err != nil || !slices.Equal(numbers(filtered), []int{2, 3}) || !filtered.AtEnd || filtered.Next == "" {
		t.Fatalf("filtered read: %+v, %v; want records 2 and 3 to the end", filtered, err)
	}
	from, err := reader.Read(ctx, intake.QueryLogRequest{From: filtered.Items[1].Position, Limit: 1 << 20})
	if err != nil || !slices.Equal(numbers(from), []int{3, 4}) || from.Next != filtered.Next {
		t.Errorf("read from record 3's position: %+v, %v; want records 3 and 4 and the same end", from, err)
	}
	cut, err := reader.Read(ctx, intake.QueryLogRequest{Limit: 10})
	if err != nil || len(cut.Items) != 1 || !cut.Items[0].Truncated || len(cut.Items[0].Record) != 10 || cut.AtEnd {
		t.Errorf("read with a limit of 10 bytes: %+v, %v; want record 1 cut to 10 bytes", cut, err)
	}
	gone, err := reader.Read(ctx, intake.QueryLogRequest{From: strings.Repeat("0", 32) + ".0", Limit: 1 << 20})
	if err != nil || !slices.Equal(numbers(gone), []int{-1, 1, 2, 3, 4}) {
		t.Errorf("read from a file that is gone: %+v, %v; want a gap and every record", gone, err)
	}

	for _, req := range []intake.QueryLogRequest{{Limit: 0}, {From: "not-a-position", Limit: 1}} {
		if _, err = reader.Read(ctx, req); !errors.Is(err, intake.ErrQueryBadOffset) {
			t.Errorf("Read(%+v) = %v, want intake.ErrQueryBadOffset", req, err)
		}
	}
	broken := t.TempDir()
	if err = os.WriteFile(filepath.Join(broken, serviceLogDirName), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	_, err = intakeServiceLog{log: NewServiceLog(broken)}.Read(ctx, intake.QueryLogRequest{Limit: 1})
	if err == nil || errors.Is(err, intake.ErrQueryBadOffset) || strings.Contains(err.Error(), broken) || strings.Contains(err.Error(), serviceLogDirName) {
		t.Errorf("Read over a log path that is not a directory = %v, want a failure naming no file", err)
	}
}

// TestIntakeLogsToServiceLog checks that what intake's start work logs is in
// the service log with module intake: the control results reader's failure
// to read flow's control records, logged before it waits for flow.
func TestIntakeLogsToServiceLog(t *testing.T) {
	cfg := asmConfig(t)
	f := &intakeFlow{Fake: &flowtest.Fake{}, waited: make(chan struct{})}
	f.FailMethod("ControlRecords", errors.New("flow: database is locked"))
	provider := asmEntry("intaketest-flow", core.Module{
		Name:     "intaketest.flow",
		Provides: []core.Provision{{Token: (*flow.Service)(nil)}},
		New:      func(context.Context, *core.Registry) (any, error) { return f, nil },
	})
	err := asmStart(t, cfg, func(_ context.Context, a *assembly) error {
		defer a.markStopping()
		select {
		case <-f.waited:
			return nil
		case <-time.After(serveWait):
			return errors.New("intake's control results reader did not wait for flow")
		}
	}, provider)
	if err != nil {
		t.Fatal(err)
	}
	problems := asmLogProblems(t, cfg)
	logged := slices.ContainsFunc(problems, func(line string) bool {
		var record map[string]any
		return json.Unmarshal([]byte(line), &record) == nil && record["module"] == intake.ModuleName
	})
	if !logged {
		t.Errorf("service log problems %v, want a record of intake's start work with module %s", problems, intake.ModuleName)
	}
}
