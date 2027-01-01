package host

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"path"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/vislake/speed/pkg/authn"
	"github.com/vislake/speed/pkg/core"
	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/vislake/speed/pkg/sandbox"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/agenttest"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/flowtest"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertest"
	"github.com/wangzw/deepflow/internal/reconcile"
	"github.com/wangzw/deepflow/internal/reconcile/reconciletest"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/traintest"
)

const (
	asmRuntimeModule  = "asmtest.sandbox-runtime"
	asmVerifierModule = "asmtest.verifier"
	asmVerifierEntry  = "asmtest-verifier"
	asmRunScheme      = "DeepflowRun"
	asmRunAccounts    = "run."

	asmToolModule    = "asmtest.tools"
	asmToolEntry     = "asmtest-tools"
	asmToolPrefix    = "api/tools/asmtest"
	asmToolPath      = "/ping"
	asmToolName      = "asmtest-ping"
	asmToolAnswerKey = "answer"
	asmToolAnswer    = "pong"

	asmStubEntry  = "asmtest-stubs"
	asmStubPrefix = "asmtest.stub-"
)

// asmConfig returns a configuration under a new temporary directory with both
// listeners on loopback port 0, no SSH agent, and service directories that do
// not exist yet.
func asmConfig(t *testing.T) Config {
	t.Helper()
	cfg := asmDocConfig(t)
	state := filepath.Join(t.TempDir(), "state")
	cfg.Paths.ServiceDir = filepath.Join(state, "service")
	cfg.Paths.MemoryRoot = filepath.Join(state, "memory")
	cfg.Paths.SSHAgent = nil
	for i, s := range cfg.MountSources {
		switch s.Name {
		case mountSourceService:
			cfg.MountSources[i].Root = cfg.Paths.ServiceDir
		case mountSourceMemory:
			cfg.MountSources[i].Root = cfg.Paths.MemoryRoot
		}
	}
	cfg.Network.ListenAddress = netip.MustParseAddrPort("127.0.0.1:0")
	cfg.Network.BrowserListenAddress = netip.MustParseAddrPort("127.0.0.1:0")
	return cfg
}

// asmRuntime is a sandbox backend with no sandbox: it answers Name,
// Capabilities and Observe, which reports no instance, and any other call
// fails the test.
type asmRuntime struct{ t *testing.T }

func (*asmRuntime) Name() string                       { return "asmtest" }
func (*asmRuntime) Capabilities() sandbox.Capabilities { return sandbox.Capabilities{} }

func (r *asmRuntime) unexpected(method string) error {
	r.t.Errorf("sandbox.manager called Runtime.%s of a backend with no sandbox", method)
	return fmt.Errorf("asmtest: Runtime.%s: %w", method, sandbox.ErrRuntimeUnavailable)
}

func (r *asmRuntime) Ensure(context.Context, sandbox.Instance) (sandbox.EnsureResult, error) {
	return sandbox.EnsureResult{}, r.unexpected("Ensure")
}
func (r *asmRuntime) Release(context.Context, string) error { return r.unexpected("Release") }
func (r *asmRuntime) Remove(context.Context, string) error  { return r.unexpected("Remove") }
func (r *asmRuntime) Exec(context.Context, string, sandbox.ExecRequest) (int, error) {
	return 0, r.unexpected("Exec")
}

func (*asmRuntime) Observe(context.Context) ([]sandbox.Observed, error) { return nil, nil }
func (r *asmRuntime) Ping(context.Context) error                        { return r.unexpected("Ping") }

// asmBackend returns the module of a stub sandbox backend that stands in for
// sandbox.docker.
func asmBackend(t *testing.T) core.Module {
	rt := &asmRuntime{t: t}
	return core.Module{
		Name:     asmRuntimeModule,
		Provides: []core.Provision{{Token: (*sandbox.Runtime)(nil), Exclusive: true}},
		Prepare: func(context.Context, *core.Registry) (core.Enablement, error) {
			return core.Enablement{State: core.StateEnabled}, nil
		},
		New: func(context.Context, *core.Registry) (any, error) { return rt, nil },
	}
}

var errAsmUnknownToken = errors.New("asmtest: no run holds this token")

// asmVerifier accepts "Authorization: DeepflowRun <token>" for the tokens
// whose digests its table holds, as the run the table names, bound to the
// single tenant.
type asmVerifier struct {
	mu   sync.Mutex
	runs map[[sha256.Size]byte]string
}

func newAsmVerifier() *asmVerifier {
	return &asmVerifier{runs: map[[sha256.Size]byte]string{}}
}

func (*asmVerifier) Name() string { return "asmtest-run" }

func (*asmVerifier) Accepts() authn.Accepts {
	return authn.Accepts{Schemes: []string{asmRunScheme}, Accounts: asmRunAccounts}
}

func (v *asmVerifier) Verify(_ context.Context, c authn.Credential) authn.Verdict {
	v.mu.Lock()
	run, ok := v.runs[sha256.Sum256([]byte(c.Value))]
	v.mu.Unlock()
	if !ok {
		return authn.Denied(errAsmUnknownToken)
	}
	return authn.Authenticated(authn.Principal{
		Account:     authn.AccountID(asmRunAccounts + run),
		Methods:     []authn.Method{authn.MethodClientSecret},
		Assurance:   authn.AssuranceSingle,
		AuthTime:    time.Now(),
		BoundTenant: singleTenantID,
	})
}

// asmVerifierWiring returns a wiring entry delivering v as the assembly's
// authn.Verifier.
func asmVerifierWiring(v *asmVerifier) wiringEntry {
	return asmEntry(asmVerifierEntry, core.Module{
		Name:     asmVerifierModule,
		Provides: []core.Provision{{Token: (*authn.Verifier)(nil)}},
		Prepare: func(context.Context, *core.Registry) (core.Enablement, error) {
			return core.Enablement{State: core.StateEnabled}, nil
		},
		New: func(context.Context, *core.Registry) (any, error) { return v, nil },
	})
}

// asmToolWiring returns a wiring entry whose module routes GET
// /api/tools/asmtest/ping on the tools endpoint and exports it to host's MCP
// server as the tool asmtest-ping, which answers {"answer": "pong"}.
func asmToolWiring() wiringEntry {
	operation := map[string]any{
		"operationId": asmToolName,
		"summary":     "Answers pong.",
		"responses": map[string]any{"200": map[string]any{
			"description": "The answer.",
			"content": map[string]any{"application/json": map[string]any{"schema": map[string]any{
				"type":       "object",
				"properties": map[string]any{asmToolAnswerKey: map[string]any{"type": "string"}},
			}}},
		}},
		speedhttp.ToolExtensionKey: speedhttp.Tool{Servers: []string{mcpServerName}}.Extension(http.MethodGet),
	}
	document, err := json.Marshal(map[string]any{
		"openapi": "3.1.0",
		"paths":   map[string]any{asmToolPath: map[string]any{"get": operation}},
	})
	if err != nil {
		panic(err)
	}
	spec := speedhttp.Spec{Endpoint: endpointTools, Prefix: asmToolPrefix, Document: document}
	return asmEntry(asmToolEntry, core.Module{
		Name:      asmToolModule,
		Requires:  []core.Requirement{{Token: (*speedhttp.Router)(nil)}},
		Resources: []any{spec},
		Init: func(_ context.Context, reg *core.Registry, _ any) error {
			router, err := core.Resolve[speedhttp.Router](reg)
			if err != nil {
				return err
			}
			endpoint, err := router.Endpoint(endpointTools)
			if err != nil {
				return err
			}
			endpoint.Route(http.MethodGet, spec.ResolvePath(asmToolPath), func(c *gin.Context) {
				c.JSON(http.StatusOK, map[string]string{asmToolAnswerKey: asmToolAnswer})
			})
			return nil
		},
	})
}

// asmEntry returns a wiring entry for module that builds modules.
func asmEntry(module string, modules ...core.Module) wiringEntry {
	return wiringEntry{module: module, build: func(wireInput) ([]core.Module, error) {
		return slices.Clone(modules), nil
	}}
}

// asmDoubles makes, by business module, the test double that stands in for
// the module while no wiring entry provides a capability of it that a wired
// module requires. A module a new entry needs gets its double here.
var asmDoubles = map[string]func() any{
	agent.ModuleName:     func() any { return agenttest.New() },
	flow.ModuleName:      func() any { return &flowtest.Fake{} },
	ledger.ModuleName:    func() any { return &ledgertest.Fake{} },
	reconcile.ModuleName: func() any { return &reconciletest.FakeService{} },
	train.ModuleName:     func() any { return &traintest.Fake{} },
}

// asmStubs returns entries followed by an entry that stands in for the
// business modules they need but do not wire. For every capability that a
// module of entries requires, none provides and a business module's root
// package declares, the entry's module asmtest.stub-<module> provides it, not
// exclusively, with one new double from asmDoubles per business module; the
// module's Start does nothing. A business module without a double, or a double
// that does not implement the capability, fails the entry's build naming both.
func asmStubs(entries []wiringEntry) []wiringEntry {
	wired := slices.Clone(entries)
	return append(slices.Clip(wired), wiringEntry{module: asmStubEntry, build: func(in wireInput) ([]core.Module, error) {
		return asmStubModules(in, wired)
	}})
}

func asmStubModules(in wireInput, entries []wiringEntry) ([]core.Module, error) {
	provided := map[reflect.Type]bool{}
	var required []core.Token
	for _, e := range entries {
		modules, err := e.build(in)
		if err != nil {
			return nil, err
		}
		for _, m := range modules {
			for _, p := range m.Provides {
				provided[reflect.TypeOf(p.Token)] = true
			}
			for _, r := range m.Requires {
				if !r.Optional {
					required = append(required, r.Token)
				}
			}
		}
	}
	missing := map[string][]core.Provision{}
	var order []string
	for _, token := range required {
		module, ok := asmBusinessModule(token)
		if !ok || provided[reflect.TypeOf(token)] {
			continue
		}
		provided[reflect.TypeOf(token)] = true
		if _, seen := missing[module]; !seen {
			order = append(order, module)
		}
		missing[module] = append(missing[module], core.Provision{Token: token})
	}
	var out []core.Module
	for _, module := range order {
		double, ok := asmDoubles[module]
		if !ok {
			return nil, fmt.Errorf("asmtest: no test double stands in for module %s, whose %s is required; add one to asmDoubles",
				module, reflect.TypeOf(missing[module][0].Token).Elem())
		}
		instance := double()
		for _, p := range missing[module] {
			if want := reflect.TypeOf(p.Token).Elem(); !reflect.TypeOf(instance).Implements(want) {
				return nil, fmt.Errorf("asmtest: the test double %T of module %s does not implement %s", instance, module, want)
			}
		}
		out = append(out, core.Module{
			Name:     asmStubPrefix + module,
			Provides: missing[module],
			New:      func(context.Context, *core.Registry) (any, error) { return instance, nil },
			Start:    func(context.Context, *core.Registry, any) error { return nil },
		})
	}
	return out, nil
}

// asmBusinessModule returns the module whose root package declares the
// capability token designates, when that package is a business module's.
func asmBusinessModule(token core.Token) (string, bool) {
	t := reflect.TypeOf(token)
	if t == nil || t.Kind() != reflect.Pointer {
		return "", false
	}
	internal := path.Dir(reflect.TypeFor[Config]().PkgPath()) + "/"
	module, ok := strings.CutPrefix(t.Elem().PkgPath(), internal)
	if !ok {
		return "", false
	}
	for _, b := range orderGraph {
		if b.module == module {
			return module, true
		}
	}
	return "", false
}

// asmProduction returns the production wiring list without agent's entry.
// Agent's modules provide the verifier of the run scheme the kit's test
// verifier also claims, so only agent's own tests assemble its entry; every
// other test leaves it out and gets the stand-in asmStubs adds for agent.
func asmProduction() []wiringEntry {
	return slices.DeleteFunc(slices.Clone(wiring), func(e wiringEntry) bool { return e.module == agent.ModuleName })
}

// asmAssemble builds the assembly of cfg with the stub backend, the test
// verifier, the test tool, the production wiring list without agent's entry,
// entries and the stand-ins asmStubs adds for them.
func asmAssemble(t *testing.T, cfg Config, entries ...wiringEntry) (*assembly, error) {
	t.Helper()
	all := append(asmProduction(), asmVerifierWiring(newAsmVerifier()), asmToolWiring())
	return newAssembly(t.Context(), cfg, asmBackend(t), asmStubs(append(all, entries...)), io.Discard)
}

// asmStart builds the assembly of cfg as asmAssemble does and drives it to
// Start, running action there when it is not nil.
func asmStart(t *testing.T, cfg Config, action func(context.Context, *assembly) error, entries ...wiringEntry) error {
	t.Helper()
	a, err := asmAssemble(t, cfg, entries...)
	if err != nil {
		t.Fatalf("building the assembly: %v", err)
	}
	return a.drive(t.Context(), core.StageStart, func(ctx context.Context, _ *core.Registry) error {
		if action == nil {
			return nil
		}
		return action(ctx, a)
	})
}

// asmDatabase returns the locator that opens the database of cfg outside
// speed.
func asmDatabase(cfg Config) string {
	return "file:" + filepath.Join(cfg.Paths.DataDir, databaseFileName)
}

// asmKinds returns the kinds of the lifecycle rows of cfg's database in the
// order they were recorded.
func asmKinds(t *testing.T, cfg Config) []string {
	t.Helper()
	return dbQuery(t, asmDatabase(cfg), "SELECT kind FROM "+LifecycleTable+" ORDER BY recorded_at, id")
}

// asmLogProblems returns the Warn and Error records of cfg's service log.
func asmLogProblems(t *testing.T, cfg Config) []string {
	t.Helper()
	var out []string
	for line := range strings.Lines(string(dbReadFile(t, ServiceLogFile(cfg.Paths.DataDir)))) {
		var record struct {
			Level string `json:"level"`
		}
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("a service log line is not JSON: %v", err)
		}
		if record.Level == "WARN" || record.Level == "ERROR" {
			out = append(out, strings.TrimSpace(line))
		}
	}
	return out
}

// asmHostRecords returns the records host wrote to cfg's service log with
// message msg, in the order they were written.
func asmHostRecords(t *testing.T, cfg Config, msg string) []map[string]any {
	t.Helper()
	return asmRecords(t, string(dbReadFile(t, ServiceLogFile(cfg.Paths.DataDir))), msg)
}

// asmRecords returns the records of text, one JSON object a line, that host
// wrote with message msg.
func asmRecords(t *testing.T, text, msg string) []map[string]any {
	t.Helper()
	var out []map[string]any
	for line := range strings.Lines(text) {
		decoder := json.NewDecoder(strings.NewReader(line))
		decoder.UseNumber()
		var record map[string]any
		if err := decoder.Decode(&record); err != nil {
			t.Fatalf("a log line is not JSON: %v: %q", err, line)
		}
		if record["module"] == ModuleName && record["msg"] == msg {
			out = append(out, record)
		}
	}
	return out
}

// asmHealthy fails the test when cfg's service log holds a Warn or Error
// record.
func asmHealthy(t *testing.T, cfg Config) {
	t.Helper()
	for _, line := range asmLogProblems(t, cfg) {
		t.Errorf("service log: %s", line)
	}
}
