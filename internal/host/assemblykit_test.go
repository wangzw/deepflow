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
	"path/filepath"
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

// asmAssemble builds the assembly of cfg with the stub backend, the test
// verifier, the test tool, the production wiring list and entries.
func asmAssemble(t *testing.T, cfg Config, entries ...wiringEntry) (*assembly, error) {
	t.Helper()
	all := append(slices.Clone(wiring), asmVerifierWiring(newAsmVerifier()), asmToolWiring())
	return newAssembly(t.Context(), cfg, asmBackend(t), append(all, entries...), io.Discard)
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
