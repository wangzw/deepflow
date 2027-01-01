package host

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/vislake/speed/pkg/audit"
	"github.com/vislake/speed/pkg/audit/journal"
	"github.com/vislake/speed/pkg/config"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/credential"
	"github.com/vislake/speed/pkg/credential/delivery"
	credmanager "github.com/vislake/speed/pkg/credential/manager"
	credsandbox "github.com/vislake/speed/pkg/credential/sandbox"
	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/vislake/speed/pkg/sandbox"
	"github.com/vislake/speed/pkg/sandbox/manager"
)

const (
	orderStageEnv = "DEEPFLOW_HOST_ORDERTEST_STAGE"
	orderBlocked  = "blocked at the stage"
	// orderListeners is the module of the trace's event "Open listeners", the
	// listeners-open signal.
	orderListeners = "listeners"
)

// orderForward lists the stages whose callbacks run in dependency order.
var orderForward = []string{"New", "Migrate", "Init", "Start", "Serve"}

// orderTrace records "<phase> <module>" as each callback of the modules it
// wraps begins.
type orderTrace struct {
	mu     sync.Mutex
	events []string
}

func (tr *orderTrace) add(event string) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.events = append(tr.events, event)
}

// at returns the position of the module's callback of stage, or -1.
func (tr *orderTrace) at(stage, module string) int { return slices.Index(tr.events, stage+" "+module) }

// wrap returns m with each of its callbacks recorded as it begins.
func (tr *orderTrace) wrap(m core.Module) core.Module {
	if f := m.Prepare; f != nil {
		m.Prepare = func(ctx context.Context, reg *core.Registry) (core.Enablement, error) {
			tr.add("Prepare " + m.Name)
			return f(ctx, reg)
		}
	}
	if f := m.New; f != nil {
		m.New = func(ctx context.Context, reg *core.Registry) (any, error) {
			tr.add("New " + m.Name)
			return f(ctx, reg)
		}
	}
	hooks := map[string]*func(context.Context, *core.Registry, any) error{
		"Migrate": &m.Migrate, "Init": &m.Init, "Start": &m.Start, "Serve": &m.Serve, "Stop": &m.Stop, "Close": &m.Close,
	}
	for stage, hook := range hooks {
		if f := *hook; f != nil {
			event := stage + " " + m.Name
			*hook = func(ctx context.Context, reg *core.Registry, instance any) error {
				tr.add(event)
				return f(ctx, reg, instance)
			}
		}
	}
	return m
}

// before reports whether a's callbacks precede b's, or the listeners-open
// signal for orderListeners, in every forward stage where both occur, and
// whether there is such a stage.
func (tr *orderTrace) before(a, b string) (ok, seen bool) {
	ok = true
	for _, stage := range orderForward {
		i, j := tr.at(stage, a), tr.at(stage, b)
		if b == orderListeners {
			j = tr.at("Open", b)
		}
		if i >= 0 && j >= 0 {
			seen = true
			ok = ok && i < j
		}
	}
	return ok, seen
}

var orderCredential = []string{credmanager.ModuleName, delivery.ModuleName, credsandbox.ModuleName}

// orderRules are the orders of design-host "启动的次序" that cannot be swapped:
// every module of first comes before every module of then.
var orderRules = []struct {
	rule        string
	first, then []string
}{
	{"credential.sandbox after the sandbox manager", []string{manager.ModuleName}, []string{credsandbox.ModuleName}},
	{"credential after the audit journal", []string{journal.ModuleName}, orderCredential},
	{"exec after credential and external", append([]string{"external"}, orderCredential...), []string{"exec"}},
	{"train and agent after exec", []string{"exec"}, []string{"train", "agent"}},
	{"flow after agent and train", []string{"agent", "train"}, []string{"flow"}},
	{"telemetry marks its runs before the listeners open", []string{"telemetry"}, []string{orderListeners}},
}

// The capabilities of the fake business modules.
type (
	orderDashboard any
	orderIntake    any
	orderStats     any
	orderReconcile any
	orderFlow      any
	orderTelemetry any
	orderAgent     any
	orderLedger    any
	orderTrain     any
	orderExec      any
	orderExternal  any
)

// orderGraph is architecture's "模块依赖图": each business module with its
// fake capability and the modules it uses directly, speed's included.
var orderGraph = []struct {
	module string
	token  core.Token
	uses   []string
}{
	{"dashboard", (*orderDashboard)(nil), []string{"intake"}},
	{"intake", (*orderIntake)(nil), []string{"stats", "reconcile"}},
	{"stats", (*orderStats)(nil), []string{"telemetry"}},
	{"reconcile", (*orderReconcile)(nil), []string{"flow"}},
	{"flow", (*orderFlow)(nil), []string{"telemetry", "train"}},
	{"telemetry", (*orderTelemetry)(nil), []string{"agent"}},
	{"agent", (*orderAgent)(nil), []string{"ledger", "exec"}},
	{"ledger", (*orderLedger)(nil), []string{"external"}},
	{"train", (*orderTrain)(nil), []string{"exec"}},
	{"exec", (*orderExec)(nil), append([]string{"external", manager.ModuleName, journal.ModuleName}, orderCredential...)},
	{"external", (*orderExternal)(nil), []string{credmanager.ModuleName}},
}

// orderBusinessEntries returns a wiring entry for each module of orderGraph
// whose module has every stage callback but Serve.
func orderBusinessEntries() []wiringEntry {
	tokens := map[string]core.Token{
		manager.ModuleName:     (*sandbox.Sandboxes)(nil),
		journal.ModuleName:     (*audit.Audit)(nil),
		credmanager.ModuleName: (*credential.Credentials)(nil),
		delivery.ModuleName:    (*delivery.Deliveries)(nil),
		credsandbox.ModuleName: (*credential.Runner)(nil),
	}
	for _, b := range orderGraph {
		tokens[b.module] = b.token
	}
	noop := func(context.Context, *core.Registry, any) error { return nil }
	var entries []wiringEntry
	for _, b := range orderGraph {
		m := core.Module{
			Name:     b.module,
			Provides: []core.Provision{{Token: b.token}},
			New:      func(context.Context, *core.Registry) (any, error) { return struct{}{}, nil },
			Migrate:  noop, Init: noop, Start: noop, Stop: noop, Close: noop,
		}
		for _, used := range b.uses {
			m.Requires = append(m.Requires, core.Requirement{Token: tokens[used]})
		}
		entries = append(entries, asmEntry(b.module, m))
	}
	return entries
}

// orderStart runs the assembly of cfg and entries with the stub backend as
// serve does, in a registry whose modules record their callbacks, until the
// listeners are open, then stops it; stderr takes what the assembly writes
// there.
func orderStart(t *testing.T, cfg Config, entries []wiringEntry, stderr io.Writer) (*assembly, *orderTrace) {
	t.Helper()
	a, err := newAssembly(t.Context(), cfg, asmBackend(t), entries, io.Discard)
	if err != nil {
		t.Fatalf("building the assembly: %v", err)
	}
	tr, reg := &orderTrace{}, core.New()
	for _, m := range a.reg.Modules() {
		if m.Name == ModuleName {
			// The bootstrap's migration step reads the registry it was made for.
			m = a.boot.module(reg, a.setup)
		}
		reg.Register(tr.wrap(m))
	}
	reader, err := loadSpeedDocument(t.Context(), reg, io.Discard)
	if err != nil {
		t.Fatalf("loading the configuration of the assembly: %v", err)
	}
	reg.Supply(reader, config.ModuleName)
	a.reg = reg
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		select {
		case <-a.listenersOpen:
			tr.add("Open " + orderListeners)
			cancel()
		case <-ctx.Done():
		}
	}()
	a.stderr = stderr
	if err := a.drive(ctx, core.StageServe, a.whileServing); err != nil {
		t.Fatalf("driving the assembly: %v", err)
	}
	return a, tr
}

// orderRun runs the assembly of entries as orderStart does and fails the test,
// with the trace, where the order of the callbacks breaks a rule of the start.
func orderRun(t *testing.T, entries []wiringEntry) {
	t.Helper()
	cfg := asmConfig(t)
	a, tr := orderStart(t, cfg, entries, io.Discard)
	asmHealthy(t, cfg)

	var broken []string
	fail := func(format string, args ...any) {
		if msg := fmt.Sprintf(format, args...); !slices.Contains(broken, msg) {
			broken = append(broken, msg)
		}
	}
	reserved := []string{ModuleName}
	for _, m := range speedModules(nil, asmBackend(t)) {
		reserved = append(reserved, m.Name)
	}
	boot, serve := tr.at("Init", ModuleName), tr.at("Serve", speedhttp.ModuleName)
	switch {
	case boot < 0 || serve < 0:
		fail("no Init of %s or no Serve of %s", ModuleName, speedhttp.ModuleName)
	case tr.at("Open", orderListeners) < serve:
		fail("the listeners-open signal does not follow the Serve of %s", speedhttp.ModuleName)
	}
	served := func(module string) bool { return tr.at("Serve", module) >= 0 }
	for i, event := range tr.events {
		stage, module, _ := strings.Cut(event, " ")
		switch {
		case stage == "Start" && i > serve:
			fail("%s after the Serve of %s", event, speedhttp.ModuleName)
		case (stage == "Init" || stage == "Start") && i < boot && !slices.Contains(reserved, module):
			fail("%s of a wired module before the Init of %s", event, ModuleName)
		}
		// Stop and Close run in the reverse order; entry points stop first.
		for _, later := range tr.events[i+1:] {
			laterStage, b, _ := strings.Cut(later, " ")
			if laterStage != stage || !slices.Contains(orderForward, stage) {
				continue
			}
			for _, end := range []string{"Stop", "Close"} {
				ia, ib := tr.at(end, module), tr.at(end, b)
				if ia >= 0 && ib >= 0 && ia < ib && (end == "Close" || served(module) == served(b)) {
					fail("%s %s before %s %s, though %s precedes %s", end, module, end, b, event, later)
				}
			}
		}
	}
	assembled := func(module string) bool { return module == orderListeners || slices.Contains(a.participants, module) }
	for _, r := range orderRules {
		for _, x := range r.first {
			for _, y := range r.then {
				ok, seen := tr.before(x, y)
				switch {
				case !seen && assembled(x) && assembled(y):
					fail("%s: no stage where %s and %s can be compared", r.rule, x, y)
				case !seen:
					t.Logf("not applicable: %s: %s and %s are not both assembled", r.rule, x, y)
				case !ok:
					fail("%s: %s does not come before %s", r.rule, x, y)
				}
			}
		}
	}
	if len(broken) > 0 {
		t.Errorf("the start order is broken:\n%s\ntrace:\n%s", strings.Join(broken, "\n"), strings.Join(tr.events, "\n"))
	}
}

// TestStartupOrder checks the callbacks of a start and stop over the
// production wiring list and over fake business modules that declare the
// architecture's dependency graph.
func TestStartupOrder(t *testing.T) {
	t.Run("production wiring", func(t *testing.T) { orderRun(t, serveEntries(newAsmVerifier())) })
	t.Run("production wiring with agent", func(t *testing.T) { orderRun(t, append(agentEntries(), asmToolWiring())) })
	t.Run("business modules", func(t *testing.T) {
		orderRun(t, append([]wiringEntry{asmVerifierWiring(newAsmVerifier()), asmToolWiring()}, orderBusinessEntries()...))
	})
}

// orderBlocker returns a wiring entry whose module writes orderBlocked on
// stdout and waits for its context to end at stage: in its New, Migrate, Init
// or Start, each after the bootstrap's, or once the listeners are open.
func orderBlocker(stage string) wiringEntry {
	return wiringEntry{module: "ordertest-block", build: func(in wireInput) ([]core.Module, error) {
		block := func(ctx context.Context) error {
			fmt.Println(orderBlocked)
			<-ctx.Done()
			return ctx.Err()
		}
		hook := func(ctx context.Context, _ *core.Registry, _ any) error { return block(ctx) }
		m := core.Module{Name: "ordertest.block"}
		switch stage {
		case "New":
			m.New = func(ctx context.Context, _ *core.Registry) (any, error) { return nil, block(ctx) }
		case "Migrate":
			m.Migrate = hook
		case "Init":
			m.Init = hook
		case "Start":
			m.Start = hook
		case "Serve":
			m.Start = func(context.Context, *core.Registry, any) error {
				go func() { <-in.listenersOpen; fmt.Println(orderBlocked) }()
				return nil
			}
		default:
			return nil, fmt.Errorf("ordertest: no stage %q", stage)
		}
		return []core.Module{m}, nil
	}}
}

// orderServe runs a service child for cfg until the listeners are open, stops
// it with SIGTERM and returns the tenant, the settings, the migration records
// and the service directories.
func orderServe(t *testing.T, cfg Config) []string {
	t.Helper()
	child := serveChildStart(t, serveChildPlan{Config: cfg})
	child.listening(t)
	child.signal(t)
	child.exitCode(t, exitOK)
	asmHealthy(t, cfg)
	dsn := asmDatabase(cfg)
	state := dbQuery(t, dsn, "SELECT 'tenant ' || id || ' ' || name || ' ' || status FROM tenants ORDER BY id")
	state = append(state, dbQuery(t, dsn, "SELECT 'setting ' || tenant_id || ' ' || key || ' ' || value FROM settings ORDER BY tenant_id, key")...)
	for _, record := range dbRecords(t, dsn) {
		state = append(state, "migration "+record)
	}
	for _, dir := range []string{cfg.Paths.ServiceDir, cfg.Paths.MemoryRoot} {
		info, err := os.Stat(dir)
		if err != nil {
			t.Fatal(err)
		}
		state = append(state, fmt.Sprintf("directory %s %v", filepath.Base(dir), info.Mode()))
	}
	return state
}

// TestRestartAfterEachStage kills a service child with SIGKILL after each
// stage of its start, then runs it again until SIGTERM: the state equals that
// of a start never interrupted, with one start row per start that reached the
// bootstrap's Init.
func TestRestartAfterEachStage(t *testing.T) {
	if dir, stage := os.Getenv(serveChildEnv), os.Getenv(orderStageEnv); dir != "" && stage != "" {
		// A child running the plan in dir with orderBlocker(stage); the parent
		// kills it, so any end is a failure.
		raw, err := os.ReadFile(filepath.Join(dir, serveChildPlanFile))
		var plan serveChildPlan
		if err == nil {
			err = json.Unmarshal(raw, &plan)
		}
		if err == nil {
			err = serve(context.Background(), plan.Config, asmBackend(t), serveEntries(newAsmVerifier(), orderBlocker(stage)), os.Stderr)
		}
		fmt.Fprintf(os.Stderr, "the child ended before it was killed: %v\n", err)
		os.Exit(exitFailure)
	}
	serveChildMain(t)
	start, stop := string(LifecycleStart), string(LifecycleStop)

	uninterrupted := asmConfig(t)
	want := orderServe(t, uninterrupted)
	if got := asmKinds(t, uninterrupted); !slices.Equal(got, []string{start, stop}) {
		t.Fatalf("lifecycle rows of a start never interrupted %v", got)
	}
	for _, stage := range orderForward {
		t.Run(stage, func(t *testing.T) {
			cfg := asmConfig(t)
			t.Setenv(orderStageEnv, stage)
			child := serveChildStart(t, serveChildPlan{Config: cfg})
			child.expect(t, orderBlocked)
			if err := child.cmd.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			if status, ok := child.wait(t).Sys().(syscall.WaitStatus); !ok || status.Signal() != syscall.SIGKILL {
				t.Fatalf("the child did not end by SIGKILL; stderr:\n%s", child.stderr(t))
			}

			t.Setenv(orderStageEnv, "")
			if got := orderServe(t, cfg); !slices.Equal(got, want) {
				t.Errorf("state after the restart:\n%s\nwant, as after a start never interrupted:\n%s",
					strings.Join(got, "\n"), strings.Join(want, "\n"))
			}
			rows := []string{start, stop}
			if stage != "New" && stage != "Migrate" {
				rows = []string{start, start, stop}
			}
			if got := asmKinds(t, cfg); !slices.Equal(got, rows) {
				t.Errorf("lifecycle rows %v, want %v", got, rows)
			}
		})
	}
}
